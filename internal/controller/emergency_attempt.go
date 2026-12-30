package controller

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/leaderlease"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// Emergency promotion attempts.
//
// Before an emergency promotion sends its clears it makes an attempt marker
// durable (failover_attempt_store.go): phase intent before STOP REPLICA,
// phase prepared (the candidate's session, boot and watermark) before the
// final gate. A promotion whose answer and confirmation were both lost, by
// this process or by one that died or lost its leadership, is then
// resolved here before any other decision about the group: recorded as a
// failover when it landed, removed when it provably did not, and held as a
// possible writer while neither can be proven.

// attemptHooks connect promote to the attempt marker.
type attemptHooks struct {
	// intent starts the phase-1 write; nil when a durable marker of the
	// same decision is reused.
	intent func() *attemptWrite
	// prepare starts the phase-2 write with what promote read of the
	// candidate after RESET REPLICA ALL.
	prepare func(p attemptPrepared) *attemptWrite
	// leadershipValid is the leadership check, in memory, made with now,
	// the one clock sample promote takes for it on its own clock. The proof
	// carries the absolute deadline of the clears, from that sample.
	leadershipValid func(now time.Time) leadershipProof
	// clearsSent runs, in memory, immediately before the first clear,
	// with the time on the manager's clock after which no clear of the
	// attempt can apply any more (the guarded clears' deadline).
	clearsSent func(deadAt time.Time)
}

// attemptPrepared is what the promotion knows of the candidate when it
// writes phase 2.
type attemptPrepared struct {
	hostname       string
	serverUUID     string
	bootTime       int64
	connID         uint64
	watermark      string
	watermarkKnown bool
	// serverTimeMicros is the candidate's clock at the snapshot, on the
	// promotion's session (0 unknown), and sentAt and readAt the manager's
	// clock when the snapshot was sent and when its answer arrived: the
	// guarded clears' deadline is computed from them, and whether an
	// acknowledged clear provably passed its guard (guardProvenPassed).
	serverTimeMicros int64
	sentAt           time.Time
	readAt           time.Time
}

// clearDeadlineSlack is added to an attempt's clear deadline on the
// manager's clock before another site's promotion may rely on it: the
// deadline is carried to the candidate's clock as durations measured on
// the operator's, and the slack covers their rounding to microseconds and
// the clocks' rate difference over the seconds in between.
const clearDeadlineSlack = time.Second

// attemptWrite is one phase's marker write in flight.
type attemptWrite struct {
	start time.Time
	done  chan struct{}
	err   error // set before done is closed
}

// await waits for the write until bound after its start. A write that has
// landed by then (whatever the timer) counts: the check after the wait
// prefers it, so a simulation whose fake clock passed the bound inside the
// write stays deterministic. nil is a reused marker: durable.
func (w *attemptWrite) await(ctx context.Context, clk clock.Clock, bound time.Duration) error {
	if w == nil {
		return nil
	}
	if left := bound - clk.Since(w.start); left > 0 {
		t := clk.NewTimer(left)
		defer t.Stop()
		select {
		case <-w.done:
		case <-t.C():
		case <-ctx.Done():
		}
	}
	select {
	case <-w.done:
		return w.err
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return fmt.Errorf("no store acknowledged the marker within %s", bound)
}

// AttemptMarkerNotDurableError refuses an emergency promotion whose attempt
// marker no store made durable within attemptWriteBound. Phase intent: the
// candidate was not touched. Phase prepared: it is read-only with its
// replication reset (stage ReplicaReset). The write keeps going and is
// reused by the next attempt when it lands.
type AttemptMarkerNotDurableError struct {
	Phase AttemptPhase
	Err   error
}

func (e *AttemptMarkerNotDurableError) Error() string {
	return fmt.Sprintf("emergency promotion held: the %s attempt marker is not durable: %v", e.Phase, e.Err)
}
func (e *AttemptMarkerNotDurableError) Unwrap() error { return e.Err }

// LeadershipUnprovenError refuses the clears because this process cannot
// prove it still leads: its last holder write is too old for the clears
// to end before client-go's renew deadline (stage ReplicaReset).
type LeadershipUnprovenError struct {
	HeldSince time.Time
}

func (e *LeadershipUnprovenError) Error() string {
	return fmt.Sprintf("emergency promotion held: leadership not provably valid (last holder write %s)", e.HeldSince.UTC().Format(time.RFC3339Nano))
}

// readPromotionSnapshot reads the promotion's snapshot with the session's
// id and boot time when the session can (extended), else the plain
// snapshot, else the GTID set alone. A failed extended read falls back to
// the plain one: the watermark matters more than the identity, which the
// caller reads again when it needs it.
func readPromotionSnapshot(ctx context.Context, sess mysql.Session) (snap mysql.GTIDSnapshot, extended bool, err error) {
	if r, ok := sess.(mysql.PromotionSnapshotReader); ok {
		snap, err = r.ReadPromotionSnapshot(ctx)
		if err == nil {
			return snap, true, nil
		}
	}
	snap, err = sess.ReadGTIDSnapshot(ctx)
	if errors.Is(err, mysql.ErrSessionUnsupported) {
		snap = mysql.GTIDSnapshot{}
		snap.GtidExecuted, err = sess.GetGtidExecuted(ctx)
	}
	return snap, false, err
}

// readSessionIdentity reads the session's identity, or
// ErrSessionUnsupported.
func readSessionIdentity(ctx context.Context, sess mysql.Session) (mysql.SessionIdentity, error) {
	if r, ok := sess.(mysql.SessionIdentityReader); ok {
		return r.ReadSessionIdentity(ctx)
	}
	return mysql.SessionIdentity{}, mysql.ErrSessionUnsupported
}

// trackedAttempt is one marker this manager knows. Its fields are guarded
// by its own mu, so a predecessor's write that completes after its heir
// took the marker over (inheritAttempts) updates the heir's copy.
type trackedAttempt struct {
	mu sync.Mutex
	a  EmergencyAttempt
	// durable is the phase each store acknowledged for this id.
	durable map[AttemptStoreKind]AttemptPhase
	// local: this process made the attempt, so clearsSent is known.
	local      bool
	clearsSent bool
	// committed: the attempt landed and is recorded in memory; the
	// marker is removed once a durable record holds it
	// (writeFailoverRecord, noteDurableFailoverRecord).
	committed bool
	// committedSeq is the failover record number the commit took (0:
	// none, or not committed). Once a durable copy of the record holds a
	// number at least as high, the marker is removed.
	committedSeq int64
	// recordWatermark is set on an attempt the failover record already
	// holds, but without the attempt's watermark (an admission that
	// stripped it from the record's annotation): the watermark the record
	// must hold before the marker, its only durable copy, is removed
	// (recordCoversLocked).
	recordWatermark string
	// recorded: the durable failover record holds the attempt, so only
	// its marker's removal is left; every resolution retries a removal
	// that failed. deleting: a removal is in flight.
	recorded bool
	deleting bool
	// preparing: the phase-2 write started. The attempt is then bound to
	// one promotion session and is never reused by another promotion: a
	// retry makes a new attempt (one id, one session).
	preparing bool
	// ended: the attempt has a final outcome (outcome) and only its
	// marker's removal is left; it is no possible writer and never reused.
	// deleteAfterSeq > 0 keeps the marker until a durable failover record
	// numbered at least that high exists (a later failover that is not
	// durable yet superseded it).
	ended          bool
	outcome        AttemptOutcome
	deleteAfterSeq int64
	// retirePending is the outcome (notLanded, notSent) a prepared
	// attempt was given whose retired marker no store acknowledged yet
	// (retireAttempt). Until one does, the attempt is not ended, and it
	// holds the group's topology decisions as an unresolved one does:
	// replication into its candidate could move the candidate's GTID set
	// past the watermark, and a later process that found the prepared
	// marker would then record a promotion that never happened.
	retirePending AttemptOutcome
	// clearsDeadAt is when, on the manager's clock, no clear of the
	// attempt can apply any more: the guarded clears' deadline plus
	// clearDeadlineSlack, or, for a marker restored from a store, the
	// restore's time plus attemptClearBudget and the slack (the process
	// that sent the clears lost or gave up its leadership before this one
	// restored them). Zero when no clear was sent.
	clearsDeadAt time.Time
	// writes counts the marker writes of the attempt that have not
	// returned: a removal waits for them, so it never runs before a write
	// of the same attempt that could land after it.
	writes sync.WaitGroup
	// phaseWrites counts the intent and prepared writes among them: the
	// retired marker's write waits for them (startRetireWrite), so every
	// store a lower state of the id may have reached is known to it.
	phaseWrites sync.WaitGroup
	// mayHold are the stores a write of the attempt was sent to that
	// neither acknowledged it nor refused it outright
	// (attemptWriteRefused), with the highest phase such a write carried:
	// the write may have landed, or land later, so the retired marker goes
	// there too when that phase is prepared.
	mayHold map[AttemptStoreKind]AttemptPhase
	// retireW is the retired marker's write; a resolution that retires the
	// attempt again while it runs waits for it instead of sending another.
	retireW *attemptWrite
	// flagStored is, per store, the flags of the prepared copy it
	// acknowledged (or the restore read): persistAttemptFlag writes the
	// flags to every store that holds the prepared marker with others.
	flagStored map[AttemptStoreKind]attemptFlags
	// flagUnknown are the stores a write of the prepared marker failed to
	// with an outcome that is not known, since the last one they
	// acknowledged: which flags they hold is not known either.
	flagUnknown map[AttemptStoreKind]bool
	// preparedInFlight counts, per store, the writes of the prepared marker
	// that have not answered.
	preparedInFlight map[AttemptStoreKind]int
	// otherPod: the latest resolution read the candidate's site on another
	// pod than the one the attempt's clears went to (Candidate.Hostname),
	// which it found excluded (attemptCandidateExcluded). A landed attempt
	// is then recorded with that earlier pod as its writer, and landedPod
	// is the pod of the candidate the resolution read otherwise.
	otherPod  bool
	landedPod string
	// touched is when this process last used the attempt (reuse window).
	touched time.Time
	// unresolvedReason is why its outcome is unproven, "" when it is not
	// known to be unresolved.
	unresolvedReason string
	unresolvedSince  time.Time
	// supersedable: the latest resolution reached the candidate under the
	// attempt's server_uuid, found the attempt's session ended and the
	// server read-only, and only its data leaves the outcome open (a set
	// that diverged from the watermark, or one that does not parse). No
	// clear of the attempt can apply any more, so an administrator's
	// reclone of the candidate (kubectl bloodraven reclone) may run past
	// the hold: it is the decision that the candidate's data is
	// discarded, and the clone's new server_uuid supersedes the attempt
	// (attemptRecloneExitLocked).
	supersedable bool
	// reached: the latest resolution reached the candidate and found the
	// supersedable condition. The administrator's reclone exit opens only
	// then (attemptRecloneExitLocked): supersedable alone survives polls
	// that cannot reach the candidate, and a clone into a candidate that
	// does not answer cannot start.
	reached bool
	// landedProven: the latest resolution proved the attempt landed (its
	// candidate writable, or read-only past the watermark or with an
	// unknown one, with its session ended and super_read_only confirmed ON)
	// but did not record it, behind a newer unresolved attempt
	// (landedBehind). Its candidate is then the one donor of the
	// administrator's reclone exit of that newer attempt's candidate
	// (attemptRecloneExitLocked): the newer attempt cannot resolve by
	// itself, and this one is recorded only once it has.
	landedProven bool
	// sessionListedSince is when a resolution first found the attempt's
	// session still listed after its KILL, with no resolution since that
	// read the candidate and found it gone; sessionStuckDemoted: it has
	// been so past attemptSessionStuckBound and the candidate is demoted
	// (attempt_session_stuck.go).
	sessionListedSince  time.Time
	sessionStuckDemoted bool
}

// attemptFlags are the flags of a prepared marker that change after it was
// written.
type attemptFlags struct{ supersedable, candidateEnded bool }

func (a EmergencyAttempt) flags() attemptFlags {
	return attemptFlags{supersedable: a.Supersedable, candidateEnded: a.CandidateEnded}
}

// candidateEndStoredLocked reports whether every store that holds the
// prepared marker holds that the candidate's pod has ended. Callers hold
// t.mu.
func (t *trackedAttempt) candidateEndStoredLocked() bool {
	stored := false
	for _, n := range t.preparedInFlight {
		if n > 0 {
			// It may land after the flagged copy, without the flag.
			return false
		}
	}
	for kind, phase := range t.durable {
		if phase != AttemptPhasePrepared {
			continue
		}
		if !t.flagStored[kind].candidateEnded || t.flagUnknown[kind] {
			return false
		}
		stored = true
	}
	// One that may hold it without the flag is written first
	// (persistAttemptFlag): a restarted operator would read it there.
	for kind, phase := range t.mayHold {
		if phase == AttemptPhasePrepared && (t.durable[kind] != AttemptPhasePrepared || !t.flagStored[kind].candidateEnded) {
			return false
		}
	}
	return stored
}

// snapshot returns the marker and its flags.
func (t *trackedAttempt) snapshot() (a EmergencyAttempt, local, clearsSent, committed bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.a, t.local, t.clearsSent, t.committed
}

// durableAt reports whether some store acknowledged phase p or later.
func (t *trackedAttempt) durableAt(p AttemptPhase) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, got := range t.durable {
		if attemptPhaseRank(got) >= attemptPhaseRank(p) {
			return true
		}
	}
	return false
}

// possibleWriter reports whether the attempt's candidate may have taken
// the clears and no outcome is proven: a prepared marker whose clears this
// process sent, or one it did not make.
func (t *trackedAttempt) possibleWriter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.committed || t.ended || t.a.Phase != AttemptPhasePrepared {
		return false
	}
	return t.clearsSent || !t.local
}

// end gives the attempt its final outcome; it reports false when it had
// one already. keepUntilSeq > 0 keeps the marker until a durable failover
// record numbered at least that high exists.
func (t *trackedAttempt) end(outcome AttemptOutcome, keepUntilSeq int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended {
		if keepUntilSeq == 0 {
			t.deleteAfterSeq = 0
		}
		return false
	}
	t.ended, t.outcome, t.deleteAfterSeq = true, outcome, keepUntilSeq
	t.unresolvedReason = ""
	return true
}

// reusableFor reports whether a promotion of candidate against the record
// (priorSeq, prior) may reuse t's durable phase-1 marker: t is this
// process's, sent no clear, is neither committed nor ended nor being
// removed, and its phase-2 write never started (one id, one session).
func (t *trackedAttempt) reusableFor(candidate string, priorSeq int64, prior AttemptPriorEvent) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.local && !t.clearsSent && !t.committed && !t.ended && !t.deleting && !t.preparing &&
		t.a.Candidate.Site == candidate && t.a.PriorSequence == priorSeq && t.a.PriorEvent == prior
}

// attemptState is the manager's attempt marker state.
type attemptState struct {
	// store is nil where no store is wired (tests); no marker is written
	// and the promotion runs as before.
	store AttemptStore
	// heldSince is the leader lease's HeldSince; nil without leader
	// election (the check passes).
	heldSince func() time.Time
	// leaderIdentity names this process in the markers it writes.
	leaderIdentity string
	// recorder and object record the attempt's Events (nil: none).
	recorder record.EventRecorder
	object   *v1beta1.MysqlFailoverGroup
	// The fields below are guarded by tm.mu.
	seq     uint64
	tracked map[string]*trackedAttempt
	// committedIDs are the attempts this process counted
	// (FailoversTotal once per attempt id).
	committedIDs map[string]bool
	// durableSeq is the highest failover record number this manager knows
	// a durable copy of: restored, written out of band, or written to
	// status (noteDurableFailoverRecord).
	durableSeq int64
	// durableRecord is the newest failover record this manager knows a
	// durable copy of, with the watermark the durable copies hold for it
	// ("" when none does): restored at start (noteRestoredFailoverRecord),
	// then merged with every record noted durable since.
	durableRecord FailoverRecord
	// restoreErr is why the markers could not be read: until a read
	// succeeds (every poll retries), no marker is known, so every decision
	// an unresolved attempt holds is held (attemptsUnknown).
	restoreErr error
	// Rate limits of the Warning Events.
	lastUnresolvedEvent, lastStoreEvent time.Time
	// lastUndiscoverableEvent rate-limits the
	// FailoverPromotionSessionUndiscoverable Events
	// (refusePromotionSessionUndiscoverable).
	lastUndiscoverableEvent time.Time
}

// attemptReuseWindow is how long a marker this process wrote and sent no
// clear for is kept for the next attempt of the same decision.
const attemptReuseWindow = 30 * time.Second

// attemptEventInterval rate-limits FailoverAttemptUnresolved, the
// write-failure FailoverAttemptStoreUnavailable and the
// FailoverPromotionSessionUndiscoverable Events.
const attemptEventInterval = 5 * time.Minute

// SetAttemptStore wires the attempt marker store. Call once at startup,
// before Run; leaderIdentity names this process in the markers.
func (tm *TopologyManager) SetAttemptStore(store AttemptStore, leaderIdentity string) {
	tm.attempt.store = store
	tm.attempt.leaderIdentity = leaderIdentity
}

// SetAttemptEvents wires the recorder the attempt's Events go to, on fg.
func (tm *TopologyManager) SetAttemptEvents(rec record.EventRecorder, fg *v1beta1.MysqlFailoverGroup) {
	tm.attempt.recorder = rec
	if fg != nil {
		tm.attempt.object = fg.DeepCopy()
	}
}

// SetLeadershipHeldSince wires the leadership check's source: the leader
// lease's HeldSince (leaderlease.Lock). Call once at startup, before Run.
func (tm *TopologyManager) SetLeadershipHeldSince(heldSince func() time.Time) {
	tm.attempt.heldSince = heldSince
}

// leadershipProof is what the leadership check proved: ok, the holder write
// it rests on (heldSince, zero without leader election), and the absolute
// deadline on the manager's clock by which every clear of the attempt must
// have run: attemptClearBudget after the one clock sample the check
// compared with the renew deadline. A promotion that resumes after that
// deadline (a paused process, a slow scheduler) sends no clear: it never
// derives a fresh window from a later clock reading.
type leadershipProof struct {
	ok        bool
	heldSince time.Time
	deadline  time.Time
}

// leadershipValid is the leadership check: the clears end before
// client-go's renew deadline of this process's last holder write, so no
// other process can have been elected by then. Without leader election it
// always holds. The deadline it returns is the clears' deadline, from the
// same clock sample now, which the caller takes on the clock it then
// compares the deadline with (the failover controller's: one clock for the
// check, the window and the server's deadline).
func (tm *TopologyManager) leadershipValid(now time.Time) leadershipProof {
	deadline := now.Add(attemptClearBudget)
	if tm.attempt.heldSince == nil {
		return leadershipProof{ok: true, deadline: deadline}
	}
	held := tm.attempt.heldSince()
	if held.IsZero() {
		return leadershipProof{heldSince: held, deadline: deadline}
	}
	return leadershipProof{ok: deadline.Before(held.Add(leaderlease.RenewDeadline)), heldSince: held, deadline: deadline}
}

// attemptWritesSynchronous is the optional part of an AttemptStore whose
// writes complete inside the call (the simulator's model): they are run
// inline, so a trial does not depend on goroutine scheduling.
type attemptWritesSynchronous interface {
	SynchronousAttemptWrites() bool
}

func (tm *TopologyManager) attemptIOInline() bool {
	s, ok := tm.attempt.store.(attemptWritesSynchronous)
	return ok && s.SynchronousAttemptWrites()
}

// trackAttemptLocked adds t. Callers hold tm.mu.
func (tm *TopologyManager) trackAttemptLocked(t *trackedAttempt) {
	if tm.attempt.tracked == nil {
		tm.attempt.tracked = make(map[string]*trackedAttempt)
	}
	tm.attempt.tracked[t.a.ID] = t
}

// trackedAttempts returns the markers this manager knows, oldest first.
func (tm *TopologyManager) trackedAttempts() []*trackedAttempt {
	tm.mu.RLock()
	out := make([]*trackedAttempt, 0, len(tm.attempt.tracked))
	for _, t := range tm.attempt.tracked {
		out = append(out, t)
	}
	tm.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		a, _, _, _ := out[i].snapshot()
		b, _, _, _ := out[j].snapshot()
		return newerAttempt(b, a)
	})
	return out
}

// untrackAttempt forgets t, on this manager and on the manager that holds
// its fence gate now (inheritAttempts moved the tracked objects there),
// only where the id still names t itself.
func (tm *TopologyManager) untrackAttempt(t *trackedAttempt) {
	a, _, _, _ := t.snapshot()
	for _, m := range []*TopologyManager{tm, tm.fenceHolder()} {
		m.mu.Lock()
		if m.attempt.tracked[a.ID] == t {
			delete(m.attempt.tracked, a.ID)
		}
		m.mu.Unlock()
	}
}

// possibleWriterAttemptsLocked returns the markers whose candidate may be
// writable, newest first. Callers hold tm.mu.
func (tm *TopologyManager) possibleWriterAttemptsLocked() []EmergencyAttempt {
	var out []EmergencyAttempt
	for _, t := range tm.attempt.tracked {
		if t.possibleWriter() {
			a, _, _, _ := t.snapshot()
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return newerAttempt(out[i], out[j]) })
	return out
}

// possibleWriterAttempts is possibleWriterAttemptsLocked.
func (tm *TopologyManager) possibleWriterAttempts() []EmergencyAttempt {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.possibleWriterAttemptsLocked()
}

// unresolvedAttemptAuthority returns the candidate and time of the newest
// attempt whose outcome is unproven and that is newer than the failover
// record: the newest authority for the split-brain rule ("" when none). An
// attempt made before the recorded failover is no authority over it (that
// failover's gate fenced its candidate and waited out its clears).
func (tm *TopologyManager) unresolvedAttemptAuthority() (string, time.Time) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	for _, a := range tm.possibleWriterAttemptsLocked() {
		if a.AttemptAt.After(tm.lastFailover) {
			return a.Candidate.Site, a.AttemptAt
		}
	}
	return "", time.Time{}
}

// unresolvedAttemptCandidates returns the candidates of the attempts whose
// outcome is unproven (nil when none). The markers that could not be read
// name no candidate here: everything they hold waits anyway.
func (tm *TopologyManager) unresolvedAttemptCandidates() map[string]bool {
	var out map[string]bool
	for _, a := range tm.possibleWriterAttempts() {
		if out == nil {
			out = make(map[string]bool)
		}
		out[a.Candidate.Site] = true
	}
	return out
}

// unresolvedAttemptCandidate reports whether site is the candidate of an
// attempt whose outcome is unproven.
func (tm *TopologyManager) unresolvedAttemptCandidate(site string) bool {
	for _, a := range tm.possibleWriterAttempts() {
		if a.Candidate.Site == site {
			return true
		}
	}
	return false
}

// attemptsUnknown reports whether the markers could not be read yet
// (restoreErr): every decision an unresolved attempt holds waits.
func (tm *TopologyManager) attemptsUnknown() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.attempt.restoreErr != nil
}

// crossSiteHeldByUnreadMarkers is the one admission check of every
// cross-site decision that picks an authority (the transition-driven
// decision and the poll-driven split-brain retry): markers that could not
// be read may name any site, so no promotion, split-brain fence or
// bootstrap is decided until a poll reads them. It logs the deferral.
func (tm *TopologyManager) crossSiteHeldByUnreadMarkers() bool {
	if !tm.attemptsUnknown() {
		return false
	}
	tm.logger.Warn("cross-site action deferred: the emergency promotion attempt markers could not be read")
	return true
}

// attemptHold returns why an emergency promotion attempt holds the
// group's topology decisions (no repointing, recloning, bootstrap, DNS
// steering, planned failover or ordered handoff), "" when none does: an
// attempt whose candidate may be writable, or markers that could not be
// read.
func (tm *TopologyManager) attemptHold() string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.attemptHoldLocked()
}

// attemptHoldLocked is attemptHold; callers hold tm.mu.
func (tm *TopologyManager) attemptHoldLocked() string {
	if err := tm.attempt.restoreErr; err != nil {
		return fmt.Sprintf("the emergency promotion attempt markers could not be read: %v", err)
	}
	if as := tm.possibleWriterAttemptsLocked(); len(as) > 0 {
		return fmt.Sprintf("the emergency promotion attempt %s to %s is unresolved", as[0].ID, as[0].Candidate.Site)
	}
	for _, t := range tm.attempt.tracked {
		t.mu.Lock()
		var pending AttemptOutcome
		if !t.ended {
			pending = t.retirePending
		}
		id, site := t.a.ID, t.a.Candidate.Site
		t.mu.Unlock()
		if pending != "" {
			return fmt.Sprintf("the emergency promotion attempt %s to %s resolved %s, which no store has recorded yet", id, site, pending)
		}
	}
	return ""
}

// attemptRecloneExitLocked reports whether the only thing holding the
// group's topology decisions is unresolved attempts whose candidate is site
// and that are supersedable, as the latest resolution found on the
// candidate itself (reached), beside older attempts to other candidates
// that the latest resolution proved landed and that wait only for those
// (landedProven): an administrator's reclone of site may then run past the
// hold (checkReclone, claimBootstrap), from the newest landed one's
// candidate when there is one (recloneExitDonor). The landed attempts
// cannot be recorded while the newer one is unresolved, and the newer one
// cannot resolve by itself, so without this the two hold each other for
// good. Every other remedy stays held, and so does an automatic or
// restore-queue reclone. Callers hold tm.mu.
func (tm *TopologyManager) attemptRecloneExitLocked(site string) bool {
	if site == "" || tm.attempt.restoreErr != nil {
		return false
	}
	found := false
	for _, t := range tm.attempt.tracked {
		t.mu.Lock()
		pending := !t.ended && t.retirePending != ""
		candidate, supersedable, landed := t.a.Candidate.Site, t.supersedable && t.reached, t.landedProven
		t.mu.Unlock()
		if pending {
			return false
		}
		if !t.possibleWriter() {
			continue
		}
		switch {
		case candidate == site && supersedable:
			found = true
		case candidate != site && landed:
		default:
			return false
		}
	}
	return found
}

// recloneExitLandedDonorLocked returns the candidate of the newest attempt
// that attemptRecloneExitLocked admits as landed behind site's attempt
// ("" none). Callers hold tm.mu.
func (tm *TopologyManager) recloneExitLandedDonorLocked(site string) string {
	var newest *EmergencyAttempt
	for _, t := range tm.attempt.tracked {
		if !t.possibleWriter() {
			continue
		}
		t.mu.Lock()
		a, landed := t.a, t.landedProven
		t.mu.Unlock()
		if !landed || a.Candidate.Site == site {
			continue
		}
		if newest == nil || newerAttempt(a, *newest) {
			newest = &a
		}
	}
	if newest == nil {
		return ""
	}
	return newest.Candidate.Site
}

// attemptBlocksLift returns the candidate of an attempt whose outcome is
// unproven that keeps the re-assert from lifting target ("<unknown>" when
// the markers could not be read): target itself when it is the candidate of
// any such attempt, else another candidate whose attempt is not
// supersedable. The re-assert never lifts an attempt's own candidate while
// the attempt is unresolved, supersedable or not: the re-assert compares
// the candidate with the recorded watermark and its peers, not with the
// attempt's watermark, so a candidate that restarted on data older than the
// attempt's would be lifted although it lost transactions the attempt may
// have taken, and the next resolution would take that lift for the
// attempt's own landing. A supersedable attempt of another candidate does
// not block the lift of target (DST seed 408074): its latest resolution
// found the attempt's session ended and the candidate read-only under the
// attempt's server_uuid, so no clear of the attempt can apply any more, and
// what the candidate holds now is read by the re-assert like any peer's (it
// must answer read-only on a pinned session and hold nothing the target
// lacks). Only the candidate's past is open, and no lift of another site
// changes that: holding the lift for the administrator's reclone of the
// candidate would leave the group without a primary until then. The
// candidate itself stays held (attemptHold), and a resolution that finds
// evidence against the supersedable condition makes the attempt block the
// lift once more.
func (tm *TopologyManager) attemptBlocksLift(target string) string {
	if tm.attemptsUnknown() {
		return "<unknown>"
	}
	if tm.unresolvedAttemptCandidate(target) {
		return target
	}
	for _, a := range tm.liveWriterAttempts() {
		if a.Candidate.Site != target {
			return a.Candidate.Site
		}
	}
	return ""
}

// liveWriterAttempts is possibleWriterAttempts without the supersedable
// attempts, newest first: those whose candidate may still be made
// writable by the attempt's clears or may be writable now unseen. A
// supersedable attempt's latest resolution found its session ended and
// the candidate read-only (attemptBlocksLift).
func (tm *TopologyManager) liveWriterAttempts() []EmergencyAttempt {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	var out []EmergencyAttempt
	for _, t := range tm.attempt.tracked {
		if !t.possibleWriter() {
			continue
		}
		t.mu.Lock()
		a, supersedable := t.a, t.supersedable
		t.mu.Unlock()
		if !supersedable {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return newerAttempt(out[i], out[j]) })
	return out
}

// attemptClearsLiveUntil returns the latest time at which a clear of an
// attempt whose outcome is unproven, to a site other than candidate, may
// still apply (zero when none): another site is granted writes only after
// it, since a fence of that site, by its sidecar or the operator, does not
// end the attempt's session, and a clear that applied after the fence
// would make it writable again. The guarded clears (mysql.GuardedClearer)
// bound it to the attempt's leadership window.
func (tm *TopologyManager) attemptClearsLiveUntil(candidate string) time.Time {
	tm.mu.RLock()
	ts := make([]*trackedAttempt, 0, len(tm.attempt.tracked))
	for _, t := range tm.attempt.tracked {
		ts = append(ts, t)
	}
	tm.mu.RUnlock()
	var until time.Time
	for _, t := range ts {
		if !t.possibleWriter() {
			continue
		}
		t.mu.Lock()
		site, dead := t.a.Candidate.Site, t.clearsDeadAt
		t.mu.Unlock()
		if site != candidate && dead.After(until) {
			until = dead
		}
	}
	return until
}

// noteAttemptDurable records that store kind acknowledged a.
func (tm *TopologyManager) noteAttemptDurable(t *trackedAttempt, kind AttemptStoreKind, a EmergencyAttempt) {
	t.mu.Lock()
	if t.durable == nil {
		t.durable = make(map[AttemptStoreKind]AttemptPhase)
	}
	if got, ok := t.durable[kind]; t.a.ID == a.ID && (!ok || attemptPhaseRank(a.Phase) >= attemptPhaseRank(got)) {
		t.durable[kind] = a.Phase
		if a.Phase == AttemptPhasePrepared {
			if t.flagStored == nil {
				t.flagStored = make(map[AttemptStoreKind]attemptFlags)
			}
			t.flagStored[kind] = a.flags()
			delete(t.flagUnknown, kind)
		}
	}
	t.mu.Unlock()
	tm.logger.Info("emergency promotion attempt recorded",
		"attempt", a.ID, "candidate", a.Candidate.Site, "phase", string(a.Phase), "store", string(kind))
}

// startAttemptWrite makes a durable: the annotation first, and the
// ConfigMap when the annotation write fails or has not answered within
// half of attemptWriteBound. Both may end up holding the marker. The
// returned write completes with the first acknowledgement, or with the
// errors of both; the writes keep going (up to failoverStateWriteTimeout)
// after a waiter gave up, and a late landing is noted on t for the next
// attempt to reuse.
func (tm *TopologyManager) startAttemptWrite(ctx context.Context, t *trackedAttempt, a EmergencyAttempt) *attemptWrite {
	w := &attemptWrite{start: tm.clock.Now(), done: make(chan struct{})}
	store := tm.attempt.store
	t.writes.Add(1)
	t.phaseWrites.Add(1)
	run := func() {
		defer t.writes.Done()
		defer t.phaseWrites.Done()
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
		defer cancel()
		errs := map[AttemptStoreKind]error{}
		finished := false
		finish := func(err error) {
			if !finished {
				finished = true
				w.err = err
				close(w.done)
			}
		}
		fail := func(kind AttemptStoreKind, err error) {
			errs[kind] = err
			metrics.FailoverAttemptMarkerWriteFailuresTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, string(a.Phase), string(kind)).Inc()
			tm.noteAttemptWriteUnknown(t, kind, a.Phase, err)
		}
		if tm.attemptIOInline() {
			for _, kind := range attemptStoreKinds {
				t.beginPreparedWrite(kind, a.Phase)
				err := store.WriteAttempt(wctx, kind, a)
				if err != nil {
					fail(kind, err)
				} else {
					tm.noteAttemptDurable(t, kind, a)
				}
				t.endPreparedWrite(kind, a.Phase)
				if err == nil {
					finish(nil)
					return
				}
			}
			finish(attemptWriteErrors(errs))
			return
		}
		type result struct {
			kind AttemptStoreKind
			err  error
		}
		results := make(chan result, len(attemptStoreKinds))
		// Each store's write is counted in detachedWork too: the leader
		// Lease is released only once no write of this manager can be
		// sent (joinWork).
		write := func(kind AttemptStoreKind) {
			t.beginPreparedWrite(kind, a.Phase)
			tm.detachedWork.Add(1)
			go func() {
				defer tm.detachedWork.Done()
				results <- result{kind, store.WriteAttempt(wctx, kind, a)}
			}()
		}
		write(AttemptStoreAnnotation)
		pending, fallback := 1, false
		timer := tm.clock.NewTimer(attemptWriteBound / 2)
		defer timer.Stop()
		for pending > 0 {
			select {
			case r := <-results:
				pending--
				if r.err == nil {
					tm.noteAttemptDurable(t, r.kind, a)
					t.endPreparedWrite(r.kind, a.Phase)
					finish(nil)
					continue
				}
				fail(r.kind, r.err)
				t.endPreparedWrite(r.kind, a.Phase)
				if !fallback {
					fallback = true
					pending++
					write(AttemptStoreConfigMap)
				}
			case <-timer.C():
				if !fallback {
					fallback = true
					pending++
					write(AttemptStoreConfigMap)
				}
			}
		}
		finish(attemptWriteErrors(errs))
	}
	if tm.attemptIOInline() {
		run()
	} else {
		tm.detachedWork.Add(1)
		go func() {
			defer tm.detachedWork.Done()
			run()
		}()
	}
	return w
}

// attemptWriteRefused reports whether a store refused a marker write
// outright, so nothing of it can land later: an answer of the API server
// that rejects the request (forbidden, invalid, not found, bad request),
// a refusal of the store's own list rule, or the store's refusal to write
// to a ConfigMap that is being deleted. Any other error (a timeout,
// a connection lost, an admitted object that differs) leaves the write's
// outcome unknown.
func attemptWriteRefused(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsNotFound(err) || apierrors.IsBadRequest(err) ||
		errors.Is(err, errAttemptStoreFull) || errors.Is(err, errAttemptStoreConflict) || errors.Is(err, errFailoverGroupReplaced) ||
		errors.Is(err, errAttemptStoreTerminating)
}

// beginPreparedWrite and endPreparedWrite count the writes of t's prepared
// marker to kind that have not answered. No others are sent beside one
// (persistAttemptFlag): which lands last is not known. The outcome is noted
// before endPreparedWrite.
func (t *trackedAttempt) beginPreparedWrite(kind AttemptStoreKind, phase AttemptPhase) {
	if phase != AttemptPhasePrepared {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.beginPreparedWriteLocked(kind)
}

func (t *trackedAttempt) beginPreparedWriteLocked(kind AttemptStoreKind) {
	if t.preparedInFlight == nil {
		t.preparedInFlight = make(map[AttemptStoreKind]int)
	}
	t.preparedInFlight[kind]++
}

func (t *trackedAttempt) endPreparedWrite(kind AttemptStoreKind, phase AttemptPhase) {
	if phase != AttemptPhasePrepared {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.preparedInFlight[kind]--
}

// noteAttemptWriteUnknown records that a write of t in phase to kind
// failed with err: one whose outcome is unknown may hold the marker in
// that phase (mayHold).
func (tm *TopologyManager) noteAttemptWriteUnknown(t *trackedAttempt, kind AttemptStoreKind, phase AttemptPhase, err error) {
	if attemptWriteRefused(err) {
		return
	}
	t.mu.Lock()
	if t.mayHold == nil {
		t.mayHold = make(map[AttemptStoreKind]AttemptPhase)
	}
	if got, ok := t.mayHold[kind]; !ok || attemptPhaseRank(phase) > attemptPhaseRank(got) {
		t.mayHold[kind] = phase
	}
	if phase == AttemptPhasePrepared {
		if t.flagUnknown == nil {
			t.flagUnknown = make(map[AttemptStoreKind]bool)
		}
		t.flagUnknown[kind] = true
	}
	t.mu.Unlock()
}

// retireKindsLocked returns the stores t's retired marker must reach: those
// that acknowledged its prepared (or retired) marker, and those a prepared
// write of it may have reached (mayHold). A store that holds at most t's
// intent marker needs none. An intent marker proves that no clear was sent,
// so beside a retired copy elsewhere it gives a later process nothing to
// take for a promotion, and the removal (deleteAttemptMarker, conditioned
// on the state it removes) cleans it up. A store that refused the prepared
// write outright is such a store: the retired copy is as large as the
// prepared one and would be refused too, and requiring it there would hold
// the group for good. Callers hold t.mu.
func (t *trackedAttempt) retireKindsLocked() []AttemptStoreKind {
	prepared := attemptPhaseRank(AttemptPhasePrepared)
	var kinds []AttemptStoreKind
	for _, kind := range attemptStoreKinds {
		durable, held := t.durable[kind]
		maybe, unknown := t.mayHold[kind]
		if (held && attemptPhaseRank(durable) >= prepared) || (unknown && attemptPhaseRank(maybe) >= prepared) {
			kinds = append(kinds, kind)
		}
	}
	return kinds
}

// startRetireWrite writes a, t's marker in phase retired, to every store
// that holds t's prepared marker or may (retireKindsLocked), once every
// intent and prepared write of t has returned. It completes when each of
// them acknowledged it, and fails otherwise: a store that may still hold
// the prepared marker beside a retired copy elsewhere would leave a later
// process the prepared one alone once the retired copy is removed. A store
// that holds nothing of t, or only its intent marker, is not written. A
// store that refuses the write because it is being deleted
// (errAttemptStoreTerminating) has t's marker removed from it instead, and
// then holds nothing of t. A retire write still running is returned instead
// of a new one.
func (tm *TopologyManager) startRetireWrite(ctx context.Context, t *trackedAttempt, a EmergencyAttempt) *attemptWrite {
	t.mu.Lock()
	if w := t.retireW; w != nil {
		select {
		case <-w.done:
		default:
			t.mu.Unlock()
			return w
		}
	}
	w := &attemptWrite{start: tm.clock.Now(), done: make(chan struct{})}
	t.retireW = w
	t.mu.Unlock()
	store := tm.attempt.store
	t.writes.Add(1)
	run := func() {
		defer t.writes.Done()
		t.phaseWrites.Wait()
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
		defer cancel()
		t.mu.Lock()
		kinds := t.retireKindsLocked()
		t.mu.Unlock()
		errs := map[AttemptStoreKind]error{}
		for _, kind := range kinds {
			if err := store.WriteAttempt(wctx, kind, a); err != nil {
				if errors.Is(err, errAttemptStoreTerminating) {
					// Nothing written to a store being deleted lasts:
					// removing t's marker from it leaves it holding nothing
					// of t, which is all the retire needs of it.
					derr := store.DeleteAttempt(wctx, kind, a)
					if derr == nil {
						t.mu.Lock()
						delete(t.durable, kind)
						delete(t.mayHold, kind)
						t.mu.Unlock()
						continue
					}
					err = fmt.Errorf("%w; removing the marker from it failed: %w", err, derr)
				}
				errs[kind] = err
				metrics.FailoverAttemptMarkerWriteFailuresTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, string(a.Phase), string(kind)).Inc()
				continue
			}
			tm.noteAttemptDurable(t, kind, a)
			t.mu.Lock()
			delete(t.mayHold, kind)
			t.mu.Unlock()
		}
		if len(errs) > 0 {
			w.err = attemptWriteErrors(errs)
		}
		close(w.done)
	}
	if tm.attemptIOInline() {
		run()
	} else {
		tm.detachedWork.Add(1)
		go func() {
			defer tm.detachedWork.Done()
			run()
		}()
	}
	return w
}

// persistAttemptFlag writes t's flags (supersedable, and whether its
// candidate's pod has ended) to every store that holds its prepared marker
// with others, without waiting: the flags in memory are what this process
// acts on, and the stored ones are what a restarted operator or a new
// leader starts from (RestoreAttempts). The
// writes are phase writes (writes, phaseWrites), so a retired write and a
// removal of the attempt wait for them, and a write that fails is sent
// again after the next resolution. An attempt that has ended, was
// committed or awaits its retired write is left alone.
func (tm *TopologyManager) persistAttemptFlag(ctx context.Context, t *trackedAttempt) {
	if tm.attempt.store == nil {
		return
	}
	a, _, _, _ := t.snapshot()
	h := tm.lockFenceHolder()
	ended := a.Candidate.Hostname != "" && h.stoppedLocked(a.Candidate.Site, a.Candidate.Hostname)
	h.fence.mu.Unlock()
	t.mu.Lock()
	if t.ended || t.committed || t.retirePending != "" || t.a.Phase != AttemptPhasePrepared || t.deleting || t.retiringLocked() {
		t.mu.Unlock()
		return
	}
	want := attemptFlags{supersedable: t.supersedable, candidateEnded: ended}
	var kinds []AttemptStoreKind
	for _, kind := range attemptStoreKinds {
		if t.preparedInFlight[kind] > 0 {
			continue // sent once that one has answered, by a later call
		}
		if (t.durable[kind] == AttemptPhasePrepared && (t.flagStored[kind] != want || t.flagUnknown[kind])) ||
			(want.candidateEnded && t.mayHold[kind] == AttemptPhasePrepared && t.durable[kind] != AttemptPhasePrepared) {
			kinds = append(kinds, kind)
		}
	}
	if len(kinds) == 0 {
		t.mu.Unlock()
		return
	}
	t.a.Supersedable, t.a.CandidateEnded = want.supersedable, want.candidateEnded
	a = t.a
	// Registered under the lock the check was made under: a retired write or a
	// removal that starts now waits for these.
	t.writes.Add(1)
	t.phaseWrites.Add(1)
	for _, kind := range kinds {
		t.beginPreparedWriteLocked(kind)
	}
	t.mu.Unlock()
	store := tm.attempt.store
	run := func() {
		defer t.writes.Done()
		defer t.phaseWrites.Done()
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
		defer cancel()
		for _, kind := range kinds {
			if err := store.WriteAttempt(wctx, kind, a); err != nil {
				tm.noteAttemptWriteUnknown(t, kind, a.Phase, err)
				tm.logger.Warn("emergency promotion attempt: the marker's supersedable flag not stored; retried after the next resolution",
					"attempt", a.ID, "store", string(kind), "supersedable", a.Supersedable, "candidateEnded", a.CandidateEnded, "error", err)
			} else {
				tm.noteAttemptDurable(t, kind, a)
			}
			t.endPreparedWrite(kind, a.Phase)
		}
	}
	if tm.attemptIOInline() {
		run()
	} else {
		tm.detachedWork.Add(1)
		go func() {
			defer tm.detachedWork.Done()
			run()
		}()
	}
}

// retiringLocked reports whether a retired write of t is under way. Callers
// hold t.mu.
func (t *trackedAttempt) retiringLocked() bool {
	if t.retireW == nil {
		return false
	}
	select {
	case <-t.retireW.done:
		return false
	default:
		return true
	}
}

// attemptWriteErrors joins the stores' errors for the refusal.
func attemptWriteErrors(errs map[AttemptStoreKind]error) error {
	var parts []string
	for _, kind := range attemptStoreKinds {
		if err := errs[kind]; err != nil {
			parts = append(parts, string(kind)+": "+err.Error())
		}
	}
	if len(parts) == 0 {
		return errors.New("no store acknowledged the marker")
	}
	return errors.New(strings.Join(parts, "; "))
}

// removalOrder returns the stores in the order t's marker is removed from
// them, with the rank of the state each holds (-1: none known): lower
// states first, so a retired copy is removed last and a removal that fails
// part way never leaves a prepared copy without it.
func (t *trackedAttempt) removalOrder() ([]AttemptStoreKind, []int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	kinds := append([]AttemptStoreKind(nil), attemptStoreKinds...)
	rank := func(kind AttemptStoreKind) int {
		if p, ok := t.durable[kind]; ok {
			return attemptPhaseRank(p)
		}
		return -1
	}
	sort.SliceStable(kinds, func(i, j int) bool { return rank(kinds[i]) < rank(kinds[j]) })
	ranks := make([]int, len(kinds))
	for i, kind := range kinds {
		ranks[i] = rank(kind)
	}
	return kinds, ranks
}

// deleteAttemptMarker removes t's marker from both stores, best effort,
// and forgets t once both answered. It first waits for every marker write
// of t still in flight, then removes the state the last of them stored
// (ApplyAttemptDelete keeps a later state of the id: a prepared marker a
// zombie leader wrote after a restored intent one). Run inline for a
// synchronous store, else off the poll goroutine, counted in
// detachedWork.
func (tm *TopologyManager) deleteAttemptMarker(ctx context.Context, t *trackedAttempt) {
	store := tm.attempt.store
	if store == nil {
		tm.untrackAttempt(t)
		return
	}
	t.mu.Lock()
	busy := t.deleting
	t.deleting = true
	t.mu.Unlock()
	if busy {
		return
	}
	run := func() {
		defer func() {
			t.mu.Lock()
			t.deleting = false
			t.mu.Unlock()
		}()
		t.writes.Wait()
		a, _, _, _ := t.snapshot()
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
		defer cancel()
		kinds, ranks := t.removalOrder()
		ok := true
		for i, kind := range kinds {
			if err := store.DeleteAttempt(dctx, kind, a); err != nil {
				ok = false
				tm.logger.Warn("emergency promotion attempt marker not removed; retried by the next resolution",
					"attempt", a.ID, "store", string(kind), "error", err)
				if slices.ContainsFunc(ranks[i+1:], func(r int) bool { return r > ranks[i] }) {
					// A later store holds a later state of the id (a retired
					// copy beside the prepared one this store may still
					// hold): it stays until this one is removed.
					break
				}
				continue
			}
			t.mu.Lock()
			delete(t.durable, kind)
			delete(t.mayHold, kind)
			t.mu.Unlock()
		}
		if ok {
			tm.untrackAttempt(t)
		}
	}
	if tm.attemptIOInline() {
		run()
	} else {
		tm.detachedWork.Add(1)
		go func() {
			defer tm.detachedWork.Done()
			run()
		}()
	}
}

// emergencyAttemptRun is one emergency promotion's attempt.
type emergencyAttemptRun struct {
	t *trackedAttempt
}

// newEmergencyAttempt builds the attempt hooks of an emergency promotion of
// candidate past members, or returns nil without an attempt store. A marker
// this process wrote for the same candidate against the same record, and
// sent no clear for, is reused: its phase-1 write, or a late landing of it,
// counts.
func (tm *TopologyManager) newEmergencyAttempt(ctx context.Context, candidate, decisionPod string, members []string,
	grant *fenceProof, candidateWritable *bool) (*attemptHooks, *emergencyAttemptRun) {
	if tm.attempt.store == nil {
		return nil, nil
	}
	now := tm.clock.Now()
	tm.mu.Lock()
	prior := AttemptPriorEvent{Time: tm.lastFailover, Target: tm.lastFailoverTarget}
	priorSeq := tm.lastFailoverSequence
	var t *trackedAttempt
	for _, o := range tm.attempt.tracked {
		if o.reusableFor(candidate, priorSeq, prior) {
			t = o
			break
		}
	}
	if t == nil {
		tm.attempt.seq++
		a := EmergencyAttempt{
			V: emergencyAttemptVersion, ID: emergencyAttemptID(tm.attempt.leaderIdentity, candidate, now, tm.attempt.seq),
			Phase: AttemptPhaseIntent, GroupUID: tm.attemptGroupUID(), PriorSequence: priorSeq, PriorEvent: prior,
			Candidate: AttemptCandidate{Site: candidate, DecisionPod: decisionPod}, AttemptAt: now,
			Members: append([]string(nil), members...), LeaderIdentity: tm.attempt.leaderIdentity,
		}
		t = &trackedAttempt{a: a, local: true}
		tm.trackAttemptLocked(t)
	}
	tm.mu.Unlock()
	t.mu.Lock()
	t.touched = now
	t.mu.Unlock()

	hooks := &attemptHooks{
		intent: func() *attemptWrite {
			if t.durableAt(AttemptPhaseIntent) {
				a, _, _, _ := t.snapshot()
				tm.logger.Info("emergency promotion attempt reused", "attempt", a.ID, "candidate", candidate)
				return nil
			}
			t.mu.Lock()
			t.a.Phase = AttemptPhaseIntent
			t.a.Members = append([]string(nil), members...)
			a := t.a
			t.mu.Unlock()
			return tm.startAttemptWrite(ctx, t, a)
		},
		prepare: func(p attemptPrepared) *attemptWrite {
			t.mu.Lock()
			t.preparing = true
			a := t.a
			t.mu.Unlock()
			a.Phase = AttemptPhasePrepared
			a.AttemptAt = tm.clock.Now()
			a.Members = append([]string(nil), members...)
			a.Candidate = AttemptCandidate{Site: candidate, DecisionPod: decisionPod, Hostname: p.hostname,
				ServerUUID: p.serverUUID, BootTime: p.bootTime, ConnID: p.connID}
			a.CandidateWasWritable = candidateWritable != nil && *candidateWritable
			a.LegacyPaths = legacyPathsOf(grant)
			a.Watermark, a.WatermarkRef, a.WatermarkKnown = p.watermark, "", p.watermarkKnown
			if p.watermarkKnown && len(p.watermark) > maxPromotionGtidAnnotationBytes {
				// The set goes to the watermark store with the marker's
				// fields, and only then leaves the marker.
				ws, ok := tm.attempt.store.(attemptWatermarkStore)
				ref, err := "", errors.New("the attempt store cannot hold a watermark above 64 KiB")
				if ok {
					wctx, cancel := context.WithTimeout(ctx, attemptWriteBound)
					ref, err = ws.putAttemptWatermark(wctx, a)
					cancel()
					if err == nil {
						if _, perr := parseFailoverWatermarkRef(ref); perr != nil {
							err = fmt.Errorf("the watermark store returned an unusable reference %q: %w", ref, perr)
						}
					}
				}
				a.Watermark = ""
				if err != nil {
					// Unknown, as when the GTID read failed: a resolution
					// that finds the candidate read-only records it with an
					// empty watermark (resolveEmergencyAttempt).
					tm.logger.Warn("emergency promotion attempt: watermark not stored; the attempt records it as unknown",
						"attempt", a.ID, "candidate", candidate, "bytes", len(p.watermark), "error", err)
					a.WatermarkKnown = false
				} else {
					a.WatermarkRef = ref
				}
			}
			t.mu.Lock()
			t.a = a
			t.mu.Unlock()
			return tm.startAttemptWrite(ctx, t, a)
		},
		leadershipValid: tm.leadershipValid,
		clearsSent: func(deadAt time.Time) {
			t.mu.Lock()
			t.clearsSent = true
			t.clearsDeadAt = deadAt.Add(clearDeadlineSlack)
			t.mu.Unlock()
		},
	}
	return hooks, &emergencyAttemptRun{t: t}
}

// attemptGroupUID is the incarnation the manager's markers are bound to.
func (tm *TopologyManager) attemptGroupUID() string {
	if tm.attempt.object != nil {
		return string(tm.attempt.object.UID)
	}
	return ""
}

// legacyPathsOf is the legacy label of every member grant proved on the
// legacy path.
func legacyPathsOf(grant *fenceProof) map[string]string {
	if grant == nil {
		return nil
	}
	var out map[string]string
	for site, p := range grant.members {
		if p.proven && p.path != "" {
			if out == nil {
				out = make(map[string]string)
			}
			out[site] = p.path
		}
	}
	return out
}

// grantOfLegacyPaths rebuilds the grant noteLegacyGrant labels from a
// marker's LegacyPaths.
func grantOfLegacyPaths(paths map[string]string) fenceProof {
	g := fenceProof{proven: true, members: make(map[string]fenceProof, len(paths))}
	for site, path := range paths {
		g.members[site] = fenceProof{proven: true, path: path}
	}
	return g
}

// settleAttemptAfterRefusal ends the attempt of a promotion that returned
// err with no clear sent: a marker that is not durable yet, or a refusal
// before the clears, is kept for the next attempt of the same decision
// when that is the reason (AttemptMarkerNotDurableError) and removed
// otherwise. A promotion that may have sent a clear is never settled here.
func (tm *TopologyManager) settleAttemptAfterRefusal(ctx context.Context, run *emergencyAttemptRun, err error) {
	if run == nil {
		return
	}
	_, _, sent, committed := run.t.snapshot()
	if sent || committed {
		return
	}
	if notDurable := (*AttemptMarkerNotDurableError)(nil); errors.As(err, &notDurable) {
		return
	}
	if err := tm.retireAttempt(ctx, run.t, AttemptNotSent); err != nil {
		// Kept: the resolution retries the retired write (its own branch
		// for an attempt of this process that sent no clear), and the
		// group is held meanwhile (retirePending).
		a, _, _, _ := run.t.snapshot()
		tm.logger.Warn("emergency promotion attempt: the refused promotion's prepared marker could not be retired; topology decisions held until it is",
			"attempt", a.ID, "candidate", a.Candidate.Site, "error", err)
		tm.setAttemptUnresolvedGauge()
		return
	}
	run.t.end(AttemptNotSent, 0)
	tm.deleteAttemptMarker(ctx, run.t)
}

// retireAttempt makes the end of a prepared attempt durable before it is
// ended in memory: its marker's tombstone in phase retired, with outcome,
// written to every store that holds the marker or may
// (startRetireWrite) and awaited for attemptWriteBound. An attempt whose phase-2 write never started needs
// none (its intent marker proves no clear), and neither does any other
// outcome: stale and superseded are proven again by any later process,
// and a landed one is recorded. On failure retirePending holds the group
// until a later resolution retires it.
func (tm *TopologyManager) retireAttempt(ctx context.Context, t *trackedAttempt, outcome AttemptOutcome) error {
	if outcome != AttemptNotLanded && outcome != AttemptNotSent {
		return nil
	}
	t.mu.Lock()
	a := t.a
	need := a.Phase == AttemptPhasePrepared || t.preparing
	t.mu.Unlock()
	if !need || tm.attempt.store == nil {
		return nil
	}
	// The tombstone, smaller than the prepared marker in every store that
	// took that one (EmergencyAttempt.retired). It replaces t.a once
	// durable, as a restored retired marker would.
	a = a.retired(outcome)
	if err := tm.startRetireWrite(ctx, t, a).await(ctx, tm.clock, attemptWriteBound); err != nil {
		t.mu.Lock()
		t.retirePending = outcome
		t.mu.Unlock()
		return err
	}
	t.mu.Lock()
	if t.a.ID == a.ID {
		t.a = a
	}
	t.retirePending = ""
	t.mu.Unlock()
	return nil
}

// noteAttemptUnconfirmed keeps the marker of a promotion whose clears may
// have landed: the next poll resolves it before anything else.
func (tm *TopologyManager) noteAttemptUnconfirmed(run *emergencyAttemptRun, reason string) {
	if run == nil {
		return
	}
	run.t.mu.Lock()
	if run.t.unresolvedReason == "" {
		run.t.unresolvedSince = tm.clock.Now()
	}
	run.t.unresolvedReason = reason
	run.t.mu.Unlock()
	tm.setAttemptUnresolvedGauge()
}

// refuseAttemptNotDurable signals a promotion held because its marker is
// not durable, and arms the retry for the next poll with no backoff: the
// write in flight lands or not meanwhile, and a landing is reused.
func (tm *TopologyManager) refuseAttemptNotDurable(run *emergencyAttemptRun, e *AttemptMarkerNotDurableError) {
	var id string
	if run != nil {
		a, _, _, _ := run.t.snapshot()
		id = a.ID
	}
	annotationErr, configMapErr := "", ""
	for _, part := range strings.Split(e.Err.Error(), "; ") {
		switch {
		case strings.HasPrefix(part, string(AttemptStoreAnnotation)+": "):
			annotationErr = strings.TrimPrefix(part, string(AttemptStoreAnnotation)+": ")
		case strings.HasPrefix(part, string(AttemptStoreConfigMap)+": "):
			configMapErr = strings.TrimPrefix(part, string(AttemptStoreConfigMap)+": ")
		default:
			if annotationErr == "" {
				annotationErr = part
			}
		}
	}
	tm.logger.Error("emergency promotion held: attempt marker not durable",
		"attempt", id, "phase", string(e.Phase), "annotationError", annotationErr, "configMapError", configMapErr)
	now := tm.clock.Now()
	tm.mu.Lock()
	emit := tm.clock.Since(tm.attempt.lastStoreEvent) >= attemptEventInterval || tm.attempt.lastStoreEvent.IsZero()
	if emit {
		tm.attempt.lastStoreEvent = now
	}
	tm.mu.Unlock()
	if emit && tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAttemptStoreUnavailable,
			"emergency promotion held: its %s attempt marker could not be made durable (annotation: %s; ConfigMap: %s); "+
				"it is retried every poll and waits until a store accepts the write",
			e.Phase, orNone(annotationErr), orNone(configMapErr))
	}
	tm.armCrossSiteRetryFor(CrossSiteRetryAttemptStore)
}

func orNone(s string) string {
	if s == "" {
		return "no answer"
	}
	return s
}

// commitEmergencyPromotion is the one commit of an emergency promotion that
// landed: confirmed, acknowledged without a confirmation, or found landed
// by a resolution (landed). With an attempt the event time is its
// attemptAt, so a commit repeated after a crash is the same event, and the
// failover is counted once per attempt id; the pending promotion and the
// holds start now (installAt), so a resolution long after the attempt still
// gets the observation window every promotion gets. The marker is removed
// once a durable record holds it (writeFailoverRecord). A commit the record
// refuses (an older event than the record this process holds, durable or
// not) has no side effect at all: nothing names the candidate, counts it or
// moves the cache to it, and the attempt ends as stale. It reports whether
// this was the attempt's first accepted commit in this process: only then
// do the caller's follow-ups (DNS, the Dragonfly callback) run.
func (tm *TopologyManager) commitEmergencyPromotion(ctx context.Context, run *emergencyAttemptRun, candidate, promotionGtid string,
	candidateWasWritable bool, grant fenceProof) bool {
	now := tm.clock.Now()
	at := now
	var a EmergencyAttempt
	if run != nil {
		a, _, _, _ = run.t.snapshot()
		at = a.AttemptAt
	}
	if run != nil {
		if why, keep := tm.attemptCommitRefusal(a); why != "" {
			tm.logger.Warn("emergency promotion attempt not recorded: a later failover is recorded",
				"attempt", a.ID, "candidate", candidate, "reason", why)
			if run.t.end(AttemptStale, keep) {
				tm.resolvedSignal(a, AttemptStale, why)
			}
			if keep == 0 {
				tm.deleteAttemptMarker(ctx, run.t)
			}
			tm.setAttemptUnresolvedGauge()
			return false
		}
	}
	first := true
	if run != nil {
		run.t.mu.Lock()
		run.t.committed = true
		run.t.unresolvedReason = ""
		run.t.mu.Unlock()
		tm.mu.Lock()
		if tm.attempt.committedIDs == nil {
			tm.attempt.committedIDs = make(map[string]bool)
		}
		first = !tm.attempt.committedIDs[a.ID]
		tm.attempt.committedIDs[a.ID] = true
		tm.mu.Unlock()
	}
	tm.deploymentPromotionExecuted(candidate)
	if !candidateWasWritable {
		tm.noteLegacyGrant(candidate, grant)
	}
	writerPod := ""
	if run != nil {
		run.t.mu.Lock()
		if run.t.otherPod {
			writerPod = a.Candidate.Hostname
		}
		run.t.mu.Unlock()
	}
	var proven []string
	if !candidateWasWritable {
		for site, proof := range grant.members {
			// A legacy label authorizes this promotion only. Neither
			// early nor deadline proves every granted pod was fenced.
			// The same rule applies to labels restored from a marker.
			if proof.proven && proof.path == "" {
				proven = append(proven, site)
			}
		}
	}
	seq, _ := tm.recordPromotionBy(ctx, at, now, candidate, promotionGtid, "", writerPod, proven...)
	if run != nil {
		run.t.mu.Lock()
		run.t.committedSeq = seq
		run.t.mu.Unlock()
		if tm.failoverState == nil {
			// No durable record to remove it with.
			tm.markAttemptRecorded(run.t)
			tm.deleteAttemptMarker(ctx, run.t)
		} else if seq > 0 {
			tm.mu.RLock()
			durable := tm.attempt.durableSeq
			tm.mu.RUnlock()
			if durable >= seq {
				tm.markAttemptRecorded(run.t)
				tm.deleteAttemptMarker(ctx, run.t)
			}
		}
	}
	tm.mu.Lock()
	tm.splitBrainHeld = ""
	tm.mu.Unlock()
	if first {
		metrics.FailoversTotal.WithLabelValues(candidate).Inc()
	}
	tm.resetCatchUpRefusals()
	if tm.promotedPodUnknown(candidate) {
		// The answers name no site until a poll reads which pod of the
		// candidate serves, so only the demotion keeps the old primaries
		// fenced (settleKeptDemotion).
		tm.keepDemotionFor(candidate)
	} else {
		tm.clearDemotion()
	}
	tm.setAttemptUnresolvedGauge()
	return first
}

// attemptCommitRefusal returns why recording a would be refused, "" when
// it would not, and the record number the marker must be kept for (0:
// remove it now): the failover record this process holds names a later
// event than the attempt, by number (a failover numbered above the one the
// attempt was made against) or as an older local sample recordPromotion
// ignores. The record is compared whether or not it is durable yet; when
// it is not, the marker is kept until it is.
func (tm *TopologyManager) attemptCommitRefusal(a EmergencyAttempt) (string, int64) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	rec := FailoverRecord{LastFailover: tm.lastFailover, LastFailoverTarget: tm.lastFailoverTarget, Sequence: tm.lastFailoverSequence}
	if rec.sameEvent(a.event()) {
		return "", 0
	}
	why := ""
	switch {
	case rec.Sequence > a.PriorSequence:
		why = fmt.Sprintf("the failover record (number %d, %s) is later than the one the attempt was made against (number %d)",
			rec.Sequence, rec.LastFailoverTarget, a.PriorSequence)
	case tm.lastFailoverLocal && tm.lastFailover.After(a.AttemptAt):
		why = fmt.Sprintf("the failover record (%s at %s) is later than the attempt", rec.LastFailoverTarget, rec.LastFailover.UTC().Format(time.RFC3339))
	default:
		return "", 0
	}
	return why, tm.keepForRecordLocked(rec.Sequence)
}

// keepForRecordLocked is the record number a marker superseded by the
// record numbered seq must be kept for: 0 when that record is durable
// (restored, written out of band or to status), else seq (unnumbered:
// for as long as this process runs). Callers hold tm.mu.
func (tm *TopologyManager) keepForRecordLocked(seq int64) int64 {
	if !tm.failoverStateDirty || (seq > 0 && tm.attempt.durableSeq >= seq) {
		return 0
	}
	if seq <= 0 {
		return math.MaxInt64
	}
	return seq
}

// writeFailoverRecord writes rec through the recorder. Once the record is
// durable (the recorder checked that the object the API server admitted
// holds it), every committed attempt it covers (its number or a lower one)
// has its markers removed and is forgotten (noteDurableFailoverRecord). The
// markers are removed only after that, never in the record's own patch: a
// patch whose record admission strips would otherwise remove the only
// durable copy of the attempt with it.
func (tm *TopologyManager) writeFailoverRecord(ctx context.Context, rec FailoverRecord) error {
	// The last-writer record goes in the same write, so no restart finds the
	// failover without the pod that took its writes (last_writer.go). Its own
	// failure leaves it dirty for the next poll and holds nothing back here.
	_, err := tm.writeLastWriter(ctx, rec)
	if err != nil && !errors.Is(err, errFailoverWatermarkTooLarge) {
		return err
	}
	if errors.Is(err, errFailoverWatermarkTooLarge) {
		// Written with a reference to a watermark no object holds: the
		// record is durable, its watermark is not.
		rec.PromotionGtidExecuted = ""
	}
	tm.noteDurableFailoverRecord(ctx, rec)
	return err
}

// noteDurableFailoverRecord notes that a durable copy of the failover
// record holds rec (the out-of-band record, the status copy, or the one
// restored at start). Every committed attempt it covers is recorded
// (recordCoversLocked), and every ended attempt kept for a record up to
// its number may go: their markers are removed (and retried by later
// resolutions). The note reaches the manager that holds this one's fence
// gate too, which took its attempts over.
func (tm *TopologyManager) noteDurableFailoverRecord(ctx context.Context, rec FailoverRecord) {
	for _, m := range uniqueManagers(tm, tm.fenceHolder()) {
		m.mu.Lock()
		seq := rec.Sequence
		if seq > m.attempt.durableSeq {
			m.attempt.durableSeq = seq
		}
		m.attempt.durableRecord = mergeFailoverRecord(m.attempt.durableRecord, rec, tieTakesIncoming)
		durableSeq, durable := m.attempt.durableSeq, m.attempt.durableRecord
		ts := make([]*trackedAttempt, 0, len(m.attempt.tracked))
		for _, t := range m.attempt.tracked {
			ts = append(ts, t)
		}
		m.mu.Unlock()
		if m.attempt.store == nil {
			continue
		}
		for _, t := range ts {
			t.mu.Lock()
			covered := t.committed && t.recordCoversLocked(durableSeq, durable)
			if covered {
				t.recorded = true
			}
			release := seq > 0 && t.ended && t.deleteAfterSeq > 0 && t.deleteAfterSeq <= seq
			if release {
				t.deleteAfterSeq = 0
			}
			t.mu.Unlock()
			if covered || release {
				m.deleteAttemptMarker(ctx, t)
			}
		}
	}
}

// noteRestoredFailoverRecord records rec, the failover record restored at
// start from the group's durable copies, as durable, with the watermark
// those copies hold for it ("" when none does, also when the restore
// stood an older copy's watermark in for it).
func (tm *TopologyManager) noteRestoredFailoverRecord(rec FailoverRecord) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if validFailoverSequence(rec.Sequence) && rec.Sequence > tm.attempt.durableSeq {
		tm.attempt.durableSeq = rec.Sequence
	}
	tm.attempt.durableRecord = mergeFailoverRecord(tm.attempt.durableRecord, rec, tieTakesIncoming)
}

// recordCoversLocked reports whether a durable failover record, as far as
// this manager knows (durableSeq, durable), covers t's commit, so that its
// marker may go. An attempt whose record was repaired from its marker
// (recordWatermark) is covered only by a durable record of its event that
// holds that watermark, or by a durable record of a later event: the
// marker is the watermark's only durable copy until then. Any other
// commit is covered by a durable record numbered at or above its own.
// Callers hold t.mu.
func (t *trackedAttempt) recordCoversLocked(durableSeq int64, durable FailoverRecord) bool {
	if t.recordWatermark != "" {
		ev := t.a.event()
		if durable.sameEvent(ev) {
			return durable.PromotionGtidExecuted == t.recordWatermark
		}
		ev.Sequence = t.committedSeq
		return !durable.IsZero() && compareFailoverRecords(durable, ev) > 0
	}
	return t.committedSeq > 0 && t.committedSeq <= durableSeq
}

// uniqueManagers returns ms without repeats.
func uniqueManagers(ms ...*TopologyManager) []*TopologyManager {
	out := make([]*TopologyManager, 0, len(ms))
	for _, m := range ms {
		if m != nil && !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	return out
}

// markAttemptRecorded notes that the durable failover record holds t:
// from now on only its marker's removal is left, and every resolution
// retries one that failed.
func (tm *TopologyManager) markAttemptRecorded(t *trackedAttempt) {
	t.mu.Lock()
	t.recorded = true
	t.mu.Unlock()
}

// setAttemptUnresolvedGauge publishes whether an attempt is unresolved.
func (tm *TopologyManager) setAttemptUnresolvedGauge() {
	v := 0.0
	if tm.attemptHold() != "" {
		// An unresolved attempt, or markers that could not be read.
		v = 1
	}
	metrics.FailoverAttemptUnresolved.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name).Set(v)
}

// RestoreAttempts reads the markers of both stores, uncached, into the
// manager: a restarted operator or a new leader resolves them on its first
// poll, and until then every prepared one's candidate is a possible writer.
// A marker of another incarnation is ignored (and removed as stale by the
// resolution). When both stores hold an id, the later state wins
// (attemptStateNewer). A store that cannot be read, or that holds a value
// this operator cannot decode, leaves every marker unknown: the manager
// still runs (it answers its sidecars and polls), but holds every decision
// an unresolved attempt holds, and automatic emergency promotion, until a
// later poll reads both stores (attemptsUnknown). The error is returned for
// the caller to report.
func (tm *TopologyManager) RestoreAttempts(ctx context.Context) error {
	if tm.attempt.store == nil {
		return nil
	}
	merged := map[string]*trackedAttempt{}
	for _, kind := range attemptStoreKinds {
		as, err := tm.attempt.store.ReadAttempts(ctx, kind)
		if errors.Is(err, errFailoverGroupReplaced) || apierrors.IsNotFound(err) {
			// The group is gone or another incarnation: its markers are not
			// this manager's, and it cannot write any.
			continue
		}
		if err != nil {
			err = fmt.Errorf("read the emergency attempt markers (%s): %w", kind, err)
			tm.noteAttemptsUnknown(err)
			return err
		}
		for _, a := range as {
			t := merged[a.ID]
			if t == nil {
				t = &trackedAttempt{a: a, durable: map[AttemptStoreKind]AttemptPhase{}, flagStored: map[AttemptStoreKind]attemptFlags{}}
				merged[a.ID] = t
			} else if attemptStateNewer(a, t.a) {
				t.a = a
			}
			t.durable[kind] = a.Phase
			if a.Phase == AttemptPhasePrepared {
				t.flagStored[kind] = a.flags()
			}
		}
	}
	now := tm.clock.Now()
	tm.mu.Lock()
	wasUnknown := tm.attempt.restoreErr != nil
	tm.attempt.restoreErr = nil
	for id, t := range merged {
		if _, known := tm.attempt.tracked[id]; known {
			// Inherited from the manager this one replaced, which knows
			// more (whether it sent the clears).
			delete(merged, id)
			continue
		}
		if t.a.Phase == AttemptPhaseRetired {
			// Resolved by an earlier process, which wrote it down before
			// it released anything: only the marker's removal is left.
			t.ended, t.outcome = true, t.a.Outcome
		}
		if t.a.Phase == AttemptPhasePrepared {
			// Supersedable only when every prepared copy says so: a copy
			// without the flag (its write failed, or it was cleared) keeps
			// the old primaries demoted until the first resolution decides.
			t.supersedable = true
			for kind, phase := range t.durable {
				if phase == AttemptPhasePrepared && !t.flagStored[kind].supersedable {
					t.supersedable = false
				}
			}
			t.a.Supersedable = t.supersedable
			// Its candidate's pod has ended only when every prepared copy
			// says so, too: a copy without the flag may be the later one, of
			// a pod that was heard again.
			t.a.CandidateEnded = t.candidateEndStoredLocked()
			t.unresolvedReason, t.unresolvedSince = "restored at operator start; not resolved yet", now
			// The process that sent its clears gave up or lost its
			// leadership before this one read the marker, and its clears
			// were bounded to its leadership window.
			t.clearsDeadAt = now.Add(attemptClearBudget + clearDeadlineSlack)
		}
		tm.trackAttemptLocked(t)
	}
	tm.mu.Unlock()
	if wasUnknown {
		tm.logger.Info("emergency promotion attempt markers read", "markers", len(merged))
	}
	for _, t := range merged {
		if t.a.Phase == AttemptPhasePrepared {
			tm.logger.Warn("emergency promotion attempt unresolved",
				"attempt", t.a.ID, "candidate", t.a.Candidate.Site, "reason", "restored at operator start; resolved on the first poll")
		}
	}
	tm.restoreAttemptCandidateEnds(merged, now)
	// The demotion of the old members stays published while the
	// candidate may be writable.
	tm.publishUnresolvedDemotions()
	tm.setAttemptUnresolvedGauge()
	return nil
}

// restoreAttemptCandidateEnds takes up what the restored markers hold about
// their candidates' pods having ended.
func (tm *TopologyManager) restoreAttemptCandidateEnds(restored map[string]*trackedAttempt, now time.Time) {
	h := tm.fenceHolder()
	for _, t := range restored {
		// Tracked already, so others write its flags.
		a, _, _, _ := t.snapshot()
		if c := a.Candidate; a.Phase == AttemptPhasePrepared && a.CandidateEnded && c.Hostname != "" {
			h.fence.mu.Lock()
			h.noteEndedLocked(c.Site, c.Hostname, endedTerminated, now)
			h.fence.mu.Unlock()
		}
	}
}

// noteAttemptsUnknown records that the markers could not be read.
func (tm *TopologyManager) noteAttemptsUnknown(err error) {
	tm.mu.Lock()
	first := tm.attempt.restoreErr == nil
	tm.attempt.restoreErr = err
	tm.mu.Unlock()
	if first {
		tm.logger.Error("emergency promotion attempt markers unreadable; topology decisions held until they are read", "error", err)
		if tm.attempt.recorder != nil && tm.attempt.object != nil {
			tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAttemptUnresolved,
				"the emergency promotion attempt markers could not be read (%v); every site is treated as a possible writer, and "+
					"failover, re-assert, recovery, DNS steering and bootstrap wait until a poll reads them", err)
		}
	}
	tm.setAttemptUnresolvedGauge()
}

// publishUnresolvedDemotions keeps the demotion of every unresolved
// attempt's members published while its candidate may be writable. A
// supersedable attempt's candidate may not (liveWriterAttempts): its
// members are not demoted for it, so the re-assert's lift of one of them
// is not undone by the next poll (DST seed 408074).
func (tm *TopologyManager) publishUnresolvedDemotions() {
	if !tm.fenceGateEnabled() {
		return
	}
	for _, a := range tm.liveWriterAttempts() {
		if len(a.Members) > 0 {
			tm.publishDemotion(a.Members, a.Candidate.Site)
		}
	}
}

// inheritAttempts hands prev's markers to this manager (inheritFenceGate):
// the same tracked objects, so a write of prev that completes later updates
// them here.
func (tm *TopologyManager) inheritAttempts(prev *TopologyManager) {
	prev.mu.Lock()
	moved := prev.attempt.tracked
	committed := prev.attempt.committedIDs
	prev.attempt.tracked = nil
	prev.mu.Unlock()
	if len(moved) == 0 && len(committed) == 0 {
		return
	}
	tm.mu.Lock()
	for id, t := range moved {
		if tm.attempt.tracked == nil {
			tm.attempt.tracked = make(map[string]*trackedAttempt)
		}
		tm.attempt.tracked[id] = t
	}
	for id := range committed {
		if tm.attempt.committedIDs == nil {
			tm.attempt.committedIDs = make(map[string]bool)
		}
		tm.attempt.committedIDs[id] = true
	}
	tm.mu.Unlock()
	tm.setAttemptUnresolvedGauge()
}

// AttemptOutcome is a resolution's outcome.
type AttemptOutcome string

const (
	AttemptLanded     AttemptOutcome = "landed"
	AttemptNotLanded  AttemptOutcome = "notLanded"
	AttemptNotSent    AttemptOutcome = "notSent"
	AttemptSuperseded AttemptOutcome = "superseded"
	AttemptStale      AttemptOutcome = "stale"
	// attemptUnresolved and attemptKept are not outcomes of a resolution
	// that ended: the marker stays.
	attemptUnresolved AttemptOutcome = "unresolved"
	attemptKept       AttemptOutcome = "kept"
)

// killWaitBound bounds the wait for a killed session to leave the process
// list after the resolution's KILL.
const killWaitBound = 5 * time.Second

// resolveEmergencyAttempts resolves every marker the manager knows, newest
// first. It runs on every poll right after the sites are classified, before
// recovery, split-brain handling, the re-assert and any failover decision,
// and reports whether a resolution changed the group's authority (a landed
// attempt recorded); it stops there, since the authority epoch discards the
// rest of the poll and the next one resolves the older attempts against the
// new record. Markers that could not be read at start are read again first.
func (tm *TopologyManager) resolveEmergencyAttempts(ctx context.Context) bool {
	if tm.attempt.store == nil {
		return false
	}
	if tm.attemptsUnknown() {
		readCtx, cancel := context.WithTimeout(ctx, failoverStateWriteTimeout)
		err := tm.RestoreAttempts(readCtx)
		cancel()
		if err != nil {
			return false
		}
	}
	changed := false
	ts := tm.trackedAttempts()
	// newer is the newest attempt seen so far whose candidate may still be
	// writable after its resolution: no older attempt is recorded as landed
	// behind it. Recording the older one would number a failover past the
	// newer attempt's prior record, and the newer one would then be judged
	// stale and forgotten while its candidate may serve writes. The older
	// attempts are still resolved otherwise (not landed, superseded,
	// stale), and wait for the newer one to resolve, or for a later record
	// that supersedes both, to be recorded.
	newer := ""
	for i := len(ts) - 1; i >= 0; i-- {
		out := tm.resolveEmergencyAttemptBehind(ctx, ts[i], newer)
		if out == attemptUnresolved {
			tm.renewStuckSessionEvidence(ts[i])
		}
		tm.persistAttemptFlag(ctx, ts[i])
		if out == AttemptLanded {
			changed = true
			break
		}
		if newer == "" && out == attemptUnresolved && ts[i].possibleWriter() {
			a, _, _, _ := ts[i].snapshot()
			newer = a.ID
		}
	}
	tm.publishUnresolvedDemotions()
	tm.settleAttemptHolds()
	tm.setAttemptUnresolvedGauge()
	return changed
}

// resolveEmergencyAttempt resolves t, with no newer attempt it waits for.
func (tm *TopologyManager) resolveEmergencyAttempt(ctx context.Context, t *trackedAttempt) AttemptOutcome {
	return tm.resolveEmergencyAttemptBehind(ctx, t, "")
}

// resolveEmergencyAttemptBehind is resolveEmergencyAttempt for an attempt
// older than the unresolved attempt newer ("" none): t is resolved as
// usual, except that it is not recorded as landed while newer is
// unresolved; it stays unresolved instead.
func (tm *TopologyManager) resolveEmergencyAttemptBehind(ctx context.Context, t *trackedAttempt, newer string) AttemptOutcome {
	a, local, sent, committed := t.snapshot()
	t.mu.Lock()
	ended, deleting, keepUntil := t.ended, t.deleting, t.deleteAfterSeq
	recorded, preparing, touched := t.recorded, t.preparing, t.touched
	t.mu.Unlock()
	tm.mu.RLock()
	durableSeq, recordDirty, durable := tm.attempt.durableSeq, tm.failoverStateDirty, tm.attempt.durableRecord
	tm.mu.RUnlock()
	if ended {
		// Proven already; only its marker's removal is left, retried here
		// once nothing keeps it.
		if !deleting && (keepUntil == 0 || keepUntil <= durableSeq || !recordDirty) {
			if keepUntil != 0 {
				t.mu.Lock()
				t.deleteAfterSeq = 0
				t.mu.Unlock()
			}
			tm.deleteAttemptMarker(ctx, t)
		}
		return attemptKept
	}
	if committed {
		// Recorded in memory; its marker goes with the durable record.
		// Once a durable record covers it (its own write, a later one, or
		// the status copy) a marker whose removal failed is removed again
		// here, so it does not hold one of the store's slots.
		t.mu.Lock()
		covers := t.recordCoversLocked(durableSeq, durable)
		t.mu.Unlock()
		if !recorded && covers {
			tm.markAttemptRecorded(t)
			recorded = true
		}
		if recorded && !deleting {
			tm.deleteAttemptMarker(ctx, t)
		}
		return attemptKept
	}
	// A marker this process wrote and sent no clear for: nothing to prove.
	// It is kept for the next attempt of the same decision for a while,
	// unless its phase-2 write started (then no promotion reuses it).
	if local && !sent {
		if !preparing && tm.clock.Since(touched) < attemptReuseWindow {
			return attemptKept
		}
		return tm.endAttempt(ctx, t, a, AttemptNotSent, "no clear was sent")
	}
	// Step 1: stale, already recorded, or intent. The record this process
	// holds is compared whether or not it is durable yet; a marker it
	// supersedes is kept until it is (keepForRecordLocked), and is no
	// possible writer meanwhile.
	tm.mu.RLock()
	rec := FailoverRecord{LastFailover: tm.lastFailover, LastFailoverTarget: tm.lastFailoverTarget, Sequence: tm.lastFailoverSequence}
	keep := tm.keepForRecordLocked(rec.Sequence)
	tm.mu.RUnlock()
	if uid := tm.attemptGroupUID(); uid != "" && a.GroupUID != "" && a.GroupUID != uid {
		return tm.endAttempt(ctx, t, a, AttemptStale, "the marker belongs to another incarnation of the group")
	}
	if rec.sameEvent(a.event()) {
		if out, held := tm.recordLacksAttemptWatermark(ctx, t, a, rec); held {
			return out
		}
		return tm.endAttemptKeeping(ctx, t, a, AttemptStale, "the failover record holds this attempt", keep)
	}
	if rec.Sequence > a.PriorSequence {
		return tm.endAttemptKeeping(ctx, t, a, AttemptStale, "a later failover is recorded", keep)
	}
	if a.Phase == AttemptPhaseIntent {
		return tm.endAttempt(ctx, t, a, AttemptNotSent, "the marker is of phase intent: no clear was sent")
	}
	// A bootstrap that owns the candidate (the administrator's reclone
	// that supersedes this attempt) may have lowered its super_read_only
	// for CLONE INSTANCE: nothing of it is read or raised until the
	// bootstrap ends, and the attempt keeps its state meanwhile. A
	// resolution that goes on holds the guard, so no bootstrap of the
	// candidate starts under it (clone_recipient_guard.go).
	release, ok := tm.resolutionHoldsCandidate(a.Candidate.Site)
	if !ok {
		tm.logger.Debug("emergency promotion attempt: not resolved while a bootstrap clones its candidate",
			"attempt", a.ID, "candidate", a.Candidate.Site)
		return attemptUnresolved
	}
	defer release()
	site := tm.getSite(a.Candidate.Site)
	if site == nil {
		return tm.unresolvedUnknown(t, a, "the candidate is not a site of the group any more")
	}
	// A candidate this poll's probe could not reach is not dialled again:
	// its safety timeout would delay every decision of the poll.
	tm.mu.RLock()
	probeFailed := site.probeFailed
	tm.mu.RUnlock()
	if probeFailed {
		return tm.unresolvedUnknown(t, a, "the candidate is unreachable (this poll's probe failed)")
	}
	// Step 2: identify the candidate on a fresh pinned session.
	var sess mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		sess, err = site.mysql.PinSession(c)
		return err
	}); err != nil {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf("the candidate is unreachable: %v", err))
	}
	defer func() { _ = sess.Close() }()
	cur, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (mysql.SessionIdentity, error) {
		id, err := readSessionIdentity(c, sess)
		if errors.Is(err, mysql.ErrSessionUnsupported) {
			snap, serr := sess.ReadGTIDSnapshot(c)
			if errors.Is(serr, mysql.ErrSessionUnsupported) {
				return mysql.SessionIdentity{}, nil
			}
			return mysql.SessionIdentity{ServerUUID: snap.ServerUUID}, serr
		}
		return id, err
	})
	if err != nil {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf("the candidate's identity could not be read: %v", err))
	}
	// The candidate's site answers from another pod than the attempt's
	// clears went to (#415): what this server says of itself is no
	// evidence about that pod, which may be cut off and still writable. The
	// attempt stays unresolved, as while the candidate is unreachable, until
	// that pod is excluded. Then its session is over, nothing is killed on
	// this server, and the site's data decides as usual.
	otherPod := a.Candidate.Hostname != "" && cur.Hostname != "" && a.Candidate.Hostname != cur.Hostname
	if otherPod && !tm.attemptCandidateExcluded(a) {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf("the candidate's site answers from pod %s, and pod %s, which the promotion's writes went to, is not proven stopped or out of its lease%s",
			cur.Hostname, a.Candidate.Hostname, tm.confirmPodGoneHint(a.Candidate.Site, a.Candidate.Hostname)))
	}
	t.mu.Lock()
	t.otherPod, t.landedPod = otherPod, ""
	t.mu.Unlock()
	// Step 3: a clone replaced the data; nothing that landed survives.
	if a.Candidate.ServerUUID != "" && cur.ServerUUID != "" && !strings.EqualFold(a.Candidate.ServerUUID, cur.ServerUUID) {
		return tm.endAttempt(ctx, t, a, AttemptSuperseded, "the candidate runs under another server_uuid (a clone replaced its data)")
	}
	// Step 4: the attempt's session, on the same incarnation, is ended.
	differentBoot := a.Candidate.BootTime != 0 && cur.BootTime != 0 && !mysql.SameBoot(a.Candidate.BootTime, cur.BootTime)
	// gone: this resolution proves the session ended (a new boot, no
	// session recorded, this session's id on the same incarnation, or a
	// listing that succeeded without it). Only that forgets a listing found
	// earlier (noteAttemptSessionGone): a listing that failed, or a session
	// that cannot list, proves nothing.
	listed, gone := false, true
	if a.Candidate.ConnID != 0 && !otherPod && !differentBoot && a.Candidate.ConnID != cur.ConnectionID {
		var st attemptSessionListing
		st, err = tm.killAttemptSession(ctx, sess, a.Candidate.ConnID)
		listed, gone = st == attemptSessionListedState, st == attemptSessionGoneState
		if listed {
			// Still listed after the KILL (or the KILL, or a listing
			// after it, failed): past the bound the candidate is
			// demoted, so its sidecar ends the session or restarts
			// mysqld (attempt_session_stuck.go).
			tm.noteAttemptSessionListed(t, a)
		}
		if err != nil {
			why := fmt.Sprintf("the attempt's session %d could not be ended: %v", a.Candidate.ConnID, err)
			if listed {
				// Listed: the session lives, which is evidence against the
				// supersedable condition.
				return tm.unresolved(t, a, why)
			}
			return tm.unresolvedUnknown(t, a, why)
		}
	}
	if gone {
		tm.noteAttemptSessionGone(t)
	}
	// Step 5: the flags and the set, on this session.
	idStart := tm.clock.Now()
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf("the candidate's flags could not be read: %v", err))
	}
	if id.identified {
		pod := tm.observeSQL(a.Candidate.Site, id.probe, idStart, tm.clock.Now())
		if !otherPod && a.Candidate.Hostname != "" {
			t.mu.Lock()
			t.landedPod = pod
			t.mu.Unlock()
		}
	}
	if !id.probe.ReadOnly {
		return tm.landedBehind(ctx, t, a, newer, "the candidate is writable", nil)
	}
	// fence raises super_read_only on a candidate that reads read-only
	// without it (a partial clear) before an outcome that leaves it
	// read-only and alone holds the attempt (supersedable, landedProven).
	fence := func() error {
		if !id.sroKnown || id.probe.SuperReadOnly {
			return nil
		}
		return tm.raiseSuperReadOnlyOn(ctx, sess)
	}
	// data is unresolvedData once the candidate is fenced.
	data := func(reason string) AttemptOutcome {
		if err := fence(); err != nil {
			return tm.unresolved(t, a, fmt.Sprintf("%s, and the candidate reads super_read_only=0 and could not be fenced again: %v", reason, err))
		}
		return tm.unresolvedData(t, a, reason)
	}
	if listed {
		return tm.unresolved(t, a, fmt.Sprintf("the attempt's session %d is still listed after KILL", a.Candidate.ConnID))
	}
	watermark, known, err := tm.attemptWatermark(ctx, a)
	if err != nil {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf("the attempt's watermark could not be read: %v", err))
	}
	if !known {
		// Read-only, watermark unknown: recorded as landed with an empty
		// watermark, as the promotion itself does when its GTID read fails.
		return tm.landedBehind(ctx, t, a, newer, "the candidate is read-only and the attempt's watermark is unknown", fence)
	}
	raw, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (string, error) { return sess.GetGtidExecuted(c) })
	if err != nil {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf("the candidate's GTID set could not be read: %v", err))
	}
	have, err := mysql.ParseGTIDSet(raw)
	if err != nil {
		return data(fmt.Sprintf("the candidate's GTID set does not parse: %v", err))
	}
	want, err := mysql.ParseGTIDSet(watermark)
	if err != nil {
		return data(fmt.Sprintf("the attempt's watermark does not parse: %v", err))
	}
	switch {
	case have.Contains(want) && want.Contains(have):
		// A partial clear: raise super_read_only again before the
		// attempt counts as not landed.
		if err := fence(); err != nil {
			return tm.unresolved(t, a, fmt.Sprintf("the candidate reads super_read_only=0 and could not be fenced again: %v", err))
		}
		return tm.notLanded(ctx, t, a)
	case have.Contains(want):
		return tm.landedBehind(ctx, t, a, newer, "the candidate holds transactions past the watermark: it took writes and was fenced again", fence)
	default:
		tm.diverged(t, a, raw, watermark)
		return data(attemptDivergedReason)
	}
}

// attemptWatermark returns a's watermark and whether it is known. A set
// stored by reference is read from the watermark store: one that store
// reports gone or not the attempt's (errFailoverWatermarkUnavailable) is
// unknown, any other error is returned (the attempt stays unresolved
// rather than lose a known watermark to a transient error).
func (tm *TopologyManager) attemptWatermark(ctx context.Context, a EmergencyAttempt) (string, bool, error) {
	if !a.WatermarkKnown {
		return "", false, nil
	}
	if a.WatermarkRef == "" {
		return a.Watermark, true, nil
	}
	ws, ok := tm.attempt.store.(attemptWatermarkStore)
	if !ok {
		return "", false, nil
	}
	w, err := ws.getAttemptWatermark(ctx, a)
	if errors.Is(err, errFailoverWatermarkUnavailable) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return w, true, nil
}

// recordLacksAttemptWatermark handles a prepared attempt the failover
// record already holds (the record in memory, rec, is its event) whose
// watermark no durable copy of the record holds. An admission that stripped
// only the watermark from the record's annotations makes that write fail
// (errFailoverRecordNotAdmitted), but the time, target and number it kept
// are read back by a restarted operator, which then stands the status
// copy's watermark (an older event's, or none) in for the event's. The
// marker is then the only durable copy of the watermark: it is not removed
// as stale. Instead the watermark is read from it and installed as the
// record's in memory (the picker, the re-assert and the reclone exit judge
// sites by it from now on), the record is written again with it, and the
// attempt is kept, no longer a possible writer, until a durable copy of the
// record of its event holds the watermark, or one of a later event exists
// (recordCoversLocked). A marker whose watermark cannot be read keeps the
// attempt unresolved, as when it was restored: every decision it holds
// waits. It reports whether the attempt was kept, with the outcome.
func (tm *TopologyManager) recordLacksAttemptWatermark(ctx context.Context, t *trackedAttempt, a EmergencyAttempt,
	rec FailoverRecord) (AttemptOutcome, bool) {
	if a.Phase != AttemptPhasePrepared || !a.WatermarkKnown {
		return "", false
	}
	tm.mu.RLock()
	durable := tm.attempt.durableRecord
	tm.mu.RUnlock()
	holds := func(w string) bool { return durable.sameEvent(a.event()) && durable.PromotionGtidExecuted == w }
	if a.WatermarkRef == "" && holds(a.Watermark) {
		return "", false
	}
	w, known, err := tm.attemptWatermark(ctx, a)
	if err != nil {
		return tm.unresolvedUnknown(t, a, fmt.Sprintf(
			"the failover record holds this attempt without its watermark, and the marker's watermark could not be read: %v", err)), true
	}
	if !known || w == "" || holds(w) {
		return "", false
	}
	tm.mu.Lock()
	installed := false
	if cur := tm.inMemoryFailoverRecordLocked(); cur.sameEvent(rec) {
		tm.promotionGtidExecuted = w
		tm.groupHasData = true
		if tm.promotionWatermarkUnavailable != "" && tm.promotionWatermarkEvent.sameEvent(rec) {
			tm.promotionWatermarkUnavailable, tm.promotionWatermarkEvent = "", FailoverRecord{}
		}
		write := tm.inMemoryFailoverRecordLocked()
		tm.desiredFailoverState = &write
		tm.failoverStateDirty = true
		// The status copy takes the watermark with the next write too.
		tm.statusWriteFailed = true
		installed = true
	}
	seq := tm.lastFailoverSequence
	tm.mu.Unlock()
	t.mu.Lock()
	first := t.recordWatermark == ""
	t.committed, t.committedSeq, t.recordWatermark = true, seq, w
	t.unresolvedReason, t.supersedable, t.reached, t.landedProven = "", false, false, false
	t.mu.Unlock()
	if first {
		tm.logger.Warn("emergency promotion attempt: the failover record lacks the attempt's watermark; restored from the marker",
			"attempt", a.ID, "candidate", a.Candidate.Site, "sequence", seq, "installed", installed, "bytes", len(w))
	}
	tm.setAttemptUnresolvedGauge()
	return attemptKept, true
}

// attemptSessionListing is what one resolution learned of the attempt's
// session from the candidate's process list.
type attemptSessionListing int

const (
	// attemptSessionUnknownState: nothing was learned (the session cannot
	// list or kill, or the first listing failed). Any earlier evidence
	// stands.
	attemptSessionUnknownState attemptSessionListing = iota
	// attemptSessionGoneState: a listing succeeded without the session.
	attemptSessionGoneState
	// attemptSessionListedState: a listing found the session, and no later
	// listing of this resolution succeeded without it: still listed after
	// the KILL's wait, the KILL failed, or a listing after it failed (a
	// failed listing is no evidence that it ended).
	attemptSessionListedState
)

// killAttemptSession ends the attempt's session connID and waits up to
// killWaitBound for it to leave the process list; it reports what the
// listings showed. A session that cannot list or kill learns nothing.
func (tm *TopologyManager) killAttemptSession(ctx context.Context, sess mysql.Session, connID uint64) (attemptSessionListing, error) {
	lister, canList := sess.(mysql.ConnectionLister)
	killer, canKill := sess.(mysql.ConnectionKiller)
	if !canList || !canKill {
		return attemptSessionUnknownState, nil
	}
	listed, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (bool, error) { return lister.ConnectionListed(c, connID) })
	if errors.Is(err, mysql.ErrSessionUnsupported) {
		return attemptSessionUnknownState, nil
	}
	if err != nil {
		return attemptSessionUnknownState, err
	}
	if !listed {
		return attemptSessionGoneState, nil
	}
	tm.logger.Warn("emergency promotion attempt: ending the attempt's session",
		"connectionID", connID)
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error { return killer.KillConnection(c, connID) }); err != nil {
		return attemptSessionListedState, err
	}
	deadline := tm.clock.Now().Add(killWaitBound)
	for {
		listed, err = withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (bool, error) { return lister.ConnectionListed(c, connID) })
		if err != nil {
			// The session was listed in this resolution, and nothing
			// since says it ended.
			return attemptSessionListedState, err
		}
		if !listed {
			return attemptSessionGoneState, nil
		}
		if !tm.clock.Now().Before(deadline) {
			return attemptSessionListedState, nil
		}
		if tm.killWaitSleep != nil {
			if err := tm.killWaitSleep(ctx, 100*time.Millisecond); err != nil {
				return attemptSessionListedState, err
			}
			continue
		}
		t := tm.clock.NewTimer(100 * time.Millisecond)
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return attemptSessionListedState, ctx.Err()
		}
	}
}

// raiseSuperReadOnlyOn raises super_read_only on sess, the operator's one
// fence write: mysql.RunFence in FenceRequired mode on the session, with
// the lock wait bounded to mysql.FenceLockWaitSeconds, the master key
// rotation check and the read-back the sidecar's fence runs. A session
// that is no mysql.FenceSession (a test double without one) runs it
// through sessionFence. A server that reads read-only with a rotation
// listed is not written to (the write would queue behind the rotation and
// stall every writer, the applier included): that outcome, like any other
// that leaves super_read_only OFF or unconfirmed, is an error.
func (tm *TopologyManager) raiseSuperReadOnlyOn(ctx context.Context, sess mysql.Session) error {
	out, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (mysql.FenceOutcome, error) {
		fs, ok := sess.(mysql.FenceSession)
		if !ok {
			fs = sessionFence{sess}
		}
		return mysql.RunFence(c, fs, mysql.FenceRequired)
	})
	if out.Fenced() {
		return nil
	}
	if out.Kind == mysql.FenceDeferredRotation {
		return &fenceDeferredRotationError{sessions: out.RotationSessions}
	}
	if err == nil {
		err = fmt.Errorf("super_read_only not confirmed ON (%s)", out.Kind)
	}
	return err
}

// fenceDeferredRotationError: a read-only server runs a master key
// rotation, so super_read_only was not raised on it (mysql.RunFence's
// FenceDeferredRotation).
type fenceDeferredRotationError struct{ sessions []uint64 }

func (e *fenceDeferredRotationError) Error() string {
	return fmt.Sprintf("the server is read-only and runs a master key rotation (sessions %v): super_read_only is raised once it ends", e.sessions)
}

// sessionFence is mysql.FenceSession over a plain mysql.Session, for a
// session that does not implement it: its state read lists no rotation
// (it cannot), and its raise is SetSuperReadOnly.
type sessionFence struct{ s mysql.Session }

func (f sessionFence) ReadFenceState(ctx context.Context) (mysql.FenceState, error) {
	ro, err := f.s.CheckReadOnly(ctx)
	if err != nil {
		return mysql.FenceState{}, err
	}
	sro, err := f.s.CheckSuperReadOnly(ctx)
	if err != nil {
		return mysql.FenceState{}, err
	}
	return mysql.FenceState{ReadOnly: ro, SuperReadOnly: sro}, nil
}

func (f sessionFence) RaiseSuperReadOnly(ctx context.Context) error {
	return f.s.SetSuperReadOnly(ctx, true)
}

func (f sessionFence) ReadSuperReadOnly(ctx context.Context) (bool, error) {
	return f.s.CheckSuperReadOnly(ctx)
}

func (f sessionFence) Discard() {
	if d, ok := f.s.(mysql.SessionDiscarder); ok {
		d.DiscardOnClose()
	}
}

// endAttempt gives t a final outcome, signals it once and removes its
// marker.
func (tm *TopologyManager) endAttempt(ctx context.Context, t *trackedAttempt, a EmergencyAttempt, outcome AttemptOutcome, why string) AttemptOutcome {
	return tm.endAttemptKeeping(ctx, t, a, outcome, why, 0)
}

// endAttemptKeeping is endAttempt keeping the marker until a durable
// failover record numbered keepUntilSeq exists (0: remove it now).
func (tm *TopologyManager) endAttemptKeeping(ctx context.Context, t *trackedAttempt, a EmergencyAttempt, outcome AttemptOutcome, why string,
	keepUntilSeq int64) AttemptOutcome {
	if err := tm.retireAttempt(ctx, t, outcome); err != nil {
		// The outcome is proven but not durable: nothing the attempt holds
		// is released until a store records it.
		return tm.unresolved(t, a, fmt.Sprintf("%s (%s), but no store recorded the retired marker: %v", outcome, why, err))
	}
	if t.end(outcome, keepUntilSeq) {
		tm.resolvedSignal(a, outcome, why)
	}
	if keepUntilSeq == 0 {
		tm.deleteAttemptMarker(ctx, t)
	}
	return outcome
}

// notLanded removes the marker of an attempt proven not to have landed and
// arms the decision's retry. The demotion stays published.
func (tm *TopologyManager) notLanded(ctx context.Context, t *trackedAttempt, a EmergencyAttempt) AttemptOutcome {
	out := tm.endAttempt(ctx, t, a, AttemptNotLanded, "the candidate is read-only and holds exactly the attempt's watermark")
	if out == AttemptNotLanded {
		tm.armCrossSiteRetryFor(CrossSiteRetryFailoverFailed)
	}
	return out
}

// landedBehind is landed, unless an unresolved newer attempt (newer, ""
// none) holds the record: then t stays unresolved, and is landedProven once
// fence (nil for a writable candidate) confirms the read-only candidate's
// super_read_only ON: the newer attempt's candidate may then be recloned
// from it (attemptRecloneExitLocked).
func (tm *TopologyManager) landedBehind(ctx context.Context, t *trackedAttempt, a EmergencyAttempt, newer, why string, fence func() error) AttemptOutcome {
	if newer == "" {
		return tm.landed(ctx, t, a, why)
	}
	why = fmt.Sprintf("%s, but the newer emergency promotion attempt %s is unresolved: this one is recorded only once that one resolves", why, newer)
	if fence != nil {
		if err := fence(); err != nil {
			return tm.unresolved(t, a, fmt.Sprintf("%s; the candidate reads super_read_only=0 and could not be fenced again: %v", why, err))
		}
	}
	out := tm.unresolved(t, a, why)
	t.mu.Lock()
	t.landedProven = true
	t.mu.Unlock()
	return out
}

// landed commits the attempt. A watermark it cannot read keeps the attempt
// unresolved; a later failover this process holds makes it stale
// (commitEmergencyPromotion).
func (tm *TopologyManager) landed(ctx context.Context, t *trackedAttempt, a EmergencyAttempt, why string) AttemptOutcome {
	watermark, _, err := tm.attemptWatermark(ctx, a)
	if err != nil {
		return tm.unresolved(t, a, fmt.Sprintf("landed, but the attempt's watermark could not be read: %v", err))
	}
	if refusal, _ := tm.attemptCommitRefusal(a); refusal != "" {
		// commitEmergencyPromotion ends it as stale.
		tm.commitEmergencyPromotion(ctx, &emergencyAttemptRun{t: t}, a.Candidate.Site, watermark,
			a.CandidateWasWritable, grantOfLegacyPaths(a.LegacyPaths))
		return AttemptStale
	}
	oldPrimary := ""
	if len(a.Members) > 0 {
		oldPrimary = a.Members[0]
	}
	tm.resolvedSignal(a, AttemptLanded, why)
	t.mu.Lock()
	pod := t.landedPod
	t.mu.Unlock()
	if pod != "" {
		// The pod the clears went to answered: the promotion is its.
		tm.notePromotedPodName(a.Candidate.Site, pod)
	}
	if tm.commitEmergencyPromotion(ctx, &emergencyAttemptRun{t: t}, a.Candidate.Site, watermark,
		a.CandidateWasWritable, grantOfLegacyPaths(a.LegacyPaths)) && tm.EmergencyFailoverCallback != nil {
		tm.EmergencyFailoverCallback(ctx, a.Candidate.Site, oldPrimary)
	}
	return AttemptLanded
}

// resolvedSignal logs, counts and records the resolution of a.
func (tm *TopologyManager) resolvedSignal(a EmergencyAttempt, outcome AttemptOutcome, why string) {
	tm.logger.Info("emergency promotion attempt resolved",
		"attempt", a.ID, "candidate", a.Candidate.Site, "outcome", string(outcome), "reason", why)
	metrics.FailoverAttemptResolutionsTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, string(outcome)).Inc()
	if tm.attempt.recorder != nil && tm.attempt.object != nil && a.Phase == AttemptPhasePrepared {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeNormal, v1beta1.EventFailoverAttemptResolved,
			"emergency promotion attempt %s to %s resolved: %s (%s)", a.ID, a.Candidate.Site, outcome, why)
	}
}

// unresolved keeps t's marker: its candidate stays a possible writer. It
// is for a resolution that found evidence against the supersedable
// condition (the attempt's session listed, the candidate writable or
// holding more than the watermark, an outcome proven but not written
// down): the attempt is no longer supersedable. A resolution that learnt
// nothing (the candidate unreachable, a read that failed) is
// unresolvedUnknown.
func (tm *TopologyManager) unresolved(t *trackedAttempt, a EmergencyAttempt, reason string) AttemptOutcome {
	t.mu.Lock()
	t.supersedable = false
	t.mu.Unlock()
	return tm.unresolvedUnknown(t, a, reason)
}

// unresolvedUnknown is unresolved for a resolution that learnt nothing
// about the candidate: the supersedable condition an earlier resolution
// proved stands. It was proven on the candidate's own server: the attempt's
// session ended and the server read-only under the attempt's server_uuid.
// Nothing but an operator decision makes that server writable again (a
// restart boots read-only, and its sidecar's safety net fences it), and the
// operator makes none while the attempt is unresolved, so a poll that
// cannot reach it (an ordinary blip, or the restart that installs the
// reclone exit's clone) does not demote the primary the re-assert lifted
// beside it.
func (tm *TopologyManager) unresolvedUnknown(t *trackedAttempt, a EmergencyAttempt, reason string) AttemptOutcome {
	now := tm.clock.Now()
	t.mu.Lock()
	changed := t.unresolvedReason != reason
	if t.unresolvedReason == "" {
		t.unresolvedSince = now
	}
	t.unresolvedReason = reason
	t.reached, t.landedProven = false, false
	t.mu.Unlock()
	if changed {
		tm.logger.Warn("emergency promotion attempt unresolved",
			"attempt", a.ID, "candidate", a.Candidate.Site, "reason", reason)
	} else {
		tm.logger.Debug("emergency promotion attempt unresolved",
			"attempt", a.ID, "candidate", a.Candidate.Site, "reason", reason)
	}
	tm.mu.Lock()
	emit := tm.attempt.lastUnresolvedEvent.IsZero() || tm.clock.Since(tm.attempt.lastUnresolvedEvent) >= attemptEventInterval
	if emit {
		tm.attempt.lastUnresolvedEvent = now
	}
	tm.mu.Unlock()
	if emit && tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAttemptUnresolved,
			"emergency promotion attempt %s to %s is unresolved: %s; %s is treated as a possible writer until it resolves",
			a.ID, a.Candidate.Site, reason, a.Candidate.Site)
	}
	return attemptUnresolved
}

// unresolvedData is unresolved for an attempt whose candidate the
// resolution reached under the attempt's server_uuid, with the attempt's
// session ended and the server read-only: only the candidate's data
// leaves the outcome open, and nothing the operator reads later will
// settle it. An administrator's reclone of the candidate supersedes it
// (supersedable).
func (tm *TopologyManager) unresolvedData(t *trackedAttempt, a EmergencyAttempt, reason string) AttemptOutcome {
	t.mu.Lock()
	t.supersedable = true
	t.mu.Unlock()
	out := tm.unresolvedUnknown(t, a, reason)
	t.mu.Lock()
	t.reached = true
	t.mu.Unlock()
	return out
}

// attemptDivergedReason is the unresolved reason of an attempt whose
// candidate's set diverged from its watermark.
const attemptDivergedReason = "the candidate's GTID set neither equals nor contains the attempt's watermark"

// diverged records an attempt whose candidate's set diverged from its
// watermark. It is never resolved automatically: an administrator's
// reclone of the candidate supersedes it (attemptRecloneExitLocked). The
// ERROR line and the FailoverAttemptDiverged Event are given when the
// attempt turns diverged; each later poll that finds it so logs at DEBUG.
func (tm *TopologyManager) diverged(t *trackedAttempt, a EmergencyAttempt, have, watermark string) {
	t.mu.Lock()
	repeat := t.unresolvedReason == attemptDivergedReason
	t.mu.Unlock()
	log := tm.logger.Error
	if repeat {
		log = tm.logger.Debug
	}
	log("emergency promotion attempt unresolved",
		"attempt", a.ID, "candidate", a.Candidate.Site,
		"reason", "the candidate's GTID set diverged from the attempt's watermark",
		"gtidExecuted", truncateGtidHint(have), "watermark", truncateGtidHint(watermark))
	if !repeat && tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAttemptDiverged,
			"emergency promotion attempt %s to %s: the candidate is read-only and its GTID set (%s) neither equals nor contains the recorded watermark (%s); "+
				"it is not resolved automatically", a.ID, a.Candidate.Site, truncateGtidHint(have), truncateGtidHint(watermark))
	}
}

// noteUnrecordedAdoption signals a poll that adopted active, a single
// writable site that is neither the recorded failover target nor the
// candidate of an attempt. Nothing is recorded for it. Callers hold no
// lock.
func (tm *TopologyManager) noteUnrecordedAdoption(active, recordedTarget string) {
	tm.logger.Error("writable site adopted without a recorded promotion", "site", active, "recordedTarget", recordedTarget)
	metrics.FailoverAdoptedUnrecordedTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name).Inc()
	if tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAdoptedUnrecorded,
			"%s is the only writable site but the operator neither recorded nor attempted its promotion (the failover record names %s): "+
				"a promotion the operator did not make; nothing is recorded for it", active, orNone(recordedTarget))
	}
}

// attemptCooldownStart is the later of lastFailover and the newest
// unresolved attempt's time: the cooldown counts from attemptAt while an
// attempt is unresolved.
func (tm *TopologyManager) attemptCooldownStart(lastFailover time.Time) time.Time {
	if _, at := tm.unresolvedAttemptAuthority(); at.After(lastFailover) {
		return at
	}
	return lastFailover
}

// id is the attempt's id, "" without an attempt.
func (r *emergencyAttemptRun) id() string {
	if r == nil {
		return ""
	}
	a, _, _, _ := r.t.snapshot()
	return a.ID
}

// sentClears reports whether the promotion reached its clears.
func (r *emergencyAttemptRun) sentClears() bool {
	if r == nil {
		return false
	}
	_, _, sent, _ := r.t.snapshot()
	return sent
}

// adoptionUnrecordedLocked reports whether adopting active as the group's
// writable site is one the operator neither recorded nor attempted: a
// failover is recorded, active is not its target, no attempt names active,
// and no planned failover or ordered update that records its own target is
// running. Callers hold tm.mu.
func (tm *TopologyManager) adoptionUnrecordedLocked(active string) bool {
	if tm.lastFailoverTarget == "" || active == tm.lastFailoverTarget || tm.lastActiveSite == "" {
		return false
	}
	if tm.plannedClaimHeldLocked() || tm.deploymentUpdateRunning || tm.predecessorUpdateInFlight {
		return false
	}
	for _, t := range tm.attempt.tracked {
		if a, _, _, _ := t.snapshot(); a.Candidate.Site == active {
			return false
		}
	}
	return true
}

// raiseReassertPeerFence raises super_read_only on a peer the re-assert
// found at read_only=1, super_read_only=0, on the session that read it,
// so the next poll's re-assert can prove it read-only. It runs the
// operator's one fence write (raiseSuperReadOnlyOn): a peer that runs a
// master key rotation is not written to, and the lift waits for the
// rotation's end. It reports whether the peer reads super_read_only=ON.
func (tm *TopologyManager) raiseReassertPeerFence(ctx context.Context, site string, sess mysql.Session) bool {
	err := tm.raiseSuperReadOnlyOn(ctx, sess)
	if rot := (*fenceDeferredRotationError)(nil); errors.As(err, &rot) {
		tm.logger.Info("primary re-assert: a peer that reads super_read_only=0 runs a master key rotation; its fence and the lift wait for the rotation's end",
			"site", site, "rotationSessions", rot.sessions)
		return false
	}
	if err != nil {
		tm.logger.Warn("primary re-assert: could not raise super_read_only on a peer that reads super_read_only=0",
			"site", site, "error", err)
		return false
	}
	tm.logger.Info("primary re-assert: raised super_read_only on a peer that read super_read_only=0", "site", site)
	return true
}

// attemptLeaderIdentity names this operator process in the markers it
// writes: its pod (POD_NAME, else the hostname) and process id.
func attemptLeaderIdentity() string {
	name := os.Getenv("POD_NAME")
	if name == "" {
		name, _ = os.Hostname()
	}
	return fmt.Sprintf("%s/%d", name, os.Getpid())
}
