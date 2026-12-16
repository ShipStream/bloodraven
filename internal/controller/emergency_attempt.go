package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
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

// Emergency promotion attempts (plans/final.md §2.3, §2.4; D2 = B).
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
	// same decision is reused [D2-a2].
	intent func() *attemptWrite
	// prepare starts the phase-2 write with what promote read of the
	// candidate after RESET REPLICA ALL.
	prepare func(p attemptPrepared) *attemptWrite
	// leadershipValid is the leadership check [D2-a4], in memory.
	leadershipValid func() (bool, time.Time)
	// clearsSent runs, in memory, immediately before the first clear.
	clearsSent func()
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
}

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
	// marker is removed with the durable record (flushFailoverState).
	committed bool
	// recorded: the durable failover record holds the attempt, so only
	// its marker's removal is left; every resolution retries a removal
	// that failed. deleting: a removal is in flight.
	recorded bool
	deleting bool
	// touched is when this process last used the attempt (reuse window).
	touched time.Time
	// unresolvedReason is why its outcome is unproven, "" when it is not
	// known to be unresolved.
	unresolvedReason string
	unresolvedSince  time.Time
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
		if got == p || got == AttemptPhasePrepared {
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
	if t.committed || t.a.Phase != AttemptPhasePrepared {
		return false
	}
	return t.clearsSent || !t.local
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
	// Rate limits of the Warning Events.
	lastUnresolvedEvent, lastStoreEvent time.Time
}

// attemptReuseWindow is how long a marker this process wrote and sent no
// clear for is kept for the next attempt of the same decision.
const attemptReuseWindow = 30 * time.Second

// attemptEventInterval rate-limits FailoverAttemptUnresolved and the
// write-failure FailoverAttemptStoreUnavailable Events.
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

// leadershipValid is the leadership check [D2-a4]: the clears end before
// client-go's renew deadline of this process's last holder write, so no
// other process can have been elected by then. Without leader election
// it always holds.
func (tm *TopologyManager) leadershipValid() (bool, time.Time) {
	if tm.attempt.heldSince == nil {
		return true, time.Time{}
	}
	held := tm.attempt.heldSince()
	if held.IsZero() {
		return false, held
	}
	return tm.clock.Now().Add(attemptClearBudget).Before(held.Add(leaderlease.RenewDeadline)), held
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

// untrackAttempt forgets the marker id.
func (tm *TopologyManager) untrackAttempt(id string) {
	tm.mu.Lock()
	delete(tm.attempt.tracked, id)
	tm.mu.Unlock()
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
// attempt whose outcome is unproven: the newest authority for the
// split-brain rule and where the cooldown counts from ("" when none).
func (tm *TopologyManager) unresolvedAttemptAuthority() (string, time.Time) {
	if as := tm.possibleWriterAttempts(); len(as) > 0 {
		return as[0].Candidate.Site, as[0].AttemptAt
	}
	return "", time.Time{}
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

// noteAttemptDurable records that store kind acknowledged a.
func (tm *TopologyManager) noteAttemptDurable(t *trackedAttempt, kind AttemptStoreKind, a EmergencyAttempt) {
	t.mu.Lock()
	if t.durable == nil {
		t.durable = make(map[AttemptStoreKind]AttemptPhase)
	}
	if t.a.ID == a.ID && (t.durable[kind] != AttemptPhasePrepared || a.Phase == AttemptPhasePrepared) {
		t.durable[kind] = a.Phase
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
	run := func() {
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
		}
		if tm.attemptIOInline() {
			for _, kind := range attemptStoreKinds {
				if err := store.WriteAttempt(wctx, kind, a); err != nil {
					fail(kind, err)
					continue
				}
				tm.noteAttemptDurable(t, kind, a)
				finish(nil)
				return
			}
			finish(attemptWriteErrors(errs))
			return
		}
		type result struct {
			kind AttemptStoreKind
			err  error
		}
		results := make(chan result, len(attemptStoreKinds))
		write := func(kind AttemptStoreKind) {
			go func() { results <- result{kind, store.WriteAttempt(wctx, kind, a)} }()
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
					finish(nil)
					continue
				}
				fail(r.kind, r.err)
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
		go run()
	}
	return w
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

// deleteAttemptMarker removes the marker id from both stores, best effort,
// and forgets it once both answered. Run inline for a synchronous store,
// else off the poll goroutine.
func (tm *TopologyManager) deleteAttemptMarker(ctx context.Context, id string) {
	store := tm.attempt.store
	tm.mu.RLock()
	t := tm.attempt.tracked[id]
	tm.mu.RUnlock()
	if t != nil {
		t.mu.Lock()
		busy := t.deleting
		t.deleting = true
		t.mu.Unlock()
		if busy {
			return
		}
	}
	run := func() {
		if t != nil {
			defer func() {
				t.mu.Lock()
				t.deleting = false
				t.mu.Unlock()
			}()
		}
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
		defer cancel()
		ok := true
		for _, kind := range attemptStoreKinds {
			if err := store.DeleteAttempt(dctx, kind, id); err != nil {
				ok = false
				tm.logger.Warn("emergency promotion attempt marker not removed; retried by the next resolution",
					"attempt", id, "store", string(kind), "error", err)
			}
		}
		if ok {
			tm.untrackAttempt(id)
		}
	}
	if store == nil {
		tm.untrackAttempt(id)
		return
	}
	if tm.attemptIOInline() {
		run()
	} else {
		go run()
	}
}

// emergencyAttemptRun is one emergency promotion's attempt.
type emergencyAttemptRun struct {
	t *trackedAttempt
}

// newEmergencyAttempt builds the attempt hooks of an emergency promotion of
// candidate past members, or returns nil without an attempt store. A
// marker this process wrote for the same candidate against the same
// record, and sent no clear for, is reused (D2-a2): its phase-1 write, or
// a late landing of it, counts.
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
		a, local, sent, committed := o.snapshot()
		if local && !sent && !committed && a.Candidate.Site == candidate && a.PriorSequence == priorSeq && a.PriorEvent == prior {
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
				a.Watermark = ""
				ws, ok := tm.attempt.store.(attemptWatermarkStore)
				ref, err := "", errors.New("the attempt store cannot hold a watermark above 64 KiB")
				if ok {
					wctx, cancel := context.WithTimeout(ctx, attemptWriteBound)
					ref, err = ws.putAttemptWatermark(wctx, a)
					cancel()
				}
				if err != nil {
					// Unknown, as when the GTID read failed: a resolution
					// that finds the candidate read-only records it with an
					// empty watermark (§2.4 step 5).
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
		clearsSent: func() {
			t.mu.Lock()
			t.clearsSent = true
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
	a, _, sent, committed := run.t.snapshot()
	if sent || committed {
		return
	}
	if notDurable := (*AttemptMarkerNotDurableError)(nil); errors.As(err, &notDurable) {
		return
	}
	tm.deleteAttemptMarker(ctx, a.ID)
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
// by a resolution (§2.4 step 6). With an attempt the event time is its
// attemptAt, so a commit repeated after a crash is the same event, and the
// failover is counted once per attempt id. The marker is removed in the
// patch that writes the durable record (flushFailoverState). It reports
// whether this was the attempt's first commit in this process: only then
// do the caller's follow-ups (DNS, the Dragonfly callback) run.
func (tm *TopologyManager) commitEmergencyPromotion(ctx context.Context, run *emergencyAttemptRun, candidate, promotionGtid string,
	candidateWasWritable bool, grant fenceProof) bool {
	tm.deploymentPromotionExecuted(candidate)
	if !candidateWasWritable {
		tm.noteLegacyGrant(candidate, grant)
	}
	at := tm.clock.Now()
	first := true
	var id string
	if run != nil {
		run.t.mu.Lock()
		run.t.committed = true
		run.t.unresolvedReason = ""
		id, at = run.t.a.ID, run.t.a.AttemptAt
		run.t.mu.Unlock()
		tm.mu.Lock()
		if tm.attempt.committedIDs == nil {
			tm.attempt.committedIDs = make(map[string]bool)
		}
		first = !tm.attempt.committedIDs[id]
		tm.attempt.committedIDs[id] = true
		tm.mu.Unlock()
	}
	tm.recordFailover(ctx, at, candidate, promotionGtid)
	if run != nil && tm.failoverState == nil {
		// No durable record to remove it with.
		tm.markAttemptRecorded(id)
		tm.deleteAttemptMarker(ctx, id)
	}
	tm.mu.Lock()
	tm.splitBrainHeld = ""
	tm.mu.Unlock()
	if first {
		metrics.FailoversTotal.WithLabelValues(candidate).Inc()
	}
	tm.resetCatchUpRefusals()
	tm.clearDemotion()
	tm.setAttemptUnresolvedGauge()
	return first
}

// committedAttemptFor returns the id of the committed attempt whose event
// rec is, "" for none: the record write that removes its marker.
func (tm *TopologyManager) committedAttemptFor(rec FailoverRecord) string {
	for _, t := range tm.trackedAttempts() {
		a, _, _, committed := t.snapshot()
		if committed && a.event().sameEvent(rec) {
			return a.ID
		}
	}
	return ""
}

// writeFailoverRecord writes rec through the recorder, removing the marker
// of the committed attempt it records in the same patch when the recorder
// can (M22). Once the record is durable the attempt's ConfigMap marker is
// removed (conditioned) and the attempt forgotten.
func (tm *TopologyManager) writeFailoverRecord(ctx context.Context, rec FailoverRecord) error {
	id := tm.committedAttemptFor(rec)
	if id == "" {
		return tm.failoverState.RecordFailoverState(ctx, rec)
	}
	var err error
	if c, ok := tm.failoverState.(AttemptClearingRecorder); ok {
		err = c.RecordFailoverStateClearingAttempt(ctx, rec, id)
	} else {
		err = tm.failoverState.RecordFailoverState(ctx, rec)
	}
	if err != nil && !errors.Is(err, errFailoverWatermarkTooLarge) {
		return err
	}
	// The record is durable: the marker is stale now (§2.4 step 1).
	tm.markAttemptRecorded(id)
	tm.deleteAttemptMarker(ctx, id)
	return err
}

// markAttemptRecorded notes that the durable failover record holds the
// attempt id: from now on only its marker's removal is left, and every
// resolution retries one that failed.
func (tm *TopologyManager) markAttemptRecorded(id string) {
	tm.mu.RLock()
	t := tm.attempt.tracked[id]
	tm.mu.RUnlock()
	if t == nil {
		return
	}
	t.mu.Lock()
	t.recorded = true
	t.mu.Unlock()
}

// setAttemptUnresolvedGauge publishes whether an attempt is unresolved.
func (tm *TopologyManager) setAttemptUnresolvedGauge() {
	v := 0.0
	if len(tm.possibleWriterAttempts()) > 0 {
		v = 1
	}
	metrics.FailoverAttemptUnresolved.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name).Set(v)
}

// RestoreAttempts reads the markers of both stores, uncached, into the
// manager: a restarted operator or a new leader resolves them on its first
// poll, and until then every prepared one's candidate is a possible writer.
// A marker of another incarnation is ignored (and removed as stale by the
// resolution). A store that cannot be read is an error: not knowing a
// marker could let the re-assert lift the old primary beside a candidate
// that took writes.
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
			return fmt.Errorf("read the emergency attempt markers (%s): %w", kind, err)
		}
		for _, a := range as {
			t := merged[a.ID]
			if t == nil {
				t = &trackedAttempt{a: a, durable: map[AttemptStoreKind]AttemptPhase{}}
				merged[a.ID] = t
			} else if a.Phase == AttemptPhasePrepared && t.a.Phase != AttemptPhasePrepared {
				t.a = a
			}
			t.durable[kind] = a.Phase
		}
	}
	now := tm.clock.Now()
	tm.mu.Lock()
	for id, t := range merged {
		if _, known := tm.attempt.tracked[id]; known {
			// Inherited from the manager this one replaced, which knows
			// more (whether it sent the clears).
			delete(merged, id)
			continue
		}
		if t.a.Phase == AttemptPhasePrepared {
			t.unresolvedReason, t.unresolvedSince = "restored at operator start; not resolved yet", now
		}
		tm.trackAttemptLocked(t)
	}
	tm.mu.Unlock()
	for _, t := range merged {
		if t.a.Phase == AttemptPhasePrepared {
			tm.logger.Warn("emergency promotion attempt unresolved",
				"attempt", t.a.ID, "candidate", t.a.Candidate.Site, "reason", "restored at operator start; resolved on the first poll")
		}
	}
	// The demotion of the old members stays published while the
	// candidate may be writable.
	for _, a := range tm.possibleWriterAttempts() {
		if tm.fenceGateEnabled() && len(a.Members) > 0 {
			tm.publishDemotion(a.Members, a.Candidate.Site)
		}
	}
	tm.setAttemptUnresolvedGauge()
	return nil
}

// inheritAttempts hands prev's markers to this manager (inheritFenceGate):
// the same tracked objects, so a write of prev that completes later updates
// them here (M20).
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
// list (§2.4 step 4).
const killWaitBound = 5 * time.Second

// resolveEmergencyAttempts resolves every marker the manager knows (§2.4).
// It runs on every poll right after the sites are classified, before
// recovery, split-brain handling, the re-assert and any failover decision,
// and reports whether a resolution changed the group's authority (a landed
// attempt recorded).
func (tm *TopologyManager) resolveEmergencyAttempts(ctx context.Context) bool {
	if tm.attempt.store == nil {
		return false
	}
	changed := false
	for _, t := range tm.trackedAttempts() {
		if tm.resolveEmergencyAttempt(ctx, t) == AttemptLanded {
			changed = true
		}
	}
	tm.setAttemptUnresolvedGauge()
	return changed
}

// resolveEmergencyAttempt runs the §2.4 algorithm for t.
func (tm *TopologyManager) resolveEmergencyAttempt(ctx context.Context, t *trackedAttempt) AttemptOutcome {
	a, local, sent, committed := t.snapshot()
	if committed {
		// Recorded in memory; its marker goes with the durable record.
		// Once that record is durable a marker whose removal failed is
		// removed again here, so it does not hold one of the store's
		// slots until the next process.
		t.mu.Lock()
		retry := t.recorded && !t.deleting
		t.mu.Unlock()
		if retry {
			tm.deleteAttemptMarker(ctx, a.ID)
		}
		return attemptKept
	}
	t.mu.Lock()
	touched := t.touched
	t.mu.Unlock()
	// A marker this process wrote and sent no clear for: nothing to prove.
	// It is kept for the next attempt of the same decision for a while.
	if local && !sent {
		if tm.clock.Since(touched) < attemptReuseWindow {
			return attemptKept
		}
		return tm.endAttempt(ctx, a, AttemptNotSent, "no clear was sent")
	}
	// Step 1: stale, already recorded, or intent.
	tm.mu.RLock()
	rec := FailoverRecord{LastFailover: tm.lastFailover, LastFailoverTarget: tm.lastFailoverTarget, Sequence: tm.lastFailoverSequence}
	recordDirty := tm.failoverStateDirty
	tm.mu.RUnlock()
	if uid := tm.attemptGroupUID(); uid != "" && a.GroupUID != "" && a.GroupUID != uid {
		return tm.endAttempt(ctx, a, AttemptStale, "the marker belongs to another incarnation of the group")
	}
	if !recordDirty && rec.sameEvent(a.event()) {
		return tm.endAttempt(ctx, a, AttemptStale, "the failover record holds this attempt")
	}
	if rec.Sequence > a.PriorSequence && !rec.sameEvent(a.event()) && !recordDirty {
		return tm.endAttempt(ctx, a, AttemptStale, "a later failover is recorded")
	}
	if a.Phase == AttemptPhaseIntent {
		return tm.endAttempt(ctx, a, AttemptNotSent, "the marker is of phase intent: no clear was sent")
	}
	site := tm.getSite(a.Candidate.Site)
	if site == nil {
		return tm.unresolved(t, a, "the candidate is not a site of the group any more")
	}
	// Step 2: identify the candidate on a fresh pinned session.
	var sess mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		sess, err = site.mysql.PinSession(c)
		return err
	}); err != nil {
		return tm.unresolved(t, a, fmt.Sprintf("the candidate is unreachable: %v", err))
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
		return tm.unresolved(t, a, fmt.Sprintf("the candidate's identity could not be read: %v", err))
	}
	// Step 3: a clone replaced the data; nothing that landed survives.
	if a.Candidate.ServerUUID != "" && cur.ServerUUID != "" && !strings.EqualFold(a.Candidate.ServerUUID, cur.ServerUUID) {
		return tm.endAttempt(ctx, a, AttemptSuperseded, "the candidate runs under another server_uuid (a clone replaced its data)")
	}
	// Step 4: the attempt's session, on the same incarnation, is ended.
	differentBoot := a.Candidate.BootTime != 0 && cur.BootTime != 0 && !mysql.SameBoot(a.Candidate.BootTime, cur.BootTime)
	listed := false
	if a.Candidate.ConnID != 0 && !differentBoot && a.Candidate.ConnID != cur.ConnectionID {
		listed, err = tm.killAttemptSession(ctx, sess, a.Candidate.ConnID)
		if err != nil {
			return tm.unresolved(t, a, fmt.Sprintf("the attempt's session %d could not be ended: %v", a.Candidate.ConnID, err))
		}
	}
	// Step 5: the flags and the set, on this session.
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return tm.unresolved(t, a, fmt.Sprintf("the candidate's flags could not be read: %v", err))
	}
	if !id.probe.ReadOnly {
		return tm.landed(ctx, t, a, "the candidate is writable")
	}
	if listed {
		return tm.unresolved(t, a, fmt.Sprintf("the attempt's session %d is still listed after KILL", a.Candidate.ConnID))
	}
	watermark, known := a.Watermark, a.WatermarkKnown
	if known && a.WatermarkRef != "" {
		ws, ok := tm.attempt.store.(attemptWatermarkStore)
		if !ok {
			known = false
		} else if watermark, err = ws.getAttemptWatermark(ctx, a); err != nil {
			if !errors.Is(err, errFailoverWatermarkUnavailable) {
				return tm.unresolved(t, a, fmt.Sprintf("the attempt's watermark could not be read: %v", err))
			}
			known = false
		}
	}
	if !known {
		// Read-only, watermark unknown: recorded as landed with an empty
		// watermark, as the promotion itself does when its GTID read fails.
		return tm.landed(ctx, t, a, "the candidate is read-only and the attempt's watermark is unknown")
	}
	raw, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (string, error) { return sess.GetGtidExecuted(c) })
	if err != nil {
		return tm.unresolved(t, a, fmt.Sprintf("the candidate's GTID set could not be read: %v", err))
	}
	have, err := mysql.ParseGTIDSet(raw)
	if err != nil {
		return tm.unresolved(t, a, fmt.Sprintf("the candidate's GTID set does not parse: %v", err))
	}
	want, err := mysql.ParseGTIDSet(watermark)
	if err != nil {
		return tm.unresolved(t, a, fmt.Sprintf("the attempt's watermark does not parse: %v", err))
	}
	switch {
	case have.Contains(want) && want.Contains(have):
		if id.sroKnown && !id.probe.SuperReadOnly {
			// A partial clear: raise super_read_only again before the
			// attempt counts as not landed.
			if err := tm.raiseAttemptFence(ctx, sess); err != nil {
				return tm.unresolved(t, a, fmt.Sprintf("the candidate reads super_read_only=0 and could not be fenced again: %v", err))
			}
		}
		return tm.notLanded(ctx, a)
	case have.Contains(want):
		return tm.landed(ctx, t, a, "the candidate holds transactions past the watermark: it took writes and was fenced again")
	default:
		tm.diverged(a, raw, watermark)
		return tm.unresolved(t, a, "the candidate's GTID set neither equals nor contains the attempt's watermark")
	}
}

// killAttemptSession ends the attempt's session connID and waits up to
// killWaitBound for it to leave the process list; it reports whether it is
// still listed. A session that cannot list or kill reports nothing listed.
func (tm *TopologyManager) killAttemptSession(ctx context.Context, sess mysql.Session, connID uint64) (bool, error) {
	lister, canList := sess.(mysql.ConnectionLister)
	killer, canKill := sess.(mysql.ConnectionKiller)
	if !canList || !canKill {
		return false, nil
	}
	listed, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (bool, error) { return lister.ConnectionListed(c, connID) })
	if errors.Is(err, mysql.ErrSessionUnsupported) {
		return false, nil
	}
	if err != nil || !listed {
		return false, err
	}
	tm.logger.Warn("emergency promotion attempt: ending the attempt's session",
		"connectionID", connID)
	if err := withMySQLSafetyTimeout(ctx, func(c context.Context) error { return killer.KillConnection(c, connID) }); err != nil {
		return true, err
	}
	deadline := tm.clock.Now().Add(killWaitBound)
	for {
		listed, err = withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (bool, error) { return lister.ConnectionListed(c, connID) })
		if err != nil || !listed {
			return listed, err
		}
		if !tm.clock.Now().Before(deadline) {
			return true, nil
		}
		t := tm.clock.NewTimer(100 * time.Millisecond)
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return true, ctx.Err()
		}
	}
}

// raiseAttemptFence raises super_read_only on sess with lock_wait_timeout
// 2s and reads it back.
func (tm *TopologyManager) raiseAttemptFence(ctx context.Context, sess mysql.Session) error {
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		if r, ok := sess.(mysql.SuperReadOnlyRaiser); ok {
			return r.RaiseSuperReadOnly(c, 2)
		}
		return sess.SetSuperReadOnly(c, true)
	})
	if err != nil {
		return err
	}
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return err
	}
	if id.sroKnown && !id.probe.SuperReadOnly {
		return errors.New("super_read_only still reads OFF")
	}
	return nil
}

// endAttempt removes a's marker with a final outcome.
func (tm *TopologyManager) endAttempt(ctx context.Context, a EmergencyAttempt, outcome AttemptOutcome, why string) AttemptOutcome {
	tm.deleteAttemptMarker(ctx, a.ID)
	tm.resolvedSignal(a, outcome, why)
	return outcome
}

// notLanded removes the marker of an attempt proven not to have landed and
// arms the decision's retry. The demotion stays published.
func (tm *TopologyManager) notLanded(ctx context.Context, a EmergencyAttempt) AttemptOutcome {
	tm.endAttempt(ctx, a, AttemptNotLanded, "the candidate is read-only and holds exactly the attempt's watermark")
	tm.armCrossSiteRetryFor(CrossSiteRetryFailoverFailed)
	return AttemptNotLanded
}

// landed commits the attempt (§2.4 step 6).
func (tm *TopologyManager) landed(ctx context.Context, t *trackedAttempt, a EmergencyAttempt, why string) AttemptOutcome {
	watermark := ""
	if a.WatermarkKnown {
		watermark = a.Watermark
		if a.WatermarkRef != "" {
			if ws, ok := tm.attempt.store.(attemptWatermarkStore); ok {
				if w, err := ws.getAttemptWatermark(ctx, a); err == nil {
					watermark = w
				}
			}
		}
	}
	oldPrimary := ""
	if len(a.Members) > 0 {
		oldPrimary = a.Members[0]
	}
	tm.resolvedSignal(a, AttemptLanded, why)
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

// unresolved keeps t's marker: its candidate stays a possible writer.
func (tm *TopologyManager) unresolved(t *trackedAttempt, a EmergencyAttempt, reason string) AttemptOutcome {
	now := tm.clock.Now()
	t.mu.Lock()
	changed := t.unresolvedReason != reason
	if t.unresolvedReason == "" {
		t.unresolvedSince = now
	}
	t.unresolvedReason = reason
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

// diverged records an attempt whose candidate's set diverged from its
// watermark. It is never resolved automatically.
func (tm *TopologyManager) diverged(a EmergencyAttempt, have, watermark string) {
	tm.logger.Error("emergency promotion attempt unresolved",
		"attempt", a.ID, "candidate", a.Candidate.Site,
		"reason", "the candidate's GTID set diverged from the attempt's watermark",
		"gtidExecuted", truncateGtidHint(have), "watermark", truncateGtidHint(watermark))
	if tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverAttemptDiverged,
			"emergency promotion attempt %s to %s: the candidate is read-only and its GTID set (%s) neither equals nor contains the recorded watermark (%s); "+
				"it is not resolved automatically", a.ID, a.Candidate.Site, truncateGtidHint(have), truncateGtidHint(watermark))
	}
}

// noteUnrecordedAdoption signals a poll that adopted active, a single
// writable site that is neither the recorded failover target nor the
// candidate of an attempt (M23). Nothing is recorded for it. Callers hold
// no lock.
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
// writable site is one the operator neither recorded nor attempted (M23):
// a failover is recorded, active is not its target, no attempt names
// active, and no planned failover or ordered update that records its own
// target is running. Callers hold tm.mu.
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
// so the next poll's re-assert can prove it read-only.
func (tm *TopologyManager) raiseReassertPeerFence(ctx context.Context, site string, sess mysql.Session) {
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		if r, ok := sess.(mysql.SuperReadOnlyRaiser); ok {
			return r.RaiseSuperReadOnly(c, 2)
		}
		return sess.SetSuperReadOnly(c, true)
	})
	if err != nil {
		tm.logger.Warn("primary re-assert: could not raise super_read_only on a peer that reads super_read_only=0",
			"site", site, "error", err)
		return
	}
	tm.logger.Info("primary re-assert: raised super_read_only on a peer that read super_read_only=0", "site", site)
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
