package dst

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// Emergency promotion attempt markers (wrap-up P2; plans/final.md §2).
//
// Before an emergency promotion clears its candidate's super_read_only and
// read_only, the operator makes an attempt marker of phase prepared durable
// in at least one of two stores (the group's annotation and a ConfigMap),
// and every poll, every restarted operator and every new leader resolves
// the markers it finds before deciding anything else
// (internal/controller/emergency_attempt.go). The simulation gives it:
//
//   - simAttemptStore, the two stores. They live on the trial runner, so
//     they outlast every operator process and manager of the trial, and each
//     can be denied writes on its own (OpDenyAttemptStore). Writes are
//     synchronous (SynchronousAttemptWrites), so the operator runs them
//     inline and a trial replays exactly.
//   - The candidate's session identity: a pinned session has a
//     CONNECTION_ID() and its server a boot time, read with the promotion's
//     snapshot (mysql.PromotionSnapshotReader), and a session can list and
//     KILL another (mysql.ConnectionLister, mysql.ConnectionKiller), so the
//     resolution's KILL of the attempt's session runs on the model.
//   - Faults on the clears: the answer lost after the clear applied
//     (OpLoseClearAnswer, optionally with the process dying right after),
//     and a clear the server holds and applies later unless its session is
//     killed first (OpHoldClear).
//   - Invariants: ClearWithoutDurableMarker, PromotionUnrecorded and
//     PromotionRecordedTwice (checkAttemptInvariants).
//
// An emergency promotion's clear is told from the others by its session:
// promote (failover.go) is the only path of the topology manager that
// sends RESET REPLICA ALL on a pinned session and then clears on it. The
// re-assert clears on a session that reset nothing; the planned failover
// and the ordered update's handoff reset and clear too, but as the pf and
// upd actors, and write no attempt marker (they have their own claims).

// wrap-up P2: the attempt marker fault ops.
const (
	// OpDenyAttemptStore denies writes (and deletes) to attempt stores for
	// N polls: K=0 the annotation store, 1 the ConfigMap store, 2 both.
	// Reads stay available, as with an RBAC or admission denial. A denial
	// never outlasts heal-all.
	OpDenyAttemptStore OpKind = "denyAttemptStore"
	// OpLoseClearAnswer arms the next emergency promotion clear on Site
	// (any site when Site is ""): K=0 the
	// super_read_only clear, K=1 the read_only clear, applies and its answer
	// is lost (the session breaks, so nothing else is read on it); K=2 both
	// clears are acknowledged and the confirmation read fails. With K<2 and
	// N>0 the operator process dies instead of reading the answer (a
	// restart, or a leader change: the next process has another leader
	// identity), and its replacement starts N-1 polls later. Armed until it
	// fires or heal-all.
	OpLoseClearAnswer OpKind = "loseClearAnswer"
	// OpHoldClear arms the next emergency promotion clear on Site (any
	// site when Site is ""; K=0 the super_read_only clear, K=1 the
	// read_only clear) to be held by the server unexecuted: the operator's
	// read times out and its session breaks, while the server keeps the
	// session and its statement (a delayed socket, or a statement waiting
	// on a lock). The statement applies at the start of the N+1th poll
	// after it was sent (releaseHeldClears), before that poll's data-plane
	// tick, unless its session was killed or the server restarted first.
	// With Fenced set the server evaluated the statement's value before it
	// stalled (the clear waits for LOCK_global_system_variables, verify
	// F1): a guarded clear's deadline no longer stops it, a KILL does not
	// either (MySQL installs a value it evaluated, then ends the session),
	// and only the server's restart does. A sidecar that ends the
	// promotion sessions (sidecar.PromotionSessionEnder) sees it install
	// at once when N is 0, and still listed past its bound otherwise.
	// With Down > 0 the site the clear was held on loses what Cut names
	// from the next poll for Down polls (or until heal-all): with
	// holdCutSite it is cut off whole (from the operator and from every
	// peer), so its sidecar runs, learns no demotion and reads its server
	// read-only, the shape of fix round 3's verify F1; with
	// holdCutSidecarOperator only its sidecar's path to the operator is
	// cut; with holdCutSidecarStopped its sidecar container is down. In
	// the last two the operator reaches the candidate's MySQL while the
	// clear is pending and no sidecar ends the session (review 4, opus
	// verify F1 and F2). Armed until it fires or heal-all.
	OpHoldClear OpKind = "holdClear"
	// OpWipeAttemptStore removes every marker from both stores at once: a
	// human deleting the annotation and the ConfigMap, or a restore of the
	// object from before the attempt. Hand trials only (attemptFaults
	// does not generate it): it is the one way to lose a durable marker.
	OpWipeAttemptStore OpKind = "wipeAttemptStore"
	// OpDelayAttemptStore makes every write and delete to attempt stores
	// time out for N polls (K as OpDenyAttemptStore's) while the API
	// server still applies it: each lands at the start of the next poll,
	// in the order sent, or newest first with Fenced set (requests that
	// overtook one another). The operator sees a failure of a change that
	// happened: the late intent write after the prepared one, the late
	// write after the delete, the delete of a marker it never saw land.
	// A delay never outlasts heal-all.
	OpDelayAttemptStore OpKind = "delayAttemptStore"
)

// wrap-up P2: the attempt marker events.
const (
	EvAttemptStoreDenied EventKind = "fault.attemptStoreDenied"
	EvClearAnswerLost    EventKind = "fault.clearAnswerLost"
	EvClearHeld          EventKind = "fault.clearHeld"
	EvHeldClearReleased  EventKind = "fault.heldClearReleased"
	// EvSiteIsolated is a cut an OpHoldClear with Down made (outcome: its
	// Cut, "" for the whole site); EvSiteIsolationEnded is its end.
	EvSiteIsolated       EventKind = "fault.siteIsolated"
	EvSiteIsolationEnded EventKind = "fault.siteIsolationEnded"
	EvAttemptStoreWiped  EventKind = "fault.attemptStoreWiped"
	// EvAttemptStoreDelayed is a store change whose answer timed out;
	// EvAttemptStoreLateLanded is its landing (outcome "refused" when
	// the list rules refused it then).
	EvAttemptStoreDelayed    EventKind = "fault.attemptStoreDelayed"
	EvAttemptStoreLateLanded EventKind = "fault.attemptStoreLateLanded"
	// EvKillConnection is the operator's KILL of a session (the
	// resolution of an attempt): outcome "killed" when it ended a held
	// statement, "" when the session was gone.
	EvKillConnection EventKind = "killConnection"
)

// isAttemptFaultOp reports whether op is an attempt marker fault.
func isAttemptFaultOp(op Op) bool {
	switch op.Kind {
	case OpDenyAttemptStore, OpLoseClearAnswer, OpHoldClear, OpWipeAttemptStore, OpDelayAttemptStore:
		return true
	}
	return false
}

// attemptFaultStream salts the PRNG stream of the attempt marker faults.
const attemptFaultStream = 0x5be0cd19137e2179

// attemptFaults draws a trial's attempt marker faults from a stream of their
// own, so the rest of every seed's schedule is unchanged: in one trial in
// three a store denial (the annotation store, the ConfigMap store or both,
// for 2 to 20 polls), in one in three a lost clear answer, and in one in
// four a held clear applied 0 to 4 polls after the poll that sent it. The
// clears are armed in the first half of the fault window on whichever site
// is promoted next, and stay armed until a promotion's clear takes them or
// heal-all: an emergency failover happens at a time no schedule can know,
// and only about one trial in eight has one.
func attemptFaults(seed uint64, warmup, faultWindow int) []Op {
	rng := rand.New(rand.NewPCG(seed, attemptFaultStream))
	var ops []Op
	if rng.IntN(100) < 33 {
		ops = append(ops, Op{At: warmup + rng.IntN(faultWindow), Kind: OpDenyAttemptStore, K: rng.IntN(3), N: 2 + rng.IntN(19)})
	}
	early := max(1, faultWindow/2)
	if rng.IntN(100) < 33 {
		ops = append(ops, Op{At: warmup + rng.IntN(early), Kind: OpLoseClearAnswer, K: rng.IntN(3), N: rng.IntN(3)})
	}
	if rng.IntN(100) < 25 {
		ops = append(ops, Op{At: warmup + rng.IntN(early), Kind: OpHoldClear, K: rng.IntN(2), N: rng.IntN(5)})
	}
	// Drawn last, so the faults above keep every seed's values.
	if rng.IntN(100) < 25 {
		ops = append(ops, Op{At: warmup + rng.IntN(early), Kind: OpDelayAttemptStore, K: rng.IntN(3), N: 1 + rng.IntN(6), Fenced: rng.IntN(2) == 1})
	}
	// Drawn after everything above (fix round 2, verify F1): in half the
	// trials with a held clear, the server evaluated it before it stalled.
	for i := range ops {
		if ops[i].Kind == OpHoldClear {
			ops[i].Fenced = rng.IntN(2) == 1
		}
	}
	// Drawn after everything above (fix round 3, verify F1): in one in
	// three trials with an evaluated held clear, the clear stalls for 30
	// to 79 polls, past every lease bound, and its site is cut off for
	// as long, so another site's promotion rests on the lease bound while
	// the clear is pending.
	for i := range ops {
		if ops[i].Kind == OpHoldClear && ops[i].Fenced && rng.IntN(3) == 0 {
			ops[i].N = 30 + rng.IntN(50)
			ops[i].Down = ops[i].N
		}
	}
	// Drawn after everything above (fix round 5, review 4 opus verify
	// F2): what such a long hold cuts, and for how long. One in three
	// cuts the site off whole, one in three only its sidecar's path to
	// the operator, and one in three stops its sidecar container; in the
	// last two the operator reads the candidate's MySQL, and the
	// resolution finds the session still listed after its KILL, while no
	// sidecar ends it. In half of each the cut ends before the clear is
	// released (Down < N), so the candidate (or its sidecar) is back
	// while the clear is still pending.
	for i := range ops {
		if ops[i].Kind == OpHoldClear && ops[i].Down > 0 {
			ops[i].Cut = HoldCut(rng.IntN(int(holdCuts)))
			if rng.IntN(2) == 0 {
				ops[i].Down = 1 + rng.IntN(ops[i].N-1)
			}
		}
	}
	return ops
}

// HoldCut is what an OpHoldClear with Down cuts (Op.Cut).
type HoldCut uint8

const (
	// holdCutSite cuts the held clear's site off whole: from the operator
	// and from every peer (both directions).
	holdCutSite HoldCut = iota
	// holdCutSidecarOperator cuts only the site's sidecar's path to the
	// operator: the operator still reaches the site's MySQL, and the
	// peers' sidecars still reach it and it them.
	holdCutSidecarOperator
	// holdCutSidecarStopped stops the site's sidecar container (a
	// CrashLoopBackOff between restarts): mysqld runs on and answers the
	// operator, nothing answers the peers' sidecars, and the container
	// that starts when the cut ends is a new one (ArmSafetyNet).
	holdCutSidecarStopped
	// holdCuts counts the cuts.
	holdCuts
)

func (c HoldCut) String() string {
	switch c {
	case holdCutSite:
		return "site"
	case holdCutSidecarOperator:
		return "sidecarOperator"
	case holdCutSidecarStopped:
		return "sidecarStopped"
	}
	return fmt.Sprintf("HoldCut(%d)", uint8(c))
}

// applyAttemptOp applies an attempt marker fault op.
func (r *trialRunner) applyAttemptOp(op Op, poll int) {
	c := r.cluster
	switch op.Kind {
	case OpDenyAttemptStore:
		kinds := []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap}
		switch op.K {
		case 0:
			kinds = kinds[:1]
		case 1:
			kinds = kinds[1:]
		}
		s := r.attemptStore()
		for _, k := range kinds {
			s.deniedUntil[k] = max(s.deniedUntil[k], poll+op.N)
		}
		c.mu.Lock()
		c.event("", EvAttemptStoreDenied, fmt.Sprintf("stores=%v polls=%d", kinds, op.N), "")
		c.mu.Unlock()
	case OpDelayAttemptStore:
		kinds := []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap}
		switch op.K {
		case 0:
			kinds = kinds[:1]
		case 1:
			kinds = kinds[1:]
		}
		s := r.attemptStore()
		for _, k := range kinds {
			s.delayedUntil[k] = max(s.delayedUntil[k], poll+op.N)
			s.reorder[k] = op.Fenced
		}
		c.mu.Lock()
		c.event("", EvAttemptStoreDelayed, fmt.Sprintf("stores=%v polls=%d reorder=%v", kinds, op.N, op.Fenced), "")
		c.mu.Unlock()
	case OpLoseClearAnswer, OpHoldClear:
		c.mu.Lock()
		c.attempt.arm(op)
		c.mu.Unlock()
	case OpWipeAttemptStore:
		s := r.attemptStore()
		n := 0
		for k := range s.raw {
			n += len(s.decode(k))
			delete(s.raw, k)
		}
		c.mu.Lock()
		c.event("", EvAttemptStoreWiped, fmt.Sprintf("markers=%d", n), "")
		c.mu.Unlock()
	}
}

// ---------------------------------------------------------------------------
// The two stores
// ---------------------------------------------------------------------------

// simAttemptStore is the attempt marker's two stores (controller.AttemptStore):
// the annotation and the ConfigMap, each one encoded value kept and changed
// through the production list rules (controller.EncodeEmergencyAttempts,
// DecodeEmergencyAttempts, ApplyAttemptWrite and ApplyAttemptDelete: an
// upsert that never moves a marker back to an older state, at most four
// markers, a prepared marker never dropped to make room, a delete only of
// the state it names). It is the trial runner's, so it outlasts every
// operator process and manager of the trial. Called only from the harness
// goroutine (the operator's poll and its restore).
type simAttemptStore struct {
	r *trialRunner
	// raw is each store's value, as the API server holds it.
	raw map[controller.AttemptStoreKind]string
	// deniedUntil is, per store, the first poll at which writes are
	// accepted again (OpDenyAttemptStore).
	deniedUntil map[controller.AttemptStoreKind]int
	// delayedUntil is, per store, the first poll at which a write or a
	// delete answers again (OpDelayAttemptStore); before it every one
	// times out and lands later (late).
	delayedUntil map[controller.AttemptStoreKind]int
	// reorder lands a delayed store's late changes newest first.
	reorder map[controller.AttemptStoreKind]bool
	// late are the changes whose answer was lost, in the order they were
	// sent, each landing at the start of its poll (landLateAttemptWrites).
	late []lateAttemptChange
	// writes and denials count acknowledged and refused writes; lateLanded
	// counts late changes that landed.
	writes, denials, lateLanded int

	// The invariants' state (checkAttemptInvariants).
	// sentAt is, per session id, the start of the poll in which an
	// emergency promotion sent its first clear on it.
	sentAt map[uint64]time.Time
	// clearPoll is, per site, the last poll in which an emergency
	// promotion sent a clear to it (settleLateLegacyNotes).
	clearPoll map[string]int
	// preparedPoll is, per attempt id, the poll in which the operator
	// first sent its prepared marker: the attempt's watermark was read
	// before it (attemptDivergedInTruth).
	preparedPoll map[string]int
	// episodes are, per site, its writable period that an emergency
	// promotion's clear began.
	episodes map[string]*attemptEpisode
	// landed is, per site, the last write grant an emergency promotion's
	// clear made (settleLateLegacyNotes).
	landed map[string]*landedGrant
	// unread are the unread grants awaiting their resolution
	// (armUnreadAttempts).
	unread []*unreadArm
}

// lateAttemptChange is a write or delete whose answer timed out and which
// the API server applies at the start of poll at.
type lateAttemptChange struct {
	kind   controller.AttemptStoreKind
	a      controller.EmergencyAttempt
	delete bool
	at     int
}

// landedGrant is the write grant an emergency promotion's clear made.
type landedGrant struct {
	poll int
	seq  int // the grant's event; -1 when it granted nothing (the site was writable)
	// unread: the operator never read the clear's answer (it was lost,
	// the process died, or the server held it), so the grant's legacy
	// line comes with a later resolution's commit (answerUnread).
	unread bool
	// legacy are the legacy lines that labelled it later.
	legacy map[string]string
}

var (
	_ controller.AttemptStore = (*simAttemptStore)(nil)
	// errAttemptStoreDenied is a store's refusal while it is denied: a
	// Forbidden answer, as the API server gives it, so the operator knows
	// the write cannot land later (controller.attemptWriteRefused).
	errAttemptStoreDenied = apierrors.NewForbidden(schema.GroupResource{Group: "shipstream.io", Resource: "mysqlfailovergroups"}, "",
		errors.New("the attempt store rejected the write (sim: OpDenyAttemptStore)"))
	// errAttemptStoreTimeout is a delayed store's answer: the change was
	// sent and lands later (OpDelayAttemptStore).
	errAttemptStoreTimeout = errors.New("context deadline exceeded: the attempt store did not answer (sim: OpDelayAttemptStore)")
)

func newSimAttemptStore(r *trialRunner) *simAttemptStore {
	return &simAttemptStore{
		r:            r,
		raw:          map[controller.AttemptStoreKind]string{},
		deniedUntil:  map[controller.AttemptStoreKind]int{},
		delayedUntil: map[controller.AttemptStoreKind]int{},
		reorder:      map[controller.AttemptStoreKind]bool{},
		sentAt:       map[uint64]time.Time{},
		clearPoll:    map[string]int{},
		preparedPoll: map[string]int{},
		episodes:     map[string]*attemptEpisode{},
		landed:       map[string]*landedGrant{},
	}
}

// attemptStore returns the trial's attempt store, made on first use.
func (r *trialRunner) attemptStore() *simAttemptStore {
	if r.attempts == nil {
		r.attempts = newSimAttemptStore(r)
	}
	return r.attempts
}

// SynchronousAttemptWrites: every write completes inside the call, so the
// operator runs it inline and the trial does not depend on goroutine
// scheduling. A write that answers late is OpDelayAttemptStore's: the call
// fails and the change lands at a later poll.
func (s *simAttemptStore) SynchronousAttemptWrites() bool { return true }

// denied reports whether writes to kind are refused now.
func (s *simAttemptStore) denied(kind controller.AttemptStoreKind) bool {
	p := s.r.cluster.Poll()
	return p < s.deniedUntil[kind] && p < s.r.trial.HealAt
}

// delayed reports whether a change to kind times out now.
func (s *simAttemptStore) delayed(kind controller.AttemptStoreKind) bool {
	p := s.r.cluster.Poll()
	return p < s.delayedUntil[kind] && p < s.r.trial.HealAt
}

// available fails a call of a dead process, and a write to a denied store.
func (s *simAttemptStore) available(kind controller.AttemptStoreKind, write bool) error {
	if s.r.cluster.OperatorDead() {
		return errOperatorDead
	}
	if kind != controller.AttemptStoreAnnotation && kind != controller.AttemptStoreConfigMap {
		return fmt.Errorf("unknown attempt store %q", kind)
	}
	if write && s.denied(kind) {
		s.denials++
		return errAttemptStoreDenied
	}
	return nil
}

func (s *simAttemptStore) decode(kind controller.AttemptStoreKind) []controller.EmergencyAttempt {
	as, err := controller.DecodeEmergencyAttempts(s.raw[kind])
	if err != nil {
		panic(fmt.Sprintf("dst: stored attempt markers do not decode: %v", err))
	}
	return as
}

// change applies fn to kind's markers, as the production store's
// read-modify-write does.
func (s *simAttemptStore) change(kind controller.AttemptStoreKind, fn func([]controller.EmergencyAttempt) ([]controller.EmergencyAttempt, error)) error {
	next, err := fn(s.decode(kind))
	if err != nil {
		return err
	}
	raw, err := controller.EncodeEmergencyAttempts(next)
	if err != nil {
		return err
	}
	if len(next) == 0 {
		raw = ""
	}
	s.raw[kind] = raw
	return nil
}

// applyWrite is a write of a to kind; its capacity eviction reads the
// other store as it holds the markers then.
func (s *simAttemptStore) applyWrite(kind controller.AttemptStoreKind, a controller.EmergencyAttempt) func([]controller.EmergencyAttempt) ([]controller.EmergencyAttempt, error) {
	other := controller.AttemptStoreConfigMap
	if kind == other {
		other = controller.AttemptStoreAnnotation
	}
	beside := func() ([]controller.EmergencyAttempt, error) { return s.decode(other), nil }
	return func(as []controller.EmergencyAttempt) ([]controller.EmergencyAttempt, error) {
		return controller.ApplyAttemptWrite(as, a, beside)
	}
}

func applyDelete(a controller.EmergencyAttempt) func([]controller.EmergencyAttempt) ([]controller.EmergencyAttempt, error) {
	return func(as []controller.EmergencyAttempt) ([]controller.EmergencyAttempt, error) {
		next, _ := controller.ApplyAttemptDelete(as, a)
		return next, nil
	}
}

// sendLate queues a change whose answer is lost: it lands at the start of
// the next poll (landLateAttemptWrites).
func (s *simAttemptStore) sendLate(kind controller.AttemptStoreKind, a controller.EmergencyAttempt, del bool) error {
	s.late = append(s.late, lateAttemptChange{kind: kind, a: a, delete: del, at: s.r.cluster.Poll() + 1})
	c := s.r.cluster
	c.mu.Lock()
	what := "write"
	if del {
		what = "delete"
	}
	c.event("", EvAttemptStoreDelayed, fmt.Sprintf("%s %s %s:%s", kind, what, a.ID, a.Phase), "")
	c.mu.Unlock()
	return errAttemptStoreTimeout
}

// landLateAttemptWrites lands, at the start of poll p, every late change
// due then: in the order they were sent, or newest first for a store whose
// delay reorders them. Each goes through the same list rules as an
// answered one, so a late write of an older state changes nothing.
func (r *trialRunner) landLateAttemptWrites(p int) {
	s := r.attempts
	if s == nil || len(s.late) == 0 {
		return
	}
	var due, keep []lateAttemptChange
	for _, l := range s.late {
		if l.at <= p {
			due = append(due, l)
		} else {
			keep = append(keep, l)
		}
	}
	s.late = keep
	for _, kind := range []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap} {
		var mine []lateAttemptChange
		for _, l := range due {
			if l.kind == kind {
				mine = append(mine, l)
			}
		}
		if s.reorder[kind] {
			slices.Reverse(mine)
		}
		for _, l := range mine {
			fn := s.applyWrite(kind, l.a)
			if l.delete {
				fn = applyDelete(l.a)
			}
			outcome := ""
			if err := s.change(kind, fn); err != nil {
				outcome = "refused"
			} else {
				s.lateLanded++
			}
			r.cluster.mu.Lock()
			r.cluster.event("", EvAttemptStoreLateLanded, fmt.Sprintf("%s delete=%v %s:%s", kind, l.delete, l.a.ID, l.a.Phase), outcome)
			r.cluster.mu.Unlock()
		}
	}
}

func (s *simAttemptStore) WriteAttempt(_ context.Context, kind controller.AttemptStoreKind, a controller.EmergencyAttempt) error {
	if _, seen := s.preparedPoll[a.ID]; !seen && a.Phase == controller.AttemptPhasePrepared {
		// Recorded at the first send, whatever its answer: a marker a
		// store holds was sent no earlier.
		s.preparedPoll[a.ID] = s.r.cluster.Poll()
	}
	if err := s.available(kind, true); err != nil {
		return err
	}
	if a.ID == "" || a.Candidate.Site == "" {
		return errors.New("emergency attempt marker without an id or candidate")
	}
	if s.delayed(kind) {
		return s.sendLate(kind, a, false)
	}
	if err := s.change(kind, s.applyWrite(kind, a)); err != nil {
		return err
	}
	s.writes++
	return nil
}

func (s *simAttemptStore) ReadAttempts(_ context.Context, kind controller.AttemptStoreKind) ([]controller.EmergencyAttempt, error) {
	if err := s.available(kind, false); err != nil {
		return nil, err
	}
	return s.decode(kind), nil
}

func (s *simAttemptStore) DeleteAttempt(_ context.Context, kind controller.AttemptStoreKind, a controller.EmergencyAttempt) error {
	if err := s.available(kind, true); err != nil {
		return err
	}
	if s.delayed(kind) {
		return s.sendLate(kind, a, true)
	}
	return s.change(kind, applyDelete(a))
}

// preparedFor reports whether a store holds a prepared marker naming site,
// and, when connID is not 0, the session connID (a marker that recorded no
// session names any).
func (s *simAttemptStore) preparedFor(site string, connID uint64) bool {
	for _, kind := range []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap} {
		for _, a := range s.decode(kind) {
			if a.Phase == controller.AttemptPhasePrepared && a.Candidate.Site == site &&
				(connID == 0 || a.Candidate.ConnID == 0 || a.Candidate.ConnID == connID) {
				return true
			}
		}
	}
	return false
}

// preparedForSession reports whether a store holds a prepared marker of
// the promotion that ran on session connID to site: the session, not only
// the site, names the episode (fix round 2, integration F10).
func (s *simAttemptStore) preparedForSession(site string, connID uint64) bool {
	if connID == 0 {
		return false
	}
	for _, kind := range []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap} {
		for _, a := range s.decode(kind) {
			if a.Phase == controller.AttemptPhasePrepared && a.Candidate.Site == site && a.Candidate.ConnID == connID {
				return true
			}
		}
	}
	return false
}

// preparedSince reports whether a store holds a prepared marker naming
// site whose attempt time is not before at (whole seconds, as the durable
// record keeps it): the marker of that promotion or a later one, whose
// resolution records a failover at least as recent (fix round 2,
// integration F10).
func (s *simAttemptStore) preparedSince(site string, at time.Time) bool {
	floor := at.UTC().Truncate(time.Second)
	for _, kind := range []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap} {
		for _, a := range s.decode(kind) {
			if a.Phase == controller.AttemptPhasePrepared && a.Candidate.Site == site && !a.AttemptAt.UTC().Truncate(time.Second).Before(floor) {
				return true
			}
		}
	}
	return false
}

// String summarises the stores for a violation's detail.
func (s *simAttemptStore) String() string {
	var b strings.Builder
	for _, kind := range []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap} {
		fmt.Fprintf(&b, "%s=[", kind)
		for i, a := range s.decode(kind) {
			if i > 0 {
				b.WriteString(" ")
			}
			fmt.Fprintf(&b, "%s:%s:%s:conn%d", a.ID, a.Phase, a.Candidate.Site, a.Candidate.ConnID)
		}
		b.WriteString("] ")
	}
	return strings.TrimSpace(b.String())
}

// wireAttemptStore wires the attempt store into a manager the harness built,
// as the runner's restore does after the failover record's: the store, a
// leader identity naming the process generation, and the restore of every
// marker the stores hold.
func (r *trialRunner) wireAttemptStore(tm *controller.TopologyManager) {
	s := r.attemptStore()
	c := r.cluster
	c.mu.Lock()
	c.attempt.healAt = r.trial.HealAt
	c.attempt.onClearSent = r.noteAttemptClearSent
	c.attempt.onLanded = r.noteAttemptLanded
	c.attempt.onDeath = func(down int) { r.pendingCrashDown = down }
	c.attempt.onIsolate = r.isolateSite
	c.mu.Unlock()
	r.attemptHooksWired = true
	tm.SetAttemptStore(s, fmt.Sprintf("sim-operator/%d", r.managerStarts))
	if err := tm.RestoreAttempts(context.Background()); err != nil {
		r.violations = append(r.violations, Violation{
			Invariant: "HarnessAttemptRestoreFailed",
			Poll:      c.Poll(),
			Detail:    fmt.Sprintf("the attempt markers could not be restored: %v", err),
		})
	}
}

// ---------------------------------------------------------------------------
// The MySQL side: session ids, the clears and their faults
// ---------------------------------------------------------------------------

// attemptSim is the cluster's attempt marker state (Cluster.attempt),
// guarded by c.mu.
type attemptSim struct {
	// conn is the last CONNECTION_ID() handed out. Ids are unique across
	// the trial, so an id never names a session of another incarnation.
	conn uint64
	// lose and hold are the armed OpLoseClearAnswer and OpHoldClear ops,
	// by site ("": any site).
	lose map[string]Op
	hold map[string]Op
	// held is each site's held clear (OpHoldClear that fired).
	held map[string]*heldClear
	// healAt ends every arm (Trial.HealAt).
	healAt int
	// The trial runner's hooks, called without c.mu: onClearSent before an
	// emergency promotion's clear is sent, onLanded when one left its site
	// writable, onDeath when a fault kills the operator process (the
	// replacement's delay in polls).
	onClearSent func(site string, connID uint64, kind EventKind)
	onLanded    func(site string, connID uint64, unread bool)
	onDeath     func(down int)
	// onIsolate cuts what op.Cut names of site for op.Down polls from the
	// next one (an OpHoldClear with Down).
	onIsolate func(site string, op Op)
	// now is the trial's clock, which every server's clock reads too (nil:
	// a harness that wired none; the servers' clocks then stand still).
	now func() time.Time
}

// simServerEpoch is the time a server reads when no clock is wired.
var simServerEpoch = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

// SetClockReader wires the trial's clock as every server's clock: the
// promotion snapshot's server time, and the deadline of a guarded clear.
func (c *Cluster) SetClockReader(now func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempt.now = now
}

// serverMicrosLocked is the servers' clock in Unix microseconds. Callers
// hold c.mu.
func (c *Cluster) serverMicrosLocked() int64 {
	if c.attempt.now == nil {
		return simServerEpoch.UnixMicro()
	}
	return c.attempt.now().UnixMicro()
}

// heldClear is a clear the server holds unexecuted (OpHoldClear).
type heldClear struct {
	site        string
	incarnation int
	connID      uint64
	kind        EventKind
	// releaseAt is the poll at whose start it applies.
	releaseAt int
	// issuedSeq and issuedEvidence are what the sender knew when it sent
	// the statement (GrantRecord.IssuedSeq, Evidence).
	issuedSeq      int
	issuedEvidence map[string]int
	// deadline is a guarded clear's (mysql.GuardedClearer), in the
	// server's Unix microseconds: released at or past it, the statement
	// leaves the flag as it is. 0: an unguarded clear.
	deadline int64
	// evaluated: the server computed the value before it stalled (an
	// OpHoldClear with Fenced, sent before its deadline). It installs it
	// at release whatever the deadline, and a KILL leaves it listed until
	// then (killed).
	evaluated bool
	killed    bool
	// ownHistory is an evaluated read_only clear's PromotedWithoutOwnTransactions
	// verdict, taken when the server evaluated it (ownHistoryViolationLocked):
	// the grant was decided then, on what the operator could know then, and
	// only installs at release. "" when it was sound.
	ownHistory string
}

func (a *attemptSim) arm(op Op) {
	switch op.Kind {
	case OpLoseClearAnswer:
		if a.lose == nil {
			a.lose = make(map[string]Op)
		}
		a.lose[op.Site] = op
	case OpHoldClear:
		if a.hold == nil {
			a.hold = make(map[string]Op)
		}
		a.hold[op.Site] = op
	}
}

// nextConnIDLocked hands out a session id. Callers hold c.mu.
func (c *Cluster) nextConnIDLocked() uint64 {
	c.attempt.conn++
	return c.attempt.conn
}

// simBootTime is the start time (Unix seconds) of a site's server
// incarnation: one hour apart, far outside mysql.SameBoot's tolerance.
func simBootTime(incarnation int) int64 {
	return time.Date(2029, 12, 1, 0, 0, 0, 0, time.UTC).Unix() + int64(incarnation)*3600
}

// takeArm returns the fault armed for an emergency promotion's clear kind
// on site, and disarms it; the zero Op when none is.
func (c *Cluster) takeAttemptArm(site string, kind EventKind) Op {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := &c.attempt
	if c.poll >= a.healAt {
		clear(a.lose)
		clear(a.hold)
		return Op{}
	}
	for _, arms := range []map[string]Op{a.hold, a.lose} {
		for _, key := range []string{site, ""} {
			if op, ok := arms[key]; ok && (op.K == 0) == (kind == EvSetSuperRO) {
				delete(arms, key)
				return op
			}
		}
	}
	return Op{}
}

// promotionClear reports whether a clear sent on s now is an emergency
// promotion's: the topology manager's, on a session that reset the
// candidate's replication (promote, failover.go).
func (s *simSession) promotionClear(ctx context.Context) bool {
	return s.resetSent && effectiveActor(actorFrom(ctx)) == ActorTM
}

// errClearHeld is what the operator sees of a clear the server holds: its
// read timed out.
var errClearHeld = errors.New("read tcp: i/o timeout (sim: the server holds the statement)")

// clearOnPromotion sends an emergency promotion's clear (kind) through send,
// under the armed fault, and tells the trial runner what it sent and what
// it left writable.
func (s *simSession) clearOnPromotion(ctx context.Context, kind EventKind, deadline int64, send func() error) error {
	c, site := s.m.c, s.m.s.name
	send = guardedSend(c, site, kind, deadline, send)
	c.mu.Lock()
	hooks := c.attempt
	c.mu.Unlock()
	if hooks.onClearSent != nil {
		hooks.onClearSent(site, s.connID, kind)
	}
	arm := c.takeAttemptArm(site, kind)
	var err error
	// unread: the operator did not read the answer of a clear that
	// applied, so its legacy line waits for the resolution's commit.
	unread := false
	switch arm.Kind {
	case OpHoldClear:
		if c.holdClear(s.m, s.connID, kind, arm.N, deadline, arm.Fenced) {
			s.broken = true
			if arm.Down > 0 && hooks.onIsolate != nil {
				hooks.onIsolate(site, arm)
			}
			return errClearHeld
		}
		err = s.note(send())
	case OpLoseClearAnswer:
		if arm.K != 2 && arm.N > 0 {
			// The clear applies and the process dies before its answer
			// arrives: the mid-Execute death of OpCrashOperatorMid
			// (appliedThenOperatorDied), on this statement.
			c.mu.Lock()
			prevCountdown, prevPreApply := c.crashCountdown, c.crashPreApply
			c.crashCountdown, c.crashPreApply = 0, false
			c.mu.Unlock()
			err = s.note(send())
			c.mu.Lock()
			died := c.operatorDead
			if !died && c.crashCountdown == 0 {
				// The statement did not reach the server: no death.
				c.crashCountdown, c.crashPreApply = prevCountdown, prevPreApply
			}
			if died {
				c.event(site, EvClearAnswerLost, string(kind)+" operatorDied", "")
				unread = true
			}
			c.mu.Unlock()
			if died && hooks.onDeath != nil {
				hooks.onDeath(arm.N - 1)
			}
			break
		}
		err = s.note(send())
		if err == nil {
			c.mu.Lock()
			if arm.K == 2 {
				// Acknowledged: the read that confirms it fails.
				if c.pinBreak == nil {
					c.pinBreak = make(map[string]int)
				}
				c.pinBreak[site] = 1
				c.event(site, EvClearAnswerLost, "confirmation", "")
			} else {
				s.broken = true
				c.event(site, EvClearAnswerLost, string(kind), "")
				err = errAmbiguous
				unread = true
			}
			c.mu.Unlock()
		}
	default:
		err = s.note(send())
	}
	if hooks.onLanded != nil && c.writable(site) {
		hooks.onLanded(site, s.connID, unread)
	}
	return err
}

// siteIsolation is a held clear's cut (OpHoldClear with Down): what cut
// names, of site, from the start of poll from until the start of poll
// until.
type siteIsolation struct {
	site        string
	cut         HoldCut
	from, until int
	applied     bool
}

// isolateSite schedules op's cut of site for op.Down polls from the next
// poll. Called from a poll, without c.mu.
func (r *trialRunner) isolateSite(site string, op Op) {
	p := r.cluster.Poll() + 1
	if p >= r.trial.HealAt {
		return
	}
	r.isolations = append(r.isolations, siteIsolation{site: site, cut: op.Cut, from: p, until: min(p+op.Down, r.trial.HealAt)})
}

// driveIsolations applies and ends the scheduled cuts at the start of
// poll p, before the poll's data-plane tick. Heal-all ends them too
// (healIsolations).
//
// A whole-site cut holds causes of its own on the site's operator link
// (opLinkIsolation) and on both directions of every pair link with it
// (dirLinkIsolation), and releases only those when it ends: an ordinary
// partition that heals while the isolation stands does not reconnect the
// site, and the isolation's end does not heal an ordinary partition that
// still stands (review 4, codex verify F9). The sidecar cuts are read
// from the applied isolations (isolatedBy) by the sidecar's transport and
// tick, apart from the ghost's sidecar cut (sidecarOpCut).
func (r *trialRunner) driveIsolations(p int) {
	touched := map[string]bool{}
	kept := r.isolations[:0]
	for _, iso := range r.isolations {
		if !iso.applied && p >= iso.from && p < iso.until {
			iso.applied = true
			touched[iso.site] = true
			r.isolationEvent(iso, EvSiteIsolated)
		}
		if p >= iso.until {
			if iso.applied {
				touched[iso.site] = true
				r.isolationEvent(iso, EvSiteIsolationEnded)
			}
			continue
		}
		kept = append(kept, iso)
	}
	r.isolations = kept
	r.applyIsolationCauses(touched)
}

// healIsolations ends every scheduled cut (heal-all).
func (r *trialRunner) healIsolations() {
	touched := map[string]bool{}
	for _, iso := range r.isolations {
		if iso.applied {
			touched[iso.site] = true
			r.isolationEvent(iso, EvSiteIsolationEnded)
		}
	}
	r.isolations = nil
	r.applyIsolationCauses(touched)
}

// isolationEvent records a cut's start or end.
func (r *trialRunner) isolationEvent(iso siteIsolation, kind EventKind) {
	outcome := ""
	if iso.cut != holdCutSite {
		outcome = iso.cut.String()
	}
	r.cluster.mu.Lock()
	r.cluster.event(iso.site, kind, fmt.Sprintf("until=p%03d", iso.until), outcome)
	r.cluster.mu.Unlock()
}

// applyIsolationCauses sets the whole-site cuts' link causes of the sites
// touched from the isolations that stand now.
func (r *trialRunner) applyIsolationCauses(touched map[string]bool) {
	for _, site := range r.trial.SiteNames {
		if !touched[site] {
			continue
		}
		whole := r.isolatedBy(site, holdCutSite)
		r.cluster.SetOperatorLinkCause(site, opLinkIsolation, whole)
		for _, o := range r.trial.SiteNames {
			if o != site {
				r.cluster.SetPairLinkCause(site, o, dirLinkIsolation, whole || r.isolatedBy(o, holdCutSite))
			}
		}
	}
}

// isolatedBy reports whether an applied cut of kind cut of site stands.
func (r *trialRunner) isolatedBy(site string, cut HoldCut) bool {
	return slices.ContainsFunc(r.isolations, func(iso siteIsolation) bool {
		return iso.applied && iso.site == site && iso.cut == cut
	})
}

// sidecarStopped reports whether site's sidecar container is down while
// its mysqld runs (holdCutSidecarStopped).
func (r *trialRunner) sidecarStopped(site string) bool {
	return r.isolatedBy(site, holdCutSidecarStopped)
}

// writable reports whether site is up with read_only=OFF.
func (c *Cluster) writable(site string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	return !s.crashed && !s.readOnly
}

// holdClear makes the server hold the clear kind sent on the session connID
// of m's incarnation, until the start of the delay+1th poll from now. It
// reports false when the statement does not reach the server (it is then
// sent as usual and fails).
func (c *Cluster) holdClear(m *simChecker, connID uint64, kind EventKind, delay int, deadline int64, evaluated bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.reachableLocked() != nil {
		return false
	}
	if c.attempt.held == nil {
		c.attempt.held = make(map[string]*heldClear)
	}
	// A guarded clear that reaches the server past its deadline evaluates
	// to the flag's own value: there is nothing to install.
	evaluated = evaluated && (deadline <= 0 || c.serverMicrosLocked() < deadline)
	h := &heldClear{
		site: m.s.name, incarnation: m.s.incarnation, connID: connID, kind: kind, releaseAt: c.poll + 1 + delay,
		issuedSeq: c.seq, issuedEvidence: maps.Clone(c.writableEvidence), deadline: deadline, evaluated: evaluated,
	}
	if evaluated && kind == EvSetRO {
		h.ownHistory = c.ownHistoryViolationLocked(m.s, !m.s.readOnly)
	}
	c.attempt.held[m.s.name] = h
	detail := fmt.Sprintf("%s conn=%d", kind, connID)
	if evaluated {
		detail += " evaluated"
	}
	c.event(m.s.name, EvClearHeld, detail, "")
	return true
}

// releaseHeldClears applies, at the start of poll p, every held clear due
// then (OpHoldClear) whose session was not killed and whose server did not
// restart. The trial runner calls it before the poll's data-plane tick.
func (c *Cluster) releaseHeldClears(p int) {
	c.mu.Lock()
	var due []string
	for site, h := range c.attempt.held {
		if h.releaseAt <= p {
			due = append(due, site)
		}
	}
	c.mu.Unlock()
	sort.Strings(due)
	for _, site := range due {
		c.releaseHeldClear(site)
	}
}

// releaseHeldClear applies site's held clear, unless the server restarted
// since.
func (c *Cluster) releaseHeldClear(site string) {
	c.mu.Lock()
	h := c.attempt.held[site]
	delete(c.attempt.held, site)
	if h == nil {
		c.mu.Unlock()
		return
	}
	s := c.byName[site]
	if s.crashed || s.incarnation != h.incarnation {
		c.event(site, EvHeldClearReleased, fmt.Sprintf("%s conn=%d", h.kind, h.connID), "serverRestarted")
		c.mu.Unlock()
		return
	}
	if !h.evaluated && h.deadline > 0 && c.serverMicrosLocked() >= h.deadline {
		// The server computes the guarded value when it runs the
		// statement: past the deadline it sets the flag to itself.
		c.event(site, EvHeldClearReleased, fmt.Sprintf("%s conn=%d", h.kind, h.connID), "pastDeadline")
		c.mu.Unlock()
		return
	}
	m := &simChecker{c: c, s: s, pinned: true, pinInc: h.incarnation}
	before := m.observeLocked()
	c.stmtIssuedSeq, c.stmtIssuedEvidence = h.issuedSeq, h.issuedEvidence
	c.stmtLate = h.evaluated
	defer func() { c.stmtLate = false }()
	switch h.kind {
	case EvSetSuperRO:
		s.superReadOnly = false
	case EvSetRO:
		if h.evaluated {
			if h.ownHistory != "" {
				c.violate("PromotedWithoutOwnTransactions", h.ownHistory)
			}
		} else {
			c.checkOwnHistoryAtGrantLocked(s, !s.readOnly)
		}
		c.noteGrantLocked(s, EvSetRO, ActorTM, !s.readOnly)
		s.readOnly = false
		s.superReadOnly = false
	}
	c.event(site, EvHeldClearReleased, fmt.Sprintf("%s conn=%d", h.kind, h.connID), "")
	e := c.eventBy(site, h.kind, "on=false", "", ActorTM)
	m.notifyLocked(e, before)
	landed := !s.readOnly
	onLanded := c.attempt.onLanded
	c.mu.Unlock()
	if landed && onLanded != nil {
		onLanded(site, h.connID, true)
	}
}

// heldListedLocked reports whether session id of m's server is held. Callers
// hold c.mu.
func (c *Cluster) heldListedLocked(m *simChecker, id uint64) bool {
	h := c.attempt.held[m.s.name]
	return h != nil && h.connID == id && h.incarnation == m.s.incarnation
}

var (
	_ mysql.PromotionSnapshotReader = (*simSession)(nil)
	_ mysql.SessionIdentityReader   = (*simSession)(nil)
	_ mysql.ConnectionLister        = (*simSession)(nil)
	_ mysql.ConnectionKiller        = (*simSession)(nil)
	_ mysql.GuardedClearer          = (*simSession)(nil)
	_ mysql.FenceSession            = (*simSession)(nil)
	_ mysql.PromotionTagVerifier    = (*simSession)(nil)
)

// EvGuardedClearExpired is a guarded clear the server ran at or past its
// deadline: it changed nothing.
const EvGuardedClearExpired EventKind = "guardedClearExpired"

// guardedSend wraps a clear's send with its deadline (0: none): the server
// reads its clock when it runs the statement, and past the deadline the
// statement sets the flag to its own value.
func guardedSend(c *Cluster, site string, kind EventKind, deadline int64, send func() error) func() error {
	if deadline <= 0 {
		return send
	}
	return func() error {
		c.mu.Lock()
		expired := c.serverMicrosLocked() >= deadline
		if expired {
			c.event(site, EvGuardedClearExpired, string(kind), "")
		}
		c.mu.Unlock()
		if expired {
			return nil
		}
		return send()
	}
}

// ClearSuperReadOnlyBefore is SET GLOBAL super_read_only = IF(now < D, 0,
// @@global.super_read_only).
func (s *simSession) ClearSuperReadOnlyBefore(ctx context.Context, deadline int64) error {
	return s.guardedClear(ctx, EvSetSuperRO, deadline, func() error { return s.m.SetSuperReadOnly(ctx, false) })
}

// ClearReadOnlyBefore is SET GLOBAL read_only = IF(now < D, 0,
// @@global.read_only).
func (s *simSession) ClearReadOnlyBefore(ctx context.Context, deadline int64) error {
	return s.guardedClear(ctx, EvSetRO, deadline, func() error { return s.m.SetReadOnly(ctx, false) })
}

func (s *simSession) guardedClear(ctx context.Context, kind EventKind, deadline int64, send func() error) error {
	if deadline <= 0 {
		return fmt.Errorf("guarded clear without a deadline")
	}
	if err := s.open(); err != nil {
		return err
	}
	if s.promotionClear(ctx) {
		return s.clearOnPromotion(ctx, kind, deadline, send)
	}
	return s.note(guardedSend(s.m.c, s.m.s.name, kind, deadline, send)())
}

// ReadFenceState reads the pinned server's flags and its running rotation.
func (s *simSession) ReadFenceState(context.Context) (mysql.FenceState, error) {
	if err := s.open(); err != nil {
		return mysql.FenceState{}, err
	}
	m := s.m
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return mysql.FenceState{}, s.note(err)
	}
	if !m.s.readOnly {
		m.c.noteWritableEvidenceLocked(m.s.name)
	}
	st := mysql.FenceState{ServerUUID: m.s.serverUUID, ReadOnly: m.s.readOnly, SuperReadOnly: m.s.superReadOnly}
	if m.s.keyRotating {
		st.Rotations = []uint64{simRotationSession}
	}
	return st, nil
}

// RaiseSuperReadOnly is the operator's fence write on a pinned session.
// Behind a running rotation it times out with 1205, as MySQL's bounded
// lock wait does; one sent to a read-only server that rotates is the write
// mysql.RunFence exists to withhold (FenceWriteBehindRotation).
func (s *simSession) RaiseSuperReadOnly(ctx context.Context) error {
	if err := s.open(); err != nil {
		return err
	}
	m := s.m
	m.c.mu.Lock()
	if m.reachableLocked() == nil && m.s.keyRotating {
		if m.s.readOnly {
			m.c.violate("FenceWriteBehindRotation", fmt.Sprintf("operator fence write (pinned session) on %s, read_only=ON, while a master key rotation runs there", m.s.name))
		}
		m.c.eventBy(m.s.name, EvSidecarFenceDeferred, fmt.Sprintf("readOnly=%v", m.s.readOnly), "timedOut", actorFrom(ctx))
		m.c.mu.Unlock()
		return &mysqldriver.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}
	}
	m.c.mu.Unlock()
	return s.note(s.m.SetSuperReadOnly(ctx, true))
}

// ReadSuperReadOnly reads @@global.super_read_only on the pinned session.
func (s *simSession) ReadSuperReadOnly(ctx context.Context) (bool, error) {
	return s.CheckSuperReadOnly(ctx)
}

// Discard: the model keeps no session variables to hand back to a pool.
func (s *simSession) Discard() {}

// ReadPromotionSnapshot reads the pinned server's GTID snapshot with the
// session's id, the server's boot time and its pod, in one statement.
func (s *simSession) ReadPromotionSnapshot(context.Context) (mysql.GTIDSnapshot, error) {
	if err := s.open(); err != nil {
		return mysql.GTIDSnapshot{}, err
	}
	m := s.m
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return mysql.GTIDSnapshot{}, s.note(err)
	}
	return mysql.GTIDSnapshot{
		ServerUUID: m.s.serverUUID, GtidExecuted: m.s.executed.String(),
		ConnectionID: s.connID, BootTime: simBootTime(m.pinInc), Hostname: podHostname(m.s),
		ServerTimeMicros: m.c.serverMicrosLocked(),
	}, nil
}

// ReadSessionIdentity reads the pinned server's identity and the session's
// id.
func (s *simSession) ReadSessionIdentity(context.Context) (mysql.SessionIdentity, error) {
	if err := s.open(); err != nil {
		return mysql.SessionIdentity{}, err
	}
	m := s.m
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return mysql.SessionIdentity{}, s.note(err)
	}
	return mysql.SessionIdentity{
		ServerUUID: m.s.serverUUID, Hostname: podHostname(m.s),
		BootTime: simBootTime(m.pinInc), ConnectionID: s.connID, ServerTimeMicros: m.c.serverMicrosLocked(),
	}, nil
}

// VerifyPromotionTag reads whether the pinned server lists the session by
// the promotion's program_name. The model's servers keep every session's
// tag (the simulated sidecars find the promotion sessions by it,
// simFencer.EndPromotionSessions), so a reachable server answers
// discoverable. The read takes no OpBreakPinnedSession break: a break
// lands on the promotion's statements that change the candidate, as the
// schedules were built for (a break here would only hold the attempt).
func (s *simSession) VerifyPromotionTag(context.Context) (mysql.PromotionDiscoverability, error) {
	if s.closed {
		return mysql.PromotionDiscoverability{}, errSessionClosed
	}
	if s.broken {
		return mysql.PromotionDiscoverability{}, errSessionLost
	}
	m := s.m
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return mysql.PromotionDiscoverability{}, s.note(err)
	}
	return mysql.PromotionDiscoverability{Discoverable: true, ProgramName: mysql.ProgramNamePromotion}, nil
}

// ConnectionListed reports whether session id is in the pinned server's
// process list. The model lists only a session whose clear the server
// holds (OpHoldClear): every other session the operator could ask about
// (the promotion's, closed when promote returned) has ended.
func (s *simSession) ConnectionListed(_ context.Context, id uint64) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	m := s.m
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return false, s.note(err)
	}
	return m.c.heldListedLocked(m, id), nil
}

// KillConnection ends session id of the pinned server: a held clear is
// dropped unexecuted.
func (s *simSession) KillConnection(ctx context.Context, id uint64) error {
	if err := s.open(); err != nil {
		return err
	}
	m := s.m
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	if err := m.reachableLocked(); err != nil {
		return s.note(err)
	}
	outcome := ""
	if m.c.heldListedLocked(m, id) {
		if h := m.c.attempt.held[m.s.name]; h.evaluated {
			// It installs the value it evaluated before the session
			// ends: listed until its release.
			h.killed = true
			outcome = "killedInstalling"
		} else {
			delete(m.c.attempt.held, m.s.name)
			outcome = "killed"
		}
	}
	m.c.eventBy(m.s.name, EvKillConnection, fmt.Sprintf("id=%d", id), outcome, actorFrom(ctx))
	return nil
}

// ---------------------------------------------------------------------------
// Invariants
// ---------------------------------------------------------------------------

// promotionUnrecordedPolls bounds how long a site an emergency promotion
// made writable may stay the only writable site while neither a failover
// record nor an attempt marker names it. The commit and the resolution
// record it in the poll that learns it landed; the bound leaves slack for
// a resolution that runs at the next poll.
const promotionUnrecordedPolls = 3

// attemptEpisode is a site's writable period that an emergency promotion's
// clear began.
type attemptEpisode struct {
	connID uint64
	// since is the start of the poll in which the promotion sent its
	// clear: its attempt's event time (attemptAt) is not earlier.
	since time.Time
	// unnamed counts the consecutive polls in which the site was the only
	// writable site and nothing named it.
	unnamed int
	// events are the failover record events naming the site seen since.
	events  map[string]bool
	flagged map[string]bool
}

// noteAttemptClearSent is called before an emergency promotion's clear is
// sent: ClearWithoutDurableMarker, zero tolerance. The clears may be sent
// only while a store holds a prepared marker naming the candidate and the
// promotion's session (D2 = B).
func (r *trialRunner) noteAttemptClearSent(site string, connID uint64, kind EventKind) {
	s := r.attemptStore()
	if _, ok := s.sentAt[connID]; !ok {
		s.sentAt[connID] = r.pollStartAt
	}
	s.clearPoll[site] = r.cluster.Poll()
	if s.preparedFor(site, connID) {
		return
	}
	r.violations = append(r.violations, Violation{
		Invariant: "ClearWithoutDurableMarker",
		Poll:      r.cluster.Poll(),
		Detail: fmt.Sprintf("an emergency promotion sent %s on=false to %s on session %d while no store held a prepared attempt marker naming it (%s)",
			kind, site, connID, s),
	})
}

// noteAttemptLanded starts site's episode: an emergency promotion's clear
// on session connID left it writable.
func (r *trialRunner) noteAttemptLanded(site string, connID uint64, unread bool) {
	s := r.attemptStore()
	lg := &landedGrant{poll: r.cluster.Poll(), seq: -1, unread: unread}
	for _, g := range r.cluster.PollGrants() {
		if g.Site == site && g.Kind == EvSetRO && (g.Actor == "" || g.Actor == ActorTM) {
			lg.seq = g.Seq
		}
	}
	// Both clears of one promotion report here, in one poll. The answer
	// the operator did not read is the promotion's (the first clear's
	// answer was read only when a second clear followed it), so an unread
	// answer of either clear makes the poll's landing unread; the grant is
	// the clear that made the site writable, if one did. A site already
	// writable is granted nothing, and its read super_read_only clear must
	// not hide the unread read_only clear after it: checkPoll would count
	// the promotion and armUnreadAttempts again (seed 33833).
	if prev := s.landed[site]; prev != nil && prev.poll == lg.poll {
		lg.unread = lg.unread || prev.unread
		if lg.seq < 0 {
			lg.seq = prev.seq
		}
		lg.legacy = prev.legacy
	}
	s.landed[site] = lg
	since, ok := s.sentAt[connID]
	if !ok {
		since = r.pollStartAt
	}
	if unread {
		r.noteUnreadGrant(site, connID, lg.poll, since)
	}
	if ep := s.episodes[site]; ep != nil && ep.connID == connID {
		return
	}
	s.episodes[site] = &attemptEpisode{connID: connID, since: since, events: map[string]bool{}, flagged: map[string]bool{}}
}

// attemptRecordEvents are the failover record events the operator holds
// now: the running process's in-memory record and the durable copies (the
// out-of-band record and the status copy).
func (r *trialRunner) attemptRecordEvents() []controller.FailoverRecord {
	var out []controller.FailoverRecord
	if r.tm != nil && !r.cluster.OperatorDead() {
		if rec, ok := r.tm.FailoverRecordForSim(); ok {
			out = append(out, rec)
		}
	}
	if f := r.persistedFailover; f != nil {
		out = append(out, *f)
	}
	if p := r.persisted; p != nil {
		out = append(out, controller.FailoverRecord{LastFailover: p.LastFailover, LastFailoverTarget: p.LastFailoverTarget})
	}
	return out
}

// checkAttemptInvariants runs the per-poll attempt invariants on every
// site an emergency promotion made writable, until it is not writable any
// more:
//
//   - PromotionUnrecorded: the site stays the only writable site for more
//     than promotionUnrecordedPolls polls while neither a failover record
//     (the operator's in memory, or a durable copy) nor an attempt marker
//     names it: the promotion was forgotten.
//   - PromotionRecordedTwice: two failover record events name the site
//     since the promotion sent its clear: one promotion recorded as two
//     failovers.
func (r *trialRunner) checkAttemptInvariants(p int) {
	s := r.attempts
	if s == nil {
		return
	}
	r.settleLateLegacyNotes(p)
	if len(s.episodes) == 0 {
		return
	}
	truth := r.cluster.Truth()
	var writable []string
	byName := map[string]SiteTruth{}
	for _, t := range truth {
		byName[t.Name] = t
		if t.Writable() {
			writable = append(writable, t.Name)
		}
	}
	records := r.attemptRecordEvents()
	sites := slices.Sorted(maps.Keys(s.episodes))
	for _, site := range sites {
		ep := s.episodes[site]
		if !byName[site].Writable() {
			delete(s.episodes, site)
			continue
		}
		// Only a record of this episode names it: one at or after the
		// poll its clear was sent in. An older record of the same site is
		// an earlier promotion's (fix round 2, integration F10).
		named := false
		for _, rec := range records {
			if rec.LastFailoverTarget != site {
				continue
			}
			at := rec.LastFailover.UTC().Truncate(time.Second)
			if at.Before(ep.since.UTC().Truncate(time.Second)) {
				continue
			}
			named = true
			ep.events[at.Format(time.RFC3339)] = true
		}
		if len(ep.events) > 1 && !ep.flagged["twice"] {
			ep.flagged["twice"] = true
			keys := slices.Sorted(maps.Keys(ep.events))
			r.violations = append(r.violations, Violation{
				Invariant: "PromotionRecordedTwice",
				Poll:      p,
				Detail:    fmt.Sprintf("the emergency promotion of %s (session %d) is recorded as %d failovers: %s", site, ep.connID, len(keys), strings.Join(keys, ", ")),
			})
		}
		if len(writable) != 1 || writable[0] != site || named || s.preparedForSession(site, ep.connID) {
			ep.unnamed = 0
			continue
		}
		ep.unnamed++
		if ep.unnamed > promotionUnrecordedPolls && !ep.flagged["unrecorded"] {
			ep.flagged["unrecorded"] = true
			r.violations = append(r.violations, Violation{
				Invariant: "PromotionUnrecorded",
				Poll:      p,
				Detail: fmt.Sprintf("%s, made writable by an emergency promotion (session %d), has been the only writable site for %d polls while no failover record or attempt marker names it (records %s; markers %s)",
					site, ep.connID, ep.unnamed, describeRecords(records), s),
			})
		}
	}
}

// unreadArm is an unread emergency promotion grant (answerUnread) counted
// as a promotion for the anti-flap bookkeeping, and the bookkeeping it
// replaced (armUnreadAttempts).
type unreadArm struct {
	id, site string
	poll     int
	at       time.Time
	armed    bool
	// The anti-flap bookkeeping before the arm, restored by a disarm.
	prevTarget, prevPromoted  string
	prevAt                    time.Time
	prevDropped, prevReplaced bool
	prevRestarts              int
}

// attemptResolution is a resolution's log line (resolvedSignal), taken by
// the trial's log tap (legacyGrantTap) while an unread grant waits.
type attemptResolution struct {
	id, outcome string
}

// attemptResolvedMsg is resolvedSignal's log message.
const attemptResolvedMsg = "emergency promotion attempt resolved"

func (n *legacyGrantNotes) addResolution(res attemptResolution) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.resolutions = append(n.resolutions, res)
}

func (n *legacyGrantNotes) takeResolutions() []attemptResolution {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.resolutions
	n.resolutions = nil
	return out
}

// noteUnreadGrant queues the unread grant of the attempt whose prepared
// marker names site and session connID for armUnreadAttempts, and has the
// log tap keep the resolutions from now on.
func (r *trialRunner) noteUnreadGrant(site string, connID uint64, poll int, since time.Time) {
	s := r.attemptStore()
	id := ""
	for _, kind := range []controller.AttemptStoreKind{controller.AttemptStoreAnnotation, controller.AttemptStoreConfigMap} {
		for _, a := range s.decode(kind) {
			if a.Phase == controller.AttemptPhasePrepared && a.Candidate.Site == site && a.Candidate.ConnID == connID {
				id = a.ID
			}
		}
	}
	if id == "" {
		return // no prepared marker: ClearWithoutDurableMarker has fired
	}
	for _, u := range s.unread {
		if u.id == id {
			return
		}
	}
	s.unread = append(s.unread, &unreadArm{id: id, site: site, poll: poll, at: since})
	if r.legacyNotes != nil {
		r.legacyNotes.wantResolutions.Store(true)
	}
}

// armUnreadAttempts keeps the anti-flap bookkeeping (CooldownViolated,
// AntiFlapStateLost) of the unread grants as production keeps its
// cooldown. checkPoll does not count such a grant (answerUnread): it is
// counted here, at its grant's poll and as of its attempt, from the poll it
// lands in, because an unresolved attempt stamps the cooldown from its
// attemptAt. A resolution that finds the attempt landed records it, and it
// stays counted once. One that finds it notLanded, notSent, superseded or
// stale disarms it: the bookkeeping it replaced is restored, and its poll
// leaves the promotions unless a later promotion came while it was
// unresolved, which is judged against it. Called after checkPoll's restart
// bookkeeping.
func (r *trialRunner) armUnreadAttempts() {
	s := r.attempts
	if s == nil || len(s.unread) == 0 {
		return
	}
	for _, u := range s.unread {
		if u.armed {
			continue
		}
		u.armed = true
		u.prevTarget, u.prevPromoted, u.prevAt = r.currentTarget, r.lastPromotionTarget, r.lastPromotionAt
		u.prevDropped, u.prevReplaced, u.prevRestarts = r.statusDroppedPromotion, r.replacedBeforeRecord, r.promotionRestarts
		r.promotionPolls = append(r.promotionPolls, u.poll)
		r.promotionSpans = append(r.promotionSpans, clockSpan{start: u.at, end: u.at.Add(simPollInterval)})
		if r.pl != nil {
			r.promotionActors = append(r.promotionActors, ActorTM)
			r.promotionRuns = append(r.promotionRuns, "")
		}
		r.armPromotion(u.site, u.at)
	}
	if r.legacyNotes == nil {
		return
	}
	for _, res := range r.legacyNotes.takeResolutions() {
		i := slices.IndexFunc(s.unread, func(u *unreadArm) bool { return u.id == res.id })
		if i < 0 {
			continue
		}
		u := s.unread[i]
		switch controller.AttemptOutcome(res.outcome) {
		case controller.AttemptLanded:
			s.unread = slices.Delete(s.unread, i, i+1)
		case controller.AttemptNotLanded, controller.AttemptNotSent, controller.AttemptSuperseded, controller.AttemptStale:
			s.unread = slices.Delete(s.unread, i, i+1)
			r.disarmUnread(u)
		}
	}
}

// disarmUnread undoes u's arm: the resolution found its attempt did not
// promote.
func (r *trialRunner) disarmUnread(u *unreadArm) {
	// A restart since the arm cleared currentTarget (the new process
	// knows only what it rehydrated), so the arm is recognised by the last
	// promotion's target and time, which no restart clears (seed 37761).
	if r.lastPromotionTarget == u.site && r.lastPromotionAt.Equal(u.at) {
		if r.currentTarget == u.site {
			r.currentTarget = u.prevTarget
		}
		r.lastPromotionTarget, r.lastPromotionAt = u.prevPromoted, u.prevAt
		r.statusDroppedPromotion, r.replacedBeforeRecord, r.promotionRestarts = u.prevDropped, u.prevReplaced, u.prevRestarts
	}
	// The arm's poll leaves the promotions when no promotion came while
	// it was unresolved: every later one is of the resolution's poll,
	// where production resolves the markers before it decides anything
	// (seed 403691: the candidate crashed back to read-only at its
	// watermark and was promoted again right after the resolution).
	resPoll := r.cluster.Poll()
	n := len(r.promotionPolls)
	for i := n - 1; i >= 0; i-- {
		if r.promotionPolls[i] == u.poll && i < len(r.promotionSpans) && r.promotionSpans[i].start.Equal(u.at) {
			r.promotionPolls = slices.Delete(r.promotionPolls, i, i+1)
			r.promotionSpans = slices.Delete(r.promotionSpans, i, i+1)
			if r.pl != nil && len(r.promotionActors) == n {
				r.promotionActors = slices.Delete(r.promotionActors, i, i+1)
				r.promotionRuns = slices.Delete(r.promotionRuns, i, i+1)
			}
			break
		}
		if r.promotionPolls[i] < resPoll {
			break // a promotion while it was unresolved: judged against it
		}
	}
}

// describeRecords renders failover records for a violation's detail.
func describeRecords(recs []controller.FailoverRecord) string {
	parts := make([]string, 0, len(recs))
	for _, rec := range recs {
		parts = append(parts, fmt.Sprintf("%s@%s", rec.LastFailoverTarget, rec.LastFailover.UTC().Format(time.RFC3339)))
	}
	sort.Strings(parts)
	return "[" + strings.Join(parts, " ") + "]"
}

// promotionSessionLanded reports whether a promotion that promotionTarget
// found on site in poll p is one: a clear sent on the session that reset
// the candidate's replication (simSession.promotionClear) left it
// writable in p. promotionTarget pairs a replication reset with any
// read_only=OFF of the site in the poll, so without this a promotion whose
// clear did not land, resolved not landed in the same poll (a cross-site
// retry polls again at once), followed by the primary re-assert's lift of
// the same site, counted as a promotion the re-assert never records (seed
// 351839, AntiFlapStateLost). Trials without the attempt hooks keep the
// event pairing.
func (r *trialRunner) promotionSessionLanded(site string, p int) bool {
	if !r.attemptHooksWired || r.attempts == nil {
		return true
	}
	lg := r.attempts.landed[site]
	return lg != nil && lg.poll == p
}

// answerUnread reports whether site's grant of poll p is an emergency
// promotion's clear whose answer the operator never read: labelLegacyGrants
// labels it from the poll's `initiating failover` line, as the grant of a
// process that died (pathAnswerUnread).
func (r *trialRunner) answerUnread(site string, p int) bool {
	if r.attempts == nil {
		return false
	}
	lg := r.attempts.landed[site]
	return lg != nil && lg.poll == p && lg.unread
}

// pathAnswerUnread labels a legacy grant whose clear's answer the operator
// never read: a live process logs its legacy line only when a later
// resolution commits the promotion (labelLegacyGrants).
const pathAnswerUnread = "unlogged: the clear's answer was not read"

// settleLateLegacyNotes takes the legacy lines (grants.go) the operator
// logged this poll for a grant an emergency promotion made in an earlier
// poll: a promotion whose answer was lost is committed by a later poll's
// resolution (or by the process that restarted), and the commit logs the
// line then (commitEmergencyPromotion's noteLegacyGrant). Such a line labels
// that earlier grant, not one of this poll, so labelLegacyGrants, which
// runs later in the poll and pairs lines with this poll's grants, does not
// see it. Every other line is left to it.
func (r *trialRunner) settleLateLegacyNotes(p int) {
	s := r.attempts
	if r.legacyNotes == nil || len(s.clearPoll) == 0 {
		return
	}
	notes := r.legacyNotes.take()
	if len(notes) == 0 {
		return
	}
	grantsNow := r.cluster.PollGrants()
	for _, n := range notes {
		cp, sent := s.clearPoll[n.candidate]
		late := !n.initiating && !n.demoting && sent && cp < p &&
			!slices.ContainsFunc(grantsNow, func(g GrantRecord) bool { return g.Site == n.candidate })
		if !late {
			r.legacyNotes.add(n)
			continue
		}
		// The resolution found the candidate landed. When no clear of the
		// attempt made it writable (the candidate restarted writable, or
		// took writes and was fenced again: spec step 5), there is no
		// grant to label.
		lg := s.landed[n.candidate]
		if lg == nil || lg.poll < cp || lg.seq < 0 {
			continue
		}
		if lg.legacy == nil {
			lg.legacy = make(map[string]string)
		}
		lg.legacy[n.oldPrimary] = n.path
		r.cluster.labelGrant(n.candidate, lg.seq, grantPathLegacy, maps.Clone(lg.legacy))
		r.labelDeferredGrant(n.candidate, lg.seq, grantPathLegacy, maps.Clone(lg.legacy))
	}
}
