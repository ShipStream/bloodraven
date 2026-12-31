package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Fixed review 3, finding 1: a spec edit replaces the topology manager while
// an ordered update's handoff runs on the retired one. The successor
// inherits the gate and its holds; the retired manager records the
// promotion. The successor's polls must not end the promotion-owned hold of
// the fenced source, nor name that source active, before a poll observes
// the target: the successor takes the pending promotion too
// (adoptRecordedPromotion), and the hold lapses on its own promotion's
// expiry, not on the polling manager's pending promotion.

// retiredHandoff runs a handoff from dc1 to dc2 on a retired manager whose
// successor already polled dc1 writable before the fence, and returns the
// successor and its servers. dc2 was primary before, on a pod since
// replaced: the successor must name the pod the promotion's confirmation
// read named (V8), not that one.
func retiredHandoff(t *testing.T) (next *TopologyManager, nsite0, nsite1 *mockMySQL) {
	t.Helper()
	prev, uc, _, _ := handoffTM(t)
	pollN(prev, 3)
	next, _, nsite0, nsite1 = handoffTM(t)
	pollN(next, 3) // the successor read dc1 writable before the fence
	next.mu.Lock()
	next.getSite("dc2").writablePod = "mysql-dc2-old"
	next.mu.Unlock()
	next.inheritFenceGate(prev)
	prev.retire()
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, prev, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	if !next.heldSite("dc1") {
		t.Fatal("setup: the successor did not inherit the hold on dc1")
	}
	return next, nsite0, nsite1
}

// agePromotion moves tm's pending promotion, and the promotion-owned holds
// of its fence gate, d into the past.
func agePromotion(tm *TopologyManager, d time.Duration) {
	tm.mu.Lock()
	if !tm.promotedAt.IsZero() {
		tm.promotedAt = tm.promotedAt.Add(-d)
	}
	tm.mu.Unlock()
	h := tm.fenceHolder()
	h.fence.mu.Lock()
	defer h.fence.mu.Unlock()
	for _, cur := range h.fence.holds {
		if cur.owner == holdOwnerPromotion {
			cur.promotionExpires = cur.promotionExpires.Add(-d)
		}
	}
}

// failSite makes m's probes fail, as a pod being replaced does.
func failSite(m *mockMySQL) {
	m.mu.Lock()
	m.err = errors.New("dial tcp: connection refused")
	m.mu.Unlock()
}

// requireSourceDemotedTargetNamed checks the answers of a window in which a
// handoff from dc1 to dc2 is recorded and no poll has observed dc2: dc1 is
// demoted and its safety net cannot clear, and dc2's sidecar is told dc2.
func requireSourceDemotedTargetNamed(t *testing.T, tm *TopologyManager, when string) {
	t.Helper()
	a := startupAsk(tm, "dc1", "mysql-dc1-old")
	if safetyNetClears(a, "dc1", "mysql-dc1-old") {
		t.Fatalf("%s: dc1's startup request is answered %+v: its safety net clears while dc2 is writable", when, a)
	}
	if _, member := a.DemotionOf("dc1"); !member {
		t.Fatalf("%s: dc1 is not demoted before a poll observed dc2 active: %+v", when, a)
	}
	b := askAs(tm, "dc2", "mysql-dc2-new")
	if b.ActiveSite != "dc2" || !sidecar.PodMatches(b.ActivePod, "mysql-dc2-new") {
		t.Fatalf("%s: the new primary's sidecar is answered %+v, want dc2 named active on its pod (or none): it fences on the mismatch", when, b)
	}
	if _, member := b.DemotionOf("dc2"); member {
		t.Fatalf("%s: the new primary dc2 is demoted: %+v", when, b)
	}
}

func TestHandoff_RetiredManagerPromotionKeepsTheSuccessorsHold(t *testing.T) {
	next, nsite0, _ := retiredHandoff(t)
	requireSourceDemotedTargetNamed(t, next, "before the successor's next poll")

	// The ordered update rolls dc1: the successor's next poll cannot read
	// it, and dc2 has not been read writable since.
	failSite(nsite0)
	pollN(next, 1)
	if !next.heldSite("dc1") {
		t.Fatal("the successor's poll ended the promotion-owned hold on dc1 before any poll observed dc2 active")
	}
	requireSourceDemotedTargetNamed(t, next, "after the successor's poll that could not read dc1")
}

// Once the original source has answered read-only, observing the target
// ends the hold even if the source has since become unreachable.
func TestHandoff_RetiredManagerPromotionHoldEndsWhenTheSuccessorObservesTheTarget(t *testing.T) {
	for _, sourceGone := range []bool{false, true} {
		next, nsite0, nsite1 := retiredHandoff(t)
		settleHandoffMocks(nsite0, nsite1)
		if sourceGone {
			now := next.clock.Now()
			next.observeSQL("dc1", mysql.IdentityProbe{Hostname: "mysql-dc1-old", ReadOnly: true, SuperReadOnly: true}, now, now)
			failSite(nsite0)
		}
		pollN(next, 1)
		if next.heldSite("dc1") {
			t.Fatalf("source unreadable %v: the hold on dc1 outlived the successor's poll that observed dc2 active", sourceGone)
		}
		a := startupAsk(next, "dc1", "mysql-dc1-old")
		if a.ActiveSite != "dc2" || safetyNetClears(a, "dc1", "mysql-dc1-old") {
			t.Fatalf("source unreadable %v: after the successor observed dc2 active, dc1's startup request is answered %+v", sourceGone, a)
		}
		if b := askAs(next, "dc2", "mysql-dc2-new"); b.ActiveSite != "dc2" || b.ActivePod != "mysql-dc2-new" {
			t.Fatalf("source unreadable %v: after the successor observed dc2 active, the new primary's sidecar is answered %+v", sourceGone, b)
		}
	}
}

// gatedProbe holds one identity probe, once armed, until released, and
// answers it as the server was when the probe began: a poll that read the
// source before its fence and commits after the promotion was recorded.
type gatedProbe struct {
	*mockMySQL
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (g *gatedProbe) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if !g.armed.CompareAndSwap(true, false) {
		return g.mockMySQL.ProbeIdentity(ctx)
	}
	p, err := g.mockMySQL.ProbeIdentity(ctx)
	close(g.entered)
	<-g.release
	return p, err
}

// A poll of the successor that read dc1 before the handoff fenced it and
// commits after the retired manager recorded the promotion is discarded:
// the promotion moved the successor's authority epoch too, so the
// pre-fence read never counts as current.
func TestHandoff_SuccessorPollSpanningTheRetiredRecordIsDiscarded(t *testing.T) {
	prev, uc, _, _ := handoffTM(t)
	pollN(prev, 3)
	next, _, nsite0, _ := handoffTM(t)
	pollN(next, 3)
	next.inheritFenceGate(prev)
	prev.retire()
	gate := &gatedProbe{mockMySQL: nsite0, entered: make(chan struct{}), release: make(chan struct{})}
	gate.armed.Store(true)
	next.mu.Lock()
	next.getSite("dc1").mysql = gate
	next.mu.Unlock()
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		pollN(next, 1)
	}()
	<-gate.entered
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, prev, uc, src, candidate.Checker())
	close(gate.release)
	<-polled
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	requireSourceDemotedTargetNamed(t, next, "after a poll that read dc1 before its fence committed")
}

// The hold still lapses at the pending promotion's TTL when no poll of the
// successor can read the target and the source's fence was confirmed.
func TestHandoff_RetiredManagerPromotionHoldLapsesAtTheTTL(t *testing.T) {
	next, nsite0, nsite1 := retiredHandoff(t)
	now := next.clock.Now()
	next.observeSQL("dc1", mysql.IdentityProbe{Hostname: "mysql-dc1-old", ReadOnly: true, SuperReadOnly: true}, now, now)
	failSite(nsite0)
	failSite(nsite1)
	pollN(next, 1)
	if !next.heldSite("dc1") {
		t.Fatal("the hold on dc1 ended while the promotion of dc2 is pending and unobserved")
	}
	agePromotion(next, pendingPromotionActiveSiteTTL+time.Second)
	pollN(next, 1)
	if next.heldSite("dc1") {
		t.Fatal("the hold on dc1 outlived the promotion that held it, which lapsed unobserved")
	}
}

// The retired manager recorded the promotion before the successor inherited
// its gate (the record raced the spec edit): the successor takes the pending
// promotion with the gate.
func TestHandoff_PromotionRecordedBeforeTheGateIsInheritedPassesToTheSuccessor(t *testing.T) {
	prev, uc, _, _ := handoffTM(t)
	pollN(prev, 3)
	next, _, nsite0, _ := handoffTM(t)
	pollN(next, 3)
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, prev, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	next.inheritFenceGate(prev)
	prev.retire()
	if !next.heldSite("dc1") {
		t.Fatal("setup: the successor did not inherit the hold on dc1")
	}
	requireSourceDemotedTargetNamed(t, next, "right after the successor inherited the gate")
	failSite(nsite0)
	pollN(next, 1)
	if !next.heldSite("dc1") {
		t.Fatal("the successor's poll ended the promotion-owned hold on dc1 before any poll observed dc2 active")
	}
	requireSourceDemotedTargetNamed(t, next, "after the successor's poll that could not read dc1")
}

// Defence in depth: a promotion-owned hold lapses on its own promotion's
// expiry, not on the polling manager's pending promotion. Here the manager
// that polls has no promotion pending (as a successor that never learned of
// the one a retired manager recorded) and still tracks the fenced source
// writable from before its fence: its poll that cannot read the source
// keeps the hold.
func TestFenceHold_PromotionHoldLapsesOnItsOwnExpiry(t *testing.T) {
	tm, uc, site0, _ := handoffTM(t)
	pollN(tm, 3)
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	tm.mu.Lock()
	tm.clearPendingPromotionLocked()
	tm.handoffFencedSource = ""
	tm.mu.Unlock()
	// Keep this test about the promotion clock. The unresolved source
	// case must retain its demotion (TestCouncil4SourceProofContinuity).
	now := tm.clock.Now()
	tm.observeSQL("dc1", mysql.IdentityProbe{Hostname: "mysql-dc1-old", ReadOnly: true, SuperReadOnly: true}, now, now)
	failSite(site0)
	pollN(tm, 1)
	if !tm.heldSite("dc1") {
		t.Fatal("a poll of a manager with no promotion pending ended the promotion-owned hold on dc1 before its promotion lapsed")
	}
	if a := startupAsk(tm, "dc1", "mysql-dc1-old"); safetyNetClears(a, "dc1", "mysql-dc1-old") {
		t.Fatalf("dc1's startup request is answered %+v: its safety net clears while dc2 is writable", a)
	}
	agePromotion(tm, pendingPromotionActiveSiteTTL+time.Second)
	pollN(tm, 1)
	if tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 outlived its promotion's expiry")
	}
}

// Fixed review 3, finding 4: a tracker stays unread since a promotion until
// a poll reads its site successfully; a failed read leaves it unread. The
// promotion is recorded through recordFailover, which marks no fenced
// source (handoffFencedSource), so only the unread flag keeps the stale
// Writable source from being named active.
func TestEffectiveActiveSite_FailedReadLeavesTheTrackerUnread(t *testing.T) {
	tm, site0, site1, _ := newGateTopologyManager(t)
	pollN(tm, 3)
	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "dc1" {
		t.Fatalf("setup: active site %q, want dc1", got)
	}
	tm.notePromotedPodName("dc2", "mysql-dc2-a")
	tm.recordFailover(context.Background(), tm.clock.Now(), "dc2", "")
	// The first poll after the promotion reads neither site.
	failSite(site0)
	failSite(site1)
	pollN(tm, 1)
	if a := tm.SidecarActiveSite(nil); a.ActiveSite != "dc2" {
		t.Fatalf("after a poll that could not read dc1 the answers name %q, want dc2: dc1's Writable tracker predates the promotion", a.ActiveSite)
	}
	if got := tm.Status().ActiveSite; got != "dc2" {
		t.Fatalf("after a poll that could not read dc1 status names %q active, want dc2", got)
	}
}

// Fixed review 3, finding 4: the planned run's rollback ends any owner's
// hold on the source before it lifts the source's fence, not only its own:
// the sidecars must learn the site is no longer demoted before the lift,
// or they fence it again.
func TestPlannedFailover_RollbackEndsAnyOwnersHoldBeforeTheLift(t *testing.T) {
	f := newOpsFixture(t, "")
	f.hold(false)
	f.fenced()
	f.tgt.repl = nil
	f.tm.beginOperatorFenceHoldFor("dc1", holdOwnerHandoff)
	pf := opsRun(v1beta1.PlannedFailoverPhaseRollingBack)
	pf.Rollback = &v1beta1.PlannedFailoverRollbackRecord{Reason: v1beta1.PlannedFailoverReasonLagTimeout}
	res, err := f.topo.Rollback(context.Background(), f.ref, pf)
	if err != nil || res.Outcome != v1beta1.PlannedFailoverOutcomeRolledBack || !res.Unfenced {
		t.Fatalf("Rollback = %+v, %v; want RolledBack with the source unfenced", res, err)
	}
	if f.tm.heldSite("dc1") {
		t.Fatal("the rollback lifted dc1's fence and left another owner's hold demoting it")
	}
}
