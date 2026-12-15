package controller

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// Fixed review 2, finding 1: between the recorded promotion of a
// maintenance handoff or a planned run and the first poll that reads the
// sites again, the trackers still show the fenced source writable. The
// answers must neither name the source active without demoting it (a
// restarted sidecar of the source clears its fence through its safety net
// while the target is writable) nor name it active to the target's
// sidecar (which fences the new primary on the mismatch). The source's
// hold stands until a poll observes the target active.

// startupAsk is the startup request of a restarted sidecar of site on pod:
// it has observed nothing of its MySQL yet, and its safety net clears the
// fence on an answer naming its site and pod without demoting it.
func startupAsk(tm *TopologyManager, site, pod string) sidecar.ActiveSiteAnswer {
	return tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol})
}

// settleHandoffMocks makes the poll's servers what a handoff from dc1 to
// dc2 left: dc1 fenced, dc2 writable on its new pod.
func settleHandoffMocks(dc1, dc2 *mockMySQL) {
	dc1.mu.Lock()
	dc1.readOnly, dc1.superReadOnly = true, true
	dc1.mu.Unlock()
	dc2.mu.Lock()
	dc2.readOnly, dc2.superReadOnly = false, false
	dc2.hostname = "mysql-dc2-new"
	dc2.mu.Unlock()
}

func TestHandoff_SourceAnswerBetweenRecordAndFirstPollKeepsItDemoted(t *testing.T) {
	tm, uc, site0, site1 := handoffTM(t)
	pollN(tm, 3) // dc1 is the active site
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	if tm.lastFailoverTarget != "dc2" {
		t.Fatalf("setup: the handoff's promotion is not recorded (target %q)", tm.lastFailoverTarget)
	}

	// No poll has read the sites since the promotion.
	a := startupAsk(tm, "dc1", "mysql-dc1-old")
	if safetyNetClears(a, "dc1", "mysql-dc1-old") {
		t.Fatalf("after the handoff to dc2 was recorded, the answer %+v lets the fenced source dc1's startup safety net clear its fence while dc2 is writable", a)
	}
	if !tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 ended before a poll observed dc2 active")
	}
	if _, member := a.DemotionOf("dc1"); !member {
		t.Fatalf("dc1 is not demoted before a poll observed dc2 active: %+v", a)
	}
	// The new primary's sidecar is told it is the active site: told dc1 is,
	// it would fence dc2 on the mismatch.
	b := askAs(tm, "dc2", "mysql-dc2-new")
	if b.ActiveSite != "dc2" || !sidecar.PodMatches(b.ActivePod, "mysql-dc2-new") {
		t.Fatalf("the new primary's sidecar is answered %+v, want dc2 named active on its pod (or none)", b)
	}
	if _, member := b.DemotionOf("dc2"); member {
		t.Fatalf("the new primary dc2 is demoted: %+v", b)
	}

	// The first poll observes dc2 active: the hold ends, and no answer lets
	// a pod of dc1 clear its fence.
	settleHandoffMocks(site0, site1)
	pollN(tm, 1)
	if tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 outlived the poll that observed dc2 active")
	}
	a = startupAsk(tm, "dc1", "mysql-dc1-old")
	if a.ActiveSite != "dc2" || safetyNetClears(a, "dc1", "mysql-dc1-old") {
		t.Fatalf("after the poll observed dc2 active, dc1's startup request is answered %+v", a)
	}
}

// The same with a truncated @@hostname on the source (len(group)+len(site)
// >= 39): its writablePod is "", so an answer naming dc1 active would let
// any pod of dc1 clear its fence, also the replacement pod the ordered
// update rolls in right after the handoff.
func TestHandoff_TruncatedSourceAnswerBetweenRecordAndFirstPollKeepsItDemoted(t *testing.T) {
	tm, uc, site0, site1 := handoffTM(t)
	site0.mu.Lock()
	site0.hostname = "mysql-a-very-long-group-name-abcdefghij-dc1-7d9f8b6c5d-x2x4x6x8x"
	site0.mu.Unlock()
	pollN(tm, 3)
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	const replacement = "mysql-a-very-long-group-name-abcdefghij-dc1-7d9f8b6c5d-newpd"
	a := startupAsk(tm, "dc1", replacement)
	if safetyNetClears(a, "dc1", replacement) {
		t.Fatalf("a replacement pod of the old source dc1 may clear its fence after the handoff to dc2: %+v", a)
	}
	settleHandoffMocks(site0, site1)
	pollN(tm, 1)
	if a := startupAsk(tm, "dc1", replacement); safetyNetClears(a, "dc1", replacement) {
		t.Fatalf("after the poll observed dc2 active, a replacement pod of dc1 may clear its fence: %+v", a)
	}
}

// The planned run's confirmed tail records the promotion and releases its
// claim (ReleasePublishing) before a poll reads the sites: the source
// stays held, by the promotion, until one does.
func TestPlannedFailover_SourceAnswerBetweenRecordAndFirstPollKeepsItDemoted(t *testing.T) {
	f := newOpsFixture(t, "")
	f.hold(false)
	ctx := context.Background()
	if proof, err := f.topo.Fence(ctx, f.ref, opsUUIDA); err != nil || proof.Kind != FenceApplied {
		t.Fatalf("Fence = %+v, %v; want applied", proof, err)
	}
	f.fenced()
	if _, err := f.topo.ReadTargetServerUUID(ctx, f.ref); err != nil {
		t.Fatal(err)
	}
	out, err := f.topo.Promote(ctx, f.ref, opsRun(v1beta1.PlannedFailoverPhasePromoting))
	if err != nil || out.Kind != PromoteConfirmed {
		t.Fatalf("Promote = %+v, %v; want Confirmed", out, err)
	}
	if _, err := f.topo.RecordPlannedPromotion(ctx, f.ref, f.clk.Now(), opsF); err != nil {
		t.Fatal(err)
	}
	if !f.topo.ReleasePlannedFailoverClaim(f.nn, f.ref.RunID, ReleasePublishing) {
		t.Fatal("setup: the run's claim was not released")
	}
	a := startupAsk(f.tm, "dc1", "mysql-dc1")
	if safetyNetClears(a, "dc1", "mysql-dc1") {
		t.Fatalf("after the planned run to dc2 was recorded and released, the answer %+v lets the fenced source dc1's startup safety net clear its fence while dc2 is writable", a)
	}
	if !f.tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 ended with the run's release, before a poll observed dc2 active")
	}
	if b := askAs(f.tm, "dc2", "mysql-dc2"); b.ActiveSite != "dc2" {
		t.Fatalf("the new primary's sidecar is answered %+v, want dc2 named active", b)
	}
	pollN(f.tm, 1)
	if f.tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 outlived the poll that observed dc2 active")
	}
	if a := startupAsk(f.tm, "dc1", "mysql-dc1"); safetyNetClears(a, "dc1", "mysql-dc1") {
		t.Fatalf("after the poll observed dc2 active, dc1's startup request is answered %+v", a)
	}
}

// A promotion that holds a fenced source and is never observed (the target
// cannot be read) lets the hold go when the pending promotion lapses: no
// answer names the target any more, and a hold kept beyond that would only
// re-fence a site that is given writes later.
func TestHandoff_PromotionHoldEndsWhenThePromotionLapses(t *testing.T) {
	tm, uc, site0, site1 := handoffTM(t)
	pollN(tm, 3)
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	settleHandoffMocks(site0, site1)
	site1.mu.Lock()
	site1.err = errors.New("dial tcp: i/o timeout")
	site1.mu.Unlock()
	pollN(tm, 1)
	if !tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 ended while the promotion of dc2 is pending and unobserved")
	}
	tm.mu.Lock()
	tm.promotedAt = tm.clock.Now().Add(-pendingPromotionActiveSiteTTL - time.Second)
	tm.mu.Unlock()
	pollN(tm, 1)
	if tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 outlived the promotion that held it, which lapsed unobserved")
	}
}

// A promotion names its target over a tracker no poll has read since it
// (the source as it was before its fence), not over one read since: a
// second writer the polls see is never hidden.
func TestEffectiveActiveSite_PendingPromotionOutranksOnlyUnreadTrackers(t *testing.T) {
	tm, _, dc2, _ := newGateTopologyManager(t)
	pollN(tm, 3)
	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "dc1" {
		t.Fatalf("setup: active site %q, want dc1", got)
	}
	dc2.mu.Lock()
	dc2.readOnly, dc2.superReadOnly = false, false
	dc2.mu.Unlock()
	tm.recordFailover(context.Background(), tm.clock.Now(), "dc2", "")
	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "dc2" {
		t.Fatalf("right after the promotion of dc2 the answers name %q, want dc2: dc1's Writable tracker predates the promotion", got)
	}
	if got := tm.Status().ActiveSite; got != "dc2" {
		t.Fatalf("status names %q active right after the promotion of dc2, want dc2", got)
	}
	// dc1 was never fenced: the next poll reads both writable (and fences
	// dc1 as a returning old primary; its tracker shows what it read).
	pollN(tm, 1)
	tm.mu.RLock()
	dc1State := tm.getSite("dc1").state
	tm.mu.RUnlock()
	if dc1State != state.StateWritable {
		t.Fatalf("setup: the poll did not read dc1 writable (%v)", dc1State)
	}
	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "" {
		t.Fatalf("with dc1 read writable after the promotion of dc2 the answers name %q, want none", got)
	}
}

// shrinkingSource is a handoff source whose GTID set loses transactions
// once the handoff read it fenced: the abort's release finds the
// read-only source without transactions it held under the fence and
// refuses to lift its fence.
type shrinkingSource struct {
	*fencedGTIDSource
	mu     sync.Mutex
	shrunk bool
}

func (s *shrinkingSource) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(s), nil
}

func (s *shrinkingSource) shrink() {
	s.mu.Lock()
	s.shrunk = true
	s.mu.Unlock()
}

func (s *shrinkingSource) GetGtidExecuted(ctx context.Context) (string, error) {
	s.mu.Lock()
	shrunk := s.shrunk
	s.mu.Unlock()
	if shrunk {
		return handoffUUID + ":1-99", nil
	}
	return s.fencedGTIDSource.GetGtidExecuted(ctx)
}

// Fixed review 2, finding 4: a handoff whose abort's release refuses to lift
// the source's fence (here: the source lost transactions it held under the
// fence) promoted nothing: its hold ends when it returns (the deferred end),
// and the source stays fenced, for the re-assert to decide.
func TestHandoff_RefusedReleaseEndsTheHold(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3)
	base, candidate := handoffServers()
	base.afterFence = handoffUUID + ":1-101" // a transaction the candidate never gets
	source := &shrinkingSource{fencedGTIDSource: base}
	tm.failover.simYield = func(point string) {
		if strings.HasPrefix(point, YieldHandoffFencedForSim) {
			source.shrink()
		}
	}
	if err := runTMHandoffExpectingError(t, tm, uc, source, candidate.Checker()); !strings.Contains(err.Error(), "source left read-only") {
		t.Fatalf("handoff error %v, want the release's refusal to lift the source", err)
	}
	if !source.IsReadOnlyVal() {
		t.Fatal("setup: the release lifted the source's fence")
	}
	if calls := source.GetCalls(); len(calls) == 0 || calls[len(calls)-1] == "SetSuperReadOnly(OFF)" {
		t.Fatalf("setup: the release lifted the source's fence: %v", calls)
	}
	if st := candidate.State(); !st.ReadOnly {
		t.Fatal("setup: the candidate was promoted")
	}
	if tm.heldSite("dc1") {
		t.Fatal("the hold outlived a handoff that promoted nothing and whose release refused to lift the source")
	}
}

// Fixed review 2, finding 2: the monitor's deferred safety net, re-armed
// after a MySQL outage, clears a fence on an answer that names its site and
// pod without demoting it, as a startup request's does. The sidecar says so
// in its report (SafetyNetPending), with a known fence state: the operator
// records the answer with the monitor's longer bound
// (sidecar.DeferredSafetyNetClearBound), and the handoff's grant waits it
// out before the pinned re-proof.
func TestHandoff_DeferredSafetyNetAnswerBeforeTheHoldDefersTheGrant(t *testing.T) {
	for _, lateClear := range []bool{true, false} {
		tm, uc, _, _ := handoffTM(t)
		pollN(tm, 3)
		before := time.Now()
		a := tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: "mysql-dc1-old", Protocol: sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
			SafetyNetPending: true})
		if !safetyNetClears(a, "dc1", "mysql-dc1-old") {
			t.Fatalf("setup: the answer %+v does not let the safety net clear", a)
		}
		settled := tm.sourceClearsSettledAt("dc1")
		if want := before.Add(sidecar.DeferredSafetyNetClearBound); settled.Before(want) {
			t.Fatalf("sourceClearsSettledAt(dc1) = %s after an answer to a monitor with its safety net armed, want at least %s (the sidecar's bound)", settled, want)
		}
		base, candidate := handoffServers()
		source := &lateClearSource{fencedGTIDSource: base}
		var waited time.Duration
		tm.failover.SetCatchUpSleepForSim(func(_ context.Context, d time.Duration) error {
			if d > waited {
				waited = d
			}
			if lateClear && d > time.Second {
				source.clear() // the deferred safety net's clear lands now
			}
			return nil
		})
		if lateClear {
			if err := runTMHandoffExpectingError(t, tm, uc, source, candidate.Checker()); !errors.Is(err, errSourceFenceNotHeld) {
				t.Errorf("handoff error %v, want the pinned re-proof's refusal", err)
			}
			if st := candidate.State(); !st.ReadOnly {
				t.Fatal("the candidate was given writes although a deferred safety-net clear of the source's fence landed during the wait")
			}
		} else {
			runTMHandoff(t, tm, uc, source, candidate.Checker())
			if st := candidate.State(); st.ReadOnly {
				t.Fatal("the handoff did not promote dc2 after the wait")
			}
		}
		if waited < sidecar.DeferredSafetyNetClearBound-time.Second {
			t.Errorf("lateClear=%v: the handoff waited %s for the deferred safety net's clear, want until it must have landed (%s)",
				lateClear, waited, sidecar.DeferredSafetyNetClearBound)
		}
	}
}

// A startup request (fence state unknown) that also says its safety net is
// armed is recorded with the longer of the two bounds.
func TestFenceGate_SafetyNetAnswerTakesTheLongerBound(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	now := clk.Now()
	startupAsk(tm, "dc1", "mysql-dc1-old")
	if got, want := tm.sourceClearsSettledAt("dc1"), now.Add(tm.safetyNetClearBound()); !got.Equal(want) {
		t.Fatalf("after a startup request: settled %s, want %s", got, want)
	}
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: "mysql-dc1-old", Protocol: sidecar.FenceProtocol, SafetyNetPending: true})
	if got, want := tm.sourceClearsSettledAt("dc1"), now.Add(max(tm.safetyNetClearBound(), tm.deferredSafetyNetClearBound())); !got.Equal(want) {
		t.Fatalf("after a request with the safety net armed: settled %s, want %s", got, want)
	}
	// A report with neither records nothing new.
	clk.Advance(time.Minute)
	askAs(tm, "dc1", "mysql-dc1-old")
	if got, want := tm.sourceClearsSettledAt("dc1"), now.Add(max(tm.safetyNetClearBound(), tm.deferredSafetyNetClearBound())); !got.Equal(want) {
		t.Fatalf("a monitor report without an armed safety net moved settled to %s, want %s", got, want)
	}
}
