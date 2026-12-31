package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// V8: a maintenance handoff or a planned run promotes a site whose
// writablePod is stale (the site was primary before on a pod since
// replaced): the answers must name the pod the promotion made writable,
// or none (site-scoped), never the stale one, whose replacement's sidecar
// would fence on the mismatch.
//
// V16: while the handoff or the planned run holds its own fence on the
// source, /active-site demotes the source (operator_fence_hold.go), so a
// sidecar restart on the source cannot clear that fence through its safety
// net.

// handoffTM is a two-site topology manager wired to an UpdateController
// sharing its FailoverController, as production wires them.
func handoffTM(t *testing.T) (*TopologyManager, *UpdateController, *mockMySQL, *mockMySQL) {
	t.Helper()
	site0 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-old"}
	site1 := &mockMySQL{readOnly: true, hostname: "mysql-dc2-old"}
	cfg := testTopologyConfig()
	cfg.SidecarFence = gateTiming
	logger := testLogger()
	fc := NewFailoverController(logger)
	uc := NewUpdateController(fc, logger)
	uc.tickInterval = time.Millisecond
	uc.handoff = HandoffOptions{PreFenceCatchUp: time.Second, CatchUp: time.Second, PollInterval: time.Millisecond}
	tm := NewTopologyManagerWithClock(cfg, []mysql.Checker{site0, site1}, fc, uc,
		nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clock.RealClock{})
	tm.failoverCooldown = 0
	tm.SetFenceGateCoverageForTest(tm.clock.Now().Add(-time.Hour))
	return tm, uc, site0, site1
}

// handoffSource and handoffStandby are the handoff's servers: a writable
// primary dc1 and a caught-up replica dc2 on its new pod.
func handoffServers() (*fencedGTIDSource, *testutil.FakeReplica) {
	src := &testutil.FakeMySQL{ReadOnlyVal: false}
	src.ReplicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "standby-internal"}
	source := &fencedGTIDSource{FakeMySQL: src, beforeFence: handoffUUID + ":1-100", afterFence: handoffUUID + ":1-100"}
	candidate := handoffCandidate(handoffUUID + ":1-100")
	candidate.Mutate(func(s *testutil.FakeReplicaState) {
		s.Hostname = "mysql-dc2-new"
		s.ServerUUID = "8a94f357-aab4-11df-86ab-c80aa9429563"
	})
	return source, candidate
}

func runTMHandoff(t *testing.T, tm *TopologyManager, uc *UpdateController, source mysql.Checker, candidate mysql.Checker) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := uc.ExecuteTargets(ctx,
		UpdateTarget{Name: "dc1", Host: "primary-internal", Checker: source, Drifted: true},
		[]UpdateTarget{{Name: "dc2", Host: "standby-internal", Checker: candidate, Promotable: true, ExpectedSource: "primary-internal"}},
		func(context.Context, string) error { return nil },
		func(target, gtid string) error { return tm.recordHandoffPromotion(ctx, "dc1", target, gtid) })
	if err != nil && !strings.Contains(err.Error(), "old active") {
		t.Fatalf("ExecuteTargets: %v", err)
	}
}

// askAs is one request of pod's sidecar of site.
func askAs(tm *TopologyManager, site, pod string) sidecar.ActiveSiteAnswer {
	return tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly}})
}

func TestHandoff_PromotionToReplacedPodNamesTheNewPod(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	tm.mu.Lock()
	tm.getSite("dc2").writablePod = "mysql-dc2-old" // dc2 was primary before, on its old pod
	tm.mu.Unlock()
	source, candidate := handoffServers()
	runTMHandoff(t, tm, uc, source, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
	a := askAs(tm, "dc2", "mysql-dc2-new")
	if a.ActiveSite != "dc2" {
		t.Fatalf("answer names %q active, want dc2", a.ActiveSite)
	}
	if a.ActivePod != "" && a.ActivePod != "mysql-dc2-new" {
		t.Fatalf("answer names pod %q active, want the promoted mysql-dc2-new or none: the new primary's sidecar fences on the mismatch", a.ActivePod)
	}
}

// V8: the handoff's own confirmation read names the promoted pod.
func TestHandoff_PromotionNamesTheConfirmedPod(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	tm.mu.Lock()
	tm.getSite("dc2").writablePod = "mysql-dc2-old"
	tm.mu.Unlock()
	source, candidate := handoffServers()
	runTMHandoff(t, tm, uc, source, candidate.Checker())
	if a := askAs(tm, "dc2", "mysql-dc2-new"); a.ActivePod != "mysql-dc2-new" {
		t.Fatalf("answer names pod %q active, want mysql-dc2-new from the handoff's confirmation read", a.ActivePod)
	}
}

// opsIdentified is a planned fixture server that names its pod.
type opsIdentified struct {
	*opsMySQL
	host string
}

func (o *opsIdentified) PinSession(ctx context.Context) (mysql.Session, error) {
	if _, err := o.opsMySQL.PinSession(ctx); err != nil {
		return nil, err
	}
	return mysql.CheckerSession(o), nil
}

func (o *opsIdentified) ProbeIdentity(context.Context) (mysql.IdentityProbe, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.read(); err != nil {
		return mysql.IdentityProbe{}, err
	}
	return mysql.IdentityProbe{ReadOnly: o.ro || o.sro, SuperReadOnly: o.sro, Hostname: o.host}, nil
}

func TestPlannedFailover_PromotionToReplacedPodNamesTheNewPod(t *testing.T) {
	f := newOpsFixture(t, "")
	f.tm.mu.Lock()
	f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: "mysql-dc2-new"}
	f.tm.sites[1].writablePod = "mysql-dc2-old"
	f.tm.mu.Unlock()
	f.hold(false)
	f.fenced()
	if _, err := f.topo.ReadTargetServerUUID(context.Background(), f.ref); err != nil {
		t.Fatal(err)
	}
	out, err := f.topo.Promote(context.Background(), f.ref, opsRun(v1beta1.PlannedFailoverPhasePromoting))
	if err != nil || out.Kind != PromoteConfirmed {
		t.Fatalf("Promote = %+v, %v; want Confirmed", out, err)
	}
	if _, err := f.topo.RecordPlannedPromotion(context.Background(), f.ref, f.clk.Now(), opsF); err != nil {
		t.Fatal(err)
	}
	// The first poll after the run takes the fenced source as read-only.
	f.tm.mu.Lock()
	f.tm.sites[0].state = state.StateReadOnly
	f.tm.mu.Unlock()
	a := askAs(f.tm, "dc2", "mysql-dc2-new")
	if a.ActiveSite != "dc2" {
		t.Fatalf("answer names %q active, want dc2", a.ActiveSite)
	}
	if a.ActivePod != "" && a.ActivePod != "mysql-dc2-new" {
		t.Fatalf("answer names pod %q active, want the promoted mysql-dc2-new or none", a.ActivePod)
	}
}

// V16, N5: inside the handoff, once the source is fenced, the answers
// demote the source under the hold's own token: a sidecar of the source
// that restarts then runs its safety net, which clears a fence only while
// /active-site names its own site and does not demote it, and its sidecars
// renew no lease. The candidate is not demoted. The hold outlives the
// handoff, held by its recorded promotion, until a poll observes the
// candidate active (fixed review 2, finding 1).
func TestHandoff_FencedSourceIsDemotedWhileHeld(t *testing.T) {
	tm, uc, site0, site1 := handoffTM(t)
	clk := clock.NewFakeClock(tm.clock.Now())
	tm.clock = clk
	pollN(tm, 3) // dc1 is the active site
	if got := tm.SidecarActiveSite(nil).ActiveSite; got != "dc1" {
		t.Fatalf("setup: active site %q, want dc1", got)
	}
	var source, standby sidecar.ActiveSiteAnswer
	seen := false
	tm.failover.simYield = func(point string) {
		if strings.HasPrefix(point, YieldHandoffFencedForSim) {
			source, standby, seen = askAs(tm, "dc1", "mysql-dc1-old"), askAs(tm, "dc2", "mysql-dc2-new"), true
		}
	}
	uc.handoff.SourceSite = "dc1"
	src, candidate := handoffServers()
	runTMHandoff(t, tm, uc, src, candidate.Checker())
	if !seen {
		t.Fatal("setup: the handoff never reached its fenced point")
	}
	if _, member := source.DemotionOf("dc1"); !member {
		t.Fatalf("while the handoff holds its fence on dc1, /active-site does not demote dc1 (%+v): a restarted sidecar's safety net clears the fence and its pods renew their lease", source)
	}
	if safetyNetClears(source, "dc1", "mysql-dc1-old") {
		t.Fatalf("the answer %+v lets dc1's safety net clear the handoff's fence", source)
	}
	if _, member := standby.DemotionOf("dc2"); member {
		t.Fatalf("the handoff's candidate dc2 is demoted: %+v", standby)
	}
	if !tm.heldSite("dc1") {
		t.Fatal("the hold ended with the handoff, before a poll observed dc2 active")
	}
	settleHandoffMocks(site0, site1)
	// The naming answer before the handoff is an independent obligation,
	// even though it did not delay the forward promotion.
	clk.Advance(time.Second)
	pollN(tm, 1)
	if !tm.heldSite("dc1") {
		t.Fatal("lost the source demotion before the earlier answer settled")
	}
	clk.Advance(tm.maxSafetyNetClearBound())
	pollN(tm, 1)
	if tm.heldSite("dc1") {
		t.Fatal("the hold outlived the poll that observed dc2 active")
	}
	if _, member := askAs(tm, "dc1", "mysql-dc1-old").DemotionOf("dc1"); member {
		t.Fatal("dc1 is still demoted after a poll observed dc2 active")
	}
}

// V16, N5: the planned run's fence on its source is held the same way.
func TestPlannedFailover_FencedSourceIsDemotedWhileHeld(t *testing.T) {
	f := newOpsFixture(t, "")
	f.hold(false)
	if got := askAs(f.tm, "dc1", "mysql-dc1").ActiveSite; got != "dc1" {
		t.Fatalf("setup: active site %q, want dc1", got)
	}
	proof, err := f.topo.Fence(context.Background(), f.ref, opsUUIDA)
	if err != nil || proof.Kind != FenceApplied {
		t.Fatalf("Fence = %+v, %v; want applied", proof, err)
	}
	a := askAs(f.tm, "dc1", "mysql-dc1")
	if _, member := a.DemotionOf("dc1"); !member || safetyNetClears(a, "dc1", "mysql-dc1") {
		t.Fatalf("while the planned run holds its fence on dc1, /active-site answers %+v: dc1 is not demoted", a)
	}
}
