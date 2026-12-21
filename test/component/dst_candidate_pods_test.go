package component

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// A DST finding of the #394 work (the RelayRenewed ghost, first seen as
// GenerateTrial(6648)), pinned by its shape: the emergency failover's
// candidate is the old primary's own site, back on a replacement pod,
// while the old pod the operator heard writable may still be writable.
//
// dc1's pod mysql-dc1-a is the primary. It is cut off from the operator,
// which starts a failover to dc2 and waits for dc1's fence. Before the gate
// proves it, dc1 comes back on a replacement pod, mysql-dc1-b, fenced at its
// start, with all the data: the picker now prefers dc1 (the split-brain
// priority), and dc1 is no suspect of its own failover. The operator used
// to promote mysql-dc1-b at once, while mysql-dc1-a, last heard writable
// and keeping its lease through a peer's relayed view, may still take
// writes: two writers in one site. The candidate's site must have no other
// pod whose latest observation is writable (or whose fence failed), heard
// in the gate's window, before it gets writes; mysql-dc1-b is promoted once
// mysql-dc1-a proves its fence.
func TestDSTRegression_CandidateSiteOtherPodWritableBlocksTheGrant(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gtid := "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-a", gtidExecuted: gtid}
	// dc3, a disaster-recovery site, is down throughout: with a site
	// unreachable the decision is the emergency failover's, not NoPrimary's
	// re-assert (which has the pod condition).
	dc3 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc3-a", gtidExecuted: gtid, err: errDown}
	sites := append(defaultTwoSiteConfig(), controller.SiteTopologyConfig{
		Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3", Role: state.SiteRoleDROnly,
		TaintSelector: taintSelector("dc3"), Host: "mysql-lion-dc3.default.svc.cluster.local",
	})
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             sites,
		PollInterval:      int64(2 * time.Second),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		SidecarFence:      sidecar.NewFenceTiming(20*time.Second, 5*time.Second, 2),
		SitePriorities:    []string{"dc1", "dc2"},
	}
	h := &testHarness{dc1MySQL: dc1, dc2MySQL: dc2, tainter: newMockTainter(), hub: platform.NewHub(logger), dns: &mockDNS{}, logger: logger, clock: clk}
	h.tm = controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2, dc3}, controller.NewFailoverControllerWithClock(logger, clk),
		nil, nil, controller.BootstrapConfig{}, h.tainter, h.hub, h.dns, logger, clk)
	h.tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	h.pollN(2)
	if got := h.tm.Status().ActiveSite; got != "dc1" {
		t.Fatalf("active site %q before the fault, want dc1", got)
	}
	h.demoted() // dc2's sidecar is in touch, and has been for long

	// dc1 is cut off; the failover to dc2 publishes dc1's demotion and waits.
	dc1.setError(errDown)
	published := false
	for i := 0; i < 8 && !published; i++ {
		h.tick()
		_, member := h.demoted().DemotionOf("dc1")
		published = member
	}
	if !published {
		t.Fatal("setup: no demotion of dc1 published after it was lost")
	}
	if h.dc2Granted() {
		t.Fatal("setup: dc2 was promoted before dc1's fence was proven")
	}

	// dc1's replacement pod answers, fenced at its start, with every
	// transaction: the picker prefers dc1.
	dc1.replacePod(podReplacement{hostname: "mysql-dc1-b"})
	dc1.setRO(true, true)
	for i := 0; i < 8; i++ {
		h.demoted()
		h.ask("dc1", "mysql-dc1-b", sidecar.FenceStateFenced, "", false)
		h.tm.ServeFenceWakeForSim(context.Background())
		h.tick()
		if !dc1.isReadOnly() {
			t.Fatalf("mysql-dc1-b was granted writes at tick %d while mysql-dc1-a, last heard writable, may still be writable", i)
		}
		if h.dc2Granted() {
			t.Fatalf("dc2 was granted writes at tick %d with dc1's old pod unproven", i)
		}
	}

	// The old pod's sidecar fences it at last: one site gets writes.
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateFenced, "", false)
	for i := 0; i < 8 && dc1.isReadOnly() && !h.dc2Granted(); i++ {
		h.demoted()
		h.ask("dc1", "mysql-dc1-b", sidecar.FenceStateFenced, "", false)
		h.tm.ServeFenceWakeForSim(context.Background())
		h.tick()
	}
	if dc1.isReadOnly() == !h.dc2Granted() {
		t.Fatalf("after the old pod proved its fence: dc1 writable=%v, dc2 writable=%v; want exactly one", !dc1.isReadOnly(), h.dc2Granted())
	}
}

// A DST finding of the #394 work (first seen as GenerateTrial(70115)),
// pinned by its shape: an emergency failover fences two old primaries that
// were both writable (the real primary, back from a partition, and a site
// whose pod booted writable and took a write), and is refused because the
// candidate never receives that write. The refusal used to give every
// member that was writable before its writes back, both of them: the split
// brain the fences had ended. It gives them back to the first in the
// catch-up precedence only (the target, the last primary), and leaves the
// others fenced for recovery and the split-brain policy.
func TestDSTRegression_RefusedFailoverRestoresOneWriter(t *testing.T) {
	const (
		primarySet = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
		rogueSet   = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100,7d2c1a3e-0000-11e1-9e33-c80aa9429562:1"
	)
	dc1 := testutil.NewFakeReplica(testutil.FakeReplicaState{ExecutedGtidSet: primarySet})
	dc2 := testutil.NewFakeReplica(testutil.FakeReplicaState{ExecutedGtidSet: rogueSet})
	dc3 := testutil.NewFakeReplica(testutil.FakeReplicaState{
		Configured: true, IORunning: true, SQLRunning: true,
		SecondsBehindSource: new(int64), SourceHost: "dc1",
		RetrievedGtidSet: primarySet, ExecutedGtidSet: primarySet,
		ReadOnly: true, SuperReadOnly: true,
	})
	opts := controller.FailoverOptions{
		OldPrimarySite: "dc1",
		OldPrimaries: []controller.OldPrimary{
			{Site: "dc1", Checker: dc1.Checker()},
			{Site: "dc2", Checker: dc2.Checker()},
		},
		CatchUp:              150 * time.Millisecond,
		PollInterval:         time.Millisecond,
		OldPrimaryLossWindow: 20 * time.Millisecond,
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	_, err := controller.NewFailoverController(logger).ExecuteWithOptions(context.Background(), dc3.Checker(), dc1.Checker(), "dc3", opts)
	var refusal *controller.CandidateNotCaughtUpError
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v, want the candidate refused for not catching up", err)
	}
	if st := dc3.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatal("the candidate was granted writes")
	}
	if st := dc1.State(); st.ReadOnly || st.SuperReadOnly {
		t.Fatalf("dc1, the first old primary, did not get its writes back: read_only=%v super_read_only=%v", st.ReadOnly, st.SuperReadOnly)
	}
	if st := dc2.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatalf("dc2 got its writes back beside dc1 (read_only=%v super_read_only=%v): the refusal restored the split brain", st.ReadOnly, st.SuperReadOnly)
	}
}
