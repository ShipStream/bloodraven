package component

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Findings of the wider planned DST sweep of the #394/#391 work (planned
// seeds 301-6300; internal/dst/README.md, Open findings), pinned by their
// shape. A write grant that releases or lifts a fence the operator set (the
// maintenance handoff's abort, the planned rollback, the primary re-assert)
// ran past a site the operator had just heard answer writable, and the
// handoff's abort re-created the candidate's channel toward a source that
// had come back on older data.

const (
	wgSourceUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	wgOwnUUID    = "7d2c55e1-0f9a-11ee-be56-0242ac120002"
	wgFenced     = wgSourceUUID + ":1-100"
	wgPdxHost    = "mysql-lion-pdx.default.svc.cluster.local"
)

func wgLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
}

// wgHandoffSites are a writable source pdx and its caught-up replica iad.
func wgHandoffSites() (pdx, iad *mockMySQL) {
	pdx = &mockMySQL{readOnly: false, gtidExecuted: wgFenced, hostname: "mysql-lion-pdx-0", serverUUID: wgSourceUUID}
	iad = &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: wgFenced, hostname: "mysql-lion-iad-0", serverUUID: wgOwnUUID,
		replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: wgPdxHost}}
	return pdx, iad
}

func wgHandoffOptions() controller.HandoffOptions {
	return controller.HandoffOptions{PreFenceCatchUp: time.Second, CatchUp: time.Second, PollInterval: 10 * time.Millisecond, SourceSite: "pdx"}
}

// The handoff fences pdx; an external read_only=0 on the candidate iad, and
// an application write on it, land before its STOP REPLICA (the sweep's
// planned seed 1435: a rogue write at the handoff's fenced yield). The
// promotion finds the extra transaction and aborts. The abort gave pdx its
// writes back beside iad, which still answered writable: two writers. It
// leaves pdx fenced now; the topology manager resolves the group.
func TestDSTRegression_HandoffAbortLeavesSourceFencedBesideAWritableCandidate(t *testing.T) {
	pdx, iad := wgHandoffSites()
	stop := iad.blockOn(t, "StopReplica", false)
	go func() {
		<-stop.Entered()
		iad.setRO(false, false)
		iad.setGtidExecuted(wgFenced + "," + wgOwnUUID + ":1")
		stop.Release()
	}()
	// The topology manager's hold hooks: a source the abort leaves fenced
	// beside a writer stays held, or a restarted sidecar of it, told it is
	// active again, would clear its fence through its safety net.
	opts := wgHandoffOptions()
	var held, released int
	opts.LeaveSourceHeld = func() { held++ }
	opts.AfterSourceRelease = func() { released++ }
	_, err := controller.NewFailoverController(wgLogger()).ExecuteHandoff(context.Background(), iad, pdx, "iad", opts)
	if err == nil {
		t.Fatal("the handoff promoted a candidate that holds a transaction the source never had")
	}
	if !pdx.isSuperReadOnly() || !pdx.isReadOnly() {
		t.Fatalf("the abort gave pdx its writes back while iad answers writable: two writers (err: %v)", err)
	}
	if held != 1 || released != 0 {
		t.Fatalf("hold hooks: LeaveSourceHeld %d, AfterSourceRelease %d; want the source left held (1, 0)", held, released)
	}
}

// The handoff resets iad's channel and then finds that pdx's pod was
// replaced, on a data directory that came back older (1-94): the re-proof
// of the source's fence fails and the handoff aborts. The abort re-created
// iad's channel toward pdx's address, so iad (1-100) replicated from a
// source that lacks six of its transactions (the sweep's RepointDivergent,
// planned seeds 627 and 815). The channel is re-created only toward a
// source that holds the candidate's set now; recovery configures it later.
func TestDSTRegression_HandoffAbortDoesNotRepointTheCandidateAtARegressedSource(t *testing.T) {
	pdx, iad := wgHandoffSites()
	iad.clearChannelOnReset = true
	older := wgSourceUUID + ":1-94"
	reset := iad.blockOn(t, "ResetReplicaAll", true)
	go func() {
		<-reset.Entered()
		pdx.replacePod(podReplacement{gtidExecuted: &older})
		reset.Release()
	}()
	opts := wgHandoffOptions()
	opts.RestoreReplication = mysql.ReplicationSourceOpts{Host: wgPdxHost, User: "repl", Password: "secret"}
	_, err := controller.NewFailoverController(wgLogger()).ExecuteHandoff(context.Background(), iad, pdx, "iad", opts)
	if err == nil {
		t.Fatal("the handoff promoted iad although the source's fence could not be re-proven")
	}
	if n := iad.callCount("ChangeReplicationSource"); n != 0 {
		t.Fatalf("the abort re-pointed iad (1-100) at pdx, which came back holding 1-94: %d CHANGE REPLICATION SOURCE (err: %v)", n, err)
	}
}

// The re-assert reads its peer dc2 read-only and clears dc1's
// super_read_only; between that clear and read_only=OFF, dc2's sidecar
// reports dc2 writable (an external read_only=0 on it). The lift went on,
// with dc2 writable beside it (the sweep's planned seed 5497, where a
// retiring manager's poll read dc2 writable in that window). The lift is
// deferred now, and dc1 goes back behind super_read_only.
func TestDSTRegression_ReassertDeferredWhenAPeerAnswersWritableMidLift(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: wgFenced}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-a", gtidExecuted: wgFenced}
	h := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	for i := 0; i < 3; i++ {
		h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateWritable, "", false)
		h.ask("dc2", "mysql-dc2-a", sidecar.FenceStateFenced, "", false)
		h.tick()
	}
	if s := h.tm.Status(); s.ActiveSite != "dc1" {
		t.Fatalf("setup: active site %q, want dc1", s.ActiveSite)
	}
	// dc1's sidecar fences it (an operator outage it lost the lease in);
	// the re-assert lifts it. At the lift, dc2 turns writable.
	dc1.setRO(true, true)
	clear := dc1.blockOn(t, "SetSuperReadOnly", true)
	go func() {
		<-clear.Entered()
		dc2.setRO(false, false)
		h.ask("dc2", "mysql-dc2-a", sidecar.FenceStateWritable, "", false)
		clear.Release()
	}()
	deferred := false
	for i := 0; i < 10; i++ {
		h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateFenced, "", false)
		h.tick()
		if !dc1.isReadOnly() && !dc2.isReadOnly() {
			t.Fatalf("poll %d: the re-assert lifted dc1 while dc2 answered writable: two writers", i)
		}
		if !deferred {
			select {
			case <-clear.Entered():
				// Check the deferral on the lift's own poll. Once dc2 is
				// fenced again a later poll may safely re-assert dc1.
				if !dc1.isReadOnly() || !dc1.isSuperReadOnly() || !dc2.isSuperReadOnly() {
					t.Fatal("the deferred lift did not leave both sites fenced")
				}
				deferred = true
			default:
			}
		}
	}
	if !deferred || dc1.isReadOnly() {
		t.Fatal("dc1 should be lifted after the peer is fenced again")
	}
}

// The sweep's planned seed 326: an ordered update hands pdx to iad. After
// the handoff fenced pdx, an external read_only=0 opens iad, and the
// operator can no longer read iad; pdx's sidecar, which still pings it,
// relays it writable. The handoff's promotion finds iad's extra
// transaction and aborts. The abort read nothing of iad and asked nobody,
// and gave pdx its writes back beside it. It asks the topology manager
// what it last heard of the other sites now, and leaves pdx fenced and
// held.
func TestDSTRegression_HandoffAbortLeavesSourceFencedOnARelayedWritableCandidate(t *testing.T) {
	logger := wgLogger()
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	pdx, iad := wgHandoffSites()
	sites := []controller.SiteTopologyConfig{
		{Name: "pdx", Zone: "zone-pdx", LoadBalancerIP: "10.0.0.2", Role: "primary-candidate", Host: wgPdxHost},
		{Name: "iad", Zone: "zone-iad", LoadBalancerIP: "10.0.0.1", Role: "primary-candidate", Host: "mysql-lion-iad.default.svc.cluster.local"},
	}
	fc := controller.NewFailoverControllerWithClock(logger, clk)
	tm := controller.NewTopologyManagerWithClock(
		controller.TopologyConfig{Name: "lion", Sites: sites, FailureThreshold: 3, RecoveryThreshold: 2, SidecarFence: gateTiming},
		[]mysql.Checker{pdx, iad}, fc, controller.NewUpdateController(fc, logger), nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"},
		newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk,
	)
	tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	tm.ApplyUpdate = func(context.Context, string) error { return nil }
	report := func(site, pod string, state sidecar.FenceState, peers ...sidecar.PeerFenceReport) {
		tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
			Fence: sidecar.FenceReport{State: state}, Peers: peers, Pod: pod})
	}
	for i := 0; i < 4; i++ {
		report("pdx", "mysql-lion-pdx-0", sidecar.FenceStateWritable)
		report("iad", "mysql-lion-iad-0", sidecar.FenceStateFenced)
		clk.Advance(2 * time.Second)
		tm.Poll(context.Background())
	}
	if s := tm.Status(); s.ActiveSite != "pdx" {
		t.Fatalf("setup: active site = %q, want pdx", s.ActiveSite)
	}
	stop := iad.blockOn(t, "StopReplica", false)
	go func() {
		<-stop.Entered()
		iad.setRO(false, false)
		iad.setGtidExecuted(wgFenced + "," + wgOwnUUID + ":1")
		iad.failNextCalls("CheckReadOnly", 1000)
		report("pdx", "mysql-lion-pdx-0", sidecar.FenceStateFenced,
			sidecar.PeerFenceReport{Site: "iad", Pod: "mysql-lion-iad-0", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		stop.Release()
	}()
	tm.SetSpecDriftSites([]string{"pdx"})
	tm.Poll(context.Background())
	select {
	case <-stop.Entered():
	case <-time.After(10 * time.Second):
		t.Fatal("setup: the handoff never reached iad's STOP REPLICA")
	}
	deadline := time.Now().Add(10 * time.Second)
	for tm.OrderedUpdateClaimedForSim() {
		if time.Now().After(deadline) {
			t.Fatal("the ordered update did not end")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !pdx.isSuperReadOnly() || !pdx.isReadOnly() {
		t.Fatal("the abort gave pdx its writes back while pdx's sidecar relayed iad writable: two writers")
	}
}
