package component

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// The emergency failover's fence gate with fence protocol 3 (issue #389):
// the old primary's fence is proven from evidence bound to its pods, so a
// failover whose old primary is gone or killed no longer waits out the
// operator lease, and a replacement pod's fence never stands in for the
// pod that may still run. These tests drive the real TopologyManager and
// FailoverController; sidecar requests go through SidecarActiveSite as the
// /active-site handler sends them.

// gateTiming is the default sidecar timing of a two-site group.
var gateTiming = sidecar.NewFenceTiming(20*time.Second, 5*time.Second, 1)

// newFenceGateHarness is a two-site harness, dc1 the writable primary, with
// the gate on and no anti-flap cooldown.
func newFenceGateHarness(t *testing.T) *testHarness {
	t.Helper()
	return newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
}

// newFenceGateHarnessPods is newFenceGateHarness whose MySQL servers run in
// the pods dc1Pod and dc2Pod (their @@hostname). A warm harness's gate
// has run for an hour; a cold one starts with the harness, as after an
// operator restart.
func newFenceGateHarnessPods(t *testing.T, dc1Pod, dc2Pod string, warm bool) *testHarness {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	dc1 := &mockMySQL{readOnly: false, hostname: dc1Pod}
	dc2 := &mockMySQL{readOnly: true, hostname: dc2Pod}
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             defaultTwoSiteConfig(),
		PollInterval:      int64(2 * time.Second),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		SidecarFence:      gateTiming,
	}
	h := &testHarness{
		dc1MySQL: dc1,
		dc2MySQL: dc2,
		tainter:  newMockTainter(),
		hub:      platform.NewHub(logger),
		dns:      &mockDNS{},
		logger:   logger,
		clock:    clk,
	}
	h.tm = controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2}, controller.NewFailoverControllerWithClock(logger, clk),
		nil, nil, controller.BootstrapConfig{}, h.tainter, h.hub, h.dns, logger, clk)
	if warm {
		h.tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	}
	h.pollN(2)
	if got := h.tm.Status().ActiveSite; got != "dc1" {
		t.Fatalf("active site %q before the fault, want dc1", got)
	}
	return h
}

// ask is one /active-site request of a sidecar.
func (h *testHarness) ask(site, pod string, state sidecar.FenceState, token string, terminating bool, peers ...sidecar.PeerFenceReport) sidecar.ActiveSiteAnswer {
	return h.tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site:           site,
		Protocol:       sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(),
		Fence:          sidecar.FenceReport{State: state},
		Peers:          peers,
		Pod:            pod,
		DemoteToken:    token,
		Terminating:    terminating,
	})
}

// askEnding is pod's sidecar reporting on SIGTERM that its mysqld stopped,
// while the Kubernetes API lists the pod as being deleted.
func (h *testHarness) askEnding(site, pod string) sidecar.ActiveSiteAnswer {
	a, _ := h.tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{
		Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
		Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}, Terminating: true,
	}, controller.AuxRequest{Accepted: true, Listed: []controller.ListedPod{{Name: pod, Site: site, Ending: true}}})
	return a
}

// tick advances the fake clock one poll interval and polls.
func (h *testHarness) tick() {
	h.clock.Advance(2 * time.Second)
	h.tm.Poll(context.Background())
}

func (h *testHarness) dc2Granted() bool { return !h.dc2MySQL.isReadOnly() }

// demoted is the site the operator demotes, as dc2's sidecar learns it.
func (h *testHarness) demoted() sidecar.ActiveSiteAnswer {
	return h.ask("dc2", "mysql-dc2-a", sidecar.FenceStateReadOnly, "", false)
}

// The pod-gone failover (scenarios 01, 09, 12, 23): the old primary's pod
// was deleted; its sidecar reported mysqld gone during its termination and
// got the acknowledgement. The promotion follows detection with no gate
// wait, where it used to wait out the lease (about 30s).
func TestFenceGatePods_PodGoneFailsOverAtDetection(t *testing.T) {
	h := newFenceGateHarness(t)
	h.demoted() // dc2's sidecar is in touch
	// The termination is reported before the operator loses dc1: no
	// demotion stands yet, so it is not acknowledged and proves nothing;
	// the sidecar keeps reporting it every second.
	if a := h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, "", true); a.AckTerminated != "" {
		t.Fatalf("answer %+v acknowledges a termination with no demotion", a)
	}
	h.dc1MySQL.setError(errDown)
	start := h.clock.Now()
	acked := false
	for i := 0; i < 8 && !h.dc2Granted(); i++ {
		h.tick()
		if !acked {
			acked = h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, "", true).AckTerminated == "mysql-dc1-a"
		}
		h.tm.ServeFenceWakeForSim(context.Background())
	}
	if !acked {
		t.Fatal("the termination reported after the demotion was not acknowledged")
	}
	if !h.dc2Granted() {
		t.Fatal("dc2 not promoted within the failure threshold")
	}
	if took := h.clock.Now().Sub(start); took > 4*2*time.Second {
		t.Errorf("the failover took %s, more than detection", took)
	}
}

// A hung old primary whose sidecar is alive (scenario 57): the demotion is
// published when the operator's own fence write fails, the sidecar kills
// mysqld and reports it with the demotion's token, and the report wakes
// the failover at once, without waiting for the next poll.
func TestFenceGatePods_SidecarKillWakesTheFailover(t *testing.T) {
	h := newFenceGateHarness(t)
	h.dc1MySQL.setError(errDown)
	for i := 0; i < 5 && len(h.demoted().Demotes) == 0; i++ {
		h.tick()
	}
	a := h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateWritable, "", false)
	site, token := soleDemotion(t, a)
	if site != "dc1" || token == "" {
		t.Fatalf("answer %+v does not demote dc1 with a token", a)
	}
	if h.dc2Granted() {
		t.Fatal("dc2 promoted before dc1's fence was proven")
	}
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateKilled, token, false)
	start := h.clock.Now()
	if !h.tm.ServeFenceWakeForSim(context.Background()) {
		t.Fatal("the proving report did not wake the failover")
	}
	if !h.dc2Granted() {
		t.Fatal("dc2 not promoted by the woken decision")
	}
	if !h.clock.Now().Equal(start) {
		t.Errorf("the woken decision took %s of fake time", h.clock.Now().Sub(start))
	}
}

// The replacement pod's fence does not prove the old pod's: the old pod,
// still writable and heard through its peer, holds the promotion back. Nor
// does the replacement being served the demotion shorten the gate to that
// answer's deadline (17s here): only the old pod's lease deadline (from
// the publication, request timeout plus lease plus fence budget and slack,
// 30s) lets the failover go ahead without its proof.
func TestFenceGatePods_ReplacementPodDoesNotProveTheOldOne(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-old", "mysql-dc2-a", true)
	h.dc1MySQL.setError(errDown)
	var token string
	for i := 0; i < 5 && token == ""; i++ {
		h.tick()
		_, token = soleDemotion(t, h.demoted())
	}
	if token == "" {
		t.Fatal("no demotion published after dc1 was lost")
	}
	published := h.clock.Now()
	leaseDeadline := published.Add(gateTiming.RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget() + 3*time.Second)
	relayOld := func() {
		// The replacement fenced on the demotion; the old pod still runs
		// writable, cut off from the operator, and its peer relays it.
		h.ask("dc1", "mysql-dc1-new", sidecar.FenceStateFenced, token, false)
		h.ask("dc2", "mysql-dc2-a", sidecar.FenceStateReadOnly, "", false,
			sidecar.PeerFenceReport{Site: "dc1", Pod: "mysql-dc1-old", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
	}
	for h.clock.Now().Before(leaseDeadline.Add(-2 * time.Second)) {
		relayOld()
		h.tm.ServeFenceWakeForSim(context.Background())
		h.tick()
		if h.dc2Granted() {
			t.Fatalf("dc2 promoted %s after the demotion while dc1's old pod reports writable", h.clock.Now().Sub(published))
		}
	}

	// Past the deadline, a writable state of the old pod confirmed after
	// it for certain (by the relay's request-timeout margin) blocks the
	// gate: its sidecar has not fenced it although its lease ran out.
	var wait *controller.OldPrimaryFenceWait
	h.tm.StatusCallback = func(s controller.TopologySnapshot) {
		if s.OldPrimaryFenceWait != nil {
			wait = s.OldPrimaryFenceWait
		}
	}
	h.clock.Advance(leaseDeadline.Sub(h.clock.Now()) + 2*gateTiming.RequestTimeout() + time.Second)
	for i := 0; i < 10; i++ {
		relayOld()
		h.tm.ServeFenceWakeForSim(context.Background())
		h.tick()
		if h.dc2Granted() {
			t.Fatalf("dc2 promoted %s after the demotion while dc1's old pod reports writable past the deadline", h.clock.Now().Sub(published))
		}
	}
	if wait == nil || !wait.Blocked {
		t.Fatalf("fence wait %+v, want blocked by the old pod's writable report past the deadline", wait)
	}

	// The old pod's sidecar fences it at last: the gate goes ahead on the
	// lease deadline, and the replacement still proves nothing for it.
	for i := 0; i < 5 && !h.dc2Granted(); i++ {
		h.ask("dc2", "mysql-dc2-a", sidecar.FenceStateReadOnly, "", false,
			sidecar.PeerFenceReport{Site: "dc1", Pod: "mysql-dc1-old", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
		h.tick()
	}
	if !h.dc2Granted() {
		t.Fatal("dc2 not promoted once the old pod's peer relays it fenced")
	}
}

// A sidecar that predates protocol 3 names no pod, so its fence report
// cannot tell the old primary's pod from a replacement (#394): it proves
// nothing, and the failover waits for the lease bound (protocol 2 was
// never released).
func TestFenceGatePods_Protocol2SidecarWaitsForTheLease(t *testing.T) {
	h := newFenceGateHarness(t)
	h.dc1MySQL.setError(errDown)
	for i := 0; i < 5 && len(h.demoted().Demotes) == 0; i++ {
		h.tick()
	}
	published := h.clock.Now()
	h.clock.Advance(3 * time.Second)
	h.tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site:           "dc1",
		Protocol:       sidecar.FenceProtocolLease,
		ReachableForMs: time.Hour.Milliseconds(),
		Fence:          sidecar.FenceReport{State: sidecar.FenceStateFenced},
	})
	h.tick()
	if h.dc2Granted() {
		t.Fatal("dc2 promoted on a protocol 2 sidecar's site-keyed fence report")
	}
	bound := published.Add(gateTiming.RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget() + 3*time.Second)
	for i := 0; i < 30 && !h.dc2Granted(); i++ {
		h.demoted()
		h.tick()
	}
	if !h.dc2Granted() {
		t.Fatal("dc2 not promoted past the lease bound")
	}
	if h.clock.Now().Before(bound) {
		t.Fatalf("dc2 promoted %s after the publication, before the lease bound", h.clock.Now().Sub(published))
	}
}

// Review 4, item 4: a termination report in flight when the demotion is
// published (confirmed 0.5s before, arriving just after) proves nothing and
// is not acknowledged, even as the only known pod of the old site; the
// lingering sidecar's next report, echoing the demotion's token, does.
func TestFenceGatePods_InFlightTerminationReportDoesNotCount(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-b", "mysql-dc2-a", true)
	h.demoted()
	h.dc1MySQL.setError(errDown)
	var token string
	for i := 0; i < 6 && token == ""; i++ {
		h.tick()
		_, token = soleDemotion(t, h.demoted())
	}
	if token == "" {
		t.Fatal("no demotion published")
	}
	report := func(token string, ageMs int64) sidecar.ActiveSiteAnswer {
		return h.tm.SidecarActiveSite(&sidecar.SidecarReport{
			Site: "dc1", Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(),
			Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent, AgeMs: ageMs},
			Pod:   "mysql-dc1-b", DemoteToken: token, Terminating: true,
		})
	}
	h.clock.Advance(100 * time.Millisecond)
	if a := report("", 600); a.AckTerminated != "" {
		t.Fatalf("answer %+v acknowledges an in-flight report", a)
	}
	if h.tm.ServeFenceWakeForSim(context.Background()) || h.dc2Granted() {
		t.Fatal("dc2 promoted on a report confirmed before the demotion")
	}
	h.clock.Advance(time.Second)
	if a := report(token, 0); a.AckTerminated != "mysql-dc1-b" {
		t.Fatalf("answer %+v, want the token-bound report acknowledged", a)
	}
	if !h.tm.ServeFenceWakeForSim(context.Background()) || !h.dc2Granted() {
		t.Fatal("dc2 not promoted on the token-bound termination report")
	}
}

// soleDemotion is the only member of an answer's demotion set, with its
// token; "" when the set is empty. The operator publishes at most one
// member here, so a larger set fails the test.
func soleDemotion(t testing.TB, a sidecar.ActiveSiteAnswer) (site, token string) {
	t.Helper()
	switch len(a.Demotes) {
	case 0:
		return "", ""
	case 1:
		return a.Demotes[0].Site, a.Demotes[0].Token
	}
	t.Errorf("answer %+v demotes more than one site", a)
	return "", ""
}
