package component

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Plans/final.md §6, P1a component tests: the operator's SQL fence never
// skips the gate (W3), the SQL census, the witness rule and the cold start,
// persistent failures and lastPrimary across operator restarts, and the
// primary re-assert's pod condition (#391).

// leaseBoundAfter is when the lease rule can prove a member added at added
// with a witness that has reached the operator for long.
func leaseBoundAfter(added time.Time) time.Time {
	return added.Add(gateTiming.RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget() + 3*time.Second)
}

// gateProcess is one operator process over dc1 and dc2: a fence-gate
// harness whose status is published into fg, restored from fg when it
// starts. Its anti-flap cooldown is 0 unless given.
func gateProcess(t *testing.T, dc1, dc2 *mockMySQL, clk *clock.FakeClock, fg *v1beta1.MysqlFailoverGroup, mu *sync.Mutex, warm bool, cooldown ...time.Duration) *testHarness {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             defaultTwoSiteConfig(),
		PollInterval:      int64(2 * time.Second),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		SidecarFence:      gateTiming,
	}
	for _, d := range cooldown {
		cfg.FailoverCooldown = int64(d)
	}
	h := &testHarness{dc1MySQL: dc1, dc2MySQL: dc2, tainter: newMockTainter(), hub: platform.NewHub(logger), dns: &mockDNS{}, logger: logger, clock: clk}
	h.tm = controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2}, controller.NewFailoverControllerWithClock(logger, clk),
		nil, nil, controller.BootstrapConfig{}, h.tainter, h.hub, h.dns, logger, clk)
	if warm {
		h.tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	}
	mu.Lock()
	h.tm.RestoreFailoverStateForSim(fg.DeepCopy(), noopRecorder())
	mu.Unlock()
	publishStatus(h.tm, fg, mu)
	return h
}

// loseDC1 makes the operator's pooled probes of dc1 fail (the old primary
// cut off from it) and ticks until the demotion is published. The pinned
// sessions the failover opens still reach whatever server answers there.
func loseDC1(t *testing.T, h *testHarness) (token string, added time.Time) {
	t.Helper()
	h.dc1MySQL.failNextCalls("CheckReadOnly", 1<<20)
	for i := 0; i < 8 && token == ""; i++ {
		h.tick()
		_, token = soleDemotion(t, h.demoted())
	}
	if token == "" {
		t.Fatal("no demotion published after dc1 was lost")
	}
	return token, h.clock.Now()
}

// tickWithWitness ticks n times with dc2's sidecar (reachable for long)
// reporting each time, and returns whether dc2 was granted.
func tickWithWitness(h *testHarness, n int) bool {
	for i := 0; i < n && !h.dc2Granted(); i++ {
		h.demoted()
		h.tm.ServeFenceWakeForSim(context.Background())
		h.tick()
	}
	return h.dc2Granted()
}

// #394 item 4: the operator's SQL fence reaches a replacement pod behind
// the old primary's address; the old pod, cut off, may still run. The
// fence is no proof for it: the failover waits for the old pod's proof or
// the lease bound. It used to promote at detection.
func TestFenceGatePods_SQLFenceOnReplacementWaitsForTheOldPod(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
	h.dc1MySQL.replacePod(podReplacement{hostname: "mysql-dc1-b"})
	_, added := loseDC1(t, h)
	if !h.dc1MySQL.isSuperReadOnly() {
		t.Fatal("the operator's fence did not reach the replacement")
	}
	for h.clock.Now().Before(leaseBoundAfter(added).Add(-2 * time.Second)) {
		if tickWithWitness(h, 1) {
			t.Fatalf("dc2 promoted %s after the demotion on a fence of the replacement pod", h.clock.Now().Sub(added))
		}
	}
	if !tickWithWitness(h, 10) {
		t.Fatal("dc2 not promoted past the lease bound")
	}
}

// The operator's own fence of the only pod is not a proof either (D13):
// the pod's sidecar must echo the demotion's token.
func TestFenceGatePods_SQLFenceOnTheOnlyPodWaitsForItsToken(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
	token, _ := loseDC1(t, h)
	if tickWithWitness(h, 3) {
		t.Fatal("dc2 promoted on the operator's own fence, without the pod's token")
	}
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateFenced, token, false)
	if !h.tm.ServeFenceWakeForSim(context.Background()) || !h.dc2Granted() {
		t.Fatal("dc2 not promoted on the pod's token-bound fence")
	}
}

// An answer served before the demotion, in flight, reaches the old pod's
// sidecar after the operator's fence and its safety net clears the fence:
// the gate, which needs the token, does not grant on the operator's fence.
func TestFenceGatePods_InFlightAnswerCannotUndoTheOperatorFence(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
	token, _ := loseDC1(t, h)
	h.dc1MySQL.setRO(false, false) // the stale answer's clear
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateWritable, "", false)
	if tickWithWitness(h, 5) {
		t.Fatal("dc2 promoted while the old pod is writable again")
	}
	// The sidecar learns the demotion and fences again.
	h.dc1MySQL.setRO(true, true)
	h.clock.Advance(3 * time.Second)
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateFenced, token, false)
	h.tm.ServeFenceWakeForSim(context.Background())
	if !tickWithWitness(h, 3) {
		t.Fatal("dc2 not promoted once the pod echoed the token")
	}
}

// A pod of the old primary's site that the operator heard only over SQL
// (one probe reached it) must prove its fence too. It used to be granted at
// detection on the other pod's termination.
func TestFenceGatePods_GhostSeenOnlyOverSQLMustProve(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
	h.dc1MySQL.mu.Lock()
	h.dc1MySQL.hostname = "mysql-dc1-ghost"
	h.dc1MySQL.mu.Unlock()
	h.tick() // one probe reaches the ghost
	h.dc1MySQL.mu.Lock()
	h.dc1MySQL.hostname = "mysql-dc1-a"
	h.dc1MySQL.mu.Unlock()
	token, added := loseDC1(t, h)
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, token, true)
	h.tm.ServeFenceWakeForSim(context.Background())
	if tickWithWitness(h, 3) {
		t.Fatal("dc2 promoted at detection with the SQL-heard ghost unproven")
	}
	for h.clock.Now().Before(leaseBoundAfter(added).Add(-2 * time.Second)) {
		if tickWithWitness(h, 1) {
			t.Fatalf("dc2 promoted %s after the demotion with the ghost unproven", h.clock.Now().Sub(added))
		}
	}
	if !tickWithWitness(h, 10) {
		t.Fatal("dc2 not promoted past the lease bound")
	}
}

// D14: with no witness sidecar, the pod proof does not hold either: pods
// the operator never heard are not bounded. It used to grant at ~6s.
func TestFenceGatePods_NoWitnessNoPodProof(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
	// dc2's sidecar has never reported.
	h.dc1MySQL.failNextCalls("CheckReadOnly", 1<<20)
	var token string
	for i := 0; i < 8 && token == ""; i++ {
		h.tick()
		if d := h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, "", true).Demotes; len(d) > 0 {
			token = d[0].Token
		}
	}
	if token == "" {
		t.Fatal("no demotion published")
	}
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, token, true)
	for i := 0; i < 30; i++ {
		h.tm.ServeFenceWakeForSim(context.Background())
		h.tick()
		if h.dc2Granted() {
			t.Fatalf("dc2 promoted with no witness sidecar heard, tick %d", i)
		}
	}
}

// D3: right after an operator start the pod proof waits for witness
// coverage (about S+30s here), however soon the old pod proves its fence.
func TestFenceGatePods_ColdStartPodProofWaitsForWitnessCoverage(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", false)
	start := h.clock.Now()
	h.demoted()
	token, _ := loseDC1(t, h)
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateAbsent, token, true)
	bound := leaseBoundAfter(start)
	for h.clock.Now().Before(bound.Add(-2 * time.Second)) {
		if tickWithWitness(h, 1) {
			t.Fatalf("dc2 promoted %s after the operator started, before witness coverage", h.clock.Now().Sub(start))
		}
	}
	if !tickWithWitness(h, 10) {
		t.Fatal("dc2 not promoted once the witness covered the start")
	}
}

// An operator restart while the gate waits: the new process, which heard
// nothing of dc1, keeps the old primary gated (lastPrimary) instead of
// promoting at detection.
func TestFenceGate_OperatorRestartMidGateKeepsTheOldPrimary(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a"}
	dc2 := &mockMySQL{readOnly: true, hostname: "mysql-dc2-a"}
	p1 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	p1.pollN(3)
	loseDC1(t, p1)
	if tickWithWitness(p1, 2) {
		t.Fatal("setup: dc2 promoted before the restart")
	}
	p1.tm.Stop()
	restart := clk.Now()
	p2 := gateProcess(t, dc1, dc2, clk, fg, &mu, false)
	for clk.Now().Before(leaseBoundAfter(restart).Add(-2 * time.Second)) {
		if tickWithWitness(p2, 1) {
			t.Fatalf("the restarted operator promoted dc2 %s after its start, with dc1 unproven", clk.Now().Sub(restart))
		}
	}
	if !tickWithWitness(p2, 15) {
		t.Fatal("the restarted operator never promoted dc2")
	}
}

// A fence failure survives an operator restart through
// status.fenceGate.unresolvedFenceFailures: the new process stays blocked.
func TestFenceGate_FailureSurvivesOperatorRestart(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a"}
	dc2 := &mockMySQL{readOnly: true, hostname: "mysql-dc2-a"}
	p1 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	p1.pollN(3)
	loseDC1(t, p1)
	p1.ask("dc1", "mysql-dc1-a", sidecar.FenceStateFailed, "", false)
	p1.tick()
	mu.Lock()
	persisted := fg.Status.FenceGate != nil && len(fg.Status.FenceGate.UnresolvedFenceFailures) == 1
	mu.Unlock()
	if !persisted {
		t.Fatalf("the failure was not written to status: %+v", fg.Status.FenceGate)
	}
	p1.tm.Stop()
	p2 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	var wait *controller.OldPrimaryFenceWait
	p2.tm.StatusCallback = func(s controller.TopologySnapshot) {
		if s.OldPrimaryFenceWait != nil {
			wait = s.OldPrimaryFenceWait
		}
	}
	if tickWithWitness(p2, 60) {
		t.Fatal("the restarted operator promoted past a fence failure it restored")
	}
	if wait == nil || !wait.Blocked {
		t.Fatalf("fence wait %+v, want blocked by the restored failure", wait)
	}
}

// A reachable old primary whose fence is not proven yet is held without a
// fence write per poll; exactly one of the promotion and the re-assert
// happens. It used to fence it every poll.
func TestAwaitOldPrimaryFence_ReachableFencedOldPrimaryNoChurn(t *testing.T) {
	h := newFenceGateHarnessPods(t, "mysql-dc1-a", "mysql-dc2-a", true)
	h.dc1MySQL.failNextCalls("CheckReadOnly", 3)
	for i := 0; i < 10; i++ {
		h.demoted()
		h.tick()
	}
	fences := 0
	for _, s := range h.dc1MySQL.statements() {
		if s == "SetSuperReadOnly:on" {
			fences++
		}
	}
	if fences > 1 {
		t.Fatalf("%d fence writes to the reachable old primary over 10 polls, want at most 1: %v", fences, h.dc1MySQL.statements())
	}
	if h.dc2Granted() == !h.dc1MySQL.isReadOnly() {
		t.Fatalf("dc2 granted = %v, dc1 writable = %v: want exactly one primary", h.dc2Granted(), !h.dc1MySQL.isReadOnly())
	}
}

// #391 across three operator processes: the first sees dc1 primary, dc1
// self-fences while no operator runs, the second writes NoPrimary status
// (status.activeSite blank) and stops, the third re-asserts dc1 from
// status.fenceGate.lastPrimary. The third used to wedge.
func TestPrimaryReassert_LastPrimarySurvivesNoPrimaryStatus(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gtid := "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-a", gtidExecuted: gtid}
	p1 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	p1.pollN(3)
	p1.tm.Stop()
	dc1.setRO(true, true) // its sidecar fenced it during the outage
	p2 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	p2.tm.Poll(context.Background())
	p2.tm.Stop()
	mu.Lock()
	active := fg.Status.ActiveSite
	mu.Unlock()
	if active != "" {
		t.Fatalf("setup: status.activeSite = %q after the second process, want NoPrimary's blank", active)
	}
	p3 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	for i := 0; i < 6 && dc1.isReadOnly(); i++ {
		p3.tick()
	}
	if dc1.isReadOnly() {
		t.Fatal("the third operator left the self-fenced last primary fenced: NO PRIMARY")
	}
	if !dc2.isReadOnly() {
		t.Fatal("dc2 was made writable")
	}
}

// A re-assert does not lift a replacement pod while another pod of the
// site the operator heard (the old one) has not proven its fence. It used
// to lift it.
func TestPrimaryReassert_ReplacementNotLiftedWhileOldPodUnproven(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gtid := "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-a", gtidExecuted: gtid}
	h := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	h.pollN(3)
	// The old pod is cut off but its sidecar still reports it (not
	// fenced); its replacement takes the address, fenced at its start.
	h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateWritable, "", false)
	dc1.replacePod(podReplacement{hostname: "mysql-dc1-b"})
	dc1.setRO(true, true)
	for i := 0; i < 8; i++ {
		h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateReadOnly, "", false)
		h.tick()
		if !dc1.isReadOnly() {
			t.Fatalf("the replacement was lifted at tick %d with the old pod unproven", i)
		}
	}
	// The old pod's sidecar fences it at last. That alone lifts nothing: a
	// safety net of that pod may clear the fence again (#416).
	h.clock.Advance(3 * time.Second)
	for i := 0; i < 4; i++ {
		h.ask("dc1", "mysql-dc1-a", sidecar.FenceStateFenced, "", false)
		h.demoted()
		h.tick()
		if !dc1.isReadOnly() {
			t.Fatalf("the replacement was lifted at tick %d on a read-only answer of the old pod", i)
		}
	}
	// It stops, and the kubelet starts it no more: the replacement is lifted.
	h.clock.Advance(3 * time.Second)
	h.askEnding("dc1", "mysql-dc1-a")
	for i := 0; i < 6 && dc1.isReadOnly(); i++ {
		h.demoted()
		h.tick()
	}
	if dc1.isReadOnly() {
		t.Fatal("the replacement was not lifted once the old pod had ended")
	}
}

// A fresh-deploy seed that self-fenced while the operator restarted (which
// forgets that it named the seed) is re-asserted as the last primary.
func TestFreshDeploy_RestartAmnesiaSelfFencedSeedReasserted(t *testing.T) {
	dc1 := &mockMySQL{readOnly: true, superReadOnly: true}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true}
	h := newBootstrapHarness(t, dc1, dc2)
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	publishStatus(h.tm, fg, &mu)
	h.pollN(1)
	waitForPhase(t, h.tm, controller.BootstrapPhaseDone, 2*time.Second)
	h.pollN(3)
	if seedFenced(dc1) {
		t.Fatal("setup: the seed is not writable")
	}
	h.tm.Stop()
	_ = dc1.SetSuperReadOnly(context.Background(), true) // its sidecar fenced it
	dc2.hostname = "mysql-dc2-a"
	h2 := newBootstrapHarness(t, dc1, dc2)
	h2.tm.AnswerActiveSiteFrom(nil, controller.AuxRequest{Listed: []controller.ListedPod{{Site: "dc2", Name: dc2.hostname}}})
	h2.clock.Advance(22 * time.Second) // the predecessor's safety-net answers have settled
	mu.Lock()
	h2.tm.RestoreFailoverStateForSim(fg.DeepCopy(), noopRecorder())
	mu.Unlock()
	for i := 0; i < 6 && seedFenced(dc1); i++ {
		h2.pollN(1)
	}
	if seedFenced(dc1) {
		t.Fatal("the restarted operator left the self-fenced seed fenced")
	}
	if !seedFenced(dc2) {
		t.Fatal("dc2 was made writable")
	}
}

var _ = slices.Contains[[]string]
var _ = strings.Contains
