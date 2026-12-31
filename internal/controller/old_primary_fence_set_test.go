package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// Plans/final.md §6, P1a: the suspect set, the demotion set, the witness
// rule, persistent failures, the SQL census, the timing ceiling, the legacy
// path, the pinned old-primary steps and the manager lifecycle.

// gateRtt etc. are the default timing's parts (gateTiming).
var (
	gateRtt   = gateTiming.RequestTimeout()
	gateLease = gateTiming.LeaseTimeout
	gateTTL   = gateTiming.AttestationTTL()
	gateB     = gateTiming.FenceBudget()
)

// leaseBound is when the lease rule proves a member added at added whose
// witness has reached the operator for long: added + rtt + L + B + s.
func leaseBound(added time.Time) time.Time {
	return added.Add(gateRtt + gateLease + gateB + fenceGateSlack)
}

// newGateTopologyManagerN is newGateTopologyManager with n promotable sites
// dc1..dcn, dc1 the writable primary.
func newGateTopologyManagerN(t *testing.T, n int) (*TopologyManager, []*mockMySQL, *clock.FakeClock) {
	t.Helper()
	cfg := testTopologyConfig()
	dbs := []*mockMySQL{{readOnly: false, hostname: gatePod("dc1")}, {readOnly: true, hostname: gatePod("dc2")}}
	for i := 3; i <= n; i++ {
		name := "dc" + string(rune('0'+i))
		cfg.Sites = append(cfg.Sites, SiteTopologyConfig{Name: name, Zone: "lion-" + name, LoadBalancerIP: "3.3.3." + string(rune('0'+i)),
			Role: state.SiteRolePrimaryCandidate, TaintSelector: taintSelector(name), Host: "mysql-" + name})
		dbs = append(dbs, &mockMySQL{readOnly: true, hostname: gatePod(name)})
	}
	cfg.SidecarFence = sidecar.NewFenceTiming(gateLease, gateTiming.CheckInterval, n-1)
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	checkers := make([]mysql.Checker, len(dbs))
	for i, d := range dbs {
		checkers[i] = d
	}
	tm := NewTopologyManagerWithClock(cfg, checkers, NewFailoverControllerWithClock(testLogger(), clk),
		nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	tm.failoverCooldown = 0
	tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	return tm, dbs, clk
}

// tokenOf is site's token in the published set.
func tokenOf(t *testing.T, tm *TopologyManager, site string) string {
	t.Helper()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	m := tm.fence.intent.member(site)
	if m == nil {
		t.Fatalf("%s is not a member of the published demotion", site)
	}
	return m.token
}

// witnessFor keeps dc2's sidecar (a long run of answered requests)
// reporting every second while the clock advances by d.
func witnessFor(tm *TopologyManager, clk *clock.FakeClock, d time.Duration) {
	for end := clk.Now().Add(d); clk.Now().Before(end); {
		clk.Advance(time.Second)
		refresh(tm)
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	}
}

// refresh keeps the published demotion alive, as each emergency attempt
// does.
func refresh(tm *TopologyManager) {
	if sites := tm.demotionPendingSites(); len(sites) > 0 {
		tm.publishDemotion(sites, "dc2")
	}
}

// Issue #394 item 1: a restarted operator with no failover history (status
// says NoPrimary) still knows the last primary from
// status.fenceGate.lastPrimary, and gates the failover on it.
func TestFenceGate_RestartWithNoHistoryGatesTheLostPrimary(t *testing.T) {
	for _, pod := range []string{gatePod("dc1"), ""} {
		t.Run("pod="+pod, func(t *testing.T) {
			tm, site0, site1, clk := newGateTopologyManager(t)
			// A restarted operator: its gate is cold.
			tm.fence.createdAt = clk.Now()
			start := clk.Now()
			tm.restoreFenceGateStatus(&v1beta1.FenceGateStatus{LastPrimary: &v1beta1.LastPrimaryPod{Site: "dc1", Pod: pod}})
			// This process never hears dc1 answer.
			loseSite(site0)
			for i := 0; i < 20 && tm.demotionPending() == ""; i++ {
				pollFor(tm, clk, tm.cfg.PollIntervalDuration())
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			}
			if promoted(site1) {
				t.Fatal("dc2 promoted at detection with no failover history: the lost primary was not gated")
			}
			if got := tm.demotionPending(); got != "dc1" {
				t.Fatalf("demotion pending %q, want dc1 (status.fenceGate.lastPrimary)", got)
			}
			// Nothing of dc1 was heard by this process, which started at
			// start: a pod of dc1 may have been renewed just before it, so
			// nothing proves dc1 fenced before start + rtt + lease + B + s.
			for clk.Now().Before(leaseBound(start).Add(-time.Second)) {
				pollFor(tm, clk, time.Second)
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				if promoted(site1) {
					t.Fatalf("dc2 promoted %s after the start, before dc1 was proven fenced", clk.Now().Sub(start))
				}
			}
			for i := 0; i < 10 && !promoted(site1); i++ {
				pollFor(tm, clk, time.Second)
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			}
			if !promoted(site1) {
				t.Fatal("dc2 never promoted once dc1's lease bound passed")
			}
		})
	}
}

// Analysis 1.8: the candidate is the site the operator last saw active (it
// self-fenced), and its peer is Unreachable: the peer may be a writer the
// operator never recorded.
func TestPossibleOldPrimaries_CandidateIsLastActiveGatesUnreachablePeer(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.mu.Lock()
	tm.lastActiveSite = "dc2"
	tm.getSite("dc1").state = state.StateUnreachable
	tm.getSite("dc2").state = state.StateReadOnly
	tm.mu.Unlock()
	if got := tm.possibleOldPrimaries("dc2"); !slices.Equal(got, []string{"dc1"}) {
		t.Fatalf("suspects %v, want [dc1]", got)
	}
}

// A stale failover target and an unrecorded writer: both are suspects, and
// the grant waits for both.
func TestPossibleOldPrimaries_StaleTargetAndUnrecordedWriter(t *testing.T) {
	tm, _, clk := newGateTopologyManagerN(t, 3)
	tm.mu.Lock()
	tm.lastFailoverTarget = "dc1"
	tm.getSite("dc1").state = state.StateReadOnly
	tm.getSite("dc2").state = state.StateUnreachable
	tm.getSite("dc3").state = state.StateReadOnly
	tm.mu.Unlock()
	// dc2 answered writable before it became unreachable: its pod was
	// heard over SQL.
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: gatePod("dc2")}, clk.Now(), clk.Now())
	got := tm.possibleOldPrimaries("dc3")
	if !slices.Equal(got, []string{"dc1", "dc2"}) {
		t.Fatalf("suspects %v, want [dc1 dc2]", got)
	}
	tm.publishDemotion(got, "dc3")
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced, token: tokenOf(t, tm, "dc1")}.ask(tm)
	podReport{site: "dc3", pod: gatePod("dc3"), state: sidecar.FenceStateReadOnly}.ask(tm)
	if p := tm.fenceGateVerdict(); p.proven {
		t.Fatalf("granted with dc2 unproven: %+v", p)
	}
	clk.Advance(time.Second)
	podReport{site: "dc2", pod: gatePod("dc2"), state: sidecar.FenceStateFenced, token: tokenOf(t, tm, "dc2")}.ask(tm)
	if p := tm.fenceGateVerdict(); !p.proven {
		t.Fatalf("not granted with both members proven: %+v", p)
	}
}

// Scenario 58: a reader is never a suspect.
func TestPossibleOldPrimaries_ReaderNeverASuspect(t *testing.T) {
	tm, _, _ := newGateTopologyManager3(t)
	tm.mu.Lock()
	tm.getSite("dc1").state = state.StateUnreachable
	tm.getSite("dc3").state = state.StateUnreachable
	tm.mu.Unlock()
	if got := tm.possibleOldPrimaries("dc2"); slices.Contains(got, "dc3") {
		t.Fatalf("suspects %v include the reader dc3", got)
	}
}

// D1: adding a member never resets another member's proof, and a delayed
// report echoing the first member's token still proves it.
func TestFenceGate_SetMemberAddedKeepsOtherProofs(t *testing.T) {
	tm, _, clk := newGateTopologyManagerN(t, 3)
	pollN(tm, 2)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	tok1 := tokenOf(t, tm, "dc1")
	clk.Advance(time.Second)
	tm.publishDemotion([]string{"dc1", "dc3"}, "dc2")
	if got := tokenOf(t, tm, "dc1"); got != tok1 {
		t.Fatalf("adding dc3 changed dc1's token %q -> %q", tok1, got)
	}
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced, token: tok1}.ask(tm)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("dc1 not proven by a report echoing its token after dc3 joined: %+v", p)
	}
	clk.Advance(time.Second)
	tm.publishDemotion([]string{"dc1", "dc3"}, "dc2")
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("dc1's proof lost on a refresh: %+v", p)
	}
}

// D1: a proven member reopens on a writable observation of its pods after
// its proof.
func TestFenceGate_ResolvedMemberReopensOnWritable(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced, token: tokenOf(t, tm, "dc1")}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("not proven: %+v", p)
	}
	// Past the request timeout: the writable answer is certainly after the
	// proof.
	clk.Advance(gateRtt + time.Second)
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateWritable}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("still proven after its pod answered writable: %+v", p)
	}
}

// D1: every member is re-evaluated after the relay-log drain; a failure
// reported during it blocks.
func TestFenceGate_RevalidatedAfterDrain(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	token := tokenOf(t, tm, "dc1")
	cand := &drainHook{mockMySQL: site1}
	cand.during = func() {
		cand.during = nil
		clk.Advance(3 * time.Second)
		podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFailed}.ask(tm)
	}
	tm.sites[1].mysql = cand
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced, token: token}.ask(tm)
	tm.ServeFenceWakeForSim(context.Background())
	if promoted(site1) {
		t.Fatal("dc2 promoted although dc1's pod reported a fence failure during the drain")
	}
}

// #394 item 2: an answer served to the old primary and then lost starts no
// shorter deadline, for a protocol 2 sidecar (no pod) and a protocol 3
// one that names no pod. The witness asks every second.
func TestFenceGate_LostDemotionAnswerProtocol2WaitsForLease(t *testing.T) {
	for _, protocol := range []int{sidecar.FenceProtocolLease, sidecar.FenceProtocol} {
		t.Run("protocol "+string(rune('0'+protocol)), func(t *testing.T) {
			tm, site0, _, clk := newGateTopologyManager(t)
			loseOldPrimary(t, tm, site0, clk)
			added := memberAdded(tm, "dc1")
			// Served once, writable; the answer is lost and dc1 goes silent.
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Protocol: protocol, ReachableForMs: time.Hour.Milliseconds(),
				Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
			for clk.Now().Before(leaseBound(added).Add(-time.Second)) {
				witnessFor(tm, clk, time.Second)
				if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
					t.Fatalf("proven %s after the demotion, before the lease bound (%s): %+v", clk.Now().Sub(added), leaseBound(added).Sub(added), p)
				}
			}
			witnessFor(tm, clk, 2*time.Second)
			if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
				t.Fatalf("not proven %s after the demotion: %+v", clk.Now().Sub(added), p)
			}
		})
	}
}

// #394 item 2, the peer's side: a peer reachable for long that was served
// once and then went silent vouches for nothing after it.
func TestFenceGate_PeerLostAnswerThenSilentVouchesForNothing(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	sidecarAsks(tm, "dc2", 10*time.Minute, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	for i := 0; i < 60; i++ {
		clk.Advance(time.Second)
		refresh(tm)
		if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
			t.Fatalf("proven %ds after the witness went silent: %+v", i+1, p)
		}
	}
	if p := tm.oldPrimaryFenceProof("dc1"); !strings.Contains(p.reason, "no peer sidecar vouches") {
		t.Errorf("reason %q does not say no witness vouches", p.reason)
	}
}

// The witness rule: a witness whose run of answered requests began at T0
// may have attested until T0 + rtt; that lasts the attestation TTL, so the
// bound moves to T0 + rtt + TTL + B + s, once the witness's later reports
// show the run covered it.
func TestFenceGate_WitnessRunBreakMovesTheBound(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	t0 := clk.Now()
	sidecarAsks(tm, "dc2", 0, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	bound := t0.Add(gateRtt + gateTTL + gateB + fenceGateSlack)
	for clk.Now().Before(bound.Add(-time.Second)) {
		clk.Advance(time.Second)
		refresh(tm)
		sidecarAsks(tm, "dc2", clk.Now().Sub(t0), sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
		if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
			t.Fatalf("proven at T0+%s, before the attestation bound T0+%s: %+v", clk.Now().Sub(t0), bound.Sub(t0), p)
		}
	}
	for i := 0; i < 3; i++ {
		clk.Advance(time.Second)
		refresh(tm)
		sidecarAsks(tm, "dc2", clk.Now().Sub(t0), sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	}
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("not proven at T0+%s: %+v", clk.Now().Sub(t0), p)
	}
}

// D14: with no witness the gate waits, and says why.
func TestFenceGate_NoWitnessWaitsWithReason(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	for i := 0; i < 300; i++ {
		clk.Advance(time.Second)
		refresh(tm)
	}
	p := tm.oldPrimaryFenceProof("dc1")
	if p.proven {
		t.Fatalf("proven with no witness: %+v", p)
	}
	if !strings.Contains(p.reason, "no peer sidecar vouches that the old primary's operator-outage attestations have ended (witnesses: dc2") {
		t.Fatalf("reason %q", p.reason)
	}
}

// A pod's fence failure survives the publication it was reported under: a
// later publication is blocked until a proof of the same pod lifts it.
func TestFenceGate_FailureSurvivesRepublication(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFailed}.ask(tm)
	tm.clearDemotion()
	clk.Advance(5 * time.Minute)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	witnessFor(tm, clk, time.Minute)
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.blocked || p.proven {
		t.Fatalf("verdict %+v, want blocked by the failure of the earlier publication", p)
	}
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateKilled, token: tokenOf(t, tm, "dc1")}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); p.blocked {
		t.Fatalf("still blocked after the pod's own proof: %+v", p)
	}
}

// The SQL census: super_read_only=1 proves nothing and revokes nothing; a
// writable or read_only-only answer supersedes the pod's earlier proofs.
func TestFenceGate_SQLSuperReadOnlyDoesNotRevokeSidecarProofs(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced, token: tokenOf(t, tm, "dc1")}.ask(tm)
	clk.Advance(time.Second)
	tm.observeSQL("dc1", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: gatePod("dc1")}, clk.Now(), clk.Now())
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("a SQL super_read_only=1 read revoked the token proof: %+v", p)
	}
}

func TestFenceGate_SQLWritableRevokesProof(t *testing.T) {
	for _, probe := range []mysql.IdentityProbe{{ReadOnly: false}, {ReadOnly: true}} {
		t.Run("readOnly="+map[bool]string{true: "1", false: "0"}[probe.ReadOnly], func(t *testing.T) {
			tm, site0, _, clk := newGateTopologyManager(t)
			loseOldPrimary(t, tm, site0, clk)
			podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFenced, token: tokenOf(t, tm, "dc1")}.ask(tm)
			clk.Advance(gateRtt + time.Second)
			probe.Hostname = gatePod("dc1")
			tm.observeSQL("dc1", probe, clk.Now(), clk.Now())
			if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
				t.Fatalf("a SQL read %+v after the proof left it standing: %+v", probe, p)
			}
		})
	}
}

// W4: a pod that reports a longer lease than the spec (a rollout lowering
// it is in flight) is waited for.
func TestFenceGate_OldPodLongerLeaseExtendsDeadline(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable},
		LeaseTimeoutMs: time.Minute.Milliseconds(), CheckIntervalMs: gateTiming.CheckInterval.Milliseconds(), PeerCount: 1})
	loseSite(site0)
	for i := 0; i < 20 && tm.demotionPending() == ""; i++ {
		pollFor(tm, clk, tm.cfg.PollIntervalDuration())
	}
	added := memberAdded(tm, "dc1")
	bound := added.Add(gateRtt + time.Minute + gateB + fenceGateSlack)
	for clk.Now().Before(bound.Add(-time.Second)) {
		witnessFor(tm, clk, time.Second)
		if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
			t.Fatalf("proven %s after the demotion, before the pod's own lease bound %s: %+v", clk.Now().Sub(added), bound.Sub(added), p)
		}
	}
	witnessFor(tm, clk, 3*time.Second)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
		t.Fatalf("not proven past the pod's lease bound: %+v", p)
	}
}

// D5: while a legacy sidecar is possible, neither the lease rule nor the
// unheard-pod bound proves a member; it is promoted at the deadline,
// labelled.
func TestFenceGate_LegacyPossibleNeverLeaseProven(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	tm.cfg.LegacyPossible = true
	loseOldPrimary(t, tm, site0, clk)
	added := memberAdded(tm, "dc1")
	witnessFor(tm, clk, leaseBound(added).Sub(clk.Now())-time.Second)
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("proven before the legacy deadline: %+v", p)
	}
	witnessFor(tm, clk, 2*time.Second)
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.proven || p.path != legacyPathDeadline || !strings.Contains(p.reason, "legacy sidecar: no operator lease") {
		t.Fatalf("verdict %+v, want the labelled legacy deadline", p)
	}
}

// D5: a pinned SQL read-back of the old pod with super_read_only=1, taken
// past the margin after the demotion, proves that pod early (labelled).
func TestFenceGate_LegacyEarlyExitOnPinnedReadBack(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	tm.cfg.LegacyPossible = true
	pollN(tm, 2)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	site0.mu.Lock()
	site0.readOnly, site0.superReadOnly = true, true
	site0.mu.Unlock()
	tm.legacyReadBacks(context.Background())
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("a read-back right at the demotion proved it: %+v", p)
	}
	clk.Advance(gateRtt + gateB + fenceGateSlack + time.Second)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	tm.legacyReadBacks(context.Background())
	p := tm.oldPrimaryFenceProof("dc1")
	if !p.proven || p.path != legacyPathEarly || !strings.Contains(p.reason, "pinned read-back") {
		t.Fatalf("verdict %+v, want the labelled early exit on the read-back", p)
	}
}

// D5 end to end: a legacy-path promotion is counted, evented and logged.
func TestFenceGate_LegacyDeadlineLabelled(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	tm.cfg.LegacyPossible = true
	counter := metrics.FenceGateLegacyPromotionsTotal.WithLabelValues(tm.metricsGroup(), legacyPathDeadline)
	before := promtestutil.ToFloat64(counter)
	loseOldPrimary(t, tm, site0, clk)
	added := memberAdded(tm, "dc1")
	for i := 0; i < 60 && !promoted(site1); i++ {
		pollFor(tm, clk, time.Second)
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	}
	if !promoted(site1) {
		t.Fatal("dc2 never promoted on the legacy deadline")
	}
	if clk.Now().Before(leaseBound(added)) {
		t.Fatalf("promoted %s after the demotion, before the legacy deadline", clk.Now().Sub(added))
	}
	if got := promtestutil.ToFloat64(counter) - before; got != 1 {
		t.Errorf("legacy promotions counter moved by %v, want 1", got)
	}
	snap := tm.buildSnapshot(nil)
	if g := snap.LegacyFenceGrant; g == nil || g.OldPrimary != "dc1" || g.Path != legacyPathDeadline {
		t.Errorf("snapshot legacy grant %+v, want dc1 on the deadline path", g)
	}
	if !strings.Contains(logs.String(), "emergency failover: promoting past an old primary whose sidecar may predate the operator lease") {
		t.Errorf("no legacy promotion WARN line:\n%s", logs.String())
	}
	if strings.Contains(logs.String(), "must have fenced it") {
		t.Errorf("the false lease text is still logged:\n%s", logs.String())
	}
}

// sessionLog records every statement of every pinned session of a
// checker, by session number.
type sessionLog struct {
	mu    sync.Mutex
	calls []string
	pins  int
}

func (l *sessionLog) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, s)
}

// spyChecker is a mockMySQL whose pinned sessions are logged.
type spyChecker struct {
	*mockMySQL
	log *sessionLog
}

func (c *spyChecker) PinSession(context.Context) (mysql.Session, error) {
	c.log.mu.Lock()
	c.log.pins++
	n := c.log.pins
	c.log.mu.Unlock()
	return &spySession{Session: mysql.CheckerSession(c.mockMySQL), n: n, log: c.log}, nil
}

type spySession struct {
	mysql.Session
	n   int
	log *sessionLog
}

func (s *spySession) rec(name string) { s.log.add(string(rune('0'+s.n)) + ":" + name) }
func (s *spySession) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	s.rec("ProbeIdentity")
	return s.Session.ProbeIdentity(ctx)
}
func (s *spySession) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	s.rec("ReadGTIDSnapshot")
	return s.Session.ReadGTIDSnapshot(ctx)
}
func (s *spySession) SetSuperReadOnly(ctx context.Context, on bool) error {
	s.rec("SetSuperReadOnly")
	return s.Session.SetSuperReadOnly(ctx, on)
}
func (s *spySession) KillAppSessions(ctx context.Context) (int, error) {
	s.rec("KillAppSessions")
	return s.Session.KillAppSessions(ctx)
}
func (s *spySession) GetGtidExecuted(ctx context.Context) (string, error) {
	s.rec("GetGtidExecuted")
	return s.Session.GetGtidExecuted(ctx)
}
func (s *spySession) CheckReadOnly(ctx context.Context) (bool, error) {
	s.rec("CheckReadOnly")
	return s.Session.CheckReadOnly(ctx)
}

// §4.3e: the fence, the kill and the catch-up's reads of a member all run
// on one pinned session.
func TestFenceOldPrimary_OneSessionForFenceKillAndCatchUp(t *testing.T) {
	log := &sessionLog{}
	old := &spyChecker{mockMySQL: &mockMySQL{readOnly: false, hostname: "mysql-dc1-old", gtidExecuted: catchUpFenced}, log: log}
	cand := catchUpCandidate(catchUpFenced)
	if _, err := runCatchUp(t, old, cand.Checker(), catchUpOpts()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if log.pins != 1 {
		t.Fatalf("%d pinned sessions to the old primary, want 1", log.pins)
	}
	want := []string{"1:ProbeIdentity", "1:ReadGTIDSnapshot", "1:SetSuperReadOnly", "1:ProbeIdentity", "1:KillAppSessions", "1:GetGtidExecuted"}
	if got := log.calls; len(got) < len(want) || !slices.Equal(got[:len(want)], want) {
		t.Fatalf("old primary session calls %v, want them to start with %v", got, want)
	}
	old.mu.Lock()
	pooled := old.checkReadOnlyCalls
	old.mu.Unlock()
	// The mock counts the session's identity reads too (CheckerSession
	// sends them through it); a pooled probe would add more.
	if pooled > 2 {
		t.Errorf("%d read_only probes of the old primary, want only the pinned session's", pooled)
	}
}

// §4.3e: read_only without super_read_only after a failed fence is what
// mysqld boots with, not the fence: the catch-up does not run, the gate
// decides.
func TestFenceOldPrimary_BootReadOnlyIsNotFenced(t *testing.T) {
	old := &mockMySQL{readOnly: true, hostname: "mysql-dc1-old", gtidExecuted: catchUpFenced,
		superReadOnlyErr: errors.New("Error 1205: Lock wait timeout exceeded")}
	cand := catchUpCandidate(catchUpBehind)
	var logs bytes.Buffer
	fc := NewFailoverController(slog.New(slog.NewTextHandler(&logs, nil)))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := fc.ExecuteWithOptions(ctx, cand.Checker(), old, "dc2", catchUpOpts()); err != nil {
		t.Fatalf("Execute = %v; a boot read_only old primary is not fenced, so no catch-up refuses it", err)
	}
	if strings.Contains(logs.String(), "treating it as fenced") || strings.Contains(logs.String(), "fenced old primary with super_read_only=ON") {
		t.Fatalf("a boot read_only answer counted as the fence:\n%s", logs.String())
	}
}

// §4.3e: a release refuses to unfence a server other than the one the
// failover fenced (the address now reaches a replacement pod).
func TestReleaseFence_RefusesAnotherServer(t *testing.T) {
	src := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc1-new"}
	var logs bytes.Buffer
	fc := NewFailoverController(slog.New(slog.NewTextHandler(&logs, nil)))
	fenced := sessionIdentity{probe: mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: "mysql-dc1-old"}, identified: true, sroKnown: true}
	before := false
	cause := errors.New("refused")
	err := fc.releaseFence(context.Background(), time.Second, emergencyFenceRelease, "dc2", "dc1", src, fenced, mysql.GTIDSet{}, cause, func() { before = true })
	if err == nil || !strings.Contains(err.Error(), "another server") {
		t.Fatalf("err = %v, want the release refused for another server", err)
	}
	if before {
		t.Error("the demotion was withdrawn although nothing is released")
	}
	if !src.superReadOnly || !src.readOnly {
		t.Fatal("the replacement pod was unfenced")
	}
	if !strings.Contains(logs.String(), "emergency failover: not unfencing: the old primary's address now reaches another server") ||
		!strings.Contains(logs.String(), "fencedPod=mysql-dc1-old") || !strings.Contains(logs.String(), "pod=mysql-dc1-new") {
		t.Fatalf("log:\n%s", logs.String())
	}
	// The same server is released.
	src.hostname = "mysql-dc1-old"
	if err := fc.releaseFence(context.Background(), time.Second, emergencyFenceRelease, "dc2", "dc1", src, fenced, mysql.GTIDSet{}, cause, func() { before = true }); err != cause {
		t.Fatalf("err = %v, want the cause (released)", err)
	}
	if !before || src.readOnly {
		t.Fatal("the fenced server was not released")
	}
}

// §4.3h: a manager that replaces another in the same process keeps its
// gate: coverage start, failures and the publication.
func TestManagerReplacement_InheritsFenceGate(t *testing.T) {
	prev, site0, _, clk := newGateTopologyManager(t)
	loseOldPrimary(t, prev, site0, clk)
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFailed}.ask(prev)
	created := prev.fence.createdAt
	prev.Stop()

	next, _, _, _ := newGateTopologyManager(t)
	next.fence.createdAt = clk.Now()
	next.inheritFenceGate(prev)
	if !next.fence.createdAt.Equal(created) {
		t.Errorf("coverage start %s, want the predecessor's %s", next.fence.createdAt, created)
	}
	next.fence.mu.Lock()
	failed, _ := next.failedLocked("dc1")
	members := next.fence.intent.sites()
	next.fence.mu.Unlock()
	if !failed {
		t.Error("the predecessor's fence failure was lost")
	}
	if !slices.Equal(members, []string{"dc1"}) {
		t.Errorf("publication %v, want [dc1]", members)
	}
}

// §4.3h: a stopped manager answers no /active-site request.
func TestRunner_StoppedManagerDoesNotAnswerActiveSite(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	r := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	nn := types.NamespacedName{Namespace: "ns", Name: "lion"}
	r.SetManagerForTest(nn, tm)
	report := &sidecar.SidecarReport{Site: "dc2", Protocol: sidecar.FenceProtocol}
	if _, ok := r.SidecarActiveSite(nn, report); !ok {
		t.Fatal("a running manager did not answer")
	}
	tm.Stop()
	if _, ok := r.SidecarActiveSite(nn, report); ok {
		t.Fatal("a stopped manager answered /active-site")
	}
}

var _ = testutil.TestLogger
