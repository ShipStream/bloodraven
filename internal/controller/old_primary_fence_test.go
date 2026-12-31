package controller

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// gateTiming is the default sidecar timing of a two-site group.
var gateTiming = sidecar.NewFenceTiming(20*time.Second, 5*time.Second, 1)

func newGateTopologyManager(t *testing.T) (*TopologyManager, *mockMySQL, *mockMySQL, *clock.FakeClock) {
	t.Helper()
	site0 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-old"}
	site1 := &mockMySQL{readOnly: true, hostname: "mysql-dc2-0"}
	cfg := testTopologyConfig()
	cfg.SidecarFence = gateTiming
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	tm := NewTopologyManagerWithClock(cfg, []mysql.Checker{site0, site1}, NewFailoverControllerWithClock(testLogger(), clk),
		nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	tm.failoverCooldown = 0
	// A gate that has run for an hour (warm): the unheard-pod bound counts
	// from its coverage start, so a freshly created gate waits about 55s
	// before any pod proof (TestFenceGatePods_ColdStart*).
	tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	return tm, site0, site1, clk
}

// sidecarAsks is one /active-site request from site's sidecar.
// The report names the site's pod as the fixture's MySQL names it
// (gatePod), and relayed peer reports without a pod name it too.
func sidecarAsks(tm *TopologyManager, site string, reachableFor time.Duration, own sidecar.FenceReport, peers ...sidecar.PeerFenceReport) sidecar.ActiveSiteAnswer {
	for i := range peers {
		if peers[i].Pod == "" {
			peers[i].Pod = gatePod(peers[i].Site)
		}
	}
	return tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site:           site,
		Protocol:       sidecar.FenceProtocol,
		ReachableForMs: reachableFor.Milliseconds(),
		Fence:          own,
		Peers:          peers,
		Pod:            gatePod(site),
	})
}

// gatePod is the pod of site in the gate fixture: the @@hostname its
// MySQL answers.
func gatePod(site string) string {
	if site == "dc1" {
		return "mysql-dc1-old"
	}
	return "mysql-" + site + "-0"
}

// loseSite makes every call to m fail, the fence write included.
func loseSite(m *mockMySQL) {
	err := errors.New("connection refused")
	m.setError(err)
	m.mu.Lock()
	m.superReadOnlyErr = err
	m.mu.Unlock()
}

func promoted(m *mockMySQL) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !m.readOnly
}

// pollFor polls once per poll interval for d of fake time.
func pollFor(tm *TopologyManager, clk *clock.FakeClock, d time.Duration) {
	step := tm.cfg.PollIntervalDuration()
	for elapsed := time.Duration(0); elapsed < d; elapsed += step {
		clk.Advance(step)
		pollN(tm, 1)
	}
}

// loseOldPrimary takes dc1 down and polls until the operator has decided to
// fail over and published the demotion.
func loseOldPrimary(t *testing.T, tm *TopologyManager, site0 *mockMySQL, clk *clock.FakeClock) {
	t.Helper()
	pollN(tm, 2)
	loseSite(site0)
	pollFor(tm, clk, 5*tm.cfg.PollIntervalDuration())
	if got := tm.demotionPending(); got != "dc1" {
		t.Fatalf("demotion pending %q after dc1 was lost, want dc1", got)
	}
}

// Issue #316: the operator cannot reach the old primary, so nothing it sends
// confirms the fence. It must not promote the candidate until the old
// primary's sidecar has fenced it, whatever the candidate's sidecar says.
func TestFenceGate_HoldsThePromotionUntilTheOldPrimaryIsProvenFenced(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	if promoted(site1) {
		t.Fatal("dc2 was promoted before any sidecar received the demotion")
	}

	answer := sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	if site, _ := soleDemotion(t, answer); site != "dc1" || answer.Protocol != sidecar.FenceProtocol {
		t.Fatalf("answer %+v does not demote dc1", answer)
	}
	pollFor(tm, clk, 5*time.Second)
	if promoted(site1) {
		t.Fatal("dc2 was promoted with dc1's fence unproven and its lease still running")
	}

	// dc1's sidecar, cut off from the operator, fenced on the relayed
	// demotion; dc2's sidecar relays that.
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
		sidecar.PeerFenceReport{Site: "dc1", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
	pollFor(tm, clk, time.Second)
	if !promoted(site1) {
		t.Fatal("dc2 was not promoted once dc1's sidecar reported the fence")
	}
	if got := tm.demotionPending(); got != "" {
		t.Errorf("demotion of %q still pending after the promotion", got)
	}
}

// A crashed old primary reports nothing. The operator promotes once its
// lease must have run out: the lease from the demotion's publication, plus
// the sidecar's fence budget.
func TestFenceGate_PromotesOnceTheOldPrimaryLeaseMustHaveRunOut(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	tm.fence.mu.Lock()
	since := memberAddedLocked(tm, "dc1")
	tm.fence.mu.Unlock()
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})

	deadline := since.Add(gateTiming.RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget() + fenceGateSlack)
	for clk.Now().Add(tm.cfg.PollIntervalDuration()).Before(deadline) {
		pollFor(tm, clk, tm.cfg.PollIntervalDuration())
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
		if promoted(site1) {
			t.Fatalf("dc2 promoted at %s, before dc1's lease must have run out (%s)", clk.Now(), deadline)
		}
	}
	pollFor(tm, clk, 2*time.Second)
	if !promoted(site1) {
		t.Fatalf("dc2 not promoted at %s, after the deadline %s", clk.Now(), deadline)
	}
}

// The old primary's sidecar answers but reports that it could neither
// write super_read_only nor kill mysqld: promoting would leave two
// writable primaries, so the gate blocks past every deadline.
func TestFenceGate_BlocksOnAReportedFenceFailure(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFailed})
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
	pollFor(tm, clk, 2*time.Minute)
	if promoted(site1) {
		t.Fatal("dc2 was promoted while dc1's sidecar reports its fence failed")
	}
	if p := tm.oldPrimaryFenceProof("dc1"); !p.blocked || !strings.Contains(p.reason, "kill mysqld") {
		t.Fatalf("proof %+v, want blocked on the failed fence", p)
	}
	tm.mu.RLock()
	wait := tm.fenceWait
	tm.mu.RUnlock()
	if wait == nil || !wait.Blocked {
		t.Fatalf("recorded wait %+v, want a blocked wait for the Event", wait)
	}

	// The sidecar killed mysqld after all.
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateKilled})
	pollFor(tm, clk, time.Second)
	if !promoted(site1) {
		t.Fatal("dc2 not promoted once dc1's sidecar reported mysqld killed")
	}
}

// A report from before the demotion proves nothing about the old
// primary now.
func TestFenceGate_IgnoresAReportFromBeforeTheDemotion(t *testing.T) {
	tm, site0, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced, AgeMs: 0})
	clk.Advance(time.Minute)
	loseSite(site0)
	pollFor(tm, clk, 5*tm.cfg.PollIntervalDuration())
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("a fence reported before the demotion proved it: %+v", p)
	}
}

// The demotion lives only while the emergency path keeps it: it lapses
// without a refresh, and ends when the old primary is the only writable
// site again.
func TestFenceGate_DemotionLifetime(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	a := sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{})
	if site, _ := soleDemotion(t, a); site != "dc1" {
		t.Fatalf("answer %+v, want the demotion", a)
	}
	clk.Advance(tm.demotionTTL() + time.Second)
	if a := sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{}); len(a.Demotes) != 0 {
		t.Fatalf("a demotion nobody refreshed is still served: %+v", a)
	}

	tm.publishDemotion([]string{"dc1"}, "dc2")
	tm.withdrawDemotionOfServingPrimary()
	if got := tm.demotionPending(); got != "" {
		t.Fatalf("demotion of %q kept while dc1 is the only writable site", got)
	}
}

// The catch-up refusal gives the old primary its writes back; its sidecar
// must not fence it again on a demotion still being served.
func TestFenceGate_WithdrawnBeforeARefusedFailoverReleasesTheOldPrimary(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	opts := FailoverOptions{BeforeOldPrimaryRelease: func(site string) { tm.withdrawDemotion(site, "test") }}
	opts.BeforeOldPrimaryRelease("dc1")
	if got := tm.demotionPending(); got != "" {
		t.Fatalf("demotion of %q survives the release hook", got)
	}
}

// ExecuteWithOptions sends nothing to the candidate while the gate is not
// satisfied, and reports when to try again.
func TestExecuteWithOptions_GateHoldsTheCandidate(t *testing.T) {
	old := &mockMySQL{}
	loseSite(old)
	cand := &mockMySQL{readOnly: true}
	fc := NewFailoverController(testLogger())
	retry := time.Now().Add(time.Minute)
	_, err := fc.ExecuteWithOptions(t.Context(), cand, old, "dc2", FailoverOptions{
		OldPrimarySite:      "dc1",
		OldPrimaryFenceGate: func(string) fenceProof { return fenceProof{retryAt: retry, reason: "waiting"} },
	})
	var wait *OldPrimaryFenceUnprovenError
	if !errors.As(err, &wait) || !wait.RetryAt.Equal(retry) {
		t.Fatalf("err %v, want an OldPrimaryFenceUnprovenError retrying at %s", err, retry)
	}
	if !cand.readOnly || cand.stopReplicaCalls != 0 {
		t.Fatal("the candidate was touched while the gate held it")
	}
}

func TestFenceGate_UnknownRelayedPeerIgnored(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 2)
	sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
		sidecar.PeerFenceReport{Site: "ghost-site", Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
	tm.fence.mu.Lock()
	_, found := tm.fence.noPod["ghost-site"]
	_, foundPod := tm.fence.pods["ghost-site"]
	tm.fence.mu.Unlock()
	if found || foundPod {
		t.Fatal("unknown relayed peer site was recorded")
	}
}

func TestFenceGate_FailedReportStaysStickyOverWritable(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	loseOldPrimary(t, tm, site0, clk)

	// Sidecar reports FenceStateFailed, then a subsequent probe reports Writable.
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFailed})
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})

	pollFor(tm, clk, gateTiming.LeaseTimeout+gateTiming.FenceBudget()+gateTiming.CheckInterval+10*time.Second)
	if promoted(site1) {
		t.Fatal("dc2 was promoted despite a post-demotion FenceStateFailed report")
	}
}

// An answer served to the old primary's sidecar starts no deadline (#394
// item 2): it may have been lost. The gate waits for the lease bound, and a
// failure the sidecar reports meanwhile blocks.
func TestFenceGate_ServedAnswerStartsNoDeadline(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	tm.cfg.SidecarFence = sidecar.NewFenceTiming(30*time.Second, 10*time.Second, 1)
	loseOldPrimary(t, tm, site0, clk)

	// Old primary receives the demotion directly.
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})

	// 12s: past what a served-answer deadline would have been (rtt +
	// budget + check interval), well before the lease bound.
	pollFor(tm, clk, 12*time.Second)
	if promoted(site1) {
		t.Fatal("dc2 promoted on a deadline started by an answer served to dc1")
	}
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFailed})
	pollFor(tm, clk, 30*time.Second)
	if promoted(site1) {
		t.Fatal("dc2 promoted after dc1 reported FenceStateFailed")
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

// memberAdded is when site joined the published demotion (zero when it is
// not a member).
func memberAdded(tm *TopologyManager, site string) time.Time {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return memberAddedLocked(tm, site)
}

// memberAddedLocked is memberAdded for a caller that holds tm.fence.mu.
func memberAddedLocked(tm *TopologyManager, site string) time.Time {
	if m := tm.fence.intent.member(site); m != nil {
		return m.added
	}
	return time.Time{}
}

// The reason of a wait names when a witness was last heard, which moves with
// every poll. The wait is logged, and its Event sent, once all the same: one
// per poll would use up the Events the API client allows the group, and the one
// that names an administrator's command would be dropped.
func TestFenceGate_WaitThatOnlyItsTimesChangeIsReportedOnce(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	wait := func(reason string) uint64 {
		tm.logFenceWait("dc2", fenceProof{members: map[string]fenceProof{"dc1": {reason: reason}}})
		tm.mu.RLock()
		defer tm.mu.RUnlock()
		return tm.fenceWait.Seq
	}
	first := wait("no witness (last heard " + clk.Now().UTC().Format(time.RFC3339) + ")")
	clk.Advance(2 * time.Second)
	if got := wait("no witness (last heard " + clk.Now().UTC().Format(time.RFC3339) + ")"); got != first {
		t.Errorf("the same wait is reported again (number %d after %d)", got, first)
	}
	if got := wait("its sidecar failed to fence it"); got == first {
		t.Error("a wait for another reason is not reported")
	}
}
