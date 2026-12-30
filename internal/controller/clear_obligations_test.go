package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The rollback itself is the only actor to reach dc3. A second pass
// cannot call it a reader that has been unreachable since startup.
func TestClearObligations_RollbackDirectPeer(t *testing.T) {
	for _, handover := range []bool{false, true} {
		t.Run(map[bool]string{true: "handover", false: "same manager"}[handover], func(t *testing.T) {
			fixture := func() *opsFixture {
				f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
				f.hold(false)
				f.fenced()
				f.tgt.repl = nil
				f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: gatePod("dc2")}
				f.tm.sites[2].mysql = &opsIdentified{opsMySQL: f.third, host: gatePod("dc3")}
				listClearPods(f.tm, ListedPod{Site: "dc2", Name: gatePod("dc2")}, ListedPod{Site: "dc3", Name: gatePod("dc3")})
				return f
			}
			f := fixture()
			f.tm.fence.createdAt = f.clk.Now()
			f.clk.Advance(18 * time.Second)
			cleared := false
			SetSimHooksForSim(f.topo, SimHooks{Yield: func(point string) {
				if point == YieldPeerProbeForSim && !cleared {
					cleared = true
					f.third.ro, f.third.sro, f.third.down = false, false, true
					f.clk.Advance(5 * time.Second)
				}
			}})
			if res := releaseRollback(t, f); !cleared || res.Unfenced || res.Outcome != "" {
				t.Fatalf("first pass: %+v", res)
			}
			if handover {
				next := fixture()
				next.clk.Set(f.clk.Now())
				next.third.ro, next.third.sro, next.third.down = false, false, true
				next.tm.inheritFenceGate(f.tm)
				f = next
			}
			if res := releaseRollback(t, f); res.Unfenced || !f.src.ro || res.Outcome != "" {
				t.Fatalf("retry forgot dc3's direct read and restored dc1 beside writable dc3: %+v", res)
			}
			f.third.ro, f.third.sro, f.third.down = true, true, false
			if res := releaseRollback(t, f); !res.Unfenced {
				t.Fatalf("fresh read of dc3 did not release dc1: %+v", res)
			}
		})
	}
}

func nameClearPod(t *testing.T, tm *TopologyManager, site, pod string, listed []ListedPod) {
	t.Helper()
	tm.nameReassertTarget(site, pod)
	defer tm.unnameReassertTarget(site)
	a, ok := tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: time.Hour.Milliseconds(), SafetyNetPending: true, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}, AuxRequest{Accepted: true, Listed: listed})
	if !ok || !a.Accepted || a.ActivePod != pod || !safetyNetClears(a, site, pod) {
		t.Fatalf("setup: expected armed naming of %s: %+v", pod, a)
	}
}

func endClearPod(t *testing.T, tm *TopologyManager, site, pod, reason string) {
	t.Helper()
	if reason == endedTerminated {
		tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, Terminating: true, Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}}, AuxRequest{Accepted: true, Listed: []ListedPod{{Name: pod, Site: site, Ending: true}}})
	} else {
		tm.fence.mu.Lock()
		tm.noteEndedLocked(site, pod, reason, tm.clock.Now())
		tm.fence.mu.Unlock()
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if e := tm.fence.ended[podKey{site, pod}]; e.reason != reason {
		t.Fatalf("setup: end of %s = %+v, want %s", pod, e, reason)
	}
}

func TestClearObligations_ReplacementCannotProveOriginal(t *testing.T) {
	for _, tc := range []struct {
		kind            string
		rename, inherit bool
	}{
		{"read original", false, false}, {"terminate original", true, false}, {"handover", true, true},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			tm, db, clk := newGateTopologyManagerN(t, 3)
			old := gatePod("dc2")
			const replacement = "mysql-dc2-replacement"
			nameClearPod(t, tm, "dc2", old, nil)
			db[1].setReadOnly(false) // the authorized clear landed on the original
			clk.Advance(time.Second)
			if tc.rename {
				nameClearPod(t, tm, "dc2", replacement, nil)
			}
			if tc.inherit {
				next, _, now := newGateTopologyManagerN(t, 3)
				now.Set(clk.Now())
				next.inheritFenceGate(tm)
				tm, clk = next, now
			}
			tm.sites[1].mysql = &mockMySQL{hostname: replacement, readOnly: true, superReadOnly: true}
			clk.Advance(tm.maxSafetyNetClearBound())
			pollN(tm, 1)
			if released, _ := releaseHandoff(t, tm, "dc1"); released {
				t.Fatal("dc2 replacement's read released dc1 beside the original writable pod")
			}
			if tc.rename {
				endClearPod(t, tm, "dc2", old, endedTerminated)
			} else {
				db[1].setReadOnly(true)
				tm.sites[1].mysql = db[1]
				pollN(tm, 1)
			}
			if released, log := releaseHandoff(t, tm, "dc1"); !released {
				t.Fatalf("original pod proven but still held: %s", log)
			}
			if tc.rename {
				tm.fence.mu.Lock()
				tm.voidEndedLocked("dc2", old, "pod heard again")
				tm.fence.mu.Unlock()
				if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
					t.Fatal("voiding the original pod's end did not reopen its obligation")
				}
			}
		})
	}
}

func TestClearObligations_EarlyEnd(t *testing.T) {
	for _, reason := range []string{endedTerminated, endedConfirmed, endedLeaseExpired} {
		t.Run(reason, func(t *testing.T) {
			tm, db, clk := newGateTopologyManagerN(t, 3)
			pollN(tm, 3)
			if a := tm.SidecarActiveSite(nil); a.ActiveSite != "dc1" || a.ActivePod != gatePod("dc1") {
				t.Fatalf("setup: %+v", a)
			}
			start := clk.Now()
			loseSite(db[0])
			clk.Advance(time.Second)
			endClearPod(t, tm, "dc1", gatePod("dc1"), reason)
			if reason == endedLeaseExpired {
				clk.Advance(tm.maxSafetyNetClearBound())
				if !slices.Contains(tm.safetyNetClearsPending("dc2"), "dc1") {
					t.Fatal("an early lease expiry settled the clear")
				}
				return
			}
			for i := 0; i < 7 && !mockWritable(db[1]); i++ {
				clk.Advance(2 * time.Second)
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				pollN(tm, 1)
			}
			if !mockWritable(db[1]) || clk.Since(start) >= tm.maxSafetyNetClearBound() {
				t.Fatalf("setup: dc2 not promoted in the early window after %s", clk.Since(start))
			}
			if !slices.Contains(tm.safetyNetClearsPending("dc2"), "dc1") {
				t.Fatal("the deadline itself was skipped")
			}
			clk.Set(start.Add(24 * time.Second))
			pollN(tm, 2)
			if got := tm.releaseCheck("dc2", time.Time{}); got.blocked() {
				t.Errorf("at +24s a permanently ended writer still blocks dc2: %+v", got)
			}
			clk.Advance(time.Minute)
			f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
			f.clk.Set(clk.Now())
			f.tm.sites[0].name, f.tm.sites[1].name, f.tm.sites[2].name = "dc2", "dc3", "dc1"
			f.ref.Source, f.ref.Target = "dc2", "dc3"
			f.hold(false)
			f.fenced()
			f.tgt.repl = nil
			f.third.down = true
			f.tm.inheritFenceGate(tm)
			if ok, _ := releaseHandoff(t, f.tm, "dc2"); !ok {
				t.Error("early permanent end stranded the handoff abort")
			}
			if ok, _ := releaseEmergency(t, f.tm, "dc2", "dc2"); !ok {
				t.Error("early permanent end stranded the refused emergency release")
			}
			if res := releaseRollback(t, f); !res.Unfenced {
				t.Errorf("early permanent end stranded the rollback: %+v", res)
			}
		})
	}
}

func TestClearObligations_ReaderAndCandidate(t *testing.T) {
	for _, kind := range []string{"reader", "candidate", "former writer"} {
		t.Run(kind, func(t *testing.T) {
			role := state.SiteRoleReadOnly
			if kind == "candidate" {
				role = state.SiteRolePrimaryCandidate
			}
			f := newOpsFixture(t, role)
			f.tm.cfg.SidecarFence = gateTiming
			f.tm.fence.createdAt = f.clk.Now()
			f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: gatePod("dc2")}
			listClearPods(f.tm, ListedPod{Site: "dc2", Name: gatePod("dc2")}, ListedPod{Site: "dc3", Name: gatePod("dc3")})
			f.tm.sites[2].mysql = &opsIdentified{opsMySQL: f.third, host: gatePod("dc3")}
			f.hold(false)
			f.fenced()
			f.tgt.repl = nil
			pollN(f.tm, 1)
			f.third.down = true
			f.clk.Advance(time.Minute)
			pollN(f.tm, 4)
			if kind == "former writer" {
				f.tm.lastPrimarySite = "dc3"
			}
			check := func(want bool) {
				t.Helper()
				if ok, _ := releaseHandoff(t, f.tm, "dc1"); ok != want {
					t.Errorf("handoff release=%t want %t", ok, want)
				}
				if ok, _ := releaseEmergency(t, f.tm, "dc1", "dc1"); ok != want {
					t.Errorf("emergency release=%t want %t", ok, want)
				}
				if res := releaseRollback(t, f); res.Unfenced != want {
					t.Errorf("rollback=%+v want released=%t", res, want)
				}
			}
			check(kind == "reader")
			if kind == "reader" {
				return
			}
			f.tm.publishDemotion([]string{"dc3"}, "dc1")
			f.tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc3", Pod: gatePod("dc3"), Protocol: sidecar.FenceProtocol, DemoteToken: tokenOf(t, f.tm, "dc3"), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
			sidecarAsks(f.tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			if gate := f.tm.oldPrimaryFenceProof("dc3"); !gate.proven {
				t.Fatalf("setup: %+v", gate)
			}
			check(true)
		})
	}
}

func TestClearObligations_FloorCoversAllListedPods(t *testing.T) {
	for _, kind := range []string{"new ends", "read both", "old ends"} {
		t.Run(kind, func(t *testing.T) {
			tm, _, peer, clk := newGateTopologyManager(t)
			tm.fence.createdAt = clk.Now()
			clk.Advance(time.Second)
			const old, newPod = "mysql-dc2-old", "mysql-dc2-new"
			nameClearPod(t, tm, "dc2", newPod, []ListedPod{{Site: "dc2", Name: old}, {Site: "dc2", Name: newPod}})
			peer.hostname = newPod
			pollN(tm, 1)
			clk.Advance(23 * time.Second)
			if kind == "new ends" {
				endClearPod(t, tm, "dc2", newPod, endedConfirmed)
			} else {
				pollN(tm, 1)
			}
			if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
				t.Fatal("one replacement pod settled the unknown predecessor naming despite a second live listed pod")
			}
			if kind == "old ends" {
				endClearPod(t, tm, "dc2", old, endedConfirmed)
			} else {
				peer.hostname = old
				pollN(tm, 1)
			}
			if pending := tm.safetyNetClearsPending("dc1"); len(pending) != 0 {
				t.Fatalf("every listed pod proven, still blocked: %v", pending)
			}
		})
	}
}

func TestClearObligations_ObservedWriterEndsIncident(t *testing.T) {
	tm, src, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
	clk := tm.clock.(*clock.FakeClock)
	peer.superReadOnly = true
	answerReassertPeer(t, tm, "armed")
	pollN(tm, 3)
	src.setReadOnly(false)
	src.superReadOnly = false
	pollN(tm, 3)
	if tm.Status().ActiveSite != "dc1" {
		t.Fatal("setup: no single observed writer")
	}
	clk.Advance(time.Minute)
	src.readOnly, src.superReadOnly = true, true
	// Model the new naming just after dc1 is observed read-only.
	tm.sites[0].state = state.StateReadOnly
	answerReassertPeer(t, tm, "armed")
	pollN(tm, 3)
	if got := strings.Count(logs.String(), "primary re-assert deferred: a safety-net clear of a peer's fence may still land"); got != 2 {
		t.Fatalf("new incident after observing a writer: got %d INFO deferrals", got)
	}
}

func TestClearObligations_FreshFencedWriter(t *testing.T) {
	tm, _, peer, clk := newGateTopologyManager(t)
	tm.fence.createdAt = clk.Now()
	answerReassertPeer(t, tm, "armed")
	started := clk.Now()
	clk.Advance(5 * time.Second)
	peer.setReadOnly(false)
	pollN(tm, 1)
	b := tm.releaseCheck("dc1", started, "dc1", "dc2", "dc2")
	if !slices.Equal(b.Writable, []string{"dc2"}) || !slices.Equal(b.PendingClears, []string{"dc2"}) {
		t.Fatalf("fresh writer missing or duplicated while clear pending: %+v", b)
	}
}

func TestClearObligations_PendingErrorNamesGrant(t *testing.T) {
	tm, src, _, _ := newGateTopologyManager(t)
	answerReassertPeer(t, tm, "armed")
	src.readOnly, src.superReadOnly = true, true
	for _, tc := range []struct {
		release    fenceReleaseText
		site, want string
	}{
		{handoffFenceRelease, "", "source left fenced: safety-net clears pending on dc2"},
		{emergencyFenceRelease, "dc1", "old primary left fenced: safety-net clears pending on dc2"},
	} {
		err := tm.failover.releaseFenceUnless(context.Background(), handoffRollbackTimeout, tc.release, "dc3", tc.site, src,
			sessionIdentity{identified: true, sroKnown: true, probe: mysql.IdentityProbe{Hostname: src.hostname, ReadOnly: true, SuperReadOnly: true}},
			nil, errors.New("refused"), nil, func(context.Context) ReleaseBlockers { return tm.releaseCheck("dc1", time.Time{}) })
		if err == nil || !strings.HasSuffix(err.Error(), tc.want) {
			t.Errorf("got %v, want suffix %q", err, tc.want)
		}
	}
}

func TestClearObligations_GateGoneProof(t *testing.T) {
	for _, kind := range []string{"running", "new naming", "forgotten"} {
		t.Run(kind, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			answerReassertPeer(t, tm, "armed")
			clk.Advance(time.Second)
			tm.publishDemotion([]string{"dc2"}, "dc1")
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: gatePod("dc2"), Protocol: sidecar.FenceProtocol,
				DemoteToken: tokenOf(t, tm, "dc2"), Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}})
			sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			if p := tm.oldPrimaryFenceProof("dc2"); !p.proven || !p.mysqldGone {
				t.Fatalf("setup: %+v", p)
			}
			tm.clearDemotion()
			clk.Advance(4 * time.Second)
			if kind == "new naming" {
				nameClearPod(t, tm, "dc2", "dc2-another", nil)
				endClearPod(t, tm, "dc2", "dc2-another", endedConfirmed)
			}
			clk.Advance(tm.maxSafetyNetClearBound())
			if got := tm.safetyNetClearsPending("dc1"); kind != "new naming" && len(got) > 0 {
				t.Fatalf("early site-wide mysqldGone proof ignored: %v", got)
			}
			switch kind {
			case "running":
				askAs(tm, "dc2", "dc2-another")
			case "forgotten":
				tm.fence.mu.Lock()
				tm.forgetReleaseProofLocked("dc2")
				tm.fence.mu.Unlock()
			}
			if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
				t.Fatal("obsolete mysqldGone still proves the original pod")
			}
		})
	}
}

func TestClearObligations_HandoffDirectProbe(t *testing.T) {
	tm, uc, _, peer := handoffTM(t)
	clk := clock.NewFakeClock(tm.clock.Now())
	tm.clock = clk
	tm.fence.createdAt = clk.Now()
	listClearPods(tm, ListedPod{Site: "dc2", Name: peer.hostname})
	opts := uc.withHandoffHooks(uc.handoffOptions(), "dc1", "dc2")
	clk.Advance(18 * time.Second)
	tm.failover.writableBesideSource(context.Background(), peer, "dc2", opts)
	clk.Advance(5 * time.Second)
	if pending := tm.safetyNetClearsPending("dc1"); !slices.Contains(pending, "dc2") {
		t.Fatal("handoff's pre-floor candidate read was forgotten")
	}
	if blocked := tm.failover.writableBesideSource(context.Background(), peer, "dc2", opts); blocked.blocked() {
		t.Fatalf("fresh direct read failed: %+v", blocked)
	}
}

func TestClearObligations_DirectReadMustMatch(t *testing.T) {
	f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
	f.hold(false)
	f.fenced()
	f.tgt.repl = nil
	f.tm.sites[0].state = state.StateReadOnly
	nameClearPod(t, f.tm, "dc3", gatePod("dc3"), nil)
	f.clk.Advance(f.tm.maxSafetyNetClearBound())
	server := &opsIdentified{opsMySQL: f.third, host: "mysql-dc3-replacement"}
	f.tm.sites[2].mysql = server
	if res := releaseRollback(t, f); res.Unfenced || res.Outcome != "" {
		t.Fatalf("replacement read discharged original answer: %+v", res)
	}
	server.host = gatePod("dc3")
	if res := releaseRollback(t, f); !res.Unfenced {
		t.Fatalf("matching post-deadline direct read did not discharge answer: %+v", res)
	}
}

// The floor proof is independent of the census window. Both pods were
// read after the floor, remain listed and no longer answer the successor.
func TestClearObligations_ListedProofOutlivesContact(t *testing.T) {
	tm, _, peer, clk := newGateTopologyManager(t)
	tm.fence.createdAt = clk.Now()
	pods := []ListedPod{{Site: "dc2", Name: gatePod("dc2")}, {Site: "dc2", Name: "mysql-dc2-new"}}
	nameClearPod(t, tm, "dc2", pods[0].Name, pods)
	clk.Advance(tm.maxSafetyNetClearBound())
	for _, p := range pods {
		peer.hostname = p.Name
		pollN(tm, 1)
	}
	clk.Advance(2 * time.Minute)
	tm.fence.mu.Lock()
	tm.noteListedLocked(pods, clk.Now())
	tm.prunePodsLocked(clk.Now())
	remaining := len(tm.fence.pods["dc2"])
	tm.fence.mu.Unlock()
	if remaining != 0 {
		t.Fatal("setup: dc2 contacts still in window")
	}
	next, _, _, nextClk := newGateTopologyManager(t)
	nextClk.Set(clk.Now())
	next.inheritFenceGate(tm)
	if got := tm.safetyNetClearsPending("dc1"); len(got) > 0 {
		t.Fatalf("lost proof of listed pods after contact expiry and handover: %v", got)
	}
}
