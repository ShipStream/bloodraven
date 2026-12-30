package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func listClearPods(tm *TopologyManager, pods ...ListedPod) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.noteListedLocked(pods, tm.clock.Now())
}

func TestCouncil434Failed(t *testing.T) {
	for _, kind := range []string{"answer", "writer", "recorded expiry"} {
		t.Run(kind, func(t *testing.T) {
			tm, src, old, _ := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			pod := gatePod("dc2")
			answerReassertPeer(t, tm, "armed")
			clk.Advance(time.Second)
			old.setReadOnly(false)
			if kind == "writer" {
				tm.fence.writer = lastWriter{site: "dc2", pods: []string{pod}}
			}
			clk.Advance(5 * time.Second)
			failedPod := pod
			if kind == "recorded expiry" {
				clk.Advance(time.Minute)
				endClearPod(t, tm, "dc2", pod, endedLeaseExpired)
				failedPod = "mysql-dc2-another"
			}
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: failedPod, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateFailed}})
			const newPod = "mysql-dc2-new"
			tm.sites[1].mysql = &mockMySQL{hostname: newPod, readOnly: true, superReadOnly: true, gtidExecuted: old.gtidExecuted}
			listClearPods(tm, ListedPod{Site: "dc2", Name: newPod})
			for range 50 {
				clk.Advance(2 * time.Second)
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
				pollN(tm, 1)
				if mockWritable(src) {
					t.Errorf("at %s re-assert restored dc1 beside the failed dc2 pod", clk.Now())
					break
				}
			}
			tm.fence.mu.Lock()
			failed, _ := tm.failedLocked("dc2")
			ended := tm.fence.ended[podKey{"dc2", pod}]
			tm.fence.mu.Unlock()
			if !failed || !mockWritable(old) {
				t.Fatal("setup: failure no longer stands")
			}
			if kind != "recorded expiry" && ended.reason == endedLeaseExpired {
				t.Error("recorded lease expiry over a standing failure")
			}
			if released, _ := releaseHandoff(t, tm, "dc1"); released {
				t.Fatal("abort trusted lease expiry over a standing failure")
			}
		})
	}
}

func TestCouncil434ReplacementAfterWritable(t *testing.T) {
	for _, replacement := range []bool{true, false} {
		t.Run(fmt.Sprintf("replacement=%t", replacement), func(t *testing.T) {
			tm, db, clk := newGateTopologyManagerN(t, 3)
			answerReassertPeer(t, tm, "armed")
			clk.Advance(tm.maxSafetyNetClearBound())
			db[1].setReadOnly(false)
			pollN(tm, 1)
			clk.Advance(time.Second)
			peer := db[1]
			if replacement {
				peer = &mockMySQL{hostname: "mysql-dc2-new", readOnly: true, superReadOnly: true}
			}
			src, cand := catchUpOldPrimary(false), catchUpCandidate(catchUpBehind)
			opts := catchUpOpts()
			opts.OldPrimaries = []OldPrimary{{Site: "dc1", Checker: src.Checker()}, {Site: "dc2", Checker: peer}}
			opts.ObserveOldPrimary = func(site string, probe mysql.IdentityProbe, start, end time.Time) {
				tm.observeSQL(site, probe, start, end)
			}
			opts.ReleaseCheck = tm.releaseCheck
			tm.failover.SetCatchUpSleepForSim(func(context.Context, time.Duration) error { clk.Advance(time.Second); return nil })
			_, err := tm.failover.ExecuteWithOptions(context.Background(), cand.Checker(), nil, "dc3", opts)
			if err == nil || !peer.superReadOnly {
				t.Fatalf("setup: expected fenced dc2 and catch-up refusal, got %v", err)
			}
			if src.State().ReadOnly != replacement {
				t.Fatalf("dc1 read-only=%t, dc2 original writable=%t: %v", src.State().ReadOnly, mockWritable(db[1]), err)
			}
			if replacement {
				requireRefusal(t, err, OldPrimaryNotReleased)
			}
		})
	}
}

func TestCouncil434WritableSurvivesWindow(t *testing.T) {
	for _, named := range []bool{true, false} {
		t.Run(fmt.Sprintf("named=%t", named), func(t *testing.T) {
			tm, src, old, _ := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			if named {
				answerReassertPeer(t, tm, "armed")
			}
			clk.Advance(23 * time.Second)
			old.setReadOnly(false)
			pollN(tm, 1)
			if named && !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
				t.Error("writable probe discharged its answer")
			}
			tm.sites[1].mysql = &mockMySQL{hostname: "mysql-dc2-new", readOnly: true, superReadOnly: true, gtidExecuted: old.gtidExecuted}
			listClearPods(tm, ListedPod{Site: "dc2", Name: "mysql-dc2-new"})
			for range 40 {
				clk.Advance(2 * time.Second)
				pollN(tm, 1)
			}
			if b := tm.releaseCheck("dc1", time.Time{}); !slices.Contains(b.Writable, "dc2") || mockWritable(src) {
				t.Fatalf("writable pod forgotten after replacement: %+v dc1 writable=%t", b, mockWritable(src))
			}
			clk.Advance(time.Second)
			old.readOnly, old.superReadOnly = true, true
			tm.sites[1].mysql = old
			pollN(tm, 4)
			if !mockWritable(src) {
				t.Fatal("same pod proved read-only but dc1 stayed fenced")
			}
		})
	}
}

func TestCouncil434NewListingDuringLift(t *testing.T) {
	for _, kind := range []string{"new listing", "heard again"} {
		t.Run(kind, func(t *testing.T) {
			tm, src, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			old := gatePod("dc2")
			peer.hostname, peer.superReadOnly = "mysql-dc2-new", true
			if kind == "new listing" {
				tm.fence.createdAt = clk.Now()
				askAs(tm, "dc2", peer.hostname)
			} else {
				answerReassertPeer(t, tm, "armed")
				endClearPod(t, tm, "dc2", old, endedConfirmed)
				listClearPods(tm, ListedPod{Site: "dc2", Name: peer.hostname})
			}
			clk.Advance(23 * time.Second)
			fired := false
			hook := &reassertLiftCounter{liftHookMock: &liftHookMock{mockMySQL: src, onLift: func() {
				fired = true
				if kind == "new listing" {
					// The target's own startup request brings the new listing.
					// Even a later undo cannot take an actionable answer back.
					a, _ := tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol}, AuxRequest{Accepted: true, Listed: []ListedPod{{Site: "dc1", Name: gatePod("dc1")}, {Site: "dc2", Name: peer.hostname}, {Site: "dc2", Name: old}}})
					if !a.Accepted || a.ActiveSite != "" || a.ActivePod != "" {
						t.Fatalf("startup request received an early grant: %+v", a)
					}
				} else {
					askAs(tm, "dc2", old)
				}
			}}}
			tm.sites[0].mysql = hook
			for i := 0; i < 5 && !fired; i++ {
				pollN(tm, 1)
			}
			if !fired {
				t.Fatalf("setup: did not start lift: %s", logs)
			}
			if hook.clears != 0 || !src.superReadOnly || !src.readOnly || tm.fence.reassertBarrier != nil {
				t.Fatalf("late proof change ignored: clears=%d ro=%t sro=%t", hook.clears, src.readOnly, src.superReadOnly)
			}
		})
	}
}

func TestCouncil434RetiredPeer(t *testing.T) {
	newRun := func() *opsFixture {
		f := newOpsFixture(t, state.SiteRolePrimaryCandidate)
		f.hold(false)
		f.fenced()
		f.tgt.repl = nil
		f.tm.sites[2].mysql = &opsIdentified{opsMySQL: f.third, host: gatePod("dc3")}
		f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: gatePod("dc2")}
		f.tm.fence.createdAt = f.clk.Now()
		listClearPods(f.tm, ListedPod{Site: "dc2", Name: gatePod("dc2")}, ListedPod{Site: "dc3", Name: gatePod("dc3")})
		return f
	}
	f := newRun()
	f.tm.sites[0].state = state.StateReadOnly
	f.clk.Advance(18 * time.Second)
	if _, err := f.tm.probeReleasePeer(context.Background(), "dc3", f.tm.sites[2].mysql); err != nil {
		t.Fatal(err)
	}
	answerReassertPeer(t, f.tm, "armed")
	nn := types.NamespacedName{Namespace: "ns", Name: "lion"}
	r := &TopologyManagerRunner{logger: testLogger()}
	r.mu.Lock()
	r.retireManagerLocked(nn, &managedTopology{tm: f.tm, uid: "same"})
	old := r.retiredTopologyState[nn]
	r.mu.Unlock()
	for retry := range 2 {
		next := newRun()
		next.clk.Set(f.clk.Now())
		next.tm.fence.createdAt = next.clk.Now()
		next.tm.carryLastWriter(old.tm)
		if next.tm.sourceClearsSettledAt("dc2").IsZero() || next.tm.fence.peerClearsUntil["dc2"].IsZero() {
			t.Error("lost the retired manager's answer deadlines")
		}
		next.clk.Advance(25 * time.Second)
		if retry == 0 {
			if _, err := next.tm.probeReleasePeer(context.Background(), "dc3", next.tm.sites[2].mysql); err != nil {
				t.Fatal(err)
			}
			continue // this start failed too
		}
		next.third.down = true
		if res := releaseRollback(t, next); res.Unfenced || res.Outcome != "" {
			t.Fatalf("retired peer forgotten after retry: %+v", res)
		}
	}
}

func TestCouncil434EndedBound(t *testing.T) {
	for _, ended := range []bool{true, false} {
		t.Run(fmt.Sprintf("ended=%t", ended), func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			var last string
			for i := range maxEndedPods + 10 {
				last = fmt.Sprintf("mysql-dc2-%d", i)
				nameClearPod(t, tm, "dc2", last, nil)
				clk.Advance(5 * time.Second)
				if ended {
					endClearPod(t, tm, "dc2", last, endedTerminated)
				}
				clk.Advance(5 * time.Minute)
				tm.fence.mu.Lock()
				tm.prunePodsLocked(clk.Now())
				tm.fence.mu.Unlock()
			}
			if len(tm.fence.ended) > maxEndedPods || len(tm.fence.releaseProofs["dc2"].pods) > maxEndedPods {
				t.Errorf("history exceeds cap: ends=%d pods=%d", len(tm.fence.ended), len(tm.fence.releaseProofs["dc2"].pods))
			}
			if ended {
				if got := tm.safetyNetClearsPending("dc1"); len(got) > 0 {
					t.Fatalf("settled history still blocks: %v", got)
				}
				askAs(tm, "dc2", last)
			}
			if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
				t.Fatal("lost unresolved clear or contradiction")
			}
			tm.fence.mu.Lock()
			tm.noteReleaseProofLocked("dc2", clk.Now(), false)
			tm.fence.mu.Unlock()
			if got := tm.safetyNetClearsPending("dc1"); len(got) > 0 {
				t.Fatalf("covering proof did not retire history: %v", got)
			}
		})
	}
}

func TestCouncil434ListedPods(t *testing.T) {
	for _, kind := range []string{"evicted", "terminating", "pending", "rejected"} {
		for _, cold := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/cold=%t", kind, cold), func(t *testing.T) {
				tm, src, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
				peer.superReadOnly = true
				clk := tm.clock.(*clock.FakeClock)
				live := ListedPod{Site: "dc2", Name: gatePod("dc2")}
				extra := ListedPod{Site: "dc2", Name: "mysql-dc2-extra", Terminal: kind == "evicted", Ending: kind == "terminating"}
				if cold {
					tm.fence.createdAt = clk.Now()
				} else {
					tm.fence.createdAt = clk.Now()
					clk.Advance(23 * time.Second)
					listClearPods(tm, live)
					tm.observeSQL("dc2", mysql.IdentityProbe{ReadOnly: true, SuperReadOnly: true, Hostname: live.Name}, clk.Now(), clk.Now())
					if got := tm.releaseCheck("dc1", time.Time{}); got.blocked() {
						t.Fatalf("setup: warm floor not proven: %+v", got)
					}
				}
				for i := 0; i < 60 && !mockWritable(src); i++ {
					clk.Advance(2 * time.Second)
					listClearPods(tm, live, extra)
					if cold {
						sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
					}
					pollN(tm, 1)
				}
				if !mockWritable(src) {
					t.Fatal("never-answering listed pod stranded re-assert")
				}
			})
		}
	}
}

func TestCouncil434ConfirmListed(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.createdAt = clk.Now()
	const gone = "mysql-dc2-evicted"
	listClearPods(tm, ListedPod{Site: "dc2", Name: gatePod("dc2")}, ListedPod{Site: "dc2", Name: gone, Terminal: true})
	clk.Advance(2 * time.Minute)
	pollN(tm, 2)
	if released, log := releaseHandoff(t, tm, "dc1"); released || !strings.Contains(log, "pendingProofs=") || !strings.Contains(log, "dc2/"+gone+": no read since floor") {
		t.Errorf("expected a named blocker for the unwitnessed pod: released=%t %s", released, log)
	}
	if status, msg := tm.confirmPodGone(context.Background(), "req", confirmPodGoneRequest{Site: "dc2", Pod: gone}); status != podGoneDone {
		t.Fatalf("confirm refused: %s", msg)
	}
	if released, log := releaseHandoff(t, tm, "dc1"); !released {
		t.Fatalf("still blocked: %s", log)
	}
}

func TestCouncil434LegacyEarly(t *testing.T) {
	for _, cold := range []bool{true, false} {
		t.Run(fmt.Sprintf("cold=%t", cold), func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			const old, newPod = "mysql-dc2-old", "mysql-dc2-new"
			if cold {
				tm.fence.createdAt = clk.Now()
				listClearPods(tm, ListedPod{Site: "dc2", Name: old}, ListedPod{Site: "dc2", Name: newPod})
				clk.Advance(time.Second)
				tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: newPod, ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
			} else {
				nameClearPod(t, tm, "dc2", old, nil)
				clk.Advance(2 * time.Minute)
			}
			tm.fence.legacyInMemory = true
			tm.publishDemotion([]string{"dc2"}, "dc1")
			clk.Advance(time.Second)
			endClearPod(t, tm, "dc2", newPod, endedTerminated)
			if p := tm.oldPrimaryFenceProof("dc2"); !p.proven || p.path != legacyPathEarly || p.mysqldGone {
				t.Fatalf("setup: expected legacy early proof: %+v", p)
			}
			clk.Advance(24 * time.Second)
			if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
				t.Fatal("legacy early proof excused an unheard pod")
			}
		})
	}
}

func TestCouncil434NoListing(t *testing.T) {
	for _, kind := range []string{"two reached", "one confirmed", "named only", "single fresh read"} {
		t.Run(kind, func(t *testing.T) {
			tm, _, peer, clk := newGateTopologyManager(t)
			tm.fence.createdAt = clk.Now()
			clk.Advance(time.Second)
			if kind == "named only" {
				answerReassertPeer(t, tm, "unaccepted")
			} else {
				pollN(tm, 1)
			}
			clk.Advance(23 * time.Second)
			switch kind {
			case "one confirmed", "named only":
				endClearPod(t, tm, "dc2", gatePod("dc2"), endedConfirmed)
			case "two reached":
				peer.hostname = "mysql-dc2-new"
				pollN(tm, 1)
			default:
				pollN(tm, 1)
			}
			if tm.fence.listingSeen {
				t.Fatal("setup: unexpected API listing")
			}
			if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
				t.Fatal("discharged restart floor without a listing")
			}
			tm.fence.mu.Lock()
			tm.noteReleaseProofLocked("dc2", clk.Now(), false)
			tm.fence.mu.Unlock()
			if got := tm.safetyNetClearsPending("dc1"); len(got) > 0 {
				t.Fatalf("site-wide proof did not settle floor: %v", got)
			}
		})
	}
}

// A new Pending pod is unrelated to the already proven startup floor,
// even if a spec edit handed that proof to another manager.
func TestCouncil434WarmPendingHandoff(t *testing.T) {
	tm, _, clk := newGateTopologyManagerN(t, 3)
	tm.fence.createdAt = clk.Now()
	clk.Advance(23 * time.Second)
	live := []ListedPod{{Site: "dc2", Name: gatePod("dc2")}, {Site: "dc3", Name: gatePod("dc3")}}
	listClearPods(tm, live...)
	// An ordinary healthy poll must suffice. There was no earlier
	// attempted release to trigger evaluation of the floor.
	pollN(tm, 3)
	if active := tm.Status().ActiveSite; active != "dc1" {
		t.Fatalf("setup: active site %q", active)
	}
	next, _, nextClk := newGateTopologyManagerN(t, 3)
	nextClk.Set(clk.Now())
	next.inheritFenceGate(tm)
	listClearPods(next, append(live, ListedPod{Site: "dc3", Name: "mysql-dc3-pending"})...)
	if ok, log := releaseHandoff(t, next, "dc1"); !ok {
		t.Fatalf("new Pending pod reopened proven floor: %s", log)
	}
}

// A session without an identity cannot retire a named pod's observation.
func TestCouncil434UnidentifiedFence(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: gatePod("dc2"), Protocol: sidecar.FenceProtocol,
		Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
	if b := tm.releaseCheck("dc1", tm.clock.Now(), "dc2"); !slices.Contains(b.Writable, "dc2") {
		t.Fatalf("unidentified fence hid a named pod's observation: %+v", b)
	}
}

// The timing reconciler already reads the API listing even for legacy
// sidecars which never submit an active-site report.
func TestCouncil434ReconcilerListing(t *testing.T) {
	f := newSettleFixture(t, 20*time.Second, ceilingRecord(20*time.Second, 5*time.Second, 1, true, "dc1", "dc2"))
	tm := f.tm
	clk := tm.clock.(*clock.FakeClock)
	tm.fence.createdAt = clk.Now()
	f.pod("dc2", gatePod("dc2"), f.hash("dc2"), 20*time.Second, "")
	clk.Advance(23 * time.Second)
	pollN(tm, 1)
	if !slices.Contains(tm.safetyNetClearsPending("dc1"), "dc2") {
		t.Fatal("setup: floor settled without listing")
	}
	f.maintain()
	if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
		t.Fatalf("ignored reconciler listing: %+v", b)
	}
}

// A source hold publishes a real demotion. Only a non-legacy verdict
// covering the old writer and the replacement may retire the SQL result.
func TestCouncil434PromotionHoldProof(t *testing.T) {
	for _, kind := range []string{"proved", "no witness", "legacy", "failed"} {
		t.Run(kind, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			old := gatePod("dc2")
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: old}, clk.Now(), clk.Now())
			clk.Advance(2 * time.Minute)
			if kind == "legacy" {
				tm.fence.legacyInMemory = true
			}
			const replacement = "mysql-dc2-new"
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: replacement, ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
			tm.beginOperatorFenceHold("dc2")
			token, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2")
			if !ok || token == "" {
				t.Fatal("setup: no demotion token")
			}
			if kind == "failed" {
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: old, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateFailed}})
			}
			tm.recordPromotionHolds(clk.Now(), "dc1", "dc2")
			clk.Advance(5 * time.Second)
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: replacement, Protocol: sidecar.FenceProtocol, DemoteToken: token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
			if kind != "no witness" {
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
			}
			if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
				t.Fatal("a replacement alone retired a writable SQL read")
			}
			// Settlement belongs to the poll, independent of the operation.
			tm.sites[0].state = state.StateWritable
			tm.driveProofs(context.Background())
			if blocked := tm.releaseCheck("dc1", time.Time{}).blocked(); blocked != (kind != "proved") {
				t.Fatalf("release blocked=%t after %s hold", blocked, kind)
			}
		})
	}
}
