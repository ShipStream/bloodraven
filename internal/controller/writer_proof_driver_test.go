package controller

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestProofDriver_FloorAloneWaitsWithoutDemotion(t *testing.T) {
	for _, listed := range []bool{false, true} {
		tm, _, peer, clk := newGateTopologyManager(t)
		tm.fence.createdAt = clk.Now()
		tm.sites[0].state = state.StateWritable
		tm.sites[1].state = state.StateReadOnly
		if listed {
			listClearPods(tm, ListedPod{Site: "dc2", Name: peer.hostname})
		}
		ro := mysql.IdentityProbe{Hostname: peer.hostname, ReadOnly: true, SuperReadOnly: true}
		tm.observeSQL("dc2", ro, clk.Now(), clk.Now())
		tm.settleHolds()
		if tm.heldSite("dc2") || !tm.releaseCheck("dc1", time.Time{}).blocked() {
			t.Fatalf("listed=%t: startup wait should block a release without demoting the peer", listed)
		}
		clk.Advance(tm.maxSafetyNetClearBound())
		tm.settleHolds()
		if !tm.heldSite("dc2") {
			t.Fatal("missing post-floor proof did not start a demotion")
		}
		listClearPods(tm, ListedPod{Site: "dc2", Name: peer.hostname})
		tm.observeSQL("dc2", ro, clk.Now(), clk.Now())
		tm.settleHolds()
		if tm.heldSite("dc2") || tm.releaseCheck("dc1", time.Time{}).blocked() {
			t.Fatal("listed peer's fresh read did not settle the floor")
		}
	}
}

func TestProofDriver_ColdWritableStillDemoted(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.fence.createdAt = clk.Now()
	tm.sites[0].state = state.StateWritable
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old"}, clk.Now(), clk.Now())
	tm.settleHolds()
	if !tm.heldSite("dc2") || !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
		t.Fatal("restart wait hid a standing writable observation")
	}
}

func TestProofDriver_NamedWriterKeepsItsEvidence(t *testing.T) {
	tm, _, _, _ := fencedPrimaryAfterOutage(t, "dc1")
	clk := tm.clock.(*clock.FakeClock)
	answerReassertPeer(t, tm, "armed")
	tm.settleHolds()
	original, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2")
	if !ok || original == "" {
		t.Fatal("setup: pending peer was not demoted")
	}
	clk.Advance(time.Second)
	tm.nameReassertTarget("dc2", gatePod("dc2"))
	a := startupAsk(tm, "dc2", gatePod("dc2"))
	if !safetyNetClears(a, "dc2", gatePod("dc2")) || tm.heldSite("dc2") {
		t.Fatalf("named target still demoted: %+v", a)
	}
	tm.unnameReassertTarget("dc2")
	tm.settleHolds()
	if next, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2"); !ok || next == original || !tm.releaseCheck("dc1", time.Time{}).blocked() {
		t.Fatal("a naming gap reused a token or lost an addressed wait")
	}
}

// A writable pin can outlive its server, the promotion, and the only
// operation that ever addressed that pod. Only the two current pods report.
func TestCouncil5NoPrimary(t *testing.T) {
	for _, kind := range []string{"pin", "compacted", "legacy early", "legacy deadline", "late writable", "still writable", "no witness", "legacy stays", "failed"} {
		t.Run(kind, func(t *testing.T) {
			tm, src, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			old := &mockMySQL{hostname: "mysql-dc2-old", gtidExecuted: peer.gtidExecuted}
			peer.superReadOnly = true
			tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
			tm.sites[1].mysql = &reassertPinRoute{mockMySQL: peer, pinned: old}
			tm.checkPrimaryReassert(context.Background())
			if old.checkReadOnlyCalls == 0 || !mockWritable(old) || mockWritable(src) {
				t.Fatal("setup: first pin must find the only writer")
			}
			tm.sites[1].mysql = peer
			const site = "dc2"
			if kind == "compacted" {
				tm.putReleaseProofLocked(site, releaseProof{compactedWritable: true, compactedUntil: clk.Now()})
			}
			if strings.HasPrefix(kind, "legacy") {
				tm.fence.legacyInMemory = true
				if kind == "legacy early" {
					clk.Advance(2 * time.Minute)
				}
				tm.publishDemotion([]string{site}, "dc1")
				tok, _ := tm.SidecarActiveSite(nil).DemotionOf(site)
				clk.Advance(time.Second)
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: peer.hostname, Protocol: sidecar.FenceProtocol, DemoteToken: tok, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
				want := legacyPathEarly
				if kind != "legacy early" {
					want = legacyPathDeadline
					for range 35 {
						clk.Advance(time.Second)
						tm.publishDemotion([]string{site}, "dc1")
					}
				}
				if p := tm.oldPrimaryFenceProof(site); !p.proven || p.path != want {
					t.Fatalf("setup: want %s, got %+v", want, p)
				}
				tm.clearDemotion()
				tm.fence.legacyInMemory = kind == "legacy stays"
			}
			if kind == "failed" {
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: old.hostname, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateFailed}})
			}
			if kind == "late writable" || kind == "still writable" {
				clk.Advance(time.Second)
				tm.beginOperatorFenceHold(site)
				tm.recordPromotionHolds(clk.Now(), "dc1", site)
			} else {
				old.setReadOnly(true) // stopped without a final report
			}
			var first, renewed string
			recoverable := kind != "no witness" && kind != "legacy stays" && kind != "failed" && kind != "still writable"
			for i := 0; i < 150; i++ {
				clk.Advance(time.Second)
				late := kind == "late writable" || kind == "still writable"
				if late && (i == 40 || i > 40 && kind == "still writable") {
					tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: old.hostname, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
					if kind == "late writable" {
						old.setReadOnly(true)
					}
				}
				if kind != "no witness" && (!late || i > 40) {
					sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
				}
				token, _ := tm.SidecarActiveSite(nil).DemotionOf(site)
				if token != "" && first == "" {
					first = token
				}
				if token != "" && token != first && kind == "late writable" {
					if renewed != "" && renewed != token {
						t.Fatal("proof clock restarted without another contradiction")
					}
					renewed = token
				}
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: site, Pod: peer.hostname, Protocol: sidecar.FenceProtocol, DemoteToken: token, ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
				pollN(tm, 1)
				if mockWritable(peer) || mockWritable(src) && (mockWritable(old) || !recoverable) {
					t.Fatalf("unsafe grant at poll %d", i)
				}
				if mockWritable(src) {
					break
				}
			}
			if mockWritable(src) != recoverable || first == "" || kind == "late writable" && renewed == "" {
				t.Fatalf("writable=%t want %t, first=%q renewed=%q blockers=%+v", mockWritable(src), recoverable, first, renewed, tm.releaseCheck("dc1", time.Time{}))
			}
		})
	}
}

func TestCouncil5SourceObservationOrder(t *testing.T) {
	for _, owner := range []string{holdOwnerHandoff, holdOwnerPlanned + "test"} {
		for _, order := range []string{"observe first", "record first"} {
			t.Run(owner+"/"+order, func(t *testing.T) {
				tm, _, peer, clk := newGateTopologyManager(t)
				peer.superReadOnly = true
				tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old"}, clk.Now(), clk.Now())
				clk.Advance(time.Second)
				tm.beginOperatorFenceHoldFor("dc2", owner)
				if order == "observe first" {
					pollN(tm, 3)
				}
				tm.recordPromotionHolds(clk.Now(), "dc1", "dc2")
				pollN(tm, 3)
				for range 100 {
					clk.Advance(time.Second)
					sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
					sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
					pollN(tm, 1)
					if mockWritable(peer) {
						t.Fatal("source reopened beside target")
					}
				}
				if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
					t.Fatalf("source stranded: %+v", b)
				}
			})
		}
	}
}

func TestCouncil5AdmissionWithdrawsDemotion(t *testing.T) {
	tm, _, peer, clk := newGateTopologyManager(t)
	peer.superReadOnly = true
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old"}, clk.Now(), clk.Now())
	clk.Advance(time.Second)
	tm.beginOperatorFenceHold("dc2")
	tm.recordPromotionHolds(clk.Now(), "dc1", "dc2")
	pollN(tm, 3)
	tok, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2")
	if !ok {
		t.Fatal("setup: missing proof demotion")
	}
	ctx := context.Background()
	sess, err := peer.PinSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	if _, err := tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, sess, nil); err == nil {
		t.Fatal("admitted beside a sibling's standing writable observation")
	}
	// Discharge the positive read. The sibling still has a pending
	// answer, so withdrawal must start a fresh proof publication.
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old", ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
	tm.noteClearPodLocked("dc2", "mysql-dc2-old", clk.Now().Add(time.Minute))
	dispatch, err := tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, sess, nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		pollN(tm, 1)
		if _, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2"); ok {
			t.Fatal("admitted target still demoted")
		}
	}
	clk.Advance(time.Second)
	dispatch.withdraw()
	pollN(tm, 1)
	if fresh, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2"); !ok || fresh == tok {
		t.Fatal("withdrawal needs fresh proof")
	}
}

func TestCouncil5WitnessCensus(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.observeSQL("dc1", mysql.IdentityProbe{Hostname: "mysql-dc1-silent", ReadOnly: true}, clk.Now(), clk.Now())
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old"}, clk.Now(), clk.Now())
	clk.Advance(10 * time.Second)
	tm.beginOperatorFenceHold("dc2")
	tm.recordPromotionHolds(clk.Now(), "dc1", "dc2")
	pollN(tm, 3)
	clk.Advance(2 * time.Minute)
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
	pollN(tm, 2)
	if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") || tm.fence.pods["dc1"]["mysql-dc1-silent"] == nil {
		t.Fatal("silent witness pod pruned out of a live proof")
	}
	endClearPod(t, tm, "dc1", "mysql-dc1-silent", endedConfirmed)
	pollN(tm, 2)
	if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
		t.Fatalf("still waiting after confirmation: %+v", b)
	}
}

func TestCouncil5ShortLease(t *testing.T) {
	for _, order := range []string{"before expiry", "after expiry"} {
		t.Run(order, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.cfg.SidecarFence = sidecar.NewFenceTiming(10*time.Second, 2*time.Second, 1)
			tm.fence.createdAt = clk.Now()
			const pod = "mysql-dc2-disappeared"
			tm.fence.writer = lastWriter{site: "dc2", pods: []string{pod}}
			list := func() { listClearPods(tm, ListedPod{Site: "dc2", Name: pod}) }
			if order == "before expiry" {
				list()
			}
			clk.Advance(21 * time.Second)
			witness := func() { sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable}) }
			witness()
			tm.expireWritersLocked(clk.Now())
			if !tm.endedLocked("dc2", pod) || tm.leaseCoversLocked("dc2", pod, tm.clearFloorLocked()) {
				t.Fatal("setup: expected pre-floor expiry")
			}
			if order == "after expiry" {
				list()
			}
			clk.Advance(2 * time.Second)
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: gatePod("dc2"), ReadOnly: true, SuperReadOnly: true}, clk.Now(), clk.Now())
			if !tm.releaseCheck("dc1", time.Time{}).blocked() {
				t.Fatal("early lease covered a later floor")
			}
			witness()
			tm.expireWritersLocked(clk.Now())
			if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
				t.Fatalf("new bound ignored: %+v", b)
			}
		})
	}
}

func TestCouncil5Anonymous(t *testing.T) {
	for _, order := range []string{"listed first", "listed later"} {
		t.Run(order, func(t *testing.T) {
			tm, src, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			a, b := strings.Repeat("a", 63), strings.Repeat("b", 63)
			tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
			other := &mockMySQL{hostname: a, gtidExecuted: peer.gtidExecuted}
			peer.hostname, peer.superReadOnly = b, true
			tm.sites[1].mysql = &reassertPinRoute{mockMySQL: peer, pinned: other}
			tm.checkPrimaryReassert(context.Background())
			if other.checkReadOnlyCalls == 0 || mockWritable(src) {
				t.Fatal("setup: no writable anonymous pin")
			}
			tm.sites[1].mysql = peer
			list := func() { listClearPods(tm, ListedPod{Site: "dc2", Name: b}) }
			if order == "listed first" {
				list()
			}
			clk.Advance(2 * time.Second)
			pollN(tm, 3)
			if mockWritable(src) || !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
				t.Fatal("unresolved writer erased by replacement")
			}
			other.setReadOnly(true)
			list()
			for range 100 {
				clk.Advance(time.Second)
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: b, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
				pollN(tm, 1)
				if mockWritable(src) {
					return
				}
			}
			t.Fatal("witnessed site proof never retired anonymous observation")
		})
	}
}
