package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestCouncil4Clone(t *testing.T) {
	for _, kind := range []string{"unavailable", "pending only", "report", "SQL", "tracker", "relay", "flags", "compacted", "during lift"} {
		t.Run(kind, func(t *testing.T) {
			tm, src, reader := reassertDuringReaderClone(t)
			report := func() {
				reader.setError(nil)
				reader.setReadOnly(false)
				a := tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "reader", Pod: "mysql-reader-a", Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
				if !a.Accepted {
					t.Fatal("setup: reader report rejected")
				}
			}
			fired := false
			hook := &reassertLiftCounter{liftHookMock: &liftHookMock{mockMySQL: src, onLift: func() {
				fired = true
				if kind == "during lift" {
					report()
				}
			}}}
			tm.sites[0].mysql = hook
			now := tm.clock.Now()
			switch kind {
			case "pending only":
				tm.fence.mu.Lock()
				tm.noteClearPodLocked("reader", "mysql-reader-a", now.Add(time.Minute))
				tm.fence.mu.Unlock()
			case "report":
				report()
			case "SQL":
				tm.observeSQL("reader", mysql.IdentityProbe{Hostname: "mysql-reader-a"}, now, now)
			case "tracker":
				tm.sites[2].state = state.StateWritable
			case "relay":
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced}, sidecar.PeerFenceReport{Site: "reader", Pod: "mysql-reader-a", Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
			case "flags":
				tm.noteFlagsWritable("reader", now)
			case "compacted":
				tm.fence.mu.Lock()
				tm.putReleaseProofLocked("reader", releaseProof{compactedUntil: now, compactedWritable: true})
				tm.fence.mu.Unlock()
			}
			tm.checkPrimaryReassert(context.Background())
			if kind == "unavailable" || kind == "pending only" {
				if !mockWritable(src) || hook.clears != 1 {
					t.Fatal("wait for cloning reader stranded source")
				}
				return
			}
			if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "reader") {
				t.Fatal("setup: missing positive evidence")
			}
			if hook.clears != 0 || mockWritable(src) || fired != (kind == "during lift") {
				t.Fatalf("cloning reader ignored: entered lift=%t read_only clears=%d", fired, hook.clears)
			}
			if fired && (!src.superReadOnly || tm.fence.reassertBarrier != nil) {
				t.Fatal("late report did not undo the lift and release the barrier")
			}
		})
	}
}

// The pool and the first pin route to different pods. A retry can
// encounter either server.
type reassertPinRoute struct {
	*mockMySQL
	pinned *mockMySQL
}

func (r *reassertPinRoute) PinSession(ctx context.Context) (mysql.Session, error) {
	return r.pinned.PinSession(ctx)
}

func TestCouncil4Pin(t *testing.T) {
	for _, kind := range []string{"identified", "flags only", "final identified", "final flags only"} {
		for _, route := range []string{"replacement", "same pod"} {
			t.Run(kind+"/"+route, func(t *testing.T) {
				tm, src, replacement, _ := fencedPrimaryAfterOutage(t, "dc1")
				clk := tm.clock.(*clock.FakeClock)
				tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
				replacement.superReadOnly = true
				other := &mockMySQL{hostname: "mysql-dc2-other", gtidExecuted: replacement.gtidExecuted}
				if kind == "flags only" || kind == "final flags only" {
					other.hostname = ""
				}
				routing := &reassertPinRoute{mockMySQL: replacement, pinned: other}
				tm.sites[1].mysql = routing
				final := kind == "final identified" || kind == "final flags only"
				if final {
					other.readOnly, other.superReadOnly = true, true
					tm.sites[0].mysql = &liftHookMock{mockMySQL: src, onLift: func() {
						clk.Advance(time.Second)
						other.readOnly, other.superReadOnly = false, false
					}}
				}
				tm.checkPrimaryReassert(context.Background())
				if mockWritable(src) || other.checkReadOnlyCalls == 0 {
					t.Fatal("setup: peer not probed or initial refusal failed")
				}
				if final && !other.superReadOnly {
					t.Fatal("setup: final re-proof did not attempt the peer fence")
				}
				if b := tm.releaseCheck("dc1", time.Time{}); !slices.Contains(b.Writable, "dc2") {
					t.Errorf("pinned writable observation not published: %+v", b)
				}
				tm.sites[0].mysql = src
				clk.Advance(2 * time.Second)
				if route == "replacement" {
					routing.pinned = replacement
				} else {
					other.readOnly, other.superReadOnly = true, true
				}
				pollN(tm, 3)
				// With flags alone neither route proves the original identity.
				if mockWritable(src) != (route == "same pod" && other.hostname != "") {
					t.Fatalf("dc1 writable=%t after retry via %s", mockWritable(src), route)
				}
			})
		}
	}
}

func TestCouncil4LateUnit(t *testing.T) {
	for _, kind := range []string{"late witness", "recent replacement", "no witness", "legacy", "failed fence", "withdrawn", "new primary"} {
		t.Run(kind, func(t *testing.T) {
			tm, _, peer, clk := newGateTopologyManager(t)
			old := gatePod("dc2")
			tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: old}, clk.Now(), clk.Now())
			if kind == "recent replacement" {
				clk.Advance(time.Second)
			} else {
				clk.Advance(2 * time.Minute)
			}
			if kind == "legacy" {
				tm.fence.legacyInMemory = true
			}
			if kind == "failed fence" {
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFailed})
			}
			peer.hostname, peer.superReadOnly = "mysql-dc2-new", true
			tm.beginOperatorFenceHold("dc2")
			token, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2")
			if !ok || token == "" {
				t.Fatal("setup: missing source token")
			}
			tm.recordPromotionHolds(clk.Now(), "dc1", "dc2")
			report := func() {
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: peer.hostname, Protocol: sidecar.FenceProtocol, DemoteToken: token, ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
			}
			report()
			if kind == "recent replacement" {
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
			}
			pollN(tm, 3)
			if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
				t.Fatal("setup: source already proven")
			}
			if got, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2"); !ok || got != token {
				t.Fatal("unresolved source demotion lapsed when the target was observed")
			}
			switch kind {
			case "withdrawn":
				tm.withdrawDemotion("dc2", "release")
			case "new primary":
				tm.recordPromotionHolds(clk.Now(), "dc2", "")
			}
			if kind == "withdrawn" || kind == "new primary" {
				if _, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2"); ok {
					t.Fatal("obsolete demotion survived withdrawal or promotion")
				}
				if !slices.Contains(tm.releaseCheck("dc1", time.Time{}).Writable, "dc2") {
					t.Fatal("withdrawal alone erased a writable observation")
				}
				// A later poll can start a fresh proof if promotion never
				// happens. TestCouncil5AdmissionWithdrawsDemotion covers it.
				return
			}
			for range 200 {
				clk.Advance(2 * time.Second)
				if kind != "no witness" {
					sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
				}
				if next, demoted := tm.SidecarActiveSite(nil).DemotionOf("dc2"); demoted {
					if next != token {
						t.Fatal("continuous source demotion changed token")
					}
				} else if tm.fence.releaseProofs["dc2"].provenAt.IsZero() {
					t.Fatal("demotion disappeared before the proof")
				}
				report()
				pollN(tm, 1)
			}
			proved := kind == "late witness" || kind == "recent replacement"
			if got := tm.releaseCheck("dc1", time.Time{}); got.blocked() == proved {
				t.Fatalf("after 200 polls: %+v want proven=%t", got, proved)
			}
			if proved && tm.heldSite("dc2") {
				t.Fatal("source demotion survived proof")
			}
		})
	}
}

func TestCouncil4SourceProofContinuity(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: gatePod("dc2")}, clk.Now(), clk.Now())
	clk.Advance(time.Second)
	tm.beginOperatorFenceHold("dc2")
	tm.recordPromotionHolds(clk.Now(), "dc1", "dc2")
	token, ok := tm.SidecarActiveSite(nil).DemotionOf("dc2")
	if !ok || token == "" {
		t.Fatal("setup: missing demotion")
	}
	clk.Advance(tm.pendingPromotionTTL() + time.Second)
	tm.settleHolds()
	next, _, _, warm := newGateTopologyManager(t)
	warm.Advance(clk.Now().Sub(warm.Now()))
	next.inheritFenceGate(tm)
	if got, ok := next.SidecarActiveSite(nil).DemotionOf("dc2"); !ok || got != token {
		t.Fatal("continuous handover lost the source proof after promotion expiry")
	}
	restarted, _, _, cold := newGateTopologyManager(t)
	cold.Advance(warm.Now().Sub(cold.Now()) + time.Minute)
	restarted.SetFenceGateCoverageForTest(cold.Now())
	restarted.carryLastWriter(next)
	got, ok := restarted.SidecarActiveSite(nil).DemotionOf("dc2")
	if !ok || got == "" || got == token || !restarted.fence.holds["dc2"].added.Equal(cold.Now()) {
		t.Fatal("publication gap requires a fresh demotion and a new proof clock")
	}
	restarted.sites[1].state = state.StateWritable
	restarted.settleHolds()
	if restarted.heldSite("dc2") {
		t.Fatal("continued to demote the new serving primary")
	}
}
