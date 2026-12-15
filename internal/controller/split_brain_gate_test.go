package controller

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// V7: a split brain with no failover history, resolved by
// spec.splitBrainPolicy.sitePriorities, promotes the policy's winner with
// the fence gate on and pods named over SQL. The winner's own pod answers
// writable (it is one of the writers): it is the pod being promoted, not
// another pod of the candidate's site, and must not hold the promotion.
func TestEmergencyFailover_SplitBrainWinnerPromotedWithGateAndHostnames(t *testing.T) {
	tm, site0, site1, clk := newGateTopologyManager(t)
	tm.cfg.SitePriorities = []string{"dc2", "dc1"}
	site1.mu.Lock()
	site1.readOnly, site1.superReadOnly = false, false
	site1.mu.Unlock()
	for i := 0; i < 30 && tm.lastFailoverTarget == ""; i++ {
		if sites := tm.demotionPendingSites(); len(sites) > 0 {
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced},
				DemoteToken: tokenOf(t, tm, "dc1")})
		}
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
		clk.Advance(tm.cfg.PollIntervalDuration())
		pollN(tm, 1)
	}
	tm.mu.RLock()
	target := tm.lastFailoverTarget
	tm.mu.RUnlock()
	if target != "dc2" {
		t.Fatalf("failover target %q after 30 polls, want the policy's winner dc2 recorded (dc1 writable=%v, dc2 writable=%v)",
			target, mockWritable(site0), mockWritable(site1))
	}
	if mockWritable(site0) {
		t.Fatal("the loser dc1 is still writable")
	}
	if !mockWritable(site1) {
		t.Fatal("the winner dc2 is not writable")
	}
}

// The legacy label marks a write grant past an old primary whose fence is
// unproven. A split-brain winner promoted while a legacy sidecar is
// possible is writable already: its promotion grants nothing and is not
// labelled (counted, evented or logged) as a legacy grant.
func TestEmergencyFailover_SplitBrainWinnerIsNoLegacyGrant(t *testing.T) {
	tm, _, site1, clk := newGateTopologyManager(t)
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	tm.cfg.SitePriorities = []string{"dc2", "dc1"}
	tm.cfg.LegacyPossible = true
	site1.mu.Lock()
	site1.readOnly, site1.superReadOnly = false, false
	site1.mu.Unlock()
	for i := 0; i < 30 && tm.lastFailoverTarget == ""; i++ {
		if sites := tm.demotionPendingSites(); len(sites) > 0 {
			tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced},
				DemoteToken: tokenOf(t, tm, "dc1")})
		}
		sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
		clk.Advance(tm.cfg.PollIntervalDuration())
		pollN(tm, 1)
	}
	if tm.lastFailoverTarget != "dc2" {
		t.Fatalf("setup: failover target %q, want dc2", tm.lastFailoverTarget)
	}
	if strings.Contains(logs.String(), "promoting past an old primary whose sidecar may predate the operator lease") {
		t.Fatalf("the already-writable winner's promotion was labelled a legacy grant:\n%s", logs.String())
	}
	if g := tm.buildSnapshot(nil).LegacyFenceGrant; g != nil {
		t.Fatalf("legacy grant recorded for a promotion that granted nothing: %+v", g)
	}
}
