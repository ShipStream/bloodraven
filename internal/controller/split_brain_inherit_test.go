package controller

import (
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Sol-7: the fence gate holds back a split-brain winner's promotion while
// the loser's fence is unproven; the loser reads read-only meanwhile, so
// the topology shows one writable site. A spec edit replaces the manager
// then: the successor inherits the publication, and must also resume the
// held winner's promotion (subject to the fresh topology and the policy),
// or the policy's resolution is never recorded.
func TestEmergencyFailover_HeldSplitBrainWinnerSurvivesManagerReplacement(t *testing.T) {
	prev, site0, site1, clk := newGateTopologyManager(t)
	prev.cfg.SitePriorities = []string{"dc2", "dc1"}
	site1.mu.Lock()
	site1.readOnly, site1.superReadOnly = false, false
	site1.mu.Unlock()
	for i := 0; i < 10; i++ {
		sidecarAsks(prev, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
		clk.Advance(prev.cfg.PollIntervalDuration())
		pollN(prev, 1)
	}
	prev.mu.RLock()
	held, target := prev.splitBrainHeld, prev.lastFailoverTarget
	prev.mu.RUnlock()
	if held != "dc2" || target != "" || mockWritable(site0) {
		t.Fatalf("setup: held winner %q, target %q, loser writable %v; want dc2 held, nothing recorded, the loser fenced", held, target, mockWritable(site0))
	}

	next := NewTopologyManagerWithClock(prev.cfg, []mysql.Checker{site0, site1}, NewFailoverControllerWithClock(testLogger(), clk),
		nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	next.failoverCooldown = 0
	next.inheritFenceGate(prev)
	for i := 0; i < 30 && next.lastFailoverTarget == ""; i++ {
		if sites := next.demotionPendingSites(); len(sites) > 0 {
			next.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol,
				ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced},
				DemoteToken: tokenOf(t, next, "dc1")})
		}
		sidecarAsks(next, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
		clk.Advance(next.cfg.PollIntervalDuration())
		pollN(next, 1)
	}
	next.mu.RLock()
	target = next.lastFailoverTarget
	next.mu.RUnlock()
	if target != "dc2" {
		t.Fatalf("the successor recorded failover target %q, want the held winner dc2", target)
	}
	if mockWritable(site0) || !mockWritable(site1) {
		t.Fatalf("dc1 writable=%v dc2 writable=%v; want only dc2", mockWritable(site0), mockWritable(site1))
	}
}
