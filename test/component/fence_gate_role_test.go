package component

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// V12: the primary is partitioned from the operator, and a human changes
// its role to disaster-recovery only mid-incident (the spec edit replaces
// the manager in the same process). It used to drop out of the suspect
// set, so the failover skipped the fence gate and promoted dc2 at
// detection while dc1 may still accept writes. It stays a suspect: dc2 is
// granted only once dc1 is proven fenced, here by the lease bound.
func TestFenceGate_RoleChangedPartitionedPrimaryGatesPromotion(t *testing.T) {
	var mu sync.Mutex
	fg := durableTestGroup(nil)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	gtid := "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"
	dc1 := &mockMySQL{readOnly: false, hostname: "mysql-dc1-a", gtidExecuted: gtid}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, hostname: "mysql-dc2-a", gtidExecuted: gtid}
	p1 := gateProcess(t, dc1, dc2, clk, fg, &mu, true)
	for i := 0; i < 3; i++ {
		p1.demoted()
		p1.tick()
	}
	// dc1 is cut off from the operator (its pinned sessions too).
	dc1.setError(errDown)
	p1.demoted()
	p1.tick()

	// The role edit: a manager with dc1 disaster-recovery only replaces p1.
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	sites := defaultTwoSiteConfig()
	sites[0].Role = state.SiteRoleDROnly
	cfg := controller.TopologyConfig{Name: "lion", Sites: sites, PollInterval: int64(2 * time.Second),
		FailureThreshold: 3, RecoveryThreshold: 2, SidecarFence: gateTiming}
	p2 := &testHarness{dc1MySQL: dc1, dc2MySQL: dc2, tainter: newMockTainter(), hub: platform.NewHub(logger), dns: &mockDNS{}, logger: logger, clock: clk}
	p2.tm = controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2}, controller.NewFailoverControllerWithClock(logger, clk),
		nil, nil, controller.BootstrapConfig{}, p2.tainter, p2.hub, p2.dns, logger, clk)
	mu.Lock()
	p2.tm.RestoreFailoverStateForSim(fg.DeepCopy(), noopRecorder())
	mu.Unlock()
	p2.tm.InheritFenceGateForSim(p1.tm)
	p1.tm.RetireForSim()
	p1.tm.Stop()
	publishStatus(p2.tm, fg, &mu)

	lost := clk.Now()
	bound := lost.Add(sidecar.FenceTiming(gateTiming).RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget())
	for clk.Now().Before(bound) {
		p2.demoted()
		p2.tm.ServeFenceWakeForSim(context.Background())
		p2.tick()
		if p2.dc2Granted() {
			t.Fatalf("dc2 granted %s after dc1 was cut off, before dc1 could be proven fenced: the role change dropped it from the suspects",
				clk.Now().Sub(lost))
		}
	}
	for i := 0; i < 20 && !p2.dc2Granted(); i++ {
		p2.demoted()
		p2.tm.ServeFenceWakeForSim(context.Background())
		p2.tick()
	}
	if !p2.dc2Granted() {
		t.Fatal("dc2 never granted once dc1's lease bound passed")
	}
}
