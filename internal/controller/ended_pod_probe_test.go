package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// probeBudgetMySQL records how long a poll gives its identity probe.
type probeBudgetMySQL struct {
	*mockMySQL
	budget time.Duration
}

func (m *probeBudgetMySQL) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if d, ok := ctx.Deadline(); ok {
		m.budget = time.Until(d)
	}
	return m.mockMySQL.ProbeIdentity(ctx)
}

// Kubernetes can route a Service to a removed pod for a moment, and a probe
// opened then hangs. The polls that count the loss of a pod known to have
// ended must not wait the full timeout for it: it delayed one failover in
// three by 4 seconds (scenario 58).
func TestPollBoundsTheProbeOfAnEndedPod(t *testing.T) {
	const slack = 500 * time.Millisecond
	for _, tc := range []struct {
		name  string
		setup func(tm *TopologyManager)
		want  time.Duration
	}{
		{"the pod runs", func(*TopologyManager) {}, siteProbeTimeout},
		{"the pod has ended", func(tm *TopologyManager) {
			tm.noteEndedLocked("dc1", gatePod("dc1"), endedTerminated, tm.clock.Now())
		}, endedPodProbeTimeout},
		{"only its lease ran out", func(tm *TopologyManager) {
			tm.noteEndedLocked("dc1", gatePod("dc1"), endedLeaseExpired, tm.clock.Now())
		}, siteProbeTimeout},
		{"another pod of the site has ended", func(tm *TopologyManager) {
			tm.noteEndedLocked("dc1", "mysql-dc1-older", endedTerminated, tm.clock.Now())
		}, siteProbeTimeout},
		{"its replacement was heard", func(tm *TopologyManager) {
			tm.noteEndedLocked("dc1", gatePod("dc1"), endedTerminated, tm.clock.Now())
			tm.fence.pods["dc1"]["mysql-dc1-new"] = &podContact{heard: tm.clock.Now().Add(time.Second)}
		}, siteProbeTimeout},
		{"another pod was heard before the end only", func(tm *TopologyManager) {
			tm.fence.pods["dc1"]["mysql-dc1-older"] = &podContact{heard: tm.clock.Now().Add(-time.Second)}
			tm.noteEndedLocked("dc1", gatePod("dc1"), endedTerminated, tm.clock.Now())
		}, endedPodProbeTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, dc1, _, _ := newGateTopologyManager(t)
			db := &probeBudgetMySQL{mockMySQL: dc1}
			tm.sites[0].mysql = db
			pollN(tm, 3)
			tm.fence.mu.Lock()
			tc.setup(tm)
			tm.fence.mu.Unlock()
			dc1.mu.Lock()
			dc1.err = errors.New("i/o timeout")
			dc1.mu.Unlock()

			for i := 1; tm.sites[0].state != state.StateUnreachable; i++ {
				if i > tm.cfg.FailureThreshold {
					t.Fatalf("the site is %s after %d failed polls", tm.sites[0].state, i-1)
				}
				tm.Poll(context.Background())
				if db.budget > tc.want || db.budget < tc.want-slack {
					t.Fatalf("failed poll %d gave the probe %s, want %s", i, db.budget, tc.want)
				}
			}

			// Nothing waits for the probes of a site that is already lost,
			// and its replacement may be slow to answer.
			tm.Poll(context.Background())
			if db.budget < siteProbeTimeout-slack {
				t.Errorf("a poll of the unreachable site gave the probe %s, want %s", db.budget, siteProbeTimeout)
			}
		})
	}
}
