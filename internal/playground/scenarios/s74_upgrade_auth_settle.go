package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

// s74AuthSettleWait bounds how long scenario 74 waits, after every group
// rolled and is healthy, for every group to settle on authenticated
// sidecar reports. The ceiling settles within a few check intervals of the
// last pod's first accepted report (re-checked every 30s), and a cold
// operator's pod proof arms about a minute after it starts.
const s74AuthSettleWait = 6 * time.Minute

// Metric names the settle reads besides the fence gate's readiness pair.
const (
	s74UnauthenticatedPodsMetric = "bloodraven_fence_gate_unauthenticated_pods"
	s74AuxAuthReadyMetric        = "bloodraven_aux_auth_ready"
)

// s74VerifyAuthenticatedSettle is integ F14: rolling every pod is not
// enough, the new sidecars must also authenticate. It waits until every
// upgraded group's timing record has settled with legacyPossible false,
// its fence gate's pod proof is armed with no legacy sidecar possible, no
// pod of it is unauthenticated, and the operator's authentication probe
// passes. An upgrade whose sidecars never authenticate would leave
// legacyPossible set and every emergency failover on the unproven legacy
// path, and fails here.
func s74VerifyAuthenticatedSettle(ctx context.Context, env *runner.Env, run *s74Run) error {
	if env.Metrics == nil {
		return fmt.Errorf("authenticated settle: no operator metrics scraper")
	}
	waitCtx, cancel := context.WithTimeout(ctx, s74AuthSettleWait)
	defer cancel()
	started := time.Now()
	lastLog := started
	for {
		var pending []string
		snap, scrapeErr := env.Metrics.Scrape(waitCtx)
		for _, name := range run.groups {
			fg, err := env.Kube.GetMFGNamed(waitCtx, env.Namespace, name)
			if err != nil {
				pending = append(pending, fmt.Sprintf("%s: %v", name, err))
				continue
			}
			if scrapeErr != nil {
				pending = append(pending, fmt.Sprintf("%s: metrics: %v", name, scrapeErr))
				continue
			}
			if ok, why := s74AuthSettled(fg, snap); !ok {
				pending = append(pending, name+": "+why)
			}
		}
		if len(pending) == 0 {
			env.Capture.Measure(fmt.Sprintf("every group settled on authenticated sidecar reports %s after the upgrade (legacyPossible false, pod proof armed)",
				time.Since(run.upgradeAt).Round(time.Second)))
			return nil
		}
		if time.Since(lastLog) >= 15*time.Second {
			lastLog = time.Now()
			env.Logger.Info("wait", "what", "every group settles on authenticated sidecar reports", "last", strings.Join(pending, "; "),
				"elapsed", time.Since(started).Round(time.Second))
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("not every group settled on authenticated sidecar reports within %s of its roll: %s",
				time.Since(started).Round(time.Second), strings.Join(pending, "; "))
		case <-time.After(2 * time.Second):
		}
	}
}

// s74AuthSettled reports whether group fg has settled on authenticated
// sidecar reports, by its status and the operator's metrics, and what is
// still missing when not.
func s74AuthSettled(fg *v1beta1.MysqlFailoverGroup, snap *pgmetrics.Snapshot) (bool, string) {
	var missing []string
	var rec *v1beta1.SidecarFenceTimingRecord
	if fg.Status.FenceGate != nil {
		rec = fg.Status.FenceGate.SidecarTiming
	}
	switch {
	case rec == nil:
		missing = append(missing, "no status.fenceGate.sidecarTiming")
	case rec.LegacyPossible:
		missing = append(missing, "sidecarTiming.legacyPossible is true")
	case rec.SettledSpecHash == "":
		missing = append(missing, "sidecarTiming has not settled (settledSpecHash empty)")
	}
	r := snap.FenceGateReadiness(pgmetrics.FenceGateGroupLabel(fg.Namespace, fg.Name))
	if !r.Armed || r.Legacy {
		missing = append(missing, r.String())
	}
	if n, ok := snap.Gauge(s74UnauthenticatedPodsMetric, map[string]string{"namespace": fg.Namespace, "name": fg.Name}); ok && n != 0 {
		missing = append(missing, fmt.Sprintf("%s=%v", s74UnauthenticatedPodsMetric, n))
	}
	if ready, ok := snap.Gauge(s74AuxAuthReadyMetric, nil); !ok || ready != 1 {
		missing = append(missing, s74AuxAuthReadyMetric+" is not 1")
	}
	if len(missing) > 0 {
		return false, strings.Join(missing, ", ")
	}
	return true, ""
}
