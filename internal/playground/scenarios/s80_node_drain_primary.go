package scenarios

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario80NodeDrainPrimary())
}

const (
	s80ID = "80-node-drain-primary-failover"
	// s80DrainTimeout bounds the drain itself: the evictions, retries while
	// a PodDisruptionBudget refuses one, and the wait for the evicted pods
	// to terminate (mysqld's shutdown on the primary among them).
	s80DrainTimeout = 3 * time.Minute
	// zoneLabel is the well-known label the operator pins a site's pods to.
	zoneLabel = "topology.kubernetes.io/zone"
)

// scenario80NodeDrainPrimary drains the node that runs the active primary,
// the way a node-pool upgrade or an administrator's `kubectl drain` does on
// a managed cluster: cordon, then evict every pod through the Eviction API.
// The site's pod is pinned to its zone and its volume to the node's zone,
// and the topology this scenario needs has one node per zone, so the
// evicted primary cannot come back anywhere and the group must fail over,
// as in scenario 01, under the same write load and with the same RTO
// budget. The operator's own pod may be on the drained node; the failover
// then also waits for its replacement, which is part of what a drain costs.
//
// Revert uncordons the node, and cleanup waits for the old primary to
// rejoin as a replica (recloning it if the load left it diverged), as
// scenario 01's does.
func scenario80NodeDrainPrimary() runner.Scenario {
	st := &s01State{}
	return runner.Scenario{
		ID:    s80ID,
		Title: "Drain of the primary's node — evicted primary fails over to peer, RTO measured",
		Hypothesis: "Draining (cordon + Eviction API) the only node of the primary's zone while it takes writes leaves " +
			"the primary's pod Pending; the operator fails over to the peer, bloodraven_failovers_total increments, " +
			"'failover complete' is logged and the new primary acknowledges its first write within " +
			failoverObserveBudget.String() + " of the drain; when the drain also evicted the operator, within that budget (or the fence gate's " +
			"cold-start bound, where the release has the gate) of its replacement becoming Available. After uncordon the old primary rejoins as a replica.",
		Risk:    "medium",
		DocLink: "playground/chaos-scenarios.md#80-node-drain-of-the-primary",
		// The drain bound, plus scenario 01's budget, plus the wait for an
		// evicted operator and its cold-start bound, plus the precheck's
		// wait for a cold fence gate to arm.
		Timeout:        s80DrainTimeout + 4*time.Minute + s80OperatorAvailableTimeout + 2*time.Minute + fenceGateArmedWait,
		CleanupTimeout: s01RepairTimeout + 2*time.Minute,
		Precheck: func(ctx context.Context, env *runner.Env) error {
			*st = s01State{}
			// Scenario 01's warm budget: the fence gate, where the release
			// has one, must be able to prove the lost primary's fence.
			if err := AssertWarmFenceGate(ctx, env); err != nil {
				return err
			}
			_, err := s80PrimaryNode(ctx, env)
			return err
		},
		Steps: []runner.Step{
			s01StartLoad(st),
			s80InjectDrain(),
			observeFailover(),
			verifyFailoverMetric(),
			verifyFailoverLog(),
			s01MeasureFailover(st),
		},
		Cleanup: s01Cleanup(st),
	}
}

// s80PrimaryNode returns the node that runs the active primary's MySQL pod,
// after checking that it is the only schedulable node in the site's zone:
// with a second one the evicted pod could start there and the outcome
// (failover or a restart in place) would depend on timing.
func s80PrimaryNode(ctx context.Context, env *runner.Env) (string, error) {
	mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return "", err
	}
	active := mfg.Status.ActiveSite
	site := mfg.Spec.SiteByName(active)
	if site == nil {
		return "", fmt.Errorf("active site %q is not in spec.sites", active)
	}
	pod, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, env.FG, active)
	if err != nil {
		return "", err
	}
	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("primary pod %s is not bound to a node", pod.Name)
	}
	nodes, err := env.Kube.ListNodes(ctx)
	if err != nil {
		return "", fmt.Errorf("list nodes: %w", err)
	}
	inZone := schedulableNodesInZone(nodes.Items, site.Zone)
	if len(inZone) != 1 || inZone[0] != pod.Spec.NodeName {
		return "", fmt.Errorf("precheck: draining the primary's node forces a failover only when it is the one schedulable node of zone %q (site %s); "+
			"primary pod %s runs on %s, schedulable nodes in the zone: %v", site.Zone, active, pod.Name, pod.Spec.NodeName, inZone)
	}
	return pod.Spec.NodeName, nil
}

// schedulableNodesInZone lists, sorted, the nodes labelled with zone that
// are not cordoned.
func schedulableNodesInZone(nodes []corev1.Node, zone string) []string {
	var out []string
	for i := range nodes {
		n := &nodes[i]
		if n.Spec.Unschedulable || n.Labels[zoneLabel] != zone {
			continue
		}
		out = append(out, n.Name)
	}
	sort.Strings(out)
	return out
}

// s80InjectDrain stashes what scenario 01's observe and verify steps read,
// then drains the primary's node.
func s80InjectDrain() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "drain the active primary's node (cordon + evict)",
		Do: func(ctx context.Context, env *runner.Env) error {
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			active := mfg.Status.ActiveSite
			peer, err := PeerOf(mfg, active)
			if err != nil {
				return err
			}
			node, err := s80PrimaryNode(ctx, env)
			if err != nil {
				return err
			}
			if err := ctxStash(ctx, env, "expectedNewPrimary", peer); err != nil {
				return err
			}
			if err := stashMetricCounter(ctx, env, "failoversBefore", "bloodraven_failovers_total", map[string]string{"target_site": peer}); err != nil {
				return err
			}
			if err := ctxStash(ctx, env, "originalPrimary", active); err != nil {
				return err
			}
			if err := ctxStash(ctx, env, "drainedNode", node); err != nil {
				return err
			}
			env.Logger.Info("injecting", "action", "drain", "node", node, "site", active)
			if err := ctxStash(ctx, env, faultInjectedAtKey, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
				return err
			}
			drainCtx, cancel := context.WithTimeout(ctx, s80DrainTimeout)
			defer cancel()
			res, err := env.Chaos.DrainNode(drainCtx, node)
			env.Capture.Note(fmt.Sprintf("drained node %s (site %s): evicted %s", node, active, strings.Join(res.Evicted, ", ")))
			if err != nil {
				return err
			}
			if s80EvictedOperator(res.Evicted, env.OperatorNS()) {
				if err := s80OperatorEvictedBudget(ctx, env, mfg); err != nil {
					return err
				}
			}
			return s80AssertPrimaryPending(ctx, env, active)
		},
	}
}

// s80OperatorAvailableTimeout bounds the wait for the evicted operator's
// replacement: scheduling on another node and an image pull there.
const s80OperatorAvailableTimeout = 3 * time.Minute

// s80OperatorEvictedBudget waits for the evicted operator's replacement
// and stashes the failover budget counted from the drain: the time the
// operator was gone, then the failover a cold operator makes. A release
// with the fence gate (status.fenceGate, read before the drain) is cold
// for coldFailoverBound after it becomes Available; one without the gate
// fails over at detection time, within scenario 01's budget.
func s80OperatorEvictedBudget(ctx context.Context, env *runner.Env, mfg *v1beta1.MysqlFailoverGroup) error {
	faultAt, err := time.Parse(time.RFC3339Nano, ctxFetch(env, faultInjectedAtKey))
	if err != nil {
		return fmt.Errorf("the fault's instant was not recorded: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, s80OperatorAvailableTimeout)
	defer cancel()
	if err := env.Chaos.WaitForOperatorAvailable(waitCtx); err != nil {
		return fmt.Errorf("the drain evicted the operator: %w", err)
	}
	gone := time.Since(faultAt)
	after, kind := failoverObserveBudget, "warm"
	if mfg.Status.FenceGate != nil {
		after, kind = coldFailoverBound(fenceGateTiming(mfg)), "fence gate cold-start"
	}
	budget := gone + after
	env.Capture.Measure(fmt.Sprintf("the drain also evicted the operator pod; its replacement was Available %s after the drain started, "+
		"so the failover budget is %s (that plus the %s bound %s)", gone.Round(100*time.Millisecond), budget.Round(100*time.Millisecond), kind, after))
	return ctxStash(ctx, env, failoverBudgetKey, budget.String())
}

// s80EvictedOperator reports whether an operator pod was among the evicted.
func s80EvictedOperator(evicted []string, operatorNamespace string) bool {
	for _, p := range evicted {
		if strings.HasPrefix(p, operatorNamespace+"/bloodraven-") {
			return true
		}
	}
	return false
}

// s80AssertPrimaryPending checks the premise of the scenario: the drained
// site's replacement pod is not running anywhere.
func s80AssertPrimaryPending(ctx context.Context, env *runner.Env, site string) error {
	pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, env.FG, site)
	if err != nil {
		return err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp == nil && p.Status.Phase == corev1.PodRunning {
			return fmt.Errorf("site %s has a running pod %s on %s after the drain; the scenario needs it held down", site, p.Name, p.Spec.NodeName)
		}
	}
	env.Capture.Note(fmt.Sprintf("site %s has no running pod after the drain (%d pending)", site, len(pods.Items)))
	return nil
}
