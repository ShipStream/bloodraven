package scenarios

import (
	"context"
	"fmt"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario12RollingUpdateHealthyState())
}

const (
	s12NewMemoryValue = "300Mi"
)

// scenario12RollingUpdateHealthyState patches the per-site memory
// request and asserts the operator's UpdateController drives an ordered
// roll: the standby rolls first (UpdateReplica → WaitReplica), the
// operator fails over to it (Failover), then the old primary rolls
// (UpdateOldPrimary → WaitOldPrimary → Complete). At the end every pod
// runs with the new memory request, every site is in {writable,
// read-only}, and no TOTAL LOSS log line was emitted during the window.
//
// The assertion is the *invariant*, not the exact phase sequence:
// status.updatePhase must visit at least one non-empty value (proves
// the controller engaged) and must return to absent (proves it
// completed). We do not pin the path through the phases because the
// operator's tickInterval can race past phases on a fast cluster.
//
// Issue #46 safety net (April 2026, see chaos-scenarios.md §12) is
// covered indirectly: a healthy baseline going in means
// `isHealthyReplica()` is True, so the updater actually starts. If the
// safety net regressed and the updater refused to start in the healthy
// case, our s12ObserveUpdateStarted gate would time out.
func scenario12RollingUpdateHealthyState() runner.Scenario {
	return runner.Scenario{
		ID:    "12-rolling-update-healthy-state",
		Title: "Rolling update during healthy state",
		Hypothesis: "Patching spec.sites[*].resources.requests.memory triggers the UpdateController: " +
			"status.updatePhase visits at least one non-empty phase, returns to empty after completion, " +
			"every deployment ends at the new memory request, and no TOTAL LOSS log fires during the roll.",
		Risk:    "medium",
		DocLink: "playground/chaos-scenarios.md#12-rolling-update-during-healthy-state",
		Timeout: 10 * time.Minute,
		// The memory patch is reverted at cleanup; the gate after it waits
		// for the revert roll (the active site last, after a handoff).
		CleanupTimeout: 10 * time.Minute,
		Precheck:       assertReplicationRunningPrecheck,
		Steps: []runner.Step{
			s12InjectMemoryPatch(),
			s12ObserveUpdateStarted(),
			s12ObserveUpdateComplete(),
			s12VerifyDeploymentsRolled(),
			s12VerifyClusterHealthy(),
			s12VerifyNoTotalLoss(),
			verifyNoPrimaryNotReported(),
		},
	}
}

func s12InjectMemoryPatch() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "patch spec.sites[*].resources.requests.memory to " + s12NewMemoryValue,
		Do: func(ctx context.Context, env *runner.Env) error {
			// Open the operator log tailer BEFORE the patch so the
			// SinceTime filter covers the rolling-update lifecycle.
			if _, err := env.Logs("operator"); err != nil {
				return fmt.Errorf("open operator tailer: %w", err)
			}
			originals, err := env.Chaos.PatchSitesMemoryRequest(ctx, s12NewMemoryValue)
			if err != nil {
				return err
			}
			env.Capture.Note(fmt.Sprintf("memory request patched: originals=%v new=%s", originals, s12NewMemoryValue))
			return ctxStash(ctx, env, "patchedAt", time.Now().UTC().Format(time.RFC3339Nano))
		},
	}
}

// s12ObserveUpdateStarted waits for status.updatePhase to flip to a
// non-empty value. The first phase the operator sets is
// `UpdateReplica`, but we accept any non-empty phase to tolerate fast
// transitions.
func s12ObserveUpdateStarted() runner.Step {
	return runner.Step{
		Phase: runner.PhaseObserve,
		Name:  "status.updatePhase becomes non-empty (ordered update engaged)",
		Do: func(ctx context.Context, env *runner.Env) error {
			waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			_, err := env.Wait.UntilCR(waitCtx, env.Namespace,
				"updatePhase non-empty",
				func(mfg *v1beta1.MysqlFailoverGroup) (bool, string, error) {
					msg := fmt.Sprintf("updatePhase=%q", mfg.Status.UpdatePhase)
					return mfg.Status.UpdatePhase != "", msg, nil
				},
			)
			return err
		},
	}
}

// s12ObserveUpdateComplete waits for the ordered update to have landed:
// updatePhase is empty, the cluster is in {1 writable, N-1 read-only}, and
// every site's Deployment carries the patched memory request and has
// finished rolling it out. The updater clears the phase on its own when
// the roll lands successfully; if it gets stuck in any phase past the
// bound we want to know.
//
// An empty phase alone does not mean the update finished. An update that
// ends early (the active primary not confirmed writable for its loss
// window, say after a DNS lookup that timed out) clears the phase, and the
// next reconcile starts a new update for the sites still drifting about a
// second later. Taking that gap for completion verified a half-rolled
// group (CI run 49594287702, pdx still at the old request); the
// Deployments are what the update exists to change, so they are part of
// the predicate.
func s12ObserveUpdateComplete() runner.Step {
	return runner.Step{
		Phase: runner.PhaseObserve,
		Name:  "status.updatePhase returns to empty, every site deployment is rolled out, and sites are 1 writable + all followers read-only",
		Do: func(ctx context.Context, env *runner.Env) error {
			want, err := resource.ParseQuantity(s12NewMemoryValue)
			if err != nil {
				return fmt.Errorf("parse expected memory: %w", err)
			}
			waitCtx, cancel := context.WithTimeout(ctx, 8*time.Minute)
			defer cancel()
			_, err = env.Wait.UntilCR(waitCtx, env.Namespace,
				"updatePhase=\"\" deployments rolled writable=1 read-only=N-1",
				func(mfg *v1beta1.MysqlFailoverGroup) (bool, string, error) {
					done, msg := s12ClusterSettled(mfg)
					if !done {
						return false, msg, nil
					}
					deps := make(map[string]*appsv1.Deployment, len(mfg.Spec.Sites))
					for _, site := range mfg.Spec.Sites {
						dep, err := env.Kube.GetDeployment(waitCtx, env.Namespace, fmt.Sprintf("mysql-%s-%s", env.FG, site.Name))
						if err != nil {
							// Transient: the next sample asks again.
							return false, fmt.Sprintf("%s; get deployment %s: %v", msg, site.Name, err), nil
						}
						deps[site.Name] = dep
					}
					rolled, why := s12DeploymentsRolled(mfg, deps, want)
					if !rolled {
						return false, msg + "; " + why, nil
					}
					return true, msg, nil
				},
			)
			return err
		},
	}
}

// s12ClusterSettled reports whether the group's status shows no ordered
// update in progress and exactly one writable site with every other site
// read-only.
func s12ClusterSettled(mfg *v1beta1.MysqlFailoverGroup) (bool, string) {
	var writable, readOnly, other []string
	for _, s := range mfg.Status.Sites {
		switch s.State {
		case v1beta1.SiteStateWritable:
			writable = append(writable, s.Name)
		case v1beta1.SiteStateReadOnly:
			readOnly = append(readOnly, s.Name)
		default:
			other = append(other, fmt.Sprintf("%s=%s", s.Name, s.State))
		}
	}
	sort.Strings(writable)
	sort.Strings(readOnly)
	msg := fmt.Sprintf("updatePhase=%q writable=%v read-only=%v other=%v",
		mfg.Status.UpdatePhase, writable, readOnly, other)
	done := mfg.Status.UpdatePhase == "" && len(writable) == 1 && len(readOnly) == len(mfg.Status.Sites)-1
	return done, msg
}

// s12DeploymentsRolled reports whether every site of the spec has a
// Deployment whose mysql container requests want and whose rollout of
// that template has finished: the controller observed the current
// generation and every desired replica is updated and available, with no
// old replica left.
func s12DeploymentsRolled(mfg *v1beta1.MysqlFailoverGroup, deps map[string]*appsv1.Deployment, want resource.Quantity) (bool, string) {
	var pending []string
	for _, site := range mfg.Spec.Sites {
		dep := deps[site.Name]
		if dep == nil {
			pending = append(pending, site.Name+"=no deployment")
			continue
		}
		got := s12MySQLMemoryRequest(dep)
		if got == nil {
			pending = append(pending, site.Name+"=no memory request")
			continue
		}
		if got.Cmp(want) != 0 {
			pending = append(pending, fmt.Sprintf("%s=%s (want %s)", site.Name, got.String(), want.String()))
			continue
		}
		replicas := int32(1)
		if dep.Spec.Replicas != nil {
			replicas = *dep.Spec.Replicas
		}
		st := dep.Status
		if st.ObservedGeneration < dep.Generation || st.UpdatedReplicas != replicas ||
			st.AvailableReplicas != replicas || st.Replicas != replicas {
			pending = append(pending, fmt.Sprintf("%s=rolling(observed=%d/%d updated=%d available=%d replicas=%d want=%d)",
				site.Name, st.ObservedGeneration, dep.Generation, st.UpdatedReplicas, st.AvailableReplicas, st.Replicas, replicas))
		}
	}
	if len(pending) > 0 {
		sort.Strings(pending)
		return false, fmt.Sprintf("deployments not rolled: %v", pending)
	}
	return true, ""
}

// s12MySQLMemoryRequest returns the memory request of dep's mysql
// container, or nil when it has none.
func s12MySQLMemoryRequest(dep *appsv1.Deployment) *resource.Quantity {
	for _, c := range dep.Spec.Template.Spec.Containers {
		if c.Name != "mysql" {
			continue
		}
		if mem, ok := c.Resources.Requests[corev1.ResourceMemory]; ok {
			q := mem
			return &q
		}
	}
	return nil
}

// s12VerifyDeploymentsRolled confirms every site deployment now runs
// with the patched memory request. We compare quantities (not raw
// strings) so "300Mi" and "300M" differences would pass — the resource
// API canonicalizes the value.
func s12VerifyDeploymentsRolled() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "every site deployment runs with the patched memory request",
		Do: func(ctx context.Context, env *runner.Env) error {
			expected, err := resource.ParseQuantity(s12NewMemoryValue)
			if err != nil {
				return fmt.Errorf("parse expected memory: %w", err)
			}
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			var bad []string
			for _, s := range mfg.Spec.Sites {
				dep, err := env.Kube.GetDeployment(ctx, env.Namespace, fmt.Sprintf("mysql-%s-%s", env.FG, s.Name))
				if err != nil {
					return fmt.Errorf("get deployment for site %s: %w", s.Name, err)
				}
				var got *resource.Quantity
				for _, c := range dep.Spec.Template.Spec.Containers {
					if c.Name != "mysql" {
						continue
					}
					if mem, ok := c.Resources.Requests[corev1.ResourceMemory]; ok {
						q := mem
						got = &q
					}
				}
				if got == nil {
					bad = append(bad, fmt.Sprintf("%s=missing", s.Name))
					continue
				}
				if got.Cmp(expected) != 0 {
					bad = append(bad, fmt.Sprintf("%s=%s (want %s)", s.Name, got.String(), expected.String()))
				}
			}
			if len(bad) > 0 {
				return fmt.Errorf("deployments did not pick up the patched memory request: %v", bad)
			}
			env.Capture.Note(fmt.Sprintf("all deployments at memory=%s", expected.String()))
			return nil
		},
	}
}

func s12VerifyClusterHealthy() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "cluster is healthy: Ready=True, no RecoveryBlocked",
		Do: func(ctx context.Context, env *runner.Env) error {
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			c := findCondition(mfg.Status.Conditions, v1beta1.ConditionReady)
			if c == nil || string(c.Status) != "True" {
				status := "<missing>"
				if c != nil {
					status = string(c.Status)
				}
				return fmt.Errorf("Ready condition status=%q (want True)", status)
			}
			for _, s := range mfg.Status.Sites {
				if s.RecoveryState == v1beta1.RecoveryStateBlocked {
					return fmt.Errorf("site %s in RecoveryBlocked after roll", s.Name)
				}
			}
			env.Capture.Note("cluster Ready=True with no RecoveryBlocked")
			return nil
		},
	}
}

// s12VerifyNoTotalLoss scans the operator log buffer captured since
// start time for "TOTAL LOSS" — the rolling update's safety contract is
// "brief writer flip, never a window with no writable site." This is a
// negative assertion that can only be made post-hoc against the
// captured ring buffer.
func s12VerifyNoTotalLoss() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  `operator log contains no "TOTAL LOSS" line during the roll`,
		Do: func(ctx context.Context, env *runner.Env) error {
			tail, err := env.Logs("operator")
			if err != nil {
				return err
			}
			matched, line := firstMatchSince(tail, env.StartTime, pglogs.Substring("TOTAL LOSS"))
			if matched {
				return fmt.Errorf("unexpected TOTAL LOSS log emitted during rolling update: %s", line)
			}
			env.Capture.Note("no TOTAL LOSS log observed during the roll")
			return nil
		},
	}
}
