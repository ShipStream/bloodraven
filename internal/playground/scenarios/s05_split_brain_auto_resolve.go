package scenarios

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario05SplitBrainAutoResolve())
}

// scenario05SplitBrainAutoResolve forces both sites writable by clearing
// super_read_only on the read-only site, then asserts that the operator
// fences the non-preferred site per spec.splitBrainPolicy.sitePriorities,
// emits the auto-resolve metric, and logs the canonical msg string.
//
// Precondition: spec.splitBrainPolicy.sitePriorities must be set on the
// MFG. The playground manifest does not set it by default; without it
// the precheck fails the scenario with a message that points at the
// missing config (the runner has no first-class skip mechanism today).
func scenario05SplitBrainAutoResolve() runner.Scenario {
	return runner.Scenario{
		ID:    "05-split-brain-auto-resolve",
		Title: "Split-brain auto-resolve picks the priority site",
		Hypothesis: "When two sites are simultaneously writable and spec.splitBrainPolicy.sitePriorities " +
			"is configured, the operator fences the non-preferred site, increments " +
			"bloodraven_split_brain_auto_resolve_total{prefer_site=...}, and logs 'split-brain auto-resolve'.",
		Risk:    "medium",
		DocLink: "playground/chaos-scenarios.md#split-brain-auto-resolve",
		Timeout: 3 * time.Minute,
		Precheck: func(ctx context.Context, env *runner.Env) error {
			if err := AssertHealthyBaseline(ctx, env); err != nil {
				return err
			}
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			if mfg.Spec.SplitBrainPolicy == nil || len(mfg.Spec.SplitBrainPolicy.SitePriorities) == 0 {
				return fmt.Errorf(
					"precondition not met: spec.splitBrainPolicy.sitePriorities is empty " +
						"(this scenario requires an automated split-brain policy; add it to the playground MFG)",
				)
			}
			return nil
		},
		Steps: []runner.Step{
			prepareSplitBrainAutoResolvePolicyPath(),
			injectForceBothWritable(),
			observeAutoResolve(),
			verifyAutoResolveMetric(),
			verifyAutoResolveLog(),
		},
		// No scenario-level Cleanup: the executor's GlobalRecover runs
		// unconditionally, and the operator re-asserts super_read_only
		// on the standby during its next reconcile pass — no extra
		// teardown is needed for the writable-flip we injected.
	}
}

func prepareSplitBrainAutoResolvePolicyPath() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "restart operator with empty failover history",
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
			env.Capture.Note(fmt.Sprintf(
				"preparing split-brain policy path: active=%s peer=%s priorities=%v; clearing lastFailover history",
				active, peer, mfg.Spec.SplitBrainPolicy.SitePriorities,
			))

			if err := env.Chaos.ScaleOperatorToZero(ctx); err != nil {
				return err
			}
			defer func() {
				_ = env.Chaos.Revert(context.Background())
			}()
			if err := clearFailoverHistoryStatus(ctx, env); err != nil {
				return err
			}
			if err := env.Chaos.Revert(ctx); err != nil {
				return fmt.Errorf("restart operator after clearing failover history: %w", err)
			}
			if env.RefreshMetrics != nil {
				if err := env.RefreshMetrics(ctx); err != nil {
					return err
				}
			}

			waitCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			_, err = env.Wait.UntilCR(waitCtx, env.Namespace,
				"operator restarted with empty lastFailoverTarget",
				func(mfg *v1beta1.MysqlFailoverGroup) (bool, string, error) {
					ready := pgkube.ReadyCondition(mfg)
					msg := fmt.Sprintf("ready=%s active=%q lastFailoverTarget=%q",
						ready, mfg.Status.ActiveSite, mfg.Status.LastFailoverTarget())
					done := ready == "True" && mfg.Status.ActiveSite != "" && mfg.Status.LastFailoverTarget() == ""
					return done, msg, nil
				},
			)
			return err
		},
	}
}

func clearFailoverHistoryStatus(ctx context.Context, env *runner.Env) error {
	mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return err
	}
	nn := types.NamespacedName{Namespace: env.Namespace, Name: env.FG}
	if err := brcontroller.ClearFailoverState(ctx, env.Kube.Controller, nn); err != nil {
		return fmt.Errorf("clear out-of-band failover history: %w", err)
	}
	// A finished planned switchover (an earlier scenario's) is history too:
	// the restarted operator re-applies its durable Succeeded record as the
	// failover record (applyPlannedPromotionLocked), and the split brain is
	// then resolved as "the returning old primary is fenced" in favour of
	// that run's target, not by the policy this scenario tests. Clear it as
	// the playground reset does; a run that has not finished means the
	// baseline is not quiet, so refuse rather than tear it down.
	if pf := mfg.Status.PlannedFailover; pf != nil &&
		pf.Phase != v1beta1.PlannedFailoverPhaseSucceeded && pf.Phase != v1beta1.PlannedFailoverPhaseFailed {
		return fmt.Errorf("a planned failover is still in phase %s; the scenario needs a group with no running switchover", pf.Phase)
	}
	if err := brcontroller.ClearPlannedFailoverAnnotations(ctx, env.Kube.Controller, nn); err != nil {
		return fmt.Errorf("clear planned-failover annotations: %w", err)
	}
	// The failover record is one status field, status.lastFailover
	// {time, target, promotionGtidExecuted}. The fence gate's
	// status.fenceGate.lastPrimary names the last unique writable pod, which
	// the restarted operator also takes as the group's history (it resolves
	// a split brain as "the returning old primary is fenced" from it), so it
	// goes too: the scenario exercises the policy path, which needs a group
	// with no history at all.
	var ops []pgkube.JSONPatchOp
	if mfg.Status.LastFailover != nil {
		ops = append(ops, pgkube.JSONPatchOp{Op: "remove", Path: "/status/lastFailover"})
	}
	if mfg.Status.PlannedFailover != nil {
		ops = append(ops, pgkube.JSONPatchOp{Op: "remove", Path: "/status/plannedFailover"})
	}
	if fg := mfg.Status.FenceGate; fg != nil && fg.LastPrimary != nil {
		ops = append(ops, pgkube.JSONPatchOp{Op: "remove", Path: "/status/fenceGate/lastPrimary"})
	}
	if len(ops) == 0 {
		return nil
	}
	return env.Kube.PatchMFGStatusNamed(ctx, env.Namespace, env.FG, ops)
}

func injectForceBothWritable() runner.Step {
	return runner.Step{
		Phase: runner.PhaseInject,
		Name:  "clear super_read_only on the read-only site",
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
			env.Capture.Note(fmt.Sprintf("active=%s peer=%s; forcing peer writable", active, peer))
			if err := ctxStash(ctx, env, "originalPrimary", active); err != nil {
				return err
			}
			if err := ctxStash(ctx, env, "splitBrainSite", peer); err != nil {
				return err
			}
			prefer := mfg.Spec.SplitBrainPolicy.SitePriorities[0]
			if err := stashMetricCounter(ctx, env, "splitBrainAutoResolveBefore", "bloodraven_split_brain_auto_resolve_total", map[string]string{
				"prefer_site": prefer,
			}); err != nil {
				return err
			}
			peerDB, err := env.MySQL(peer)
			if err != nil {
				return err
			}
			// Stop replication on the peer first so it stops following the
			// primary's super_read_only assertion, then clear the flag.
			if _, err := peerDB.Exec(ctx, "STOP REPLICA"); err != nil {
				return fmt.Errorf("stop replica on %s: %w", peer, err)
			}
			if err := peerDB.SetSuperReadOnly(ctx, false); err != nil {
				return fmt.Errorf("clear super_read_only on %s: %w", peer, err)
			}
			superReadOnly, err := peerDB.SuperReadOnly(ctx)
			if err != nil {
				return fmt.Errorf("verify super_read_only on %s: %w", peer, err)
			}
			readOnly, err := peerDB.ReadOnly(ctx)
			if err != nil {
				return fmt.Errorf("verify read_only on %s: %w", peer, err)
			}
			if superReadOnly || readOnly {
				return fmt.Errorf("split-brain injection did not make %s writable: super_read_only=%v read_only=%v", peer, superReadOnly, readOnly)
			}
			env.Capture.Note(fmt.Sprintf("split-brain injection verified: %s super_read_only=false read_only=false", peer))
			return nil
		},
	}
}

func observeAutoResolve() runner.Step {
	return runner.Step{
		Phase: runner.PhaseObserve,
		Name:  "operator fences the non-preferred site",
		Do: func(ctx context.Context, env *runner.Env) error {
			waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			_, err := env.Wait.UntilCR(waitCtx, env.Namespace,
				"non-preferred site returns to read-only",
				func(mfg *v1beta1.MysqlFailoverGroup) (bool, string, error) {
					if mfg.Spec.SplitBrainPolicy == nil || len(mfg.Spec.SplitBrainPolicy.SitePriorities) == 0 {
						return false, "spec.splitBrainPolicy not configured", fmt.Errorf("split-brain policy disappeared")
					}
					prefer := mfg.Spec.SplitBrainPolicy.SitePriorities[0]
					losers := writableSitesExcept(mfg, prefer)
					msg := fmt.Sprintf("prefer=%s active=%s losers=%v", prefer, mfg.Status.ActiveSite, losers)
					return len(losers) == 0 && mfg.Status.ActiveSite == prefer, msg, nil
				},
			)
			return err
		},
	}
}

func verifyAutoResolveMetric() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  "bloodraven_split_brain_auto_resolve_total increments",
		Do: func(ctx context.Context, env *runner.Env) error {
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			prefer := mfg.Spec.SplitBrainPolicy.SitePriorities[0]
			before, err := fetchStashedFloat(env, "splitBrainAutoResolveBefore")
			if err != nil {
				return err
			}
			waitCtx, cancel := context.WithTimeout(ctx, splitBrainResolveBound(mfg))
			defer cancel()
			return env.Wait.UntilMetric(waitCtx, env.Metrics,
				fmt.Sprintf("bloodraven_split_brain_auto_resolve_total{prefer_site=%q} increments from %g", prefer, before),
				func(snap *pgmetrics.Snapshot) (bool, string) {
					v, _ := snap.Counter("bloodraven_split_brain_auto_resolve_total", map[string]string{
						"prefer_site": prefer,
					})
					return v > before, fmt.Sprintf("counter=%g before=%g delta=%g", v, before, v-before)
				},
			)
		},
	}
}

func verifyAutoResolveLog() runner.Step {
	return runner.Step{
		Phase: runner.PhaseVerify,
		Name:  `"split-brain auto-resolve" line in operator log`,
		Do: func(ctx context.Context, env *runner.Env) error {
			tail, err := env.Logs("operator")
			if err != nil {
				return err
			}
			mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
			if err != nil {
				return err
			}
			waitCtx, cancel := context.WithTimeout(ctx, splitBrainResolveBound(mfg))
			defer cancel()
			_, err = env.Wait.UntilLog(waitCtx, tail, env.StartTime,
				`"split-brain auto-resolve" log msg`,
				pglogs.Substring(`split-brain auto-resolve`),
			)
			return err
		},
	}
}

func writableSitesExcept(mfg *v1beta1.MysqlFailoverGroup, prefer string) []string {
	var out []string
	for _, s := range mfg.Status.Sites {
		if s.Name == prefer {
			continue
		}
		if s.State == v1beta1.SiteStateWritable {
			out = append(out, s.Name)
		}
	}
	return out
}

// splitBrainResolveBound is how long the verify steps wait for the
// resolution to be recorded. The scenario restarts the operator just
// before it creates the split brain, so the operator is cold: the loser is
// fenced at once (one writer remains), but recording the policy's winner
// goes through the emergency fence gate, which proves nothing about pods
// of the loser's site it never heard until a witness sidecar vouches for
// them (plans/final.md §7, the cold window). That is the documented cold
// bound, not a widened budget; with a warm operator it takes one poll.
func splitBrainResolveBound(mfg *v1beta1.MysqlFailoverGroup) time.Duration {
	return coldFailoverBound(fenceGateTiming(mfg))
}
