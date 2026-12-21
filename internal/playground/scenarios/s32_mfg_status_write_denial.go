package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
	pgchaos "github.com/shipstream/bloodraven/internal/playground/chaos"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	pgmetrics "github.com/shipstream/bloodraven/internal/playground/metrics"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario32MFGStatusWriteDenial())
}

const s32ID = "32-mfg-status-write-denial-emergency-promotion"

// s32DenyMFGPatchEnv selects the scenario's patch-denial variant: with
// S32_DENY_MFG_PATCH=1 the operator is also denied patch and update on
// mysqlfailovergroups itself, so neither the out-of-band failover record
// nor the emergency promotion's attempt marker can be written to the
// group's annotations. The promotion must still run, with its prepared
// marker in the group's attempt ConfigMap (the second store) for as long
// as the failover record cannot be made durable, and removed from it once
// the record is.
const s32DenyMFGPatchEnv = "S32_DENY_MFG_PATCH"

// s32DenyMFGPatch reports whether the patch-denial variant is selected.
func s32DenyMFGPatch(getenv func(string) string) bool {
	switch getenv(s32DenyMFGPatchEnv) {
	case "1", "true", "yes":
		return true
	}
	return false
}

// s32Denials is what the scenario denies the operator.
func s32Denials(denyMFGPatch bool) []pgchaos.VerbDenial {
	d := []pgchaos.VerbDenial{{APIGroup: "shipstream.io", Resource: "mysqlfailovergroups/status", Verbs: []string{"patch", "update"}}}
	if denyMFGPatch {
		d = append(d, pgchaos.VerbDenial{APIGroup: "shipstream.io", Resource: "mysqlfailovergroups", Verbs: []string{"patch", "update"}})
	}
	return d
}

// s32MarkerInConfigMap is the operator log line that shows the prepared
// attempt marker (the one the clears need) went to the ConfigMap store.
func s32MarkerInConfigMap(line string) bool {
	return pglogs.And(pglogs.Substring("emergency promotion attempt recorded"), pglogs.Substring("configMap"),
		pglogs.Substring("prepared"))(line)
}

// s32PreparedMarker returns the prepared attempt marker naming candidate
// that the group's attempt ConfigMaps hold (cms, the ConfigMaps labelled
// as the group's attempt store), "" when none does.
func s32PreparedMarker(cms []corev1.ConfigMap, uid types.UID, candidate string) (string, error) {
	for _, cm := range cms {
		if cm.Labels[v1beta1.FailoverGroupUIDLabel] != string(uid) {
			continue
		}
		markers, err := brcontroller.DecodeEmergencyAttempts(cm.Data["attempt.json"])
		if err != nil {
			return "", fmt.Errorf("decode the attempt markers of ConfigMap %s: %w", cm.Name, err)
		}
		for _, a := range markers {
			if a.Phase == brcontroller.AttemptPhasePrepared && a.Candidate.Site == candidate {
				return fmt.Sprintf("%s (ConfigMap %s, attempt %s, session %d)", a.Phase, cm.Name, a.ID, a.Candidate.ConnID), nil
			}
		}
	}
	return "", nil
}

// s32ReadPreparedMarker reads the group's attempt ConfigMaps and returns
// the prepared marker naming candidate ("" when none).
func s32ReadPreparedMarker(ctx context.Context, env *runner.Env, candidate string) (string, error) {
	mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return "", err
	}
	list, err := env.Kube.Kubernetes.CoreV1().ConfigMaps(mfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: v1beta1.ResourceLabel + "=emergency-attempt," + v1beta1.FailoverGroupUIDLabel + "=" + string(mfg.UID),
	})
	if err != nil {
		return "", fmt.Errorf("list the attempt ConfigMaps: %w", err)
	}
	return s32PreparedMarker(list.Items, mfg.UID, candidate)
}

// scenario32MFGStatusWriteDenial denies the operator patch/update on
// shipstream.io/mysqlfailovergroups/status, then triggers an emergency
// promotion by scaling the active MySQL Deployment to 0. MySQL promotion must
// still complete at the data layer (the operator's promotion is SQL, not a CR
// write) even though the CR status cannot be written. After the ClusterRole is
// restored the CR status must catch up to the actual writable site within 90s
// WITHOUT another failover — the self-heal the operator gained via the
// per-poll status-write retry (see internal/controller status-write fix).
func scenario32MFGStatusWriteDenial() runner.Scenario {
	var (
		activeSite      string
		peerSite        string
		failoversBefore float64
		restoreRBAC     func(context.Context) error
		denyMFGPatch    = s32DenyMFGPatch(os.Getenv)
	)

	return runner.Scenario{
		ID:    s32ID,
		Title: "MFG status-write denial during emergency promotion self-heals after RBAC restore",
		Hypothesis: "Denying the operator patch/update on mysqlfailovergroups/status then scaling the active " +
			"primary to 0 still completes MySQL promotion (exactly one writable site, no split-brain, " +
			"failovers_total increments), while the CR status stays stale. After RBAC is restored the status " +
			"catches up to the promoted site within 90s without another failover. With S32_DENY_MFG_PATCH=1 " +
			"patch on mysqlfailovergroups is denied too: the emergency promotion's attempt marker goes to the " +
			"group's attempt ConfigMap and the promotion still completes.",
		Risk:              "high",
		DocLink:           "playground/chaos-scenarios.md#32-mfg-status-write-denial-during-emergency-promotion",
		Timeout:           8 * time.Minute,
		ResetBeforeRunAll: false,
		Precheck:          precheckHealthyWithOperatorRole,
		Steps: []runner.Step{
			{
				Phase: runner.PhaseInject,
				Name:  "deny status patch/update, then scale active primary to 0",
				Do: func(ctx context.Context, env *runner.Env) error {
					mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
					if err != nil {
						return err
					}
					activeSite = mfg.Status.ActiveSite
					peerSite, err = PeerOf(mfg, activeSite)
					if err != nil {
						return err
					}
					env.Capture.Note(fmt.Sprintf("pre-injection: activeSite=%s peer=%s lastFailoverTarget=%q promotionGtid=%q ready=%s",
						activeSite, peerSite, mfg.Status.LastFailoverTarget(), mfg.Status.PromotionGtidExecuted(), readyOf(mfg)))

					// Open the operator tailer before the injection so the
					// SinceTime window covers the forbidden status-write log.
					if _, err := env.Logs("operator"); err != nil {
						env.Capture.Note("open operator tailer failed: " + err.Error())
					}

					failoversBefore, err = metricCounter(ctx, env, "bloodraven_failovers_total", map[string]string{"target_site": peerSite})
					if err != nil {
						return fmt.Errorf("read failovers_total before: %w", err)
					}

					res, restore, err := env.Chaos.DenyOperatorClusterRoleVerbs(ctx, env.Namespace, operatorServiceAccount,
						s32Denials(denyMFGPatch))
					if err != nil {
						return fmt.Errorf("deny status writes: %w", err)
					}
					restoreRBAC = restore
					_ = env.Capture.WriteFile("s32-clusterrole-original.json", []byte(res.OriginalRules))
					_ = env.Capture.WriteFile("s32-clusterrole-patched.json", []byte(res.PatchedRules))
					env.Capture.Note(fmt.Sprintf("denied patch/update on mysqlfailovergroups/status on ClusterRole %s (binding %s)", res.RoleName, res.BindingName))
					if denyMFGPatch {
						env.Capture.Note("variant " + s32DenyMFGPatchEnv + "=1: patch and update on mysqlfailovergroups denied too; the attempt marker must use its ConfigMap")
					}

					env.Capture.Note(fmt.Sprintf("scaling active primary %s to 0 to force emergency promotion", activeSite))
					return env.Chaos.ScaleSiteToZero(ctx, activeSite)
				},
			},
			{
				Phase: runner.PhaseObserve,
				Name:  "MySQL promotes peer at the data layer while status writes are denied",
				Do: func(ctx context.Context, env *runner.Env) error {
					// Promotion is observed by directly probing the peer, not
					// the CR status (which is frozen by the denial).
					if err := waitSiteWritable(ctx, env, peerSite, 3*time.Minute); err != nil {
						return fmt.Errorf("peer %s did not become writable at the MySQL layer: %w", peerSite, err)
					}
					env.Capture.Note(fmt.Sprintf("peer %s is writable at the MySQL layer (promotion completed)", peerSite))

					// failovers_total increments even though status is denied.
					waitCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
					defer cancel()
					if err := env.Wait.UntilMetric(waitCtx, env.Metrics,
						fmt.Sprintf("failovers_total{target_site=%q} increments from %g", peerSite, failoversBefore),
						func(snap *pgmetrics.Snapshot) (bool, string) {
							v, _ := snap.Counter("bloodraven_failovers_total", map[string]string{"target_site": peerSite})
							return v > failoversBefore, fmt.Sprintf("counter=%g before=%g", v, failoversBefore)
						}); err != nil {
						return err
					}

					// Evidence that status writes were actually denied.
					if tail, err := env.Logs("operator"); err == nil {
						if hit, line := firstMatchSince(tail, env.StartTime, pglogs.Substring("update fg status")); hit {
							env.Capture.Note("observed denied status write in operator log: " + line)
						} else {
							env.Capture.Note("did not observe an 'update fg status' error line (denial may have been briefer than the poll window)")
						}
					}

					// The variant: the marker could only be made durable in
					// the ConfigMap store, so the promotion above proves the
					// fallback; the log says which store took it.
					if denyMFGPatch {
						tail, err := env.Logs("operator")
						if err != nil {
							return fmt.Errorf("read the operator log: %w", err)
						}
						hit, line := firstMatchSince(tail, env.StartTime, s32MarkerInConfigMap)
						if !hit {
							return fmt.Errorf("no %q line with phase=prepared store=configMap in the operator log", "emergency promotion attempt recorded")
						}
						env.Capture.Note("attempt marker recorded in the ConfigMap store: " + line)
						// The failover record cannot be made durable while
						// the group's status and annotations are denied, so
						// the prepared marker must still be in the ConfigMap.
						marker, err := s32ReadPreparedMarker(ctx, env, peerSite)
						if err != nil {
							return err
						}
						if marker == "" {
							return fmt.Errorf("no prepared attempt marker naming %s in the group's attempt ConfigMap during the denial", peerSite)
						}
						env.Capture.Note("prepared attempt marker held in the ConfigMap during the denial: " + marker)
					}

					// Snapshot the (expected-stale) CR status during denial.
					mfg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
					if err != nil {
						return err
					}
					env.Capture.Note(fmt.Sprintf("CR status during denial (expected stale): activeSite=%q lastFailoverTarget=%q ready=%s",
						mfg.Status.ActiveSite, mfg.Status.LastFailoverTarget(), readyOf(mfg)))
					// The denial is what the verify step's catch-up proves
					// recovery from: a status that already names the peer
					// means the writes were not denied.
					if mfg.Status.ActiveSite != activeSite {
						return fmt.Errorf("CR status advanced during RBAC denial: activeSite=%q, want stale %q", mfg.Status.ActiveSite, activeSite)
					}
					return nil
				},
			},
			{
				Phase: runner.PhaseVerify,
				Name:  "restore RBAC; CR status catches up to the promoted site within 90s (no re-failover)",
				Do: func(ctx context.Context, env *runner.Env) error {
					if restoreRBAC == nil {
						return fmt.Errorf("internal: restoreRBAC closure not set")
					}
					if err := restoreRBAC(ctx); err != nil {
						return fmt.Errorf("restore ClusterRole rules: %w", err)
					}
					env.Capture.Note("restored status patch/update on the operator ClusterRole; awaiting status heal")

					waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
					defer cancel()
					_, err := env.Wait.UntilCR(waitCtx, env.Namespace,
						fmt.Sprintf("status.activeSite==%s with lastFailoverTarget and promotionGtid populated", peerSite),
						func(mfg *v1beta1.MysqlFailoverGroup) (bool, string, error) {
							msg := fmt.Sprintf("activeSite=%q lastFailoverTarget=%q promotionGtid=%q ready=%s/%s",
								mfg.Status.ActiveSite, mfg.Status.LastFailoverTarget(), truncGtid(mfg.Status.PromotionGtidExecuted()), readyOf(mfg), readyReasonOf(mfg))
							for _, s := range mfg.Status.Sites {
								if s.RecoveryState == v1beta1.RecoveryStateBlocked {
									return false, msg, fmt.Errorf("site %s RecoveryBlocked during status heal", s.Name)
								}
							}
							// The old primary is still scaled to 0, so Ready
							// stays False for its replication
							// (ReplicationUnhealthy) until the settle step brings
							// it back; what heals here is the writable site.
							ready := findCondition(mfg.Status.Conditions, v1beta1.ConditionReady)
							writableReady := ready != nil && (ready.Reason == v1beta1.ReasonHealthy || ready.Reason == v1beta1.ReasonReplicationUnhealthy)
							done := mfg.Status.ActiveSite == peerSite &&
								mfg.Status.LastFailoverTarget() == peerSite &&
								mfg.Status.PromotionGtidExecuted() != "" &&
								writableReady
							return done, msg, nil
						})
					if err != nil {
						return fmt.Errorf("status did not heal to promoted site within 90s after RBAC restore: %w", err)
					}
					env.Capture.Note("CR status healed to promoted site after RBAC restore")
					if !denyMFGPatch {
						return nil
					}
					// The record is durable now: the marker must leave the
					// ConfigMap store.
					deadline := time.Now().Add(60 * time.Second)
					for {
						marker, err := s32ReadPreparedMarker(ctx, env, peerSite)
						if err != nil {
							return err
						}
						if marker == "" {
							env.Capture.Note("the prepared attempt marker left the ConfigMap once the failover record was durable")
							return nil
						}
						if time.Now().After(deadline) {
							return fmt.Errorf("the prepared attempt marker is still in the ConfigMap 60s after the failover record became durable: %s", marker)
						}
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(2 * time.Second):
						}
					}
				},
			},
			{
				Phase: runner.PhaseSettle,
				Name:  "scale old primary back up; it rejoins without RecoveryBlocked",
				Do: func(ctx context.Context, env *runner.Env) error {
					if err := env.Chaos.ScaleSiteToOne(ctx, activeSite); err != nil {
						return fmt.Errorf("scale old primary %s back to 1: %w", activeSite, err)
					}
					waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
					defer cancel()
					_, err := env.Wait.UntilCR(waitCtx, env.Namespace,
						fmt.Sprintf("old primary %s rejoins as healthy replica or recovery progresses without block", activeSite),
						func(mfg *v1beta1.MysqlFailoverGroup) (bool, string, error) {
							var old *v1beta1.SiteStatus
							for i := range mfg.Status.Sites {
								if mfg.Status.Sites[i].Name == activeSite {
									old = &mfg.Status.Sites[i]
								}
							}
							if old == nil {
								return false, "old primary not in status yet", nil
							}
							msg := fmt.Sprintf("old=%s state=%s replication=%s recovery=%q ready=%s",
								old.Name, old.State, old.Replication, old.RecoveryState, readyOf(mfg))
							if old.RecoveryState == v1beta1.RecoveryStateBlocked {
								return false, msg, fmt.Errorf("old primary %s RecoveryBlocked", activeSite)
							}
							healthyReplica := old.State == v1beta1.SiteStateReadOnly && old.Replication.Running() && readyOf(mfg) == "True"
							recovering := old.RecoveryState == v1beta1.RecoveryStateInProgress
							return healthyReplica || recovering, msg, nil
						})
					return err
				},
			},
		},
		Cleanup: func(ctx context.Context, env *runner.Env) error {
			// Safety net: restore RBAC if the scenario bailed before the
			// explicit restore. Idempotent — a no-op after a successful run.
			if restoreRBAC != nil {
				if err := restoreRBAC(ctx); err != nil {
					env.Capture.Note("cleanup: restore RBAC: " + err.Error())
				}
			}
			return nil
		},
	}
}

// precheckHealthyWithOperatorRole is the shared precheck for the RBAC-denial
// scenarios: a healthy baseline plus a resolvable operator ClusterRole
// binding, so the scenario fails early and clearly if the operator's RBAC
// layout is not what the injection expects.
func precheckHealthyWithOperatorRole(ctx context.Context, env *runner.Env) error {
	if err := AssertHealthyBaseline(ctx, env); err != nil {
		return err
	}
	roleName, bindingName, err := env.Kube.ResolveBoundClusterRole(ctx, env.Namespace, operatorServiceAccount)
	if err != nil {
		return fmt.Errorf("precheck: resolve operator bound ClusterRole for SA %s/%s: %w", env.Namespace, operatorServiceAccount, err)
	}
	env.Capture.Note(fmt.Sprintf("operator ServiceAccount %s/%s is bound to ClusterRole %s via %s", env.Namespace, operatorServiceAccount, roleName, bindingName))
	return nil
}

func readyOf(mfg *v1beta1.MysqlFailoverGroup) string {
	for _, c := range mfg.Status.Conditions {
		if c.Type == v1beta1.ConditionReady {
			return string(c.Status)
		}
	}
	return "<none>"
}

func readyReasonOf(mfg *v1beta1.MysqlFailoverGroup) string {
	if c := findCondition(mfg.Status.Conditions, v1beta1.ConditionReady); c != nil {
		return c.Reason
	}
	return "<none>"
}

func truncGtid(g string) string {
	if len(g) > 48 {
		return g[:48] + "…"
	}
	return g
}
