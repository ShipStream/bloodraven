package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/metadata"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/ownerrefs"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario74UpgradePacedRollout())
}

const (
	s74ID = "74-upgrade-paced-rollout"

	// s74UpgradeCommandEnv overrides the command that upgrades the
	// operator. It runs through `bash -c` in the runner's working
	// directory, with BLOODRAVEN_UPGRADE_KUBE_CONTEXT set to the context
	// the runner uses.
	s74UpgradeCommandEnv     = "BLOODRAVEN_UPGRADE_E2E_COMMAND"
	s74DefaultUpgradeCommand = "./playground/upgrade-e2e.sh upgrade"
	s74UpgradeScript         = "playground/upgrade-e2e.sh"
)

// s74Run is the state the steps of one run share.
type s74Run struct {
	groups                   []string // auxiliary groups and the playground group
	observer                 *pacedObserver
	base                     pacedSample
	upgradeAt                time.Time
	healthyAt                time.Time
	writer                   *s74Writer
	lag                      *s74LagController
	sourceImage, targetImage string
	finalWriter, barrier     string
	promotionTarget          string
	promotionGtid            string
	convergence              []s74SiteConvergence
	journalError             string
	// ownerRefs are the dependents that named their owner through
	// shipstream.io/v1alpha1 before the upgrade (#300).
	ownerRefs []ownerrefs.Dependent
}

var (
	s74Mu   sync.Mutex
	s74Runs = map[*runner.Env]*s74Run{}
)

func s74State(env *runner.Env) *s74Run {
	s74Mu.Lock()
	defer s74Mu.Unlock()
	r, ok := s74Runs[env]
	if !ok {
		r = &s74Run{}
		s74Runs[env] = r
	}
	return r
}

// scenario74UpgradePacedRollout is the upgrade E2E of issue #244 (C-8 in
// proposals/20-api-v1beta1.md): on a cluster that runs the previous
// release (the published v1.7.0 chart and images, installed by
// `./playground/upgrade-e2e.sh install`), with three failover groups, it
// upgrades the operator to the build under test and asserts that the pod
// change the new release causes is rolled one group at a time.
//
// v1.8.0 changes the pod template of every group
// (deployment-pod-render-v8-mysql-launcher), and nothing v1.7.0 rendered
// carries the rendered-by annotation, so every MySQL pod of every group
// must roll, paced.
//
// The playground group rolls too here, and its ordered update ends in a
// handoff whose db-readonly taint evicts other groups' pods from the old
// active site's node. The auxiliary groups therefore run on a spare node
// (paced_rollout_helpers.go), which the cluster must have.
//
// Quarantined like the encryption scenarios: it needs a cluster prepared
// for it, so no batch profile runs it. The e2e `upgrade` job names it.
func scenario74UpgradePacedRollout() runner.Scenario {
	return runner.Scenario{
		ID:    s74ID,
		Title: "Upgrade from the previous release: every group rolls, one at a time",
		Hypothesis: "Upgrading the operator from v1.7.0 changes the pod template of every failover group. The groups are rolled one at a time: no two groups hold an unfinished admission in any sample, " +
			"a group keeps its pods until every group admitted before it has a completedTime, the admission order matches admittedTime, and at the end every site Deployment carries the new rendered-by value and a new spec hash, on new pods, with every group Ready. " +
			"A tenant writes continuously through the primary Service while the promotable standby is deliberately lagged with two-stage SOURCE_DELAY (45s then 10s): the ordered update refuses pre-fence without fencing when lag exceeds the catch-up budget, later waits after fencing until the lagging candidate catches up to the frozen source GTID set, and every acknowledged ID survives on the final writer and replicas with identical GTID sets and zero errant GTIDs. " +
			"The upgraded operator rewrites the owner references v1.7.0 wrote through shipstream.io/v1alpha1 on every object it owns, the ones it only creates included (#300). " +
			"Every group then settles on authenticated sidecar reports: its timing record settles with legacyPossible false, its fence gate's pod proof is armed, no pod is unauthenticated, and the authentication probe passes.",
		Risk:    "medium",
		DocLink: "playground/chaos-scenarios.md#74-upgrade-paced-rollout",
		Quarantine: "requires a cluster installed at the previous release with a spare node (./playground/upgrade-e2e.sh install); " +
			"the e2e `upgrade` job runs it by name",
		Timeout:        52 * time.Minute,
		CleanupTimeout: 8 * time.Minute,
		Precheck: func(ctx context.Context, env *runner.Env) error {
			if err := s74Precheck(ctx, env); err != nil {
				return errors.Join(err, s74WriteReport(env, &s74Run{}, err))
			}
			return nil
		},
		Steps: []runner.Step{
			s74Step(runner.PhaseInject, "create two auxiliary groups on a spare node, under the previous release", s74Prepare),
			s74Step(runner.PhaseInject, "upgrade the operator to the build under test (CRDs first, then the chart)", s74Upgrade),
			s74Step(runner.PhaseObserve, "every group completes its paced roll", s74ObserveAllComplete),
			s74Step(runner.PhaseVerify, "verify acknowledged writes, paced admissions, new pods and healthy groups", s74VerifyFinal),
			s74Step(runner.PhaseVerify, "every group settles on authenticated sidecar reports: legacyPossible false, the fence gate armed", s74VerifyAuthenticatedSettle),
			s74Step(runner.PhaseVerify, "no object in the namespace names its owner through shipstream.io/v1alpha1", s74VerifyOwnerRefs),
		},
		Cleanup: s74Cleanup,
	}
}

func s74Step(phase runner.Phase, name string, do func(context.Context, *runner.Env, *s74Run) error) runner.Step {
	return runner.Step{
		Phase: phase,
		Name:  name,
		Do: func(ctx context.Context, env *runner.Env) error {
			run := s74State(env)
			err := do(ctx, env, run)
			if err != nil {
				dumpCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if run.lag != nil {
					run.lag.DrainLogs(dumpCtx)
					run.lag.Stop()
				}
				if run.writer != nil && !run.writer.isStopped() {
					if stopErr := run.writer.stop(dumpCtx, env); stopErr != nil {
						run.journalError = stopErr.Error()
					}
					if readErr := run.writer.read(dumpCtx, env); readErr != nil {
						run.journalError = readErr.Error()
					}
				}
				if run.targetImage == "" && !run.upgradeAt.IsZero() {
					run.targetImage, _ = s74OperatorImage(dumpCtx, env)
				}
				var samples []pacedSample
				if run.observer != nil {
					samples = run.observer.Stop()
				}
				// A stalled rollout is precisely when the surviving writes
				// matter. Preserve the original failure even if checks succeed.
				if run.writer != nil && run.writer.isStopped() && run.barrier == "" {
					checkCtx, stop := context.WithTimeout(context.Background(), 90*time.Second)
					err = errors.Join(err, s74CheckReplicatedWrites(checkCtx, env, run))
					stop()
				}
				err = errors.Join(err, s74WriteReport(env, run, err))
				forensicCtx, finish := context.WithTimeout(context.Background(), 30*time.Second)
				pacedDumpForensics(forensicCtx, env, s74Groups(env), samples)
				finish()
			}
			return err
		},
	}
}

func s74Groups(env *runner.Env) []string {
	return append(append([]string{}, pacedAuxGroupNames...), env.FG)
}

func s74UpgradeCommand() string {
	if cmd := strings.TrimSpace(os.Getenv(s74UpgradeCommandEnv)); cmd != "" {
		return cmd
	}
	return s74DefaultUpgradeCommand
}

func s74Precheck(ctx context.Context, env *runner.Env) error {
	if err := AssertHealthyBaseline(ctx, env); err != nil {
		return err
	}
	if os.Getenv(s74UpgradeCommandEnv) == "" {
		if _, err := os.Stat(s74UpgradeScript); err != nil {
			return fmt.Errorf("precheck: %s not found (%v) — run from the repository root, or set %s", s74UpgradeScript, err, s74UpgradeCommandEnv)
		}
	}
	// The previous release rendered the workloads: none carries the
	// renderer annotation, which v1.8.0 introduced.
	g, err := pacedReadGroup(ctx, env.Kube, env.Namespace, env.FG)
	if err != nil {
		return err
	}
	for site, w := range g.Workloads {
		if w.RenderedBy != "" {
			return fmt.Errorf("precheck: the Deployment of site %s already carries %s=%s: this cluster does not run the previous release — install it with ./playground/upgrade-e2e.sh install on a fresh cluster",
				site, v1beta1.RenderedByAnnotation, w.RenderedBy)
		}
	}
	return nil
}

func s74Prepare(ctx context.Context, env *runner.Env, run *s74Run) error {
	*run = s74Run{groups: s74Groups(env)}
	if err := env.Kube.DeletePodsByLabel(ctx, env.Namespace, s74WriterLabel+"=true"); err != nil {
		return fmt.Errorf("remove abandoned upgrade writers: %w", err)
	}
	if err := s74RestoreCluster(ctx, env); err != nil {
		return fmt.Errorf("remove what an abandoned run left: %w", err)
	}
	zone, err := pacedEnsureSpareZone(ctx, env)
	if err != nil {
		return err
	}
	if err := pacedCreateAuxGroups(ctx, env, zone, 0); err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, 8*time.Minute)
	defer cancel()
	start := time.Now()
	if err := pacedWaitGroupsHealthy(waitCtx, env, run.groups, 10*time.Second); err != nil {
		return fmt.Errorf("groups not healthy under the previous release: %w", err)
	}
	env.Capture.Measure(fmt.Sprintf("auxiliary groups %v healthy in zone %s after %s, under the previous release", pacedAuxGroupNames, zone, time.Since(start).Round(time.Second)))
	return nil
}

func s74Upgrade(ctx context.Context, env *runner.Env, run *s74Run) error {
	base, err := pacedReadGroups(ctx, env.Kube, env.Namespace, run.groups)
	if err != nil {
		return fmt.Errorf("read the groups before the upgrade: %w", err)
	}
	for _, name := range run.groups {
		g := base.Groups[name]
		if g.Rollout != nil {
			return fmt.Errorf("group %s has a rollout record before the upgrade: %s", name, pacedRolloutString(g.Rollout))
		}
		for site, w := range g.Workloads {
			if w.RenderedBy != "" {
				return fmt.Errorf("group %s site %s already carries %s before the upgrade", name, site, v1beta1.RenderedByAnnotation)
			}
			if len(g.Pods[site]) != 1 {
				return fmt.Errorf("group %s site %s has %d pods before the upgrade, want 1", name, site, len(g.Pods[site]))
			}
		}
	}
	run.base = base
	// v1.7.0 named every owner through v1alpha1: without such references
	// before the upgrade, s74VerifyOwnerRefs would prove nothing. A PVC is
	// required among them, the kind the operator only creates.
	stale, err := s74StaleOwnerRefs(ctx, env)
	if err != nil {
		return fmt.Errorf("read the owner references before the upgrade: %w", err)
	}
	if len(stale.Stale) == 0 || !strings.Contains(ownerrefs.ByKind(stale.Stale), "PersistentVolumeClaim=") {
		return fmt.Errorf("before the upgrade, the dependents naming their owner through %s are [%s], want at least one PersistentVolumeClaim: this cluster does not run the previous release",
			v1beta1.DeprecatedGroupVersion, ownerrefs.ByKind(stale.Stale))
	}
	run.ownerRefs = stale.Stale
	env.Capture.Measure(fmt.Sprintf("before the upgrade, %d dependents name their owner through %s (%s)",
		len(stale.Stale), v1beta1.DeprecatedGroupVersion, ownerrefs.ByKind(stale.Stale)))
	run.sourceImage, err = s74OperatorImage(ctx, env)
	if err != nil {
		return err
	}
	if err := s74StartWriter(ctx, env, run); err != nil {
		return err
	}
	if err := s74ArmLag(ctx, env, run); err != nil {
		return err
	}
	run.observer = pacedStartObserver(env.Kube, env.Namespace, run.groups)
	run.upgradeAt = time.Now()

	if err := s74WriteReport(env, run, nil); err != nil {
		return err
	}
	command := s74UpgradeCommand()
	env.Capture.Note("upgrade command: " + command)
	cmdCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, "bash", "-c", command)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "BLOODRAVEN_UPGRADE_KUBE_CONTEXT="+env.Kube.CurrentCtx)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("upgrade command %q: %w", command, err)
	}
	if err := pacedWaitOperatorRolledOut(ctx, env); err != nil {
		return err
	}
	run.targetImage, err = s74OperatorImage(ctx, env)
	if err != nil {
		return err
	}
	if run.lag != nil {
		run.lag.Start()
	}
	env.Capture.Measure(fmt.Sprintf("operator upgraded in %s", time.Since(run.upgradeAt).Round(time.Second)))
	return s73RefreshMetrics(ctx, env)
}

func s74ObserveAllComplete(ctx context.Context, env *runner.Env, run *s74Run) error {
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Minute)
	defer cancel()
	started := time.Now()
	lastLog := started
	done := map[string]bool{}
	for {
		if run.lag != nil {
			if lagErr := run.lag.Err(); lagErr != nil {
				return lagErr
			}
		}
		var state []string
		for _, name := range run.groups {
			fg, err := env.Kube.GetMFGNamed(waitCtx, env.Namespace, name)
			if err != nil {
				state = append(state, fmt.Sprintf("%s: %v", name, err))
				continue
			}
			r := fg.Status.Rollout
			state = append(state, fmt.Sprintf("%s: %s", name, pacedRolloutString(r)))
			if r != nil && r.Phase == v1beta1.RolloutPhaseStalled {
				return fmt.Errorf("the roll of group %s stalled during the upgrade: %s (%s)", name, pacedRolloutString(r), r.Message)
			}
			if r != nil && r.Phase == v1beta1.RolloutPhaseComplete && r.CompletedTime != nil && !done[name] {
				done[name] = true
				env.Capture.Measure(fmt.Sprintf("group %s completed its roll %s after the upgrade", name, time.Since(run.upgradeAt).Round(time.Second)))
			}
		}
		if len(done) == len(run.groups) {
			if run.lag != nil {
				run.lag.DrainLogs(waitCtx)
				run.lag.Stop()
			}
			return nil
		}
		if time.Since(lastLog) >= 15*time.Second {
			lastLog = time.Now()
			env.Logger.Info("wait", "what", "every group completes its paced roll", "last", strings.Join(state, "; "), "elapsed", time.Since(started).Round(time.Second))
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("not every group completed its roll within %s of the upgrade: %s", time.Since(started).Round(time.Second), strings.Join(state, "; "))
		case <-time.After(time.Second):
		}
	}
}

func s74VerifyFinal(ctx context.Context, env *runner.Env, run *s74Run) error {
	healthyCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := pacedWaitGroupsHealthy(healthyCtx, env, run.groups, 5*time.Second); err != nil {
		return err
	}
	run.healthyAt = time.Now()
	writeErr := s74VerifyWrites(ctx, env, run)
	var lagErr error
	if run.lag != nil {
		var ackIDs []int
		if run.writer != nil {
			attempts, _ := run.writer.snapshot()
			ackIDs = s74AckIDs(attempts)
		}
		lagSnap := run.lag.Snapshot()
		s74FinalizeLagReport(&lagSnap, ackIDs, run.promotionTarget, run.promotionGtid)
		lagErr = s74VerifyLagHandoff(lagSnap)
		if lagErr == nil && lagSnap.CausalFenceSample != nil {
			caughtUpMs := int64(-1)
			if lagSnap.FencedToCaughtUpMs != nil {
				caughtUpMs = *lagSnap.FencedToCaughtUpMs
			}
			env.Capture.Measure(fmt.Sprintf("lagging-follower handoff verified: pre-fence refusal observed (%d), post-fence deficit >= %d tx (%d witness ACKed IDs) on %s, fenced->caught-up %dms, zero errant GTIDs",
				len(lagSnap.PreFenceRefusals), lagSnap.CausalFenceSample.MissingTransactions, len(lagSnap.CausalFenceSample.WitnessAckIDs), lagSnap.CandidateSite, caughtUpMs))
		}
	}
	final, err := pacedReadGroups(ctx, env.Kube, env.Namespace, run.groups)
	if err != nil {
		return errors.Join(writeErr, lagErr, err)
	}
	samples := run.observer.Stop()
	if n, lastErr := run.observer.Failures(); n > 0 {
		env.Capture.Note(fmt.Sprintf("%d of %d samples could not be read (last: %v)", n, n+len(samples), lastErr))
	}
	if len(samples) < 30 {
		return errors.Join(writeErr, lagErr, fmt.Errorf("only %d samples were taken; the invariants need the whole rollout", len(samples)))
	}
	env.Capture.Note("timeline:\n  " + strings.Join(pacedTimeline(samples, run.groups), "\n  "))

	problems := []error{writeErr, lagErr}
	problems = append(problems, pacedCheckOneAtATime(samples))
	problems = append(problems, pacedCheckHeldGroupsKeepPods(run.base, samples, run.groups))

	// The order the samples saw the admissions in, against admittedTime.
	seen, err := pacedAdmissionOrder(samples, run.groups)
	if err != nil {
		problems = append(problems, err)
	} else {
		byTime := append([]string(nil), run.groups...)
		complete := true
		for _, name := range byTime {
			if r := final.Groups[name].Rollout; r == nil || r.AdmittedTime == nil {
				complete = false
			}
		}
		if complete {
			sort.SliceStable(byTime, func(i, j int) bool {
				return final.Groups[byTime[i]].Rollout.AdmittedTime.Time.Before(final.Groups[byTime[j]].Rollout.AdmittedTime.Time)
			})
			if strings.Join(seen, ",") != strings.Join(byTime, ",") {
				problems = append(problems, fmt.Errorf("groups were seen admitted in the order %v, but admittedTime orders them %v", seen, byTime))
			}
		}
		problems = append(problems, pacedCheckSequential(run.base, samples, final, seen))
		env.Capture.Measure(fmt.Sprintf("admission order: %v", seen))
	}

	renderers := map[string]bool{}
	for _, name := range run.groups {
		renderer, err := pacedCheckRolled(run.base.Groups[name], final.Groups[name])
		if err != nil {
			problems = append(problems, err)
			continue
		}
		renderers[renderer] = true
	}
	if len(renderers) > 1 {
		problems = append(problems, fmt.Errorf("the groups ended on different renderers: %v", renderers))
	}
	if err := errors.Join(problems...); err != nil {
		return err
	}
	for r := range renderers {
		env.Capture.Measure(fmt.Sprintf("every site Deployment of %d groups carries %s=%s; %d samples, never more than one group admitted; rollout took %s",
			len(run.groups), v1beta1.RenderedByAnnotation, r, len(samples), time.Since(run.upgradeAt).Round(time.Second)))
	}
	return s74WriteReport(env, run, nil)
}

// s74StaleOwnerRefs scans the namespace for owner references through
// shipstream.io/v1alpha1. A kind that could not be listed is an error.
func s74StaleOwnerRefs(ctx context.Context, env *runner.Env) (ownerrefs.Scan, error) {
	mc, err := metadata.NewForConfig(env.Kube.Config)
	if err != nil {
		return ownerrefs.Scan{}, err
	}
	scan, err := ownerrefs.Find(ctx, mc, env.Namespace)
	if err == nil && len(scan.Unchecked) > 0 {
		err = fmt.Errorf("kinds not checked: %v", scan.Unchecked)
	}
	return scan, err
}

// s74VerifyOwnerRefs checks that the upgraded operator rewrote every owner
// reference v1.7.0 wrote through shipstream.io/v1alpha1 (#300): on the
// objects it updates, and on those it only creates (PVCs, finished Jobs,
// Secrets, Dragonfly StatefulSets, a group's MysqlBackups and their Jobs).
// It runs before migrate-storage (scenario 78), so the operator alone must
// have done it. A reference left behind would keep the garbage collector
// from resolving its owner once a release stops serving v1alpha1.
//
// Each dependent recorded before the upgrade that still exists must be the
// same object (its UID), and its references must differ only in the
// apiVersion: an object replaced, or a reference dropped, does not pass as
// rewritten. At least one PersistentVolumeClaim must be among them.
func s74VerifyOwnerRefs(ctx context.Context, env *runner.Env, run *s74Run) error {
	mc, err := metadata.NewForConfig(env.Kube.Config)
	if err != nil {
		return err
	}
	// The operator rewrites them on the first reconcile of each owner after
	// its start, which is long past; the wait covers a reconcile that
	// retries one rewrite.
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	var last ownerrefs.Scan
	var lastErr error
	for {
		scan, err := s74StaleOwnerRefs(waitCtx, env)
		if err == nil {
			last = scan
			if len(scan.Stale) == 0 {
				break
			}
		} else if waitCtx.Err() == nil {
			lastErr = err
		}
		select {
		case <-waitCtx.Done():
			if len(last.Stale) > 0 {
				var stale []string
				for _, d := range last.Stale {
					stale = append(stale, d.String())
				}
				return fmt.Errorf("%d object(s) still name their owner through %s after the upgrade (%s): %s",
					len(last.Stale), v1beta1.DeprecatedGroupVersion, ownerrefs.ByKind(last.Stale), strings.Join(stale, "; "))
			}
			return fmt.Errorf("owner references could not be checked: %v", lastErr)
		case <-time.After(5 * time.Second):
		}
	}
	checked := 0
	for _, n := range last.Checked {
		checked += n
	}

	kept, gone, pvcs := 0, 0, 0
	var problems []string
	for _, d := range run.ownerRefs {
		list, err := mc.Resource(d.Resource.GVR()).Namespace(d.Namespace).List(ctx, metav1.ListOptions{FieldSelector: "metadata.name=" + d.Name})
		if err != nil {
			return fmt.Errorf("read %s %s/%s: %w", d.Resource.Kind, d.Namespace, d.Name, err)
		}
		if len(list.Items) == 0 {
			gone++
			continue
		}
		obj := list.Items[0]
		if obj.UID != d.UID {
			problems = append(problems, fmt.Sprintf("%s %s/%s was replaced (UID %s, was %s)", d.Resource.Kind, d.Namespace, d.Name, obj.UID, d.UID))
			continue
		}
		if p := s74RewrittenOnly(d.Refs, obj.OwnerReferences); p != "" {
			problems = append(problems, fmt.Sprintf("%s %s/%s: %s", d.Resource.Kind, d.Namespace, d.Name, p))
			continue
		}
		kept++
		if d.Resource.Kind == "PersistentVolumeClaim" {
			pvcs++
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%d dependent(s) recorded before the upgrade were not rewritten in place: %s", len(problems), strings.Join(problems, "; "))
	}
	if pvcs == 0 {
		return fmt.Errorf("no PersistentVolumeClaim recorded before the upgrade is left to show its reference rewritten in place (%d kept, %d gone)", kept, gone)
	}
	env.Capture.Measure(fmt.Sprintf("%d objects of the operator's dependent kinds in %s; none names its owner through %s; %d of the %d recorded before the upgrade rewritten in place (%d PVCs), %d deleted since",
		checked, env.Namespace, v1beta1.DeprecatedGroupVersion, kept, len(run.ownerRefs), pvcs, gone))
	return nil
}

// s74RewrittenOnly says how after differs from before other than in the
// apiVersion of the references to Bloodraven objects, or "" when it does
// not.
func s74RewrittenOnly(before, after []metav1.OwnerReference) string {
	if len(before) != len(after) {
		return fmt.Sprintf("%d owner references, were %d", len(after), len(before))
	}
	for i := range before {
		want := before[i]
		if ownerrefs.IsStale(want) {
			want.APIVersion = ownerrefs.Target
		}
		got := after[i]
		if got.APIVersion != want.APIVersion || got.Kind != want.Kind || got.Name != want.Name || got.UID != want.UID ||
			!equalBoolPtr(got.Controller, want.Controller) || !equalBoolPtr(got.BlockOwnerDeletion, want.BlockOwnerDeletion) {
			return fmt.Sprintf("owner reference %d is %s %s %s (%s), want %s %s %s (%s)", i, got.APIVersion, got.Kind, got.Name, got.UID,
				want.APIVersion, want.Kind, want.Name, want.UID)
		}
	}
	return ""
}

func equalBoolPtr(a, b *bool) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

func s74Cleanup(ctx context.Context, env *runner.Env) error {
	s74Mu.Lock()
	run := s74Runs[env]
	delete(s74Runs, env)
	s74Mu.Unlock()
	var writerErr, lagErr error
	if run != nil {
		if run.lag != nil {
			run.lag.Stop()
			lagErr = s74CleanupLag(ctx, env, run)
		}
		if run.observer != nil {
			run.observer.Stop()
		}
		if run.writer != nil {
			writerErr = env.Kube.DeletePodByName(ctx, env.Namespace, run.writer.pod)
		}
	}
	return errors.Join(writerErr, lagErr, s74RestoreCluster(ctx, env))
}

// s74RestoreCluster removes the auxiliary groups and the spare node's zone
// label. The upgrade itself is not undone: the cluster stays on the build
// under test, which is what the scenarios after it in the job run against.
func s74RestoreCluster(ctx context.Context, env *runner.Env) error {
	var errs []error
	if err := pacedDeleteAuxGroups(ctx, env); err != nil {
		errs = append(errs, err)
	} else if err := pacedRemoveSpareZone(ctx, env); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
