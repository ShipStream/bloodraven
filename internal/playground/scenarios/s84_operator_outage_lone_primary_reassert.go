package scenarios

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	pgmysql "github.com/shipstream/bloodraven/internal/playground/mysql"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario84OperatorOutageLonePrimaryReassert())
}

const (
	s84ID = "84-operator-outage-self-fenced-primary-reasserted"

	// s84Group is the scenario's auxiliary group. It carries the
	// paced-rollout auxiliary label, so the cleanup of scenarios 73 and 74
	// also removes one a killed run left behind; its index keeps its
	// server ids and addresses apart from theirs (0, 1) and scenario 79's
	// (4).
	s84Group = "s84-reassert"
	s84Index = 5

	// The auxiliary group's sites (pacedAuxGroupManifest): one is the
	// primary its sitePriorities seed, two its follower.
	s84Primary  = "one"
	s84Follower = "two"

	// s84MissingSuffix makes the follower's sidecar image a reference no
	// registry and no node has: its mysqld runs, its sidecar never starts,
	// so the primary's sidecar has no peer to relay its lease or attest
	// the operator's outage.
	s84MissingSuffix = "-s84-missing"

	// s84Lease is the auxiliary group's sidecar lease (the manifest's).
	s84Lease = 20 * time.Second
	// s84FenceWithin bounds the wait for the primary's self-fence after
	// the operator is gone: the lease, the watchdog and a CI margin.
	s84FenceWithin = 90 * time.Second
	// s84ReassertWithin is how soon after the operator is Available again
	// the primary must be re-asserted (plans §7: 1-3 polls after Ready).
	s84ReassertWithin = 30 * time.Second
	s84Reassert       = "re-asserting fenced promoted primary: no site is writable and the last failover target is GTID-complete; restoring writability"
)

// s84Run is the state the steps of one run share.
type s84Run struct {
	writer  *ackedWriter
	sampler *s84Sampler
	// outageAt is when the first operator outage began; the re-assert
	// lines are looked for from then on.
	outageAt time.Time
}

var (
	s84Mu   sync.Mutex
	s84Runs = map[*runner.Env]*s84Run{}
)

func s84State(env *runner.Env) *s84Run {
	s84Mu.Lock()
	defer s84Mu.Unlock()
	r, ok := s84Runs[env]
	if !ok {
		r = &s84Run{}
		s84Runs[env] = r
	}
	return r
}

// scenario84OperatorOutageLonePrimaryReassert is issue #391 end to end: a
// group with no failover record whose only peer's sidecar is down loses
// the operator for longer than the sidecar lease. Its primary's sidecar
// fences it (no operator answer, no peer to attest the outage), and the
// returning operator finds both sites read-only. It must re-assert the
// primary, the same pod it last saw writable (podCheck=samePod), and do
// so again when it is restarted right after it wrote the NO PRIMARY
// status, which blanks status.activeSite: the restarted process finds the
// pod in status.fenceGate.lastPrimary.
func scenario84OperatorOutageLonePrimaryReassert() runner.Scenario {
	return runner.Scenario{
		ID:    s84ID,
		Title: "Operator outage: a self-fenced lone primary is re-asserted when the operator returns",
		Hypothesis: "A group with no failover record whose follower's sidecar is down loses the operator for longer than the sidecar lease: its primary self-fences and both sites are read-only. " +
			"Within 30s of the operator being Available again it re-asserts the same pod (re-asserting fenced promoted primary, podCheck=samePod), one site is writable and the other read-only, never both writable, and no acknowledged write is lost. " +
			"An operator restarted right after it wrote the NO PRIMARY status heals the group again.",
		Risk:           "medium",
		DocLink:        "playground/chaos-scenarios.md#84-operator-outage-self-fenced-primary-reasserted",
		Timeout:        10 * time.Minute,
		CleanupTimeout: 5 * time.Minute,
		Precheck:       AssertHealthyBaseline,
		Steps: []runner.Step{
			s84Step(runner.PhaseInject, "create a two-site auxiliary group with no failover record on the playground primary's node", s84Prepare),
			s84Step(runner.PhaseInject, "start an acknowledged writer on the primary and a 1 Hz writable sampler", s84StartLoad),
			s84Step(runner.PhaseInject, "the follower's sidecar image becomes a tag that cannot be pulled: its mysqld runs, its sidecar does not", s84BreakFollowerSidecar),
			s84Step(runner.PhaseInject, "scale the operator to 0 for longer than the lease; the primary self-fences", s84FirstOutage),
			s84Step(runner.PhaseObserve, "the operator returns and re-asserts the same pod within 30s", s84ObserveReassert),
			s84Step(runner.PhaseObserve, "an operator restarted right after the NO PRIMARY status write (status.activeSite blank) heals the group again", s84ObserveRestartAfterNoPrimary),
			s84Step(runner.PhaseVerify, "never two writable sites, no acknowledged write lost", s84Verify),
		},
		Cleanup: s84Cleanup,
	}
}

// s84Step wraps a step so that a failure leaves the auxiliary group's
// state in the capture directory: the runner's own capture covers the
// playground group only.
func s84Step(phase runner.Phase, name string, do func(context.Context, *runner.Env, *s84Run) error) runner.Step {
	return runner.Step{
		Phase: phase,
		Name:  name,
		Do: func(ctx context.Context, env *runner.Env) error {
			run := s84State(env)
			err := do(ctx, env, run)
			if err != nil {
				dumpCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				pacedDumpForensics(dumpCtx, env, []string{s84Group, env.FG}, nil)
				if run.sampler != nil {
					env.Capture.Note("writable samples:\n  " + strings.Join(run.sampler.timeline(), "\n  "))
				}
			}
			return err
		},
	}
}

func s84Prepare(ctx context.Context, env *runner.Env, run *s84Run) error {
	*run = s84Run{}
	// A killed run may have left the group, or the operator at 0.
	if err := s84EnsureOperator(ctx, env); err != nil {
		return err
	}
	if err := s84DeleteGroup(ctx, env); err != nil {
		return fmt.Errorf("remove what an abandoned run left: %w", err)
	}
	// The operator log is followed from here, across its restarts.
	if _, err := env.Logs("operator"); err != nil {
		return fmt.Errorf("open operator tailer: %w", err)
	}
	base, err := env.Kube.GetMFGNamed(ctx, env.Namespace, env.FG)
	if err != nil {
		return err
	}
	zone := pacedSiteZone(base, base.Status.ActiveSite)
	if zone == "" {
		return fmt.Errorf("active site %q of group %s has no zone", base.Status.ActiveSite, env.FG)
	}
	fg, err := pacedAuxGroupObject(env.Namespace, s84Group, zone, s84Index)
	if err != nil {
		return err
	}
	if got := fg.Spec.Sidecar.LeaseTimeout; got == nil || got.Duration != s84Lease {
		return fmt.Errorf("the auxiliary group's sidecar lease is %v, the scenario's timing assumes %s", got, s84Lease)
	}
	env.Capture.Note(fmt.Sprintf("auxiliary group %s goes to zone %s (the playground group's active site %s)", s84Group, zone, base.Status.ActiveSite))
	if err := env.Kube.Controller.Create(ctx, fg); err != nil {
		return fmt.Errorf("create auxiliary group %s: %w", s84Group, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	start := time.Now()
	if err := pacedWaitGroupsHealthy(waitCtx, env, []string{s84Group}, 10*time.Second); err != nil {
		return fmt.Errorf("auxiliary group did not bootstrap: %w", err)
	}
	env.Capture.Measure(fmt.Sprintf("auxiliary group %s healthy after %s", s84Group, time.Since(start).Round(time.Second)))

	got, err := env.Kube.GetMFGNamed(ctx, env.Namespace, s84Group)
	if err != nil {
		return err
	}
	if got.Status.ActiveSite != s84Primary {
		return fmt.Errorf("auxiliary group %s bootstrapped with active site %q, want %s (spec.splitBrainPolicy.sitePriorities)", s84Group, got.Status.ActiveSite, s84Primary)
	}
	// The shape of #391: no failover record anywhere, so no re-assert
	// authority but the observed one (and the fence gate's lastPrimary,
	// which production writes too). A fresh group whose second site's
	// mysqld starts late is bootstrapped through the emergency path and
	// records a failover to the site that came up (base behaviour): clear
	// that record, as a group that never failed over has none.
	if s84HasFailoverRecord(got) {
		env.Capture.Note(fmt.Sprintf("auxiliary group %s recorded a failover while it bootstrapped; clearing the record", s84Group))
		if err := s84ClearFailoverRecord(ctx, env); err != nil {
			return err
		}
		if err := pacedWaitGroupsHealthy(waitCtx, env, []string{s84Group}, 10*time.Second); err != nil {
			return fmt.Errorf("auxiliary group not healthy after clearing its failover record: %w", err)
		}
		if got, err = env.Kube.GetMFGNamed(ctx, env.Namespace, s84Group); err != nil {
			return err
		}
	}
	if got.Status.LastFailover != nil {
		return fmt.Errorf("auxiliary group %s has a failover record (%+v); the scenario needs a group that never failed over", s84Group, *got.Status.LastFailover)
	}
	for _, key := range []string{v1beta1.LastFailoverAnnotation, v1beta1.LastFailoverTargetAnnotation, v1beta1.FailoverSequenceAnnotation} {
		if v, ok := got.Annotations[key]; ok {
			return fmt.Errorf("auxiliary group %s carries %s=%q; the scenario needs a group that never failed over", s84Group, key, v)
		}
	}
	return nil
}

func s84HasFailoverRecord(fg *v1beta1.MysqlFailoverGroup) bool {
	if fg.Status.LastFailover != nil {
		return true
	}
	for _, key := range []string{v1beta1.LastFailoverAnnotation, v1beta1.LastFailoverTargetAnnotation, v1beta1.FailoverSequenceAnnotation} {
		if _, ok := fg.Annotations[key]; ok {
			return true
		}
	}
	return false
}

// s84ClearFailoverRecord removes the auxiliary group's failover record
// (status.lastFailover and its out-of-band annotations) while the operator
// is down, so the restarted operator restores none; it keeps
// status.fenceGate.lastPrimary, which a group that never failed over has
// as well.
func s84ClearFailoverRecord(ctx context.Context, env *runner.Env) error {
	if err := env.Chaos.ScaleOperatorToZero(ctx); err != nil {
		return err
	}
	defer func() { _ = env.Chaos.Revert(context.Background()) }()
	if err := brcontroller.ClearFailoverState(ctx, env.Kube.Controller, types.NamespacedName{Namespace: env.Namespace, Name: s84Group}); err != nil {
		return fmt.Errorf("clear the auxiliary group's out-of-band failover record: %w", err)
	}
	got, err := env.Kube.GetMFGNamed(ctx, env.Namespace, s84Group)
	if err != nil {
		return err
	}
	if got.Status.LastFailover != nil {
		if err := env.Kube.PatchMFGStatusNamed(ctx, env.Namespace, s84Group,
			[]pgkube.JSONPatchOp{{Op: "remove", Path: "/status/lastFailover"}}); err != nil {
			return fmt.Errorf("clear the auxiliary group's status.lastFailover: %w", err)
		}
	}
	if err := env.Chaos.Revert(ctx); err != nil {
		return fmt.Errorf("restart the operator after clearing the failover record: %w", err)
	}
	return nil
}

func s84StartLoad(ctx context.Context, env *runner.Env, run *s84Run) error {
	w, err := startAckedWriterOn(ctx, env, s84Group, s84Primary, "s84", "acked", 200*time.Millisecond)
	if err != nil {
		return err
	}
	run.writer = w
	run.sampler = s84StartSampler(env)
	// Some writes are acknowledged before the fault.
	deadline := time.Now().Add(20 * time.Second)
	for len(w.ackedIDs()) < 5 {
		if time.Now().After(deadline) {
			return fmt.Errorf("the writer acknowledged %d writes in 20s: %s", len(w.ackedIDs()), w.summary())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return nil
}

// s84BreakFollowerSidecar points the follower Deployment's sidecar
// container (not its init container, which runs the same image) at a tag
// that cannot be pulled. The operator does not revert a template written
// behind its back: it judges drift on the spec hash it stamped, which this
// edit does not touch, so the pod stays that way until cleanup deletes the
// group.
func s84BreakFollowerSidecar(ctx context.Context, env *runner.Env, run *s84Run) error {
	name := pgkube.MysqlDeploymentName(s84Group, s84Follower)
	var bad string
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		dep, err := env.Kube.Kubernetes.AppsV1().Deployments(env.Namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		c := s84Container(dep, "sidecar")
		if c == nil {
			return fmt.Errorf("deployment %s has no sidecar container", name)
		}
		if !strings.HasSuffix(c.Image, s84MissingSuffix) {
			c.Image = s73ImageWithSuffix(c.Image, s84MissingSuffix)
		}
		bad = c.Image
		_, err = env.Kube.Kubernetes.AppsV1().Deployments(env.Namespace).Update(ctx, dep, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return fmt.Errorf("set the sidecar image of %s: %w", name, err)
	}
	env.Capture.Note(fmt.Sprintf("follower %s sidecar image set to %s", name, bad))

	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	last := ""
	for {
		ok, why := s84FollowerBroken(waitCtx, env, bad)
		if ok {
			break
		}
		last = why
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("the follower pod did not reach mysql Running with its sidecar unable to pull %s: %s", bad, last)
		case <-time.After(2 * time.Second):
		}
	}
	// The operator still reads the follower (its internal Service
	// publishes pods that are not Ready) as a read-only replica, and the
	// primary as the active site.
	return s84WaitGroup(ctx, env, "active site one, follower two read-only", time.Minute, func(fg *v1beta1.MysqlFailoverGroup) (bool, string) {
		state := pgkube.SiteState(fg, s84Follower)
		return fg.Status.ActiveSite == s84Primary && state == v1beta1.SiteStateReadOnly,
			fmt.Sprintf("active=%q two=%s", fg.Status.ActiveSite, state)
	})
}

// s84FollowerBroken reports whether the follower's pod runs mysqld with a
// sidecar that cannot pull image.
func s84FollowerBroken(ctx context.Context, env *runner.Env, image string) (bool, string) {
	pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, s84Group, s84Follower)
	if err != nil {
		return false, err.Error()
	}
	var seen []string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil {
			continue
		}
		var mysqlRunning, sidecarPull bool
		for _, cs := range p.Status.ContainerStatuses {
			switch cs.Name {
			case "mysql":
				mysqlRunning = cs.State.Running != nil
			case "sidecar":
				w := cs.State.Waiting
				sidecarPull = cs.Image == image && w != nil && (w.Reason == "ImagePullBackOff" || w.Reason == "ErrImagePull")
				if !sidecarPull && w != nil && strings.Contains(cs.Image, s84MissingSuffix) {
					sidecarPull = w.Reason == "ImagePullBackOff" || w.Reason == "ErrImagePull"
				}
			}
		}
		if mysqlRunning && sidecarPull {
			return true, ""
		}
		seen = append(seen, fmt.Sprintf("%s mysqlRunning=%v sidecarImagePull=%v", p.Name, mysqlRunning, sidecarPull))
	}
	return false, strings.Join(seen, "; ")
}

func s84Container(dep *appsv1.Deployment, name string) *corev1.Container {
	for i := range dep.Spec.Template.Spec.Containers {
		if dep.Spec.Template.Spec.Containers[i].Name == name {
			return &dep.Spec.Template.Spec.Containers[i]
		}
	}
	return nil
}

func s84FirstOutage(ctx context.Context, env *runner.Env, run *s84Run) error {
	run.outageAt = time.Now()
	return s84Outage(ctx, env)
}

// s84Outage scales the operator to 0 (the reverter scales it back) and
// waits until the primary is super_read_only: its sidecar's lease ran out
// with no operator answer and no peer to attest the outage. The operator
// stays down at least the lease and a margin, so no answer of the old
// process can still renew it.
func s84Outage(ctx context.Context, env *runner.Env) error {
	if err := env.Chaos.ScaleOperatorToZero(ctx); err != nil {
		return err
	}
	down := time.Now()
	env.Capture.Note("operator scaled to 0")
	waitCtx, cancel := context.WithTimeout(ctx, s84FenceWithin)
	defer cancel()
	c, err := pgmysql.Open(waitCtx, env.Kube, env.Namespace, s84Group, s84Primary, env.Creds)
	if err != nil {
		return fmt.Errorf("open %s/%s: %w", s84Group, s84Primary, err)
	}
	defer func() { _ = c.Close() }()
	for {
		sro, err := c.SuperReadOnly(waitCtx)
		if err == nil && sro && time.Since(down) > s84Lease+5*time.Second {
			env.Capture.Measure(fmt.Sprintf("primary %s self-fenced; operator down %s", s84Primary, time.Since(down).Round(time.Second)))
			return nil
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("primary %s was not super_read_only within %s of the operator outage (last read: sro=%v err=%v)", s84Primary, s84FenceWithin, sro, err)
		case <-time.After(time.Second):
		}
	}
}

// s84OperatorBack scales the operator back to 1 and waits until it is
// Available and its metrics are reachable; it returns when it was.
func s84OperatorBack(ctx context.Context, env *runner.Env) (time.Time, error) {
	if err := env.Kube.ScaleDeployment(ctx, env.OperatorNS(), pacedOperatorDeployment, 1); err != nil {
		return time.Time{}, fmt.Errorf("scale the operator back to 1: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	if err := env.Chaos.WaitForOperatorAvailable(waitCtx); err != nil {
		return time.Time{}, err
	}
	at := time.Now()
	return at, s73RefreshMetrics(ctx, env)
}

// s84ReassertLine matches the re-assert of the auxiliary group's primary
// with the same-pod check.
func s84ReassertLine() pglogs.Predicate {
	return pglogs.Structured(s84Reassert, map[string]string{"site": s84Primary, "podCheck": "samePod"})
}

func s84ObserveReassert(ctx context.Context, env *runner.Env, run *s84Run) error {
	available, err := s84OperatorBack(ctx, env)
	if err != nil {
		return err
	}
	return s84AssertHealed(ctx, env, run.outageAt, available, "the operator's return")
}

// s84AssertHealed checks that the primary was re-asserted within
// s84ReassertWithin of available: the re-assert line (same pod), one
// writable and the other read-only on MySQL, the group's status, and the
// re-assert counter of the operator process that runs now.
func s84AssertHealed(ctx context.Context, env *runner.Env, since, available time.Time, after string) error {
	tail, err := env.Logs("operator")
	if err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Until(available.Add(s84ReassertWithin)))
	defer cancel()
	m, err := env.Wait.UntilLog(waitCtx, tail, since, "re-assert of "+s84Group+"/"+s84Primary+" with podCheck=samePod", s84ReassertLine())
	if err != nil {
		return fmt.Errorf("after %s: %w", after, err)
	}
	env.Capture.Measure(fmt.Sprintf("re-asserted %s %s after the operator was Available again (%s)", s84Primary, m.Time.Sub(available).Round(time.Second), after))

	if err := s84WaitWritable(ctx, env, available.Add(s84ReassertWithin+10*time.Second)); err != nil {
		return fmt.Errorf("after %s: %w", after, err)
	}
	if err := s84WaitGroup(ctx, env, "active site one, Degraded=False", 30*time.Second, func(fg *v1beta1.MysqlFailoverGroup) (bool, string) {
		c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionDegraded)
		degraded := "absent"
		if c != nil {
			degraded = string(c.Status) + "/" + c.Reason
		}
		return fg.Status.ActiveSite == s84Primary && c != nil && c.Status == metav1.ConditionFalse,
			fmt.Sprintf("active=%q degraded=%s", fg.Status.ActiveSite, degraded)
	}); err != nil {
		return fmt.Errorf("after %s: %w", after, err)
	}
	// The counter belongs to the process that runs now, which started at
	// zero: its re-assert counted once at least.
	n, err := metricCounter(ctx, env, "bloodraven_primary_reassert_total", map[string]string{"site": s84Primary})
	if err != nil {
		return err
	}
	if n < 1 {
		return fmt.Errorf("after %s: bloodraven_primary_reassert_total{site=%q} = %v, want it increased", after, s84Primary, n)
	}
	return nil
}

// s84WaitWritable waits until the primary is writable and the follower
// read-only on MySQL itself.
func s84WaitWritable(ctx context.Context, env *runner.Env, deadline time.Time) error {
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	last := ""
	for {
		one, err1 := s84ReadOnly(waitCtx, env, s84Primary)
		two, err2 := s84ReadOnly(waitCtx, env, s84Follower)
		if err1 == nil && err2 == nil && !one && two {
			return nil
		}
		last = fmt.Sprintf("one read_only=%v (%v), two read_only=%v (%v)", one, err1, two, err2)
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("want one writable and two read-only: %s", last)
		case <-time.After(time.Second):
		}
	}
}

// s84ReadOnly reads @@read_only of site on a fresh connection: the
// follower's pod is replaced during the run, and a fence kills the
// primary's sessions.
func s84ReadOnly(ctx context.Context, env *runner.Env, site string) (bool, error) {
	c, err := pgmysql.Open(ctx, env.Kube, env.Namespace, s84Group, site, env.Creds)
	if err != nil {
		return false, err
	}
	defer func() { _ = c.Close() }()
	return c.ReadOnly(ctx)
}

// s84ObserveRestartAfterNoPrimary is the restart that loses the observed
// active site: the returning operator writes the NO PRIMARY status, which
// blanks status.activeSite, and is killed before it re-asserts. The next
// process must still know the pod to re-assert.
//
// The natural shape is tried first: an outage, then the returning operator
// killed the moment its NO PRIMARY status lands. Whether that status lands
// before the re-assert depends on the poll it re-asserts in (it can be the
// first), so when the kill comes too late the persisted state is made
// deterministically instead: during another outage, status.activeSite is
// blanked by hand, exactly what the merge of a NO PRIMARY snapshot writes
// (nothing else of the status is touched, status.fenceGate included), and
// the operator returns to it.
func s84ObserveRestartAfterNoPrimary(ctx context.Context, env *runner.Env, run *s84Run) error {
	tail, err := env.Logs("operator")
	if err != nil {
		return err
	}
	since := time.Now()
	if err := s84Outage(ctx, env); err != nil {
		return err
	}
	if err := env.Kube.ScaleDeployment(ctx, env.OperatorNS(), pacedOperatorDeployment, 1); err != nil {
		return fmt.Errorf("scale the operator back to 1: %w", err)
	}
	kill, err := s84KillAtNoPrimary(ctx, env)
	if err != nil {
		return err
	}
	missed := !kill.killed
	if kill.killed {
		// The killed process held the leader lease without releasing
		// it, so no replacement acts for well over s84KillSettle: a
		// primary writable by then, or a re-assert line before it, is
		// the killed process's.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(kill.at.Add(s84KillSettle))):
		}
		hit, _ := firstMatchSince(tail, since, s84ReassertLine())
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		ro, rerr := s84ReadOnly(readCtx, env, s84Primary)
		cancel()
		missed = hit || (rerr == nil && !ro)
	}
	restartCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	_, err = waitReplacementOperatorPod(restartCtx, env, kill.pods)
	cancel()
	if err != nil {
		return err
	}
	available := time.Now()
	if err := s73RefreshMetrics(ctx, env); err != nil {
		return err
	}
	if !missed {
		env.Capture.Note("operator killed right after its NO PRIMARY status write, before it re-asserted")
		return s84AssertHealed(ctx, env, kill.at.Add(s84KillSettle), available, "a restart right after the NO PRIMARY status write")
	}

	env.Capture.Note("the returning operator re-asserted before the kill landed (it re-asserted in the poll of its NO PRIMARY status, or before it); writing that status by hand during another outage")
	if err := s84WaitWritable(ctx, env, time.Now().Add(time.Minute)); err != nil {
		return fmt.Errorf("before the second outage: %w", err)
	}
	if err := s84Outage(ctx, env); err != nil {
		return err
	}
	// No process writes the group's status during the outage, so the
	// GET and the patch see the same status.
	fg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, s84Group)
	if err != nil {
		return err
	}
	ops, err := s84BlankActiveSiteOps(fg.Status)
	if err != nil {
		return err
	}
	if len(ops) == 0 {
		env.Capture.Note("status.activeSite is already absent; nothing to blank")
	}
	if err := env.Kube.PatchMFGStatusNamed(ctx, env.Namespace, s84Group, ops); err != nil {
		return fmt.Errorf("blank status.activeSite of %s: %w", s84Group, err)
	}
	back := time.Now()
	available, err = s84OperatorBack(ctx, env)
	if err != nil {
		return err
	}
	return s84AssertHealed(ctx, env, back, available, "a restart onto a NO PRIMARY status (status.activeSite blank)")
}

// s84BlankActiveSiteOps is the status patch that blanks status.activeSite:
// one remove when the field is present, none when it is absent. It carries
// no test against a value. The topology merge leaves the field out
// (omitempty) when it last wrote no active site, and a test or remove of an
// absent path fails the whole patch (422).
func s84BlankActiveSiteOps(status v1beta1.MysqlFailoverGroupStatus) ([]pgkube.JSONPatchOp, error) {
	raw, err := json.Marshal(status)
	if err != nil {
		return nil, fmt.Errorf("marshal the status of %s: %w", s84Group, err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("unmarshal the status of %s: %w", s84Group, err)
	}
	if _, ok := fields["activeSite"]; !ok {
		return nil, nil
	}
	return []pgkube.JSONPatchOp{{Op: "remove", Path: "/status/activeSite"}}, nil
}

// s84KillSettle is how long after a kill the killed process may still have
// acted (its last statements, its log lines). The replacement cannot act
// before it holds the leader lease, which the killed process did not
// release (15s).
const s84KillSettle = 5 * time.Second

// s84Kill is what s84KillAtNoPrimary did.
type s84Kill struct {
	killed bool
	at     time.Time
	pods   []string // the operator pods killed
}

// s84KillAtNoPrimary waits for the returning operator's NO PRIMARY status
// write (no active site, Degraded=True/NoPrimary) and kills it at once.
// During the outage no process writes status, so such a status is the
// returning process's. It returns without a kill when the group is healed
// first (the re-assert came before any NO PRIMARY status was seen).
func s84KillAtNoPrimary(ctx context.Context, env *runner.Env) (s84Kill, error) {
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	last := ""
	for {
		fg, err := env.Kube.GetMFGNamed(waitCtx, env.Namespace, s84Group)
		if err == nil {
			c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionDegraded)
			if fg.Status.ActiveSite == "" && c != nil && c.Status == metav1.ConditionTrue && c.Reason == v1beta1.ReasonNoPrimary {
				pods, err := operatorPodNames(ctx, env)
				if err != nil {
					return s84Kill{}, err
				}
				at := time.Now()
				if err := env.Chaos.KillOperator(ctx); err != nil {
					return s84Kill{}, err
				}
				return s84Kill{killed: true, at: at, pods: pods}, nil
			}
			if fg.Status.ActiveSite == s84Primary && c != nil && c.Status == metav1.ConditionFalse {
				ro, rerr := s84ReadOnly(waitCtx, env, s84Primary)
				if rerr == nil && !ro {
					return s84Kill{at: time.Now()}, nil
				}
			}
			degraded := "absent"
			if c != nil {
				degraded = string(c.Status) + "/" + c.Reason
			}
			last = fmt.Sprintf("active=%q degraded=%s", fg.Status.ActiveSite, degraded)
		} else {
			last = err.Error()
		}
		select {
		case <-waitCtx.Done():
			return s84Kill{}, fmt.Errorf("no NO PRIMARY status write by the returning operator: %s", last)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func s84Verify(ctx context.Context, env *runner.Env, run *s84Run) error {
	var problems []error
	samples := run.sampler.stop()
	env.Capture.Note(fmt.Sprintf("%d writable samples; %s", len(samples), run.writer.summary()))
	for _, s := range samples {
		if s.oneWritable && s.twoWritable {
			problems = append(problems, fmt.Errorf("both sites writable at %s", s.at.Format(time.RFC3339)))
			break
		}
	}
	if len(samples) < 60 {
		problems = append(problems, fmt.Errorf("only %d writable samples were taken; the 1 Hz sampler did not cover the run", len(samples)))
	}
	run.writer.stop()
	acked := run.writer.ackedIDs()
	c, err := pgmysql.Open(ctx, env.Kube, env.Namespace, s84Group, s84Primary, env.Creds)
	if err != nil {
		return errors.Join(append(problems, fmt.Errorf("open %s/%s: %w", s84Group, s84Primary, err))...)
	}
	defer func() { _ = c.Close() }()
	missing, err := missingAckedIDsIn(ctx, c.DB, s84Primary, run.writer.table, acked)
	if err != nil {
		problems = append(problems, err)
	} else if len(missing) > 0 {
		problems = append(problems, fmt.Errorf("%d acknowledged writes are missing on %s: %s", len(missing), s84Primary, formatIDs(missing)))
	}
	if err := errors.Join(problems...); err != nil {
		return err
	}
	env.Capture.Measure(fmt.Sprintf("%d acknowledged writes, none lost; never two writable sites in %d samples", len(acked), len(samples)))
	return nil
}

// s84Cleanup is the scenario's Cleanup: it runs on a pass and on a failure.
// The operator must be up to run the group's finalizer; deleting the group
// also removes the broken follower template.
func s84Cleanup(ctx context.Context, env *runner.Env) error {
	s84Mu.Lock()
	run := s84Runs[env]
	delete(s84Runs, env)
	s84Mu.Unlock()
	if run != nil {
		if run.sampler != nil {
			run.sampler.stop()
		}
		run.writer.stop()
	}
	var errs []error
	if err := s84EnsureOperator(ctx, env); err != nil {
		errs = append(errs, err)
	} else if err := s73RefreshMetrics(ctx, env); err != nil {
		errs = append(errs, err)
	}
	if err := s84DeleteGroup(ctx, env); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// s84EnsureOperator scales the operator back to 1 if a run left it at 0,
// and waits until it is Available.
func s84EnsureOperator(ctx context.Context, env *runner.Env) error {
	dep, err := env.Kube.GetDeployment(ctx, env.OperatorNS(), pacedOperatorDeployment)
	if err != nil {
		return fmt.Errorf("read the operator Deployment: %w", err)
	}
	if dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 {
		if err := env.Kube.ScaleDeployment(ctx, env.OperatorNS(), pacedOperatorDeployment, 1); err != nil {
			return fmt.Errorf("scale the operator back to 1: %w", err)
		}
	}
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	return env.Chaos.WaitForOperatorAvailable(waitCtx)
}

// s84DeleteGroup deletes the scenario's group and waits until it, its
// pods and its volume claims are gone.
func s84DeleteGroup(ctx context.Context, env *runner.Env) error {
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: env.Namespace, Name: s84Group}}
	if err := env.Kube.Controller.Delete(ctx, fg, client.PropagationPolicy(metav1.DeletePropagationForeground)); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("delete group %s: %w", s84Group, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	last := ""
	for {
		var left []string
		if _, err := env.Kube.GetMFGNamed(waitCtx, env.Namespace, s84Group); err == nil {
			left = append(left, "group")
		}
		if pods, err := env.Kube.Kubernetes.CoreV1().Pods(env.Namespace).List(waitCtx, metav1.ListOptions{
			LabelSelector: "app.kubernetes.io/name=mysql,app.kubernetes.io/instance=" + s84Group}); err != nil || len(pods.Items) > 0 {
			left = append(left, "pods")
		}
		if pvcs, err := env.Kube.Kubernetes.CoreV1().PersistentVolumeClaims(env.Namespace).List(waitCtx, metav1.ListOptions{
			LabelSelector: "app.kubernetes.io/instance=" + s84Group}); err != nil || len(pvcs.Items) > 0 {
			left = append(left, "volume claims")
		}
		if len(left) == 0 {
			return nil
		}
		last = strings.Join(left, ", ")
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("group %s not removed (%s still present): kubectl -n %s delete mysqlfailovergroup %s, and if the operator is down also kubectl -n %s patch mysqlfailovergroup %s --type merge -p '{\"metadata\":{\"finalizers\":null}}'",
				s84Group, last, env.Namespace, s84Group, env.Namespace, s84Group)
		case <-time.After(2 * time.Second):
		}
	}
}

// s84WaitGroup polls the auxiliary group until cond holds.
func s84WaitGroup(ctx context.Context, env *runner.Env, what string, timeout time.Duration, cond func(*v1beta1.MysqlFailoverGroup) (bool, string)) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	last := ""
	for {
		fg, err := env.Kube.GetMFGNamed(waitCtx, env.Namespace, s84Group)
		if err == nil {
			ok, msg := cond(fg)
			if ok {
				return nil
			}
			last = msg
		} else {
			last = err.Error()
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("group %s: %s not reached within %s: %s", s84Group, what, timeout, last)
		case <-time.After(time.Second):
		}
	}
}

// s84Sample is one reading of both sites' @@read_only.
type s84Sample struct {
	at                       time.Time
	oneWritable, twoWritable bool
	oneErr, twoErr           string
}

// s84Sampler reads both sites' @@read_only once a second, reopening a
// site's connection when it fails (the follower's pod is replaced, a fence
// kills the primary's sessions). A site that does not answer counts as not
// writable in that sample, and the sample says so.
type s84Sampler struct {
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once

	mu      sync.Mutex
	samples []s84Sample
}

func s84StartSampler(env *runner.Env) *s84Sampler {
	ctx, cancel := context.WithCancel(context.Background())
	s := &s84Sampler{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		clients := map[string]*pgmysql.SiteClient{}
		defer func() {
			for _, c := range clients {
				_ = c.Close()
			}
		}()
		read := func(site string) (bool, string) {
			readCtx, cancelRead := context.WithTimeout(ctx, 2*time.Second)
			defer cancelRead()
			c := clients[site]
			if c == nil {
				var err error
				if c, err = pgmysql.Open(readCtx, env.Kube, env.Namespace, s84Group, site, env.Creds); err != nil {
					return false, err.Error()
				}
				clients[site] = c
			}
			ro, err := c.ReadOnly(readCtx)
			if err != nil {
				_ = c.Close()
				delete(clients, site)
				return false, err.Error()
			}
			return !ro, ""
		}
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			one, oneErr := read(s84Primary)
			two, twoErr := read(s84Follower)
			s.mu.Lock()
			s.samples = append(s.samples, s84Sample{at: time.Now(), oneWritable: one, twoWritable: two, oneErr: oneErr, twoErr: twoErr})
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return s
}

// stop ends the sampler and returns its samples. Safe to call twice.
func (s *s84Sampler) stop() []s84Sample {
	s.once.Do(func() {
		s.cancel()
		<-s.done
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]s84Sample(nil), s.samples...)
}

// timeline renders the changes of the samples, for a failure's capture.
func (s *s84Sampler) timeline() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	prev := ""
	for _, x := range s.samples {
		line := fmt.Sprintf("one writable=%v two writable=%v", x.oneWritable, x.twoWritable)
		if x.oneErr != "" || x.twoErr != "" {
			line += fmt.Sprintf(" (errors: one=%q two=%q)", x.oneErr, x.twoErr)
		}
		if line != prev {
			out = append(out, x.at.Format(time.RFC3339)+" "+line)
			prev = line
		}
	}
	return out
}
