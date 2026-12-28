package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	brcontroller "github.com/shipstream/bloodraven/internal/controller"
	pgkube "github.com/shipstream/bloodraven/internal/playground/kube"
	pglogs "github.com/shipstream/bloodraven/internal/playground/logs"
	pgmysql "github.com/shipstream/bloodraven/internal/playground/mysql"
	"github.com/shipstream/bloodraven/internal/playground/runner"
)

func init() {
	runner.Register(scenario86PrimaryPodReplacedWhilePeerDown())
}

const (
	s86ID = "86-primary-pod-replaced-while-peer-down"

	// s86Group is the scenario's auxiliary group (see s84Group); its sites
	// are the manifest's, one (the primary) and two.
	s86Group    = "s86-replaced"
	s86Index    = 6
	s86Primary  = "one"
	s86Follower = "two"

	// s86Cooldown is far longer than any wait below, so that a replacement
	// which gets writes did not wait it out.
	s86Cooldown = 15 * time.Minute
	// s86CleanWithin bounds a clean replacement: the old pod's shutdown, the
	// new pod's start, about 40s from its sidecar's start (the only witness
	// that the other site is fenced), and a CI margin.
	s86CleanWithin = 150 * time.Second
	// s86RestartWithin is the same from the operator's return: about 60s
	// until the new process can prove anything.
	s86RestartWithin = 180 * time.Second
	// s86HeldFor is how long the replacement of a pod that was lost without
	// a report must stay read-only: past the lease and the fence window, so
	// a wait that a timer ends would end in it.
	s86HeldFor = 100 * time.Second
	// s86ConfirmedWithin bounds the writes after the confirmation: the
	// runner's 30s sync and a few polls.
	s86ConfirmedWithin = 120 * time.Second

	s86EndedLine = "last primary pod: the pod has ended; its mysqld cannot start again"
)

// scenario86PrimaryPodReplacedWhilePeerDown is issues #417 and #423 on real
// pods: with the other site down, the primary's pod is replaced three times.
// Shut down cleanly, its own report lets the replacement in without the
// failover cooldown, also when the operator is killed right after it took the
// report. Force-deleted, no report counts, and the replacement stays
// read-only until an administrator confirms that the old pod is stopped.
func scenario86PrimaryPodReplacedWhilePeerDown() runner.Scenario {
	return runner.Scenario{
		ID:    s86ID,
		Title: "The primary's pod is replaced while the other site is down",
		Hypothesis: "With the other site at 0, a primary's pod that shuts down cleanly is replaced and its replacement gets writes within 150s, although failoverCooldown is 15m, and also when the operator is killed right after the old pod is gone. " +
			"After a force-delete, whose shutdown report cannot count, the replacement stays read-only and LastPrimaryPodUnproven names the pod; confirm-pod-gone gives it writes within 120s. No committed row is lost and the other site rejoins.",
		Risk:           "medium",
		DocLink:        "playground/chaos-scenarios.md#86-primary-pod-replaced-while-peer-down",
		Timeout:        18 * time.Minute,
		CleanupTimeout: 5 * time.Minute,
		Precheck:       AssertHealthyBaseline,
		Steps: []runner.Step{
			s86Step(runner.PhaseInject, "create a two-site auxiliary group with a 15m failover cooldown on the playground primary's node", s86Prepare),
			s86Step(runner.PhaseInject, "scale the other site to 0", s86PeerDown),
			s86Step(runner.PhaseVerify, "the primary's pod shuts down cleanly: its replacement gets writes", s86CleanReplacement),
			s86Step(runner.PhaseVerify, "again, with the operator killed right after the old pod is gone", s86CleanReplacementOperatorKilled),
			s86Step(runner.PhaseVerify, "the primary's pod is force-deleted: its replacement stays read-only until confirm-pod-gone", s86LostThenConfirmed),
			s86Step(runner.PhaseVerify, "the other site comes back and rejoins; every committed row is there", s86PeerBack),
		},
		Cleanup: s86Cleanup,
	}
}

func s86Step(phase runner.Phase, name string, do func(context.Context, *runner.Env) error) runner.Step {
	return runner.Step{
		Phase: phase,
		Name:  name,
		Do: func(ctx context.Context, env *runner.Env) error {
			err := do(ctx, env)
			if err != nil {
				dumpCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				pacedDumpForensics(dumpCtx, env, []string{s86Group, env.FG}, nil)
			}
			return err
		},
	}
}

func s86Prepare(ctx context.Context, env *runner.Env) error {
	if err := s84EnsureOperator(ctx, env); err != nil {
		return err
	}
	if err := deleteAuxGroup(ctx, env, s86Group); err != nil {
		return fmt.Errorf("remove what an abandoned run left: %w", err)
	}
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
	fg, err := pacedAuxGroupObject(env.Namespace, s86Group, zone, s86Index)
	if err != nil {
		return err
	}
	fg.Spec.FailoverCooldown = &metav1.Duration{Duration: s86Cooldown}
	if err := env.Kube.Controller.Create(ctx, fg); err != nil {
		return fmt.Errorf("create auxiliary group %s: %w", s86Group, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := pacedWaitGroupsHealthy(waitCtx, env, []string{s86Group}, 10*time.Second); err != nil {
		return fmt.Errorf("auxiliary group did not bootstrap: %w", err)
	}
	got, err := env.Kube.GetMFGNamed(ctx, env.Namespace, s86Group)
	if err != nil {
		return err
	}
	if got.Status.ActiveSite != s86Primary {
		return fmt.Errorf("auxiliary group %s bootstrapped with active site %q, want %s (spec.splitBrainPolicy.sitePriorities)", s86Group, got.Status.ActiveSite, s86Primary)
	}
	return s86Insert(ctx, env, 1)
}

func s86PeerDown(ctx context.Context, env *runner.Env) error {
	if err := env.Kube.ScaleDeployment(ctx, env.Namespace, pgkube.MysqlDeploymentName(s86Group, s86Follower), 0); err != nil {
		return err
	}
	return waitAuxGroup(ctx, env, s86Group, "the other site Unreachable", time.Minute, func(fg *v1beta1.MysqlFailoverGroup) (bool, string) {
		state := pgkube.SiteState(fg, s86Follower)
		return fg.Status.ActiveSite == s86Primary && state == v1beta1.SiteStateUnreachable,
			fmt.Sprintf("active=%q two=%s", fg.Status.ActiveSite, state)
	})
}

func s86CleanReplacement(ctx context.Context, env *runner.Env) error {
	return s86ReplaceCleanly(ctx, env, 2, false)
}

func s86CleanReplacementOperatorKilled(ctx context.Context, env *runner.Env) error {
	return s86ReplaceCleanly(ctx, env, 3, true)
}

// s86ReplaceCleanly deletes the primary's pod with its own grace period and
// waits until the replacement takes writes. row is written on it.
func s86ReplaceCleanly(ctx context.Context, env *runner.Env, row int, killOperator bool) error {
	tail, err := env.Logs("operator")
	if err != nil {
		return err
	}
	old, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, s86Group, s86Primary)
	if err != nil {
		return err
	}
	deleted := time.Now()
	if err := env.Kube.DeletePodByName(ctx, env.Namespace, old.Name); err != nil {
		return fmt.Errorf("delete pod %s: %w", old.Name, err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if _, err := env.Wait.UntilLog(waitCtx, tail, deleted, "the end of "+old.Name, pglogs.Structured(s86EndedLine, map[string]string{"site": s86Primary, "pod": old.Name})); err != nil {
		return fmt.Errorf("the operator did not take the shutdown report of %s: %w", old.Name, err)
	}
	from, within := deleted, s86CleanWithin
	if killOperator {
		// The sidecar leaves once the operator has acknowledged its report,
		// which it does when the end is stored.
		if err := s86WaitPodGone(waitCtx, env, old.Name); err != nil {
			return err
		}
		pods, err := operatorPodNames(ctx, env)
		if err != nil {
			return err
		}
		if err := env.Chaos.KillOperator(ctx); err != nil {
			return err
		}
		if ro, err := s86ReadOnly(ctx, env); err == nil && !ro {
			return fmt.Errorf("the replacement of %s took writes before the operator was killed: the restart proves nothing", old.Name)
		}
		restartCtx, cancelRestart := context.WithTimeout(ctx, 3*time.Minute)
		_, err = waitReplacementOperatorPod(restartCtx, env, pods)
		cancelRestart()
		if err != nil {
			return err
		}
		from, within = time.Now(), s86RestartWithin
	}
	pod, err := s86WaitReplacementWritable(ctx, env, old.Name, from.Add(within))
	if err != nil {
		return err
	}
	env.Capture.Measure(fmt.Sprintf("replacement %s writable %s after the clean delete (operator killed: %v)", pod, time.Since(deleted).Round(time.Second), killOperator))
	return s86Insert(ctx, env, row)
}

// s86LostThenConfirmed force-deletes the primary's pod: the API server drops
// it at once, so nothing lists it as ending and its sidecar's report does not
// count, as for a pod on a lost node.
func s86LostThenConfirmed(ctx context.Context, env *runner.Env) error {
	old, err := env.Kube.GetSiteMysqlPod(ctx, env.Namespace, s86Group, s86Primary)
	if err != nil {
		return err
	}
	deleted, zero := time.Now(), int64(0)
	if err := env.Kube.DeleteSitePod(ctx, env.Namespace, s86Group, s86Primary, &zero); err != nil {
		return fmt.Errorf("force-delete pod %s: %w", old.Name, err)
	}
	for time.Since(deleted) < s86HeldFor {
		if ro, err := s86ReadOnly(ctx, env); err == nil && !ro && time.Since(deleted) > 10*time.Second {
			return fmt.Errorf("the replacement of %s is writable %s after the force-delete, with nothing that proves the old pod stopped", old.Name, time.Since(deleted).Round(time.Second))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	event, err := s86WaitEvent(ctx, env, v1beta1.EventLastPrimaryPodUnproven, deleted, time.Minute)
	if err != nil {
		return err
	}
	if !strings.Contains(event, "confirm-pod-gone") || !strings.Contains(event, "--pod "+old.Name) {
		return fmt.Errorf("the Event does not name the command for %s: %q", old.Name, event)
	}

	// What the administrator would check: the pod is gone, and its container
	// with it, because its node runs and its replacement holds the volume.
	fg, err := env.Kube.GetMFGNamed(ctx, env.Namespace, s86Group)
	if err != nil {
		return err
	}
	value, err := brcontroller.ConfirmPodGoneValue(fg, s86Primary, old.Name)
	if err != nil {
		return err
	}
	confirmed := time.Now()
	if err := env.Kube.AnnotateMFGNamed(ctx, env.Namespace, s86Group, v1beta1.ConfirmPodGoneAnnotation, value); err != nil {
		return fmt.Errorf("set %s: %w", v1beta1.ConfirmPodGoneAnnotation, err)
	}
	pod, err := s86WaitReplacementWritable(ctx, env, old.Name, confirmed.Add(s86ConfirmedWithin))
	if err != nil {
		return err
	}
	env.Capture.Measure(fmt.Sprintf("replacement %s held read-only for %s, writable %s after the confirmation", pod,
		confirmed.Sub(deleted).Round(time.Second), time.Since(confirmed).Round(time.Second)))
	if _, err := s86WaitEvent(ctx, env, v1beta1.EventPodConfirmedGone, confirmed, 30*time.Second); err != nil {
		return err
	}
	if fg, err = env.Kube.GetMFGNamed(ctx, env.Namespace, s86Group); err != nil {
		return err
	}
	if v := fg.Annotations[v1beta1.ConfirmPodGoneAnnotation]; v != "" {
		return fmt.Errorf("the operator left the request %q on the group", v)
	}
	return s86Insert(ctx, env, 4)
}

func s86PeerBack(ctx context.Context, env *runner.Env) error {
	if err := env.Kube.ScaleDeployment(ctx, env.Namespace, pgkube.MysqlDeploymentName(s86Group, s86Follower), 1); err != nil {
		return err
	}
	// Not CheckBaseline: the replacements were promotions, and the group's
	// own failover cooldown would keep it unhealthy for 15 minutes.
	if err := waitAuxGroup(ctx, env, s86Group, "the other site replicates again", 4*time.Minute, func(fg *v1beta1.MysqlFailoverGroup) (bool, string) {
		msg := fmt.Sprintf("active=%q", fg.Status.ActiveSite)
		ok := fg.Status.ActiveSite == s86Primary
		for _, st := range fg.Status.Sites {
			msg += fmt.Sprintf(" %s=%s/%s", st.Name, st.State, st.Replication)
			if st.Name == s86Follower {
				ok = ok && st.State == v1beta1.SiteStateReadOnly && st.Replication == v1beta1.SiteReplicationHealthy
			}
		}
		return ok, msg
	}); err != nil {
		return err
	}
	for _, site := range []string{s86Primary, s86Follower} {
		c, err := pgmysql.Open(ctx, env.Kube, env.Namespace, s86Group, site, env.Creds)
		if err != nil {
			return err
		}
		n, err := c.ScalarInt(ctx, "SELECT COUNT(*) FROM s86.rows_written WHERE id BETWEEN 1 AND 4")
		_ = c.Close()
		if err != nil {
			return fmt.Errorf("read the committed rows on %s: %w", site, err)
		}
		if n != 4 {
			return fmt.Errorf("site %s holds %d of the 4 committed rows", site, n)
		}
	}
	return nil
}

func s86Cleanup(ctx context.Context, env *runner.Env) error {
	return errors.Join(s84EnsureOperator(ctx, env), s73RefreshMetrics(ctx, env), deleteAuxGroup(ctx, env, s86Group))
}

func s86Insert(ctx context.Context, env *runner.Env, id int) error {
	c, err := pgmysql.Open(ctx, env.Kube, env.Namespace, s86Group, s86Primary, env.Creds)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	for _, q := range []string{
		"CREATE DATABASE IF NOT EXISTS s86",
		"CREATE TABLE IF NOT EXISTS s86.rows_written (id INT PRIMARY KEY)",
		fmt.Sprintf("INSERT INTO s86.rows_written VALUES (%d)", id),
	} {
		if _, err := c.Exec(ctx, q); err != nil {
			return fmt.Errorf("write row %d on %s: %w", id, s86Primary, err)
		}
	}
	return nil
}

func s86ReadOnly(ctx context.Context, env *runner.Env) (bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	c, err := pgmysql.Open(readCtx, env.Kube, env.Namespace, s86Group, s86Primary, env.Creds)
	if err != nil {
		return false, err
	}
	defer func() { _ = c.Close() }()
	return c.ReadOnly(readCtx)
}

// s86WaitReplacementWritable waits until a pod other than old is the site's
// only one and takes writes, and the group names the site active.
func s86WaitReplacementWritable(ctx context.Context, env *runner.Env, old string, deadline time.Time) (string, error) {
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	last := ""
	for {
		pod, err := env.Kube.GetSiteMysqlPod(waitCtx, env.Namespace, s86Group, s86Primary)
		switch {
		case err != nil:
			last = err.Error()
		case pod.Name == old:
			last = "pod " + old + " is still there"
		default:
			ro, err := s86ReadOnly(waitCtx, env)
			fg, gerr := env.Kube.GetMFGNamed(waitCtx, env.Namespace, s86Group)
			if err == nil && !ro && gerr == nil && fg.Status.ActiveSite == s86Primary {
				return pod.Name, nil
			}
			last = fmt.Sprintf("pod %s read_only=%v (%v)", pod.Name, ro, err)
			if gerr == nil {
				last += fmt.Sprintf(", active=%q", fg.Status.ActiveSite)
			}
		}
		select {
		case <-waitCtx.Done():
			return "", fmt.Errorf("the replacement of %s took no writes in time: %s", old, last)
		case <-time.After(time.Second):
		}
	}
}

func s86WaitPodGone(ctx context.Context, env *runner.Env, name string) error {
	for {
		pods, err := env.Kube.ListMysqlPods(ctx, env.Namespace, s86Group, s86Primary)
		if err == nil {
			gone := true
			for i := range pods.Items {
				gone = gone && pods.Items[i].Name != name
			}
			if gone {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("pod %s is not gone: %w", name, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// s86WaitEvent waits for an Event of the group with reason, emitted since
// since, and returns its message.
func s86WaitEvent(ctx context.Context, env *runner.Env, reason string, since time.Time, timeout time.Duration) (string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		list, err := env.Kube.Kubernetes.CoreV1().Events(env.Namespace).List(waitCtx, metav1.ListOptions{FieldSelector: "involvedObject.name=" + s86Group})
		if err == nil {
			for i := range list.Items {
				if e := &list.Items[i]; e.Reason == reason && !s86EventTime(e).Before(since.Truncate(time.Second)) {
					return e.Message, nil
				}
			}
		}
		select {
		case <-waitCtx.Done():
			return "", fmt.Errorf("no %s Event on group %s within %s (last list error: %v)", reason, s86Group, timeout, err)
		case <-time.After(time.Second):
		}
	}
}

func s86EventTime(e *corev1.Event) time.Time {
	if !e.LastTimestamp.IsZero() {
		return e.LastTimestamp.Time
	}
	return e.EventTime.Time
}
