package controller

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
)

var ploT0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// ploLogs collects the observer's JSON log lines.
type ploLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *ploLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *ploLogs) records(t *testing.T, msg string) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

// ploObserver returns an elected observer, its log and a namespace no other
// test uses (the metrics are process-wide).
func ploObserver(t *testing.T) (*MySQLPodLifecycleObserver, *ploLogs, string) {
	t.Helper()
	elected := make(chan struct{})
	close(elected)
	logs := &ploLogs{}
	o := NewMySQLPodLifecycleObserver(elected, slog.New(slog.NewJSONHandler(logs, nil)))
	ns := "plo-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	t.Cleanup(func() { metrics.DeleteRestartCostSite(ns, "orders", "iad") })
	return o, logs, ns
}

// ploPod is a running managed mysql pod of orders/iad.
func ploPod(ns string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "orders-iad-7d9f-abcde", Namespace: ns, UID: types.UID("uid-" + ns),
			Labels: map[string]string{
				labelAppName:               "mysql",
				labelManagedBy:             managerName,
				v1beta1.FailoverGroupLabel: "orders",
				v1beta1.SiteLabel:          "iad",
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(ploT0.Add(-time.Hour)),
			}},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: mysqlContainerName, ContainerID: "containerd://m1", Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(ploT0.Add(-2 * time.Hour))}},
				},
				{
					Name: "sidecar", ContainerID: "containerd://s1", Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(ploT0.Add(-2 * time.Hour))}},
				},
			},
		},
	}
}

// ploDeleting marks pod deleted at ploT0 with grace seconds.
func ploDeleting(pod *corev1.Pod, grace int64) *corev1.Pod {
	p := pod.DeepCopy()
	p.DeletionTimestamp = ptr.To(metav1.NewTime(ploT0.Add(time.Duration(grace) * time.Second)))
	p.DeletionGracePeriodSeconds = ptr.To(grace)
	return p
}

// ploTerminated has the mysql container of pod end at finished.
func ploTerminated(pod *corev1.Pod, exitCode int32, reason string, finished time.Time) *corev1.Pod {
	p := pod.DeepCopy()
	cs := mysqlContainerStatusOf(p)
	cs.Ready = false
	cs.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: exitCode, Reason: reason, ContainerID: cs.ContainerID,
		StartedAt: cs.State.Running.StartedAt, FinishedAt: metav1.NewTime(finished),
	}}
	return p
}

func ploShutdowns(ns, trigger, outcome string) float64 {
	return testutil.ToFloat64(metrics.MySQLShutdownsTotal.WithLabelValues(ns, "orders", "iad", trigger, outcome))
}

// ploHistogram returns the sample count and sum of h's orders/iad series in ns.
func ploHistogram(t *testing.T, h *prometheus.HistogramVec, ns string) (uint64, float64) {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(h)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["namespace"] == ns && labels["site"] == "iad" {
				return m.GetHistogram().GetSampleCount(), m.GetHistogram().GetSampleSum()
			}
		}
	}
	return 0, 0
}

func TestPodLifecycleCleanDeleteWithDuration(t *testing.T) {
	o, logs, ns := ploObserver(t)
	running := ploPod(ns)
	deleting := ploDeleting(running, 600)
	o.OnUpdate(running, deleting)
	// mysqld flushed for 42 s after the delete request.
	done := ploTerminated(deleting, 0, "Completed", ploT0.Add(42*time.Second))
	o.OnUpdate(deleting, done)

	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeClean); v != 1 {
		t.Fatalf("clean pod_deleted = %v, want 1", v)
	}
	if n, sum := ploHistogram(t, metrics.MySQLShutdownDurationSeconds, ns); n != 1 || sum != 42 {
		t.Fatalf("shutdown duration count %d sum %v, want 1 and 42", n, sum)
	}
	if got := logs.records(t, "mysql container did not shut down cleanly"); len(got) != 0 {
		t.Fatalf("a clean shutdown logged %v", got)
	}

	// The informer's final delete does not count it again.
	o.OnDelete(done)
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeClean); v != 1 {
		t.Fatalf("clean pod_deleted after OnDelete = %v, want 1", v)
	}
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown); v != 0 {
		t.Fatalf("unknown = %v, want 0", v)
	}
}

func TestPodLifecycleSIGKILLOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		finished time.Duration // after the delete request; grace is 60 s
		want     string
	}{
		{"at the deadline", 60 * time.Second, metrics.ShutdownOutcomeGraceExpired},
		{"within the skew before the deadline", 58500 * time.Millisecond, metrics.ShutdownOutcomeGraceExpired},
		{"early (the sidecar's fence kill)", 6 * time.Second, metrics.ShutdownOutcomeKilled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, logs, ns := ploObserver(t)
			running := ploPod(ns)
			deleting := ploDeleting(running, 60)
			o.OnUpdate(running, ploTerminated(deleting, 137, "Error", ploT0.Add(tc.finished)))

			if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, tc.want); v != 1 {
				t.Fatalf("%s = %v, want 1", tc.want, v)
			}
			got := logs.records(t, "mysql container did not shut down cleanly")
			if len(got) != 1 {
				t.Fatalf("WARN records = %v, want 1", got)
			}
			rec := got[0]
			if rec["level"] != "WARN" || rec["fg"] != ns+"/orders" || rec["site"] != "iad" || rec["pod"] != "orders-iad-7d9f-abcde" ||
				rec["trigger"] != "pod_deleted" || rec["outcome"] != tc.want || rec["exitCode"] != float64(137) || rec["reason"] != "Error" {
				t.Fatalf("WARN record = %v", rec)
			}
			if rec["duration"] != float64(tc.finished) {
				t.Fatalf("duration = %v, want %v", rec["duration"], float64(tc.finished))
			}
		})
	}
}

func TestPodLifecycleOOMKilled(t *testing.T) {
	o, _, ns := ploObserver(t)
	running := ploPod(ns)
	// OOMKilled with 137 and no deletion: the container restarts in place.
	o.OnUpdate(running, ploTerminated(running, 137, "OOMKilled", ploT0))
	if v := ploShutdowns(ns, metrics.ShutdownTriggerContainerRestart, metrics.ShutdownOutcomeOOMKilled); v != 1 {
		t.Fatalf("oom_killed container_restart = %v, want 1", v)
	}
}

// A container restart is counted once, whether the update that shows the
// terminated state or the one that shows the restart is seen, or both.
func TestPodLifecycleContainerRestart(t *testing.T) {
	restarted := func(pod *corev1.Pod, exitCode int32) *corev1.Pod {
		p := pod.DeepCopy()
		cs := mysqlContainerStatusOf(p)
		cs.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: exitCode, Reason: "Error", ContainerID: "containerd://m1", FinishedAt: metav1.NewTime(ploT0),
		}}
		cs.RestartCount++
		cs.ContainerID = "containerd://m2"
		cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(ploT0.Add(time.Second))}}
		return p
	}
	t.Run("both updates", func(t *testing.T) {
		o, _, ns := ploObserver(t)
		running := ploPod(ns)
		ended := ploTerminated(running, 1, "Error", ploT0)
		o.OnUpdate(running, ended)
		o.OnUpdate(ended, restarted(running, 1))
		if v := ploShutdowns(ns, metrics.ShutdownTriggerContainerRestart, metrics.ShutdownOutcomeError); v != 1 {
			t.Fatalf("error container_restart = %v, want 1", v)
		}
		if n, _ := ploHistogram(t, metrics.MySQLShutdownDurationSeconds, ns); n != 0 {
			t.Fatalf("a container restart observed a shutdown duration (%d)", n)
		}
	})
	t.Run("only the restart", func(t *testing.T) {
		o, _, ns := ploObserver(t)
		running := ploPod(ns)
		o.OnUpdate(running, restarted(running, 137))
		if v := ploShutdowns(ns, metrics.ShutdownTriggerContainerRestart, metrics.ShutdownOutcomeKilled); v != 1 {
			t.Fatalf("killed container_restart = %v, want 1", v)
		}
	})
}

func TestPodLifecycleEvictedPod(t *testing.T) {
	o, _, ns := ploObserver(t)
	running := ploPod(ns)
	evicted := ploTerminated(running, 0, "Completed", ploT0)
	evicted.Status.Phase = corev1.PodFailed
	evicted.Status.Reason = "Evicted"
	o.OnUpdate(running, evicted)
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodFailed, metrics.ShutdownOutcomeClean); v != 1 {
		t.Fatalf("clean pod_failed = %v, want 1", v)
	}
	if n, _ := ploHistogram(t, metrics.MySQLShutdownDurationSeconds, ns); n != 0 {
		t.Fatalf("an eviction observed a shutdown duration (%d)", n)
	}
}

// An informer resync delivers old == new: no transition, nothing counted,
// also for a pod already terminated.
func TestPodLifecycleResyncIsNotCountedTwice(t *testing.T) {
	o, _, ns := ploObserver(t)
	running := ploPod(ns)
	done := ploTerminated(ploDeleting(running, 600), 0, "Completed", ploT0.Add(5*time.Second))
	o.OnUpdate(running, done)
	o.OnUpdate(done, done)
	o.OnUpdate(done, done.DeepCopy())
	o.OnUpdate(running, running)
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeClean); v != 1 {
		t.Fatalf("clean pod_deleted = %v, want 1", v)
	}

	// A new observer (another leader) that only sees the resync counts
	// nothing either.
	o2, _, _ := ploObserver(t)
	o2.OnUpdate(done, done)
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeClean); v != 1 {
		t.Fatalf("clean pod_deleted after another observer's resync = %v, want 1", v)
	}
}

func TestPodLifecycleDeleteWithoutTerminatedStatusIsUnknown(t *testing.T) {
	t.Run("final state", func(t *testing.T) {
		o, logs, ns := ploObserver(t)
		o.OnDelete(ploDeleting(ploPod(ns), 0))
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown); v != 1 {
			t.Fatalf("unknown = %v, want 1", v)
		}
		got := logs.records(t, "mysql container did not shut down cleanly")
		if len(got) != 1 || got[0]["outcome"] != "unknown" {
			t.Fatalf("WARN records = %v", got)
		}
		if _, ok := got[0]["exitCode"]; ok {
			t.Fatalf("an unknown outcome logged an exit code: %v", got[0])
		}
	})
	t.Run("tombstone", func(t *testing.T) {
		o, _, ns := ploObserver(t)
		pod := ploPod(ns)
		o.OnDelete(toolscache.DeletedFinalStateUnknown{Key: ns + "/" + pod.Name, Obj: pod})
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown); v != 1 {
			t.Fatalf("unknown = %v, want 1", v)
		}
	})
	t.Run("final state terminated but never updated", func(t *testing.T) {
		o, _, ns := ploObserver(t)
		deleting := ploDeleting(ploPod(ns), 30)
		o.OnDelete(ploTerminated(deleting, 0, "Completed", ploT0.Add(3*time.Second)))
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeClean); v != 1 {
			t.Fatalf("clean = %v, want 1", v)
		}
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown); v != 0 {
			t.Fatalf("unknown = %v, want 0", v)
		}
	})
	t.Run("container waiting", func(t *testing.T) {
		o, _, ns := ploObserver(t)
		pod := ploPod(ns)
		mysqlContainerStatusOf(pod).State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
		o.OnDelete(pod)
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown); v != 0 {
			t.Fatalf("a pod with no running mysqld counted unknown = %v", v)
		}
	})
}

func TestPodLifecycleNotElectedCountsNothing(t *testing.T) {
	_, _, ns := ploObserver(t)
	o := NewMySQLPodLifecycleObserver(make(chan struct{}), slog.New(slog.NewJSONHandler(&ploLogs{}, nil)))
	running := ploPod(ns)
	o.OnUpdate(running, ploTerminated(ploDeleting(running, 60), 137, "Error", ploT0.Add(60*time.Second)))
	o.OnDelete(running)
	for _, outcome := range []string{metrics.ShutdownOutcomeGraceExpired, metrics.ShutdownOutcomeUnknown} {
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, outcome); v != 0 {
			t.Fatalf("not elected: %s = %v, want 0", outcome, v)
		}
	}
}

func TestPodLifecycleIgnoresOtherPods(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{"not mysql", func(p *corev1.Pod) { p.Labels[labelAppName] = "dragonfly" }},
		{"not managed", func(p *corev1.Pod) { delete(p.Labels, labelManagedBy) }},
		{"backup job pod (no site)", func(p *corev1.Pod) { delete(p.Labels, v1beta1.SiteLabel) }},
		{"no group", func(p *corev1.Pod) { delete(p.Labels, v1beta1.FailoverGroupLabel) }},
		{"no mysql container", func(p *corev1.Pod) { p.Status.ContainerStatuses = p.Status.ContainerStatuses[1:] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, ns := ploObserver(t)
			running := ploPod(ns)
			ended := ploTerminated(ploDeleting(running, 60), 137, "Error", ploT0.Add(60*time.Second))
			tc.mutate(running)
			tc.mutate(ended)
			o.OnUpdate(running, ended)
			o.OnDelete(running)
			for _, outcome := range []string{metrics.ShutdownOutcomeGraceExpired, metrics.ShutdownOutcomeUnknown} {
				if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, outcome); v != 0 {
					t.Fatalf("%s counted for an ignored pod: %v", outcome, v)
				}
			}
		})
	}
}

// Start-to-ready is observed once per mysql container: a sidecar-only
// restart that flips Ready does not count again; a new mysql container does.
func TestPodLifecycleStartToReadyOncePerContainer(t *testing.T) {
	o, _, ns := ploObserver(t)
	started := ploT0
	notReady := ploPod(ns)
	cs := mysqlContainerStatusOf(notReady)
	cs.State.Running.StartedAt = metav1.NewTime(started)
	notReady.Status.Conditions[0] = corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(started)}

	setReady := func(p *corev1.Pod, status corev1.ConditionStatus, at time.Time) *corev1.Pod {
		q := p.DeepCopy()
		q.Status.Conditions[0] = corev1.PodCondition{Type: corev1.PodReady, Status: status, LastTransitionTime: metav1.NewTime(at)}
		return q
	}
	ready := setReady(notReady, corev1.ConditionTrue, started.Add(95*time.Second))
	o.OnUpdate(notReady, ready)
	if n, sum := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns); n != 1 || sum != 95 {
		t.Fatalf("start to ready count %d sum %v, want 1 and 95", n, sum)
	}

	// The sidecar restarts: Ready goes False, then True, same mysql container.
	flapped := setReady(ready, corev1.ConditionFalse, started.Add(10*time.Minute))
	o.OnUpdate(ready, flapped)
	o.OnUpdate(flapped, setReady(flapped, corev1.ConditionTrue, started.Add(11*time.Minute)))
	if n, _ := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns); n != 1 {
		t.Fatalf("start to ready count after a sidecar-only flap = %d, want 1", n)
	}

	// A new mysql container (restart in place) counts again.
	restarted := setReady(flapped, corev1.ConditionFalse, started.Add(20*time.Minute))
	rcs := mysqlContainerStatusOf(restarted)
	rcs.ContainerID = "containerd://m2"
	rcs.RestartCount = 1
	rcs.State.Running.StartedAt = metav1.NewTime(started.Add(20 * time.Minute))
	o.OnUpdate(flapped, restarted)
	o.OnUpdate(restarted, setReady(restarted, corev1.ConditionTrue, started.Add(20*time.Minute+30*time.Second)))
	if n, sum := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns); n != 2 || sum != 125 {
		t.Fatalf("start to ready count %d sum %v, want 2 and 125", n, sum)
	}

	// An implausible value (Ready before the start) is not observed.
	ns2 := ns + "-bad"
	t.Cleanup(func() { metrics.DeleteRestartCostSite(ns2, "orders", "iad") })
	bad := ploPod(ns2)
	mysqlContainerStatusOf(bad).State.Running.StartedAt = metav1.NewTime(ploT0)
	bad.Status.Conditions[0].Status = corev1.ConditionFalse
	o.OnUpdate(bad, setReady(bad, corev1.ConditionTrue, ploT0.Add(-time.Minute)))
	if n, _ := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns2); n != 0 {
		t.Fatalf("a negative start to ready was observed (%d)", n)
	}
}

// OnDelete forgets the pod, so memory follows the live pods.
func TestPodLifecycleForgetsDeletedPods(t *testing.T) {
	o, _, ns := ploObserver(t)
	running := ploPod(ns)
	done := ploTerminated(ploDeleting(running, 60), 0, "Completed", ploT0.Add(time.Second))
	o.OnUpdate(running, done)
	o.mu.Lock()
	n := len(o.seen)
	o.mu.Unlock()
	if n != 1 {
		t.Fatalf("seen = %d, want 1", n)
	}
	o.OnDelete(done)
	o.mu.Lock()
	n = len(o.seen)
	o.mu.Unlock()
	if n != 0 {
		t.Fatalf("seen after delete = %d, want 0", n)
	}
}

// The pods whose series no topology manager owns are not counted: their
// series went with the manager, and would come back for good. That is a
// group that is gone or being deleted, a site removed from spec.sites,
// and a pod of an earlier incarnation of the group.
func TestPodLifecycleSkipsPodsOfAGoneGroup(t *testing.T) {
	group := func(ns string, sites ...string) *v1beta1.MysqlFailoverGroup {
		fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: ns, UID: "uid-current"}}
		for _, s := range sites {
			fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{Name: s})
		}
		return fg
	}
	for _, tc := range []struct {
		name     string
		group    func(ns string) *v1beta1.MysqlFailoverGroup
		podGroup string // the pod's FailoverGroupUIDLabel, if any
		want     float64
	}{
		{name: "group exists", want: 1, group: func(ns string) *v1beta1.MysqlFailoverGroup { return group(ns, "iad", "pdx") }},
		{name: "the pod's group UID matches", podGroup: "uid-current", want: 1,
			group: func(ns string) *v1beta1.MysqlFailoverGroup { return group(ns, "iad", "pdx") }},
		{name: "group being deleted", want: 0, group: func(ns string) *v1beta1.MysqlFailoverGroup {
			fg := group(ns, "iad", "pdx")
			fg.DeletionTimestamp, fg.Finalizers = ptr.To(metav1.NewTime(ploT0)), []string{"keep"}
			return fg
		}},
		{name: "group gone", want: 0, group: func(string) *v1beta1.MysqlFailoverGroup { return nil }},
		{name: "site removed from the spec", want: 0, group: func(ns string) *v1beta1.MysqlFailoverGroup { return group(ns, "pdx") }},
		{name: "pod of an earlier incarnation", podGroup: "uid-earlier", want: 0,
			group: func(ns string) *v1beta1.MysqlFailoverGroup { return group(ns, "iad", "pdx") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, ns := ploObserver(t)
			b := fake.NewClientBuilder().WithScheme(testScheme())
			if fg := tc.group(ns); fg != nil {
				b = b.WithObjects(fg)
			}
			o.groups = b.Build()
			running := ploPod(ns)
			if tc.podGroup != "" {
				running.Labels[v1beta1.FailoverGroupUIDLabel] = tc.podGroup
			}
			o.OnUpdate(running, ploTerminated(ploDeleting(running, 60), 137, "Error", ploT0.Add(60*time.Second)))
			if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeGraceExpired); v != tc.want {
				t.Fatalf("grace_expired = %v, want %v", v, tc.want)
			}
			// The final delete of a running pod (outcome unknown) follows
			// the same rule.
			other := ploPod(ns)
			other.UID = "other-" + other.UID
			other.Labels = running.Labels
			o.OnDelete(other)
			if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeUnknown); v != tc.want {
				t.Fatalf("unknown = %v, want %v", v, tc.want)
			}
		})
	}
}

// V11: the kubelet's final delete has grace 0 and moves the deadline to
// that request. A SIGKILL first seen on that object is killed, not
// grace_expired: the grace the container had is no longer shown.
func TestPodLifecycleSIGKILLSeenOnlyOnTheFinalDeleteIsKilled(t *testing.T) {
	o, _, ns := ploObserver(t)
	final := ploDeleting(ploPod(ns), 0)
	o.OnDelete(ploTerminated(final, 137, "Error", ploT0.Add(-time.Second)))
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeKilled); v != 1 {
		t.Fatalf("killed = %v, want 1", v)
	}
	if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeGraceExpired); v != 0 {
		t.Fatalf("grace_expired = %v, want 0", v)
	}
}

// V10: a replica that becomes leader counts only what it observes while
// elected. A pod Ready before its election that flaps (a sidecar restart)
// is not a start-to-ready observation from an hours-old StartedAt, and a
// container that had ended before is not counted again at the pod's
// delete.
func TestPodLifecycleNewLeaderCountsOnlyWhatItObserves(t *testing.T) {
	setReady := func(p *corev1.Pod, status corev1.ConditionStatus, at time.Time) *corev1.Pod {
		q := p.DeepCopy()
		q.Status.Conditions[0] = corev1.PodCondition{Type: corev1.PodReady, Status: status, LastTransitionTime: metav1.NewTime(at)}
		return q
	}
	newObserver := func(t *testing.T) (*MySQLPodLifecycleObserver, chan struct{}, string) {
		t.Helper()
		_, _, ns := ploObserver(t)
		elected := make(chan struct{})
		return NewMySQLPodLifecycleObserver(elected, slog.New(slog.NewJSONHandler(&ploLogs{}, nil))), elected, ns
	}
	t.Run("a Ready pod that flaps after the election", func(t *testing.T) {
		o, elected, ns := newObserver(t)
		ready := ploPod(ns) // Ready an hour ago, mysql started two hours ago
		o.OnAdd(ready)
		close(elected)
		flapped := setReady(ready, corev1.ConditionFalse, ploT0)
		o.OnUpdate(ready, flapped)
		o.OnUpdate(flapped, setReady(flapped, corev1.ConditionTrue, ploT0.Add(time.Minute)))
		if n, _ := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns); n != 0 {
			t.Fatalf("start to ready observed %d times for a pod Ready before the election", n)
		}
	})
	t.Run("a pod that became Ready before the election", func(t *testing.T) {
		o, elected, ns := newObserver(t)
		notReady := setReady(ploPod(ns), corev1.ConditionFalse, ploT0.Add(-2*time.Hour))
		o.OnAdd(notReady)
		ready := setReady(notReady, corev1.ConditionTrue, ploT0.Add(-time.Hour))
		o.OnUpdate(notReady, ready) // before the election
		close(elected)
		flapped := setReady(ready, corev1.ConditionFalse, ploT0)
		o.OnUpdate(ready, flapped)
		o.OnUpdate(flapped, setReady(flapped, corev1.ConditionTrue, ploT0.Add(time.Minute)))
		if n, _ := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns); n != 0 {
			t.Fatalf("start to ready observed %d times", n)
		}
	})
	t.Run("a container that ended before the election", func(t *testing.T) {
		o, elected, ns := newObserver(t)
		done := ploTerminated(ploDeleting(ploPod(ns), 60), 137, "Error", ploT0.Add(60*time.Second))
		o.OnAdd(done)
		close(elected)
		o.OnDelete(done)
		for _, outcome := range []string{metrics.ShutdownOutcomeGraceExpired, metrics.ShutdownOutcomeKilled, metrics.ShutdownOutcomeUnknown} {
			if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, outcome); v != 0 {
				t.Fatalf("%s = %v, want a shutdown from before the election not counted", outcome, v)
			}
		}
	})
	t.Run("a container restart before the election", func(t *testing.T) {
		o, elected, ns := newObserver(t)
		running := ploPod(ns)
		o.OnAdd(running)
		ended := ploTerminated(running, 1, "Error", ploT0)
		o.OnUpdate(running, ended) // before the election
		close(elected)
		restarted := ended.DeepCopy()
		cs := mysqlContainerStatusOf(restarted)
		cs.LastTerminationState = corev1.ContainerState{Terminated: ended.Status.ContainerStatuses[0].State.Terminated.DeepCopy()}
		cs.RestartCount = 1
		cs.ContainerID = "containerd://m2"
		cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(ploT0.Add(time.Second))}}
		o.OnUpdate(ended, restarted)
		if v := ploShutdowns(ns, metrics.ShutdownTriggerContainerRestart, metrics.ShutdownOutcomeError); v != 0 {
			t.Fatalf("error container_restart = %v, want the restart before the election not counted", v)
		}
	})
	t.Run("a transition after the election still counts", func(t *testing.T) {
		o, elected, ns := newObserver(t)
		notReady := setReady(ploPod(ns), corev1.ConditionFalse, ploT0)
		mysqlContainerStatusOf(notReady).State.Running.StartedAt = metav1.NewTime(ploT0)
		o.OnAdd(notReady)
		close(elected)
		o.OnUpdate(notReady, setReady(notReady, corev1.ConditionTrue, ploT0.Add(40*time.Second)))
		if n, sum := ploHistogram(t, metrics.MySQLStartToReadySeconds, ns); n != 1 || sum != 40 {
			t.Fatalf("start to ready count %d sum %v, want 1 and 40", n, sum)
		}
		running := ploPod(ns)
		o.OnUpdate(running, ploTerminated(ploDeleting(running, 60), 0, "Completed", ploT0.Add(5*time.Second)))
		if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeClean); v != 1 {
			t.Fatalf("clean = %v, want 1", v)
		}
	})
}

// V10: the per-pod history is bounded, however often a container
// restarts in place.
func TestPodLifecycleHistoryIsBounded(t *testing.T) {
	o, _, ns := ploObserver(t)
	prev := ploPod(ns)
	for i := 1; i <= 50; i++ {
		next := prev.DeepCopy()
		cs := mysqlContainerStatusOf(next)
		cs.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", ContainerID: cs.ContainerID, FinishedAt: metav1.NewTime(ploT0.Add(time.Duration(i) * time.Minute)),
		}}
		cs.RestartCount = int32(i)
		cs.ContainerID = "containerd://m" + strconv.Itoa(i+1)
		o.OnUpdate(prev, next)
		prev = next
	}
	if v := ploShutdowns(ns, metrics.ShutdownTriggerContainerRestart, metrics.ShutdownOutcomeError); v != 50 {
		t.Fatalf("error container_restart = %v, want 50", v)
	}
	o.mu.Lock()
	n := len(o.seen[prev.UID].shutdowns)
	o.mu.Unlock()
	if n > maxSeenShutdowns {
		t.Fatalf("remembered %d shutdowns, want at most %d", n, maxSeenShutdowns)
	}
	// A resync of the newest state counts nothing more.
	o.OnUpdate(prev, prev.DeepCopy())
	if v := ploShutdowns(ns, metrics.ShutdownTriggerContainerRestart, metrics.ShutdownOutcomeError); v != 50 {
		t.Fatalf("error container_restart after a resync = %v, want 50", v)
	}
}
