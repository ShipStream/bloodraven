package controller

import (
	"bytes"
	"encoding/json"
	"log/slog"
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

// The pods of a group that is gone or being deleted are not counted: the
// group's series went with its topology manager, and would come back for
// good.
func TestPodLifecycleSkipsPodsOfAGoneGroup(t *testing.T) {
	for _, tc := range []struct {
		name  string
		group func(ns string) *v1beta1.MysqlFailoverGroup
		want  float64
	}{
		{"group exists", func(ns string) *v1beta1.MysqlFailoverGroup {
			return &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: ns}}
		}, 1},
		{"group being deleted", func(ns string) *v1beta1.MysqlFailoverGroup {
			return &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{
				Name: "orders", Namespace: ns, DeletionTimestamp: ptr.To(metav1.NewTime(ploT0)), Finalizers: []string{"keep"},
			}}
		}, 0},
		{"group gone", func(string) *v1beta1.MysqlFailoverGroup { return nil }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, ns := ploObserver(t)
			b := fake.NewClientBuilder().WithScheme(testScheme())
			if fg := tc.group(ns); fg != nil {
				b = b.WithObjects(fg)
			}
			o.groups = b.Build()
			running := ploPod(ns)
			o.OnUpdate(running, ploTerminated(ploDeleting(running, 60), 137, "Error", ploT0.Add(60*time.Second)))
			if v := ploShutdowns(ns, metrics.ShutdownTriggerPodDeleted, metrics.ShutdownOutcomeGraceExpired); v != tc.want {
				t.Fatalf("grace_expired = %v, want %v", v, tc.want)
			}
		})
	}
}
