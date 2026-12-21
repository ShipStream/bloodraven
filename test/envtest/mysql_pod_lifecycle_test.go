//go:build envtest

package envtest

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/metrics"
)

// TestMySQLPodLifecycleObserverCountsAPodDelete registers the observer on a
// real manager cache (the Pod informer the reconciler lists through) and
// counts a managed MySQL pod's clean shutdown on delete: the API server sets
// the pod's deletionTimestamp (a finalizer keeps it), then its status reports
// the mysql container terminated with exit code 0.
func TestMySQLPodLifecycleObserverCountsAPodDelete(t *testing.T) {
	ns := createNamespace(t, "pod-lifecycle")
	fg := newTestFG(ns)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatalf("create group: %v", err)
	}
	t.Cleanup(func() { metrics.DeleteRestartCostSite(ns, fg.Name, "dc1") })

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	elected := make(chan struct{})
	close(elected)
	observer := controller.NewMySQLPodLifecycleObserver(elected, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	if err := controller.RegisterMySQLPodLifecycleObserver(ctx, mgr.GetCache(), observer); err != nil {
		t.Fatalf("register observer: %v", err)
	}
	mgrCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mgrCtx) }()
	t.Cleanup(func() {
		stop()
		<-done
	})
	if !mgr.GetCache().WaitForCacheSync(mgrCtx) {
		t.Fatal("cache did not sync")
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "mysql-lion-dc1-0", Namespace: ns,
			Labels: map[string]string{
				"app.kubernetes.io/name":       "mysql",
				"app.kubernetes.io/managed-by": "bloodraven",
				v1beta1.FailoverGroupLabel:     fg.Name,
				v1beta1.SiteLabel:              "dc1",
			},
			Finalizers: []string{"envtest.bloodraven.shipstream.io/keep"},
		},
		Spec: corev1.PodSpec{
			// Bound to a node, so the delete is graceful (an unbound pod is
			// deleted with grace 0).
			NodeName:   "envtest-node",
			Containers: []corev1.Container{{Name: "mysql", Image: "mysql:9.7"}},
		},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatalf("create pod: %v", err)
	}
	t.Cleanup(func() {
		var p corev1.Pod
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &p); err == nil && len(p.Finalizers) > 0 {
			p.Finalizers = nil
			_ = k8sClient.Update(ctx, &p)
		}
	})

	started := metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second))
	setMySQLStatus := func(state corev1.ContainerState) {
		t.Helper()
		var p corev1.Pod
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &p); err != nil {
			t.Fatal(err)
		}
		p.Status.Phase = corev1.PodRunning
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "mysql", Image: "mysql:9.7", ImageID: "docker.io/library/mysql@sha256:0",
			ContainerID: "containerd://envtest-mysql", State: state,
		}}
		if err := k8sClient.Status().Update(ctx, &p); err != nil {
			t.Fatalf("update pod status: %v", err)
		}
	}
	setMySQLStatus(corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: started}})

	if err := k8sClient.Delete(ctx, pod); err != nil {
		t.Fatalf("delete pod: %v", err)
	}
	var deleting corev1.Pod
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &deleting); err != nil || deleting.DeletionTimestamp == nil {
		t.Fatalf("pod not terminating: %v", err)
	}
	setMySQLStatus(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 0, Reason: "Completed", ContainerID: "containerd://envtest-mysql",
		StartedAt: started, FinishedAt: metav1.NewTime(time.Now().Truncate(time.Second)),
	}})

	clean := metrics.MySQLShutdownsTotal.WithLabelValues(ns, fg.Name, "dc1", "pod_deleted", "clean")
	deadline := time.Now().Add(10 * time.Second)
	for testutil.ToFloat64(clean) != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("bloodraven_mysql_shutdowns_total{outcome=clean,trigger=pod_deleted} = %v, want 1", testutil.ToFloat64(clean))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if v := testutil.ToFloat64(metrics.MySQLShutdownsTotal.WithLabelValues(ns, fg.Name, "dc1", "pod_deleted", "unknown")); v != 0 {
		t.Fatalf("unknown = %v, want 0", v)
	}

	// Removing the finalizer deletes the pod: the informer's delete does not
	// count the shutdown again.
	var p corev1.Pod
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &p); err != nil {
		t.Fatal(err)
	}
	p.Finalizers = nil
	if err := k8sClient.Update(ctx, &p); err != nil {
		t.Fatalf("remove finalizer: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	if v := testutil.ToFloat64(clean); v != 1 {
		t.Fatalf("clean after the pod's removal = %v, want 1", v)
	}
}
