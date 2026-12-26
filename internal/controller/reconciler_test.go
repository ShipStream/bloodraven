package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/testutil"
)

func testScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1beta1.AddToScheme(s)
	return s
}

func newTestFG() *v1beta1.MysqlFailoverGroup {
	return &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lion",
			Namespace: "shared-lion",
			UID:       "test-uid-123",
		},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image: "mysql:9.7",
			Sites: []v1beta1.SiteSpec{
				{
					Name:              "dc1",
					ServerID:          101,
					Zone:              "lion-dc1",
					LoadBalancerIP:    "203.0.113.1",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/failover-group.lion": "true", "bloodraven.shipstream.io/site.lion": "dc1"},
					Storage: v1beta1.StorageSpec{
						StorageClassName: "local-dc1",
						Size:             "100Gi",
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("8Gi"),
						},
					},
				},
				{
					Name:              "dc2",
					ServerID:          102,
					Zone:              "lion-dc2",
					LoadBalancerIP:    "203.0.113.2",
					TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/failover-group.lion": "true", "bloodraven.shipstream.io/site.lion": "dc2"},
					Storage: v1beta1.StorageSpec{
						StorageClassName: "local-dc2",
						Size:             "100Gi",
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("8Gi"),
						},
					},
				},
			},
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "mysql-credentials"},
			DNS: v1beta1.DNSSpec{
				Hostname:   "lion.az.example.com",
				TTLSeconds: 60,
			},
			PollInterval:      &metav1.Duration{Duration: 2 * time.Second},
			FailureThreshold:  3,
			RecoveryThreshold: 2,
			FailoverCooldown:  &metav1.Duration{Duration: 60 * time.Minute},
		},
	}
}

// newTestSecret returns the secret that the reconciler expects to find.
func newTestSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mysql-credentials",
			Namespace: "shared-lion",
		},
		Data: map[string][]byte{
			"username":            []byte("bloodraven"),
			"password":            []byte("password"),
			"MYSQL_ROOT_PASSWORD": []byte("root-password"),
		},
	}
}

var lastJobUID atomic.Int64

// createWithJobUID gives every Job its own UID, as an API server does. The
// fake client leaves it empty, and what is recorded for a Job is told apart by
// its UID.
func createWithJobUID(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	if job, ok := obj.(*batchv1.Job); ok && job.UID == "" {
		job.UID = types.UID(fmt.Sprintf("job-uid-%d", lastJobUID.Add(1)))
	}
	return c.Create(ctx, obj, opts...)
}

func newReconciler(objs ...client.Object) (*MysqlFailoverGroupReconciler, client.Client) {
	scheme := testScheme()
	// Always include the test secret so the reconciler's validation passes.
	allObjs := withTestPassphraseSecrets(append([]client.Object{newTestSecret()}, objs...))
	cb := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(allObjs...).
		WithInterceptorFuncs(interceptor.Funcs{Create: createWithJobUID})
	c := cb.Build()
	r := &MysqlFailoverGroupReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}
	return r, c
}

func TestReconcile_CreatesConfigMap(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var cm corev1.ConfigMap
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1-config", Namespace: "shared-lion",
	}, &cm); err != nil {
		t.Fatalf("configmap not created: %v", err)
	}

	myCnf, ok := cm.Data["bloodraven.cnf"]
	if !ok {
		t.Fatal("bloodraven.cnf not found in configmap data")
	}

	// Check for key config values
	for _, expected := range []string{
		"gtid-mode=ON",
		"enforce-gtid-consistency=ON",
		"log-bin-trust-function-creators=1",
		"max-connections=500",
	} {
		if !strings.Contains(myCnf, expected) {
			t.Errorf("my.cnf missing expected setting: %s", expected)
		}
	}
}

func TestReconcile_CreatesPVCs(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	for _, dc := range []string{"dc1", "dc2"} {
		var pvc corev1.PersistentVolumeClaim
		if err := c.Get(context.Background(), types.NamespacedName{
			Name: "mysql-lion-" + dc + "-data", Namespace: "shared-lion",
		}, &pvc); err != nil {
			t.Errorf("PVC for %s not created: %v", dc, err)
		}
	}
}

func TestReconcile_CreatesDeployments(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	for _, dc := range []string{"dc1", "dc2"} {
		var deploy appsv1.Deployment
		if err := c.Get(context.Background(), types.NamespacedName{
			Name: "mysql-lion-" + dc, Namespace: "shared-lion",
		}, &deploy); err != nil {
			t.Errorf("Deployment for %s not created: %v", dc, err)
			continue
		}

		// Check replicas
		if *deploy.Spec.Replicas != 1 {
			t.Errorf("deployment %s: expected 1 replica, got %d", dc, *deploy.Spec.Replicas)
		}

		// Check container image
		containers := deploy.Spec.Template.Spec.Containers
		if len(containers) == 0 {
			t.Errorf("deployment %s: no containers", dc)
			continue
		}
		if containers[0].Image != "mysql:9.7" {
			t.Errorf("deployment %s: expected image mysql:9.7, got %s", dc, containers[0].Image)
		}

		// Check node selector
		ns := deploy.Spec.Template.Spec.NodeSelector
		expectedZone := "lion-" + dc
		if ns["topology.kubernetes.io/zone"] != expectedZone {
			t.Errorf("deployment %s: expected zone %s, got %s", dc, expectedZone, ns["topology.kubernetes.io/zone"])
		}

		// Check init container exists
		initContainers := deploy.Spec.Template.Spec.InitContainers
		if len(initContainers) == 0 {
			t.Errorf("deployment %s: no init containers", dc)
		}

		// Verify per-group taint toleration key
		tolerations := deploy.Spec.Template.Spec.Tolerations
		expectedKey := v1beta1.ReadOnlyTaintKey("shared-lion", "lion")
		found := false
		for _, tol := range tolerations {
			if tol.Key == expectedKey && tol.Operator == corev1.TolerationOpExists && tol.Effect == "" {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("deployment %s: expected toleration for %s, got %v", dc, expectedKey, tolerations)
		}
	}
}

func TestReconcile_CreatesServices(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	expectedServices := []string{
		"mysql-lion-dc1",
		"mysql-lion-dc2",
		"mysql-lion-primary",
		"mysql-lion-replicas",
	}

	for _, svcName := range expectedServices {
		var svc corev1.Service
		if err := c.Get(context.Background(), types.NamespacedName{
			Name: svcName, Namespace: "shared-lion",
		}, &svc); err != nil {
			t.Errorf("Service %s not created: %v", svcName, err)
		}
	}
}

func TestReconcile_PrimaryServiceSelector(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-primary", Namespace: "shared-lion",
	}, &svc); err != nil {
		t.Fatalf("primary service not found: %v", err)
	}

	if svc.Spec.Selector[v1beta1.RoleLabel] != "primary" {
		t.Errorf("primary service selector role: expected 'primary', got %q", svc.Spec.Selector[v1beta1.RoleLabel])
	}
}

func TestReconcile_ReplicasServiceSelector(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var svc corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-replicas", Namespace: "shared-lion",
	}, &svc); err != nil {
		t.Fatalf("replicas service not found: %v", err)
	}

	if svc.Spec.Selector[v1beta1.RoleLabel] != "replica" {
		t.Errorf("replicas service selector role: expected 'replica', got %q", svc.Spec.Selector[v1beta1.RoleLabel])
	}
	if svc.Spec.Selector[v1beta1.HealthyLabel] != v1beta1.LabelValueTrue {
		t.Errorf("replicas service selector healthy: expected 'yes', got %q", svc.Spec.Selector[v1beta1.HealthyLabel])
	}
}

func TestReconcile_NotFound(t *testing.T) {
	r, _ := newReconciler()

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "does-not-exist", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("reconcile should not error on not found: %v", err)
	}
	if result.Requeue {
		t.Error("should not requeue on not found")
	}
}

func TestReconcile_Idempotent(t *testing.T) {
	fg := newTestFG()
	r, _ := newReconciler(fg)
	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	// First reconcile
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}

	// Second reconcile should also succeed (idempotent)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
}

func TestReconcile_TLSConfig(t *testing.T) {
	fg := newTestFG()
	fg.Spec.TLS = &v1beta1.TLSSpec{}
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var cm corev1.ConfigMap
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1-config", Namespace: "shared-lion",
	}, &cm); err != nil {
		t.Fatalf("configmap not found: %v", err)
	}

	myCnf := cm.Data["bloodraven.cnf"]
	if !strings.Contains(myCnf, "require-secure-transport=ON") {
		t.Error("TLS-enabled config should contain require-secure-transport=ON")
	}
	if !strings.Contains(myCnf, "ssl-cert=/etc/mysql/tls/tls.crt") {
		t.Error("TLS-enabled config should contain ssl-cert path")
	}
}

func TestReconcile_MysqlConfOverrides(t *testing.T) {
	fg := newTestFG()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{
		"max-connections": "1000",
		"custom-setting":  "value",
	}
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var cm corev1.ConfigMap
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1-config", Namespace: "shared-lion",
	}, &cm); err != nil {
		t.Fatalf("configmap not found: %v", err)
	}

	myCnf := cm.Data["bloodraven.cnf"]
	if !strings.Contains(myCnf, "max-connections=1000") {
		t.Error("override max-connections=1000 should be present")
	}
	if strings.Contains(myCnf, "max-connections=500") {
		t.Error("default max-connections=500 should be overridden")
	}
	if !strings.Contains(myCnf, "custom-setting=value") {
		t.Error("custom-setting=value should be present")
	}
}

func TestReconcile_DefaultImage(t *testing.T) {
	fg := newTestFG()
	fg.Spec.Image = "" // should default to mysql:9.7
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var deploy appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1", Namespace: "shared-lion",
	}, &deploy); err != nil {
		t.Fatalf("deployment not found: %v", err)
	}

	if deploy.Spec.Template.Spec.Containers[0].Image != "mysql:9.7" {
		t.Errorf("expected default image mysql:9.7, got %s", deploy.Spec.Template.Spec.Containers[0].Image)
	}
}

func TestCRConfigToTopologyConfig(t *testing.T) {
	fg := newTestFG()
	fg.Spec.ConnectionDrainTimeout = &metav1.Duration{Duration: 17 * time.Second}
	tc := mustTopologyConfig(fg)

	if tc.Sites[0].Name != "dc1" {
		t.Errorf("expected Sites[0] name 'dc1', got %s", tc.Sites[0].Name)
	}
	if tc.Sites[1].Name != "dc2" {
		t.Errorf("expected Sites[1] name 'dc2', got %s", tc.Sites[1].Name)
	}
	if tc.FailureThreshold != 3 {
		t.Errorf("expected failure threshold 3, got %d", tc.FailureThreshold)
	}
	if tc.RecoveryThreshold != 2 {
		t.Errorf("expected recovery threshold 2, got %d", tc.RecoveryThreshold)
	}
	if time.Duration(tc.PollInterval) != 2*time.Second {
		t.Errorf("expected poll interval 2s, got %v", time.Duration(tc.PollInterval))
	}
	if time.Duration(tc.ConnectionDrainTimeout) != 17*time.Second {
		t.Errorf("expected connection drain timeout 17s, got %v", time.Duration(tc.ConnectionDrainTimeout))
	}
	if tc.Sites[0].TaintSelector != "bloodraven.shipstream.io/failover-group.lion=true,bloodraven.shipstream.io/site.lion=dc1" {
		t.Errorf("expected dc1 taint selector, got %q", tc.Sites[0].TaintSelector)
	}
	if tc.Sites[1].TaintSelector != "bloodraven.shipstream.io/failover-group.lion=true,bloodraven.shipstream.io/site.lion=dc2" {
		t.Errorf("expected dc2 taint selector, got %q", tc.Sites[1].TaintSelector)
	}
}

func TestCRConfigToTopologyConfig_Defaults(t *testing.T) {
	fg := newTestFG()
	fg.Spec.PollInterval = nil
	fg.Spec.FailureThreshold = 0
	fg.Spec.RecoveryThreshold = 0
	tc := mustTopologyConfig(fg)

	if tc.FailureThreshold != 3 {
		t.Errorf("expected default failure threshold 3, got %d", tc.FailureThreshold)
	}
	if tc.RecoveryThreshold != 2 {
		t.Errorf("expected default recovery threshold 2, got %d", tc.RecoveryThreshold)
	}
	if time.Duration(tc.PollInterval) != 2*time.Second {
		t.Errorf("expected default poll interval 2s, got %v", time.Duration(tc.PollInterval))
	}
}

func TestReconcile_AddsFinalizer(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)
	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var updated v1beta1.MysqlFailoverGroup
	if err := c.Get(context.Background(), nn, &updated); err != nil {
		t.Fatalf("get fg: %v", err)
	}

	found := false
	for _, f := range updated.Finalizers {
		if f == v1beta1.FailoverGroupFinalizer {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected finalizer %q to be present, got finalizers: %v", v1beta1.FailoverGroupFinalizer, updated.Finalizers)
	}
}

func TestReconcile_GracefulShutdownOnDeletion(t *testing.T) {
	fg := newTestFG()
	fg.Finalizers = []string{v1beta1.FailoverGroupFinalizer}
	now := metav1.Now()
	fg.DeletionTimestamp = &now

	tainter := testutil.NewFakeTainter()
	tainter.Taints["bloodraven.shipstream.io/failover-group.lion=true,bloodraven.shipstream.io/site.lion=dc1"] = true
	tainter.Taints["bloodraven.shipstream.io/failover-group.lion=true,bloodraven.shipstream.io/site.lion=dc2"] = true

	scheme := testScheme()
	allObjs := []client.Object{newTestSecret(), fg}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(allObjs...).Build()
	recorder := record.NewFakeRecorder(10)
	r := &MysqlFailoverGroupReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: recorder,
		Tainter:  tainter,
	}

	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	// Verify taints were removed for both sites
	if tainter.IsTainted("bloodraven.shipstream.io/failover-group.lion=true,bloodraven.shipstream.io/site.lion=dc1") {
		t.Error("expected taint to be removed for dc1")
	}
	if tainter.IsTainted("bloodraven.shipstream.io/failover-group.lion=true,bloodraven.shipstream.io/site.lion=dc2") {
		t.Error("expected taint to be removed for dc2")
	}

	// After removing the last finalizer on an object with DeletionTimestamp,
	// the fake client deletes the object, so a NotFound is expected.
	var fetched v1beta1.MysqlFailoverGroup
	err = c.Get(context.Background(), nn, &fetched)
	if err == nil {
		for _, f := range fetched.Finalizers {
			if f == v1beta1.FailoverGroupFinalizer {
				t.Error("finalizer should have been removed after graceful shutdown")
			}
		}
	}
}

func TestReconcile_DeletionWithoutFinalizer(t *testing.T) {
	fg := newTestFG()
	now := metav1.Now()
	fg.DeletionTimestamp = &now
	fg.Finalizers = []string{"some-other-finalizer"}

	r, _ := newReconciler(fg)
	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if result.Requeue {
		t.Error("should not requeue on deletion without our finalizer")
	}
}

func TestReconcile_DeletionWithNilTainter(t *testing.T) {
	fg := newTestFG()
	fg.Finalizers = []string{v1beta1.FailoverGroupFinalizer}
	now := metav1.Now()
	fg.DeletionTimestamp = &now

	scheme := testScheme()
	allObjs := []client.Object{newTestSecret(), fg}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(allObjs...).Build()
	r := &MysqlFailoverGroupReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
		Tainter:  nil,
	}

	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if err != nil {
		t.Fatalf("reconcile should succeed even without tainter: %v", err)
	}

	var fetched2 v1beta1.MysqlFailoverGroup
	err = c.Get(context.Background(), nn, &fetched2)
	if err == nil {
		for _, f := range fetched2.Finalizers {
			if f == v1beta1.FailoverGroupFinalizer {
				t.Error("finalizer should have been removed")
			}
		}
	}
}

func TestReconcile_MySQLPodServiceAccountToken(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra bool
		want  *bool
	}{
		{name: "no extra containers", want: boolPtr(false)},
		{name: "extra containers keep the default", extra: true, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			if tc.extra {
				fg.Spec.ExtraContainers = []corev1.Container{{Name: "shipper", Image: "fluent-bit"}}
			}
			r, c := newReconciler(fg)
			if _, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
			}); err != nil {
				t.Fatalf("reconcile failed: %v", err)
			}
			var deploy appsv1.Deployment
			if err := c.Get(context.Background(), types.NamespacedName{
				Name: "mysql-lion-dc1", Namespace: "shared-lion",
			}, &deploy); err != nil {
				t.Fatalf("deployment not found: %v", err)
			}
			got := deploy.Spec.Template.Spec.AutomountServiceAccountToken
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Errorf("AutomountServiceAccountToken = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReconcile_TerminationGracePeriod(t *testing.T) {
	fg := newTestFG()
	gracePeriod := int64(60)
	fg.Spec.TerminationGracePeriodSeconds = &gracePeriod
	r, c := newReconciler(fg)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var deploy appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1", Namespace: "shared-lion",
	}, &deploy); err != nil {
		t.Fatalf("deployment not found: %v", err)
	}

	tgps := deploy.Spec.Template.Spec.TerminationGracePeriodSeconds
	if tgps == nil {
		t.Fatal("expected TerminationGracePeriodSeconds to be set")
		return
	}
	if *tgps != 60 {
		t.Errorf("expected TerminationGracePeriodSeconds=60, got %d", *tgps)
	}

	// Verify MySQL container has a pre-stop hook that sets super_read_only.
	mysqlContainer := deploy.Spec.Template.Spec.Containers[0]
	if mysqlContainer.Lifecycle == nil || mysqlContainer.Lifecycle.PreStop == nil {
		t.Fatal("expected MySQL container to have a PreStop lifecycle hook")
	}
	hook := mysqlContainer.Lifecycle.PreStop
	if hook.Exec == nil {
		t.Fatal("expected PreStop hook to use exec")
	}
	cmd := strings.Join(hook.Exec.Command, " ")
	if !strings.Contains(cmd, "super_read_only") {
		t.Errorf("expected PreStop command to set super_read_only, got: %s", cmd)
	}
}

// reconciledDC1Deployment reconciles fg and returns dc1's Deployment.
func reconciledDC1Deployment(t *testing.T, fg *v1beta1.MysqlFailoverGroup) appsv1.Deployment {
	t.Helper()
	r, c := newReconciler(fg)
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	for range 2 {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
			t.Fatalf("reconcile failed: %v", err)
		}
	}
	var deploy appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Name: "mysql-lion-dc1", Namespace: "shared-lion"}, &deploy); err != nil {
		t.Fatalf("deployment not found: %v", err)
	}
	return deploy
}

// A group whose spec has no grace period (only an object that bypassed
// the API server's defaulting) renders the CRD default, not Kubernetes'
// 30 seconds.
func TestReconcile_TerminationGracePeriodDefault(t *testing.T) {
	fg := newTestFG()
	fg.Spec.TerminationGracePeriodSeconds = nil
	deploy := reconciledDC1Deployment(t, fg)
	if g := deploy.Spec.Template.Spec.TerminationGracePeriodSeconds; g == nil || *g != 600 {
		t.Fatalf("TerminationGracePeriodSeconds = %v, want 600", g)
	}
}

// The mysql container gets a TCP startup probe that allows mysqld 10
// minutes to listen, and keeps its liveness and readiness probes.
func TestReconcile_MySQLStartupProbe(t *testing.T) {
	deploy := reconciledDC1Deployment(t, newTestFG())
	var mysqlC *corev1.Container
	for i := range deploy.Spec.Template.Spec.Containers {
		if deploy.Spec.Template.Spec.Containers[i].Name == mysqlContainerName {
			mysqlC = &deploy.Spec.Template.Spec.Containers[i]
		}
	}
	if mysqlC == nil {
		t.Fatal("no mysql container")
	}
	p := mysqlC.StartupProbe
	if p == nil || p.TCPSocket == nil || p.TCPSocket.Port.IntValue() != mysqlPort || p.PeriodSeconds != 10 || p.FailureThreshold != 60 {
		t.Fatalf("startup probe = %+v, want TCP %d every 10s, 60 failures", p, mysqlPort)
	}
	if l := mysqlC.LivenessProbe; l == nil || l.TCPSocket == nil || l.InitialDelaySeconds != 30 || l.PeriodSeconds != 10 {
		t.Fatalf("liveness probe changed: %+v", l)
	}
	if r := mysqlC.ReadinessProbe; r == nil || r.TCPSocket == nil || r.InitialDelaySeconds != 5 || r.PeriodSeconds != 5 {
		t.Fatalf("readiness probe changed: %+v", r)
	}
}

// The sidecar declares its metrics port and is told to listen on it.
func TestReconcile_SidecarMetricsPort(t *testing.T) {
	deploy := reconciledDC1Deployment(t, newTestFG())
	var side *corev1.Container
	for i := range deploy.Spec.Template.Spec.Containers {
		if deploy.Spec.Template.Spec.Containers[i].Name == sidecarContainerName {
			side = &deploy.Spec.Template.Spec.Containers[i]
		}
	}
	if side == nil {
		t.Fatal("no sidecar container")
	}
	found := false
	for _, p := range side.Ports {
		if p.Name == "sidecar-metrics" {
			found = p.ContainerPort == 9180 && p.Protocol == corev1.ProtocolTCP
		}
	}
	if !found {
		t.Fatalf("sidecar ports = %+v, want sidecar-metrics TCP 9180", side.Ports)
	}
	env := ""
	for _, e := range side.Env {
		if e.Name == "METRICS_ADDR" {
			env = e.Value
		}
	}
	if env != ":9180" {
		t.Fatalf("METRICS_ADDR = %q, want :9180", env)
	}
}

// V4: an extra container (or init container, a native sidecar keeps
// running) that declares TCP 9180 shares the pod's network with the
// sidecar: the sidecar renders without its metrics listener and the group
// gets a Warning event. Any other declaration leaves the render as it is.
func TestReconcile_SidecarMetricsPortTakenByAnExtraContainer(t *testing.T) {
	exporter := func(port int32, proto corev1.Protocol) corev1.Container {
		return corev1.Container{Name: "exporter", Image: "exporter:1", Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: port, Protocol: proto}}}
	}
	for _, tc := range []struct {
		name          string
		extra, init   []corev1.Container
		wantDisabled  bool
		wantContainer string
	}{
		{name: "extra container on 9180", extra: []corev1.Container{exporter(9180, corev1.ProtocolTCP)}, wantDisabled: true, wantContainer: "exporter"},
		{name: "extra container on 9180, protocol unset", extra: []corev1.Container{exporter(9180, "")}, wantDisabled: true, wantContainer: "exporter"},
		{name: "native sidecar init container on 9180", init: []corev1.Container{exporter(9180, corev1.ProtocolTCP)}, wantDisabled: true, wantContainer: "exporter"},
		{name: "extra container on 9180 UDP", extra: []corev1.Container{exporter(9180, corev1.ProtocolUDP)}},
		{name: "extra container on another port", extra: []corev1.Container{exporter(9104, corev1.ProtocolTCP)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			fg.Spec.ExtraContainers, fg.Spec.ExtraInitContainers = tc.extra, tc.init
			r, c := newReconciler(fg)
			nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
				t.Fatalf("reconcile failed: %v", err)
			}
			var deploy appsv1.Deployment
			if err := c.Get(context.Background(), types.NamespacedName{Name: "mysql-lion-dc1", Namespace: "shared-lion"}, &deploy); err != nil {
				t.Fatalf("deployment not found: %v", err)
			}
			var side *corev1.Container
			for i := range deploy.Spec.Template.Spec.Containers {
				if deploy.Spec.Template.Spec.Containers[i].Name == sidecarContainerName {
					side = &deploy.Spec.Template.Spec.Containers[i]
				}
			}
			if side == nil {
				t.Fatal("no sidecar container")
			}
			hasPort := slices.ContainsFunc(side.Ports, func(p corev1.ContainerPort) bool { return p.Name == "sidecar-metrics" })
			hasEnv := slices.ContainsFunc(side.Env, func(e corev1.EnvVar) bool { return e.Name == "METRICS_ADDR" })
			if hasPort == tc.wantDisabled || hasEnv == tc.wantDisabled {
				t.Fatalf("sidecar-metrics port %t, METRICS_ADDR %t; want both %t", hasPort, hasEnv, !tc.wantDisabled)
			}
			if !slices.ContainsFunc(side.Ports, func(p corev1.ContainerPort) bool { return p.Name == "sidecar" && p.ContainerPort == sidecarPort }) {
				t.Fatalf("sidecar ports = %+v, want the sidecar port kept", side.Ports)
			}
			var warned []string
			for {
				select {
				case e := <-r.Recorder.(*record.FakeRecorder).Events:
					if strings.HasPrefix(e, "Warning "+v1beta1.EventSidecarMetricsDisabled+" ") {
						warned = append(warned, e)
					}
					continue
				default:
				}
				break
			}
			if tc.wantDisabled != (len(warned) == 1) {
				t.Fatalf("SidecarMetricsDisabled events = %q, want one: %t", warned, tc.wantDisabled)
			}
			if tc.wantDisabled && !strings.Contains(warned[0], "container "+tc.wantContainer+" declares TCP port 9180") {
				t.Fatalf("event %q does not name the container", warned[0])
			}
		})
	}
}

// The rollout wait allows for the grace period of the pod being replaced,
// read from the live Deployment.
func TestReconcileSiteDeployment_RolloutWaitFollowsTheOutgoingGrace(t *testing.T) {
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "mysql-lion-dc1"}
	for _, tc := range []struct {
		name  string
		grace *int64
		none  bool
		want  time.Duration
	}{
		{name: "no Deployment yet", none: true, want: 5 * time.Minute},
		{name: "template without a grace period", want: 5*time.Minute + 30*time.Second},
		{name: "60s", grace: ptrInt64(60), want: 6 * time.Minute},
		{name: "600s", grace: ptrInt64(600), want: 15 * time.Minute},
		{name: "clamped", grace: ptrInt64(1_000_000), want: 65 * time.Minute},
		{name: "zero", grace: ptrInt64(0), want: 5 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objs []client.Object
			if !tc.none {
				d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: nn.Namespace, Name: nn.Name}}
				d.Spec.Template.Spec.TerminationGracePeriodSeconds = tc.grace
				objs = append(objs, d)
			}
			r, _ := newReconciler(objs...)
			outgoing, err := r.outgoingTerminationGracePeriod(context.Background(), nn)
			if err != nil {
				t.Fatal(err)
			}
			if got := rolloutWaitFor(outgoing); got != tc.want {
				t.Fatalf("rollout wait = %s, want %s", got, tc.want)
			}
		})
	}
}

func ptrInt64(v int64) *int64 { return &v }

func TestGenerateMyCnf(t *testing.T) {
	fg := newTestFG()
	cnf := generateMyCnf(fg, pitrEnabled(fg))

	if !strings.HasPrefix(cnf, "[mysqld]\n") {
		t.Error("my.cnf should start with [mysqld]")
	}

	// Verify sorted output
	lines := strings.Split(strings.TrimSpace(cnf), "\n")
	if len(lines) < 10 {
		t.Errorf("expected at least 10 config lines, got %d", len(lines))
	}

	// Check first line after [mysqld] is alphabetically before the last
	if len(lines) > 2 {
		if lines[1] > lines[len(lines)-1] {
			t.Error("config lines should be sorted alphabetically")
		}
	}
}

func TestGenerateMyCnf_NoCloneDDLTimeout(t *testing.T) {
	fg := newTestFG()
	// clone_ddl_timeout was removed in MySQL 9.x; it should not appear in my.cnf.
	// The CloneTimeout spec field is still used for the CLONE INSTANCE session timeout in bootstrap.go.
	cnf := generateMyCnf(fg, pitrEnabled(fg))
	if strings.Contains(cnf, "clone_ddl_timeout") {
		t.Error("my.cnf should not contain clone_ddl_timeout (removed in MySQL 9.x)")
	}
}

func TestGenerateMyCnf_StripsLogBinDisableAliases(t *testing.T) {
	tests := []struct {
		name string
		key  string
	}{
		{name: "skip-log-bin hyphen", key: "skip-log-bin"},
		{name: "skip_log_bin underscore", key: "skip_log_bin"},
		{name: "disable-log-bin hyphen", key: "disable-log-bin"},
		{name: "disable_log_bin underscore", key: "disable_log_bin"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fg := newTestFG()
			fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{tt.key: ""}

			cnf := generateMyCnf(fg, pitrEnabled(fg))
			if strings.Contains(cnf, "skip-log-bin") || strings.Contains(cnf, "disable-log-bin") {
				t.Errorf("my.cnf must not contain %s (normalized form); got:\n%s", tt.key, cnf)
			}
			if !strings.Contains(cnf, "log-bin=/var/lib/mysql/mysql-bin") {
				t.Errorf("my.cnf should retain the enforced log-bin setting; got:\n%s", cnf)
			}
		})
	}
}

// D-33: replica-preserve-commit-order is owned, so neither spelling, at
// group or site level, nor a skip-/disable- prefix can turn it off.
func TestGenerateMyCnf_OwnsReplicaPreserveCommitOrder(t *testing.T) {
	tests := []struct {
		name string
		site bool
		key  string
		val  string
	}{
		{name: "hyphen spelling", key: "replica-preserve-commit-order", val: "OFF"},
		{name: "underscore spelling", key: "replica_preserve_commit_order", val: "OFF"},
		{name: "site override", site: true, key: "replica_preserve_commit_order", val: "0"},
		{name: "skip prefix", key: "skip-replica-preserve-commit-order", val: ""},
		{name: "disable prefix underscore", key: "disable_replica_preserve_commit_order", val: ""},
		{name: "unset", key: "", val: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fg := newTestFG()
			if tt.key != "" {
				conf := map[string]v1beta1.MysqlConfValue{tt.key: v1beta1.MysqlConfValue(tt.val)}
				if tt.site {
					fg.Spec.Sites[0].MysqlConf = conf
				} else {
					fg.Spec.MysqlConf = conf
				}
			}
			cnf := generateMyCnf(fg, pitrEnabled(fg), fg.Spec.Sites[0])
			if !strings.Contains(cnf, "\nreplica-preserve-commit-order=ON\n") {
				t.Fatalf("my.cnf must own replica-preserve-commit-order=ON; got:\n%s", cnf)
			}
			for _, line := range strings.Split(cnf, "\n") {
				if strings.Contains(line, "preserve-commit-order") && line != "replica-preserve-commit-order=ON" {
					t.Fatalf("override %q survived as %q", tt.key, line)
				}
			}
		})
	}
}

func TestGenerateMyCnf_LogBinTrustFunctionCreatorsCanBeOverridden(t *testing.T) {
	tests := []struct {
		name string
		key  string
	}{
		{name: "hyphen spelling", key: "log-bin-trust-function-creators"},
		{name: "underscore spelling", key: "log_bin_trust_function_creators"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fg := newTestFG()
			fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{tt.key: "0"}

			cnf := generateMyCnf(fg, pitrEnabled(fg))
			if !strings.Contains(cnf, "log-bin-trust-function-creators=0") {
				t.Errorf("my.cnf should honor the mysqlConf override; got:\n%s", cnf)
			}
			if strings.Contains(cnf, "log-bin-trust-function-creators=1") {
				t.Errorf("my.cnf should not retain the default when overridden; got:\n%s", cnf)
			}
			if strings.Contains(cnf, "log_bin_trust_function_creators=") {
				t.Errorf("my.cnf should normalize underscore-style option keys; got:\n%s", cnf)
			}
		})
	}
}

func TestGenerateMyCnf_PITRInjectsMaxBinlogSize(t *testing.T) {
	fg := newTestFG()
	if fg.Spec.Backup == nil {
		fg.Spec.Backup = &v1beta1.BackupSpec{}
	}
	fg.Spec.Backup.PITR = &v1beta1.PITRSpec{Enabled: true, ProfileName: "p", MaxBinlogSize: "128M"}
	cnf := generateMyCnf(fg, pitrEnabled(fg))
	if !strings.Contains(cnf, "max-binlog-size=128M") {
		t.Errorf("my.cnf should contain max-binlog-size=128M when PITR is enabled; got:\n%s", cnf)
	}
}

func TestGenerateMyCnf_PITRDefaultMaxBinlogSize(t *testing.T) {
	fg := newTestFG()
	if fg.Spec.Backup == nil {
		fg.Spec.Backup = &v1beta1.BackupSpec{}
	}
	fg.Spec.Backup.PITR = &v1beta1.PITRSpec{Enabled: true, ProfileName: "p"}
	cnf := generateMyCnf(fg, pitrEnabled(fg))
	// Default when MaxBinlogSize is unset should be 100M per the PITR design.
	if !strings.Contains(cnf, "max-binlog-size=100M") {
		t.Errorf("my.cnf should contain default max-binlog-size=100M; got:\n%s", cnf)
	}
}

func TestGenerateMyCnf_PITRDisabledLeavesDefault(t *testing.T) {
	fg := newTestFG()
	// With PITR off, MySQL's own default (1 GB) applies — we must not
	// emit the knob ourselves.
	cnf := generateMyCnf(fg, pitrEnabled(fg))
	if strings.Contains(cnf, "max-binlog-size=") {
		t.Errorf("my.cnf should not set max-binlog-size when PITR is disabled; got:\n%s", cnf)
	}
}

func TestReconcile_TLSSecretHashTriggersRollout(t *testing.T) {
	fg := newTestFG()
	fg.Spec.TLS = &v1beta1.TLSSpec{
		SecretName: "mysql-tls",
	}
	tlsSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mysql-tls", Namespace: "shared-lion"},
		Data: map[string][]byte{
			"tls.crt": []byte("cert-v1"),
			"tls.key": []byte("key-v1"),
			"ca.crt":  []byte("ca-v1"),
		},
	}
	r, c := newReconciler(fg, tlsSecret)

	// First reconcile — capture the spec hash.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "lion", Namespace: "shared-lion"},
	}); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var deploy appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1", Namespace: "shared-lion",
	}, &deploy); err != nil {
		t.Fatalf("deployment not found: %v", err)
	}
	hashBefore := deploy.Spec.Template.Annotations[v1beta1.SpecHashAnnotation]
	if hashBefore == "" {
		t.Fatal("expected spec-hash annotation to be set")
	}

	// Simulate cert rotation by fetching a fresh copy and updating.
	var rotatedSecret corev1.Secret
	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-tls", Namespace: "shared-lion",
	}, &rotatedSecret); err != nil {
		t.Fatalf("get TLS secret before update: %v", err)
	}
	rotatedSecret.Data["tls.crt"] = []byte("cert-v2")
	if err := c.Update(context.Background(), &rotatedSecret); err != nil {
		t.Fatalf("update TLS secret: %v", err)
	}

	// Existing Deployments are updated only through the ordered site path.
	if err := r.reconcileDeployment(context.Background(), fg, fg.Spec.Sites[0], 101, fg.Spec.Image, testGroupPITRRender(fg)); err != nil {
		t.Fatalf("ordered site reconcile after cert rotation failed: %v", err)
	}

	if err := c.Get(context.Background(), types.NamespacedName{
		Name: "mysql-lion-dc1", Namespace: "shared-lion",
	}, &deploy); err != nil {
		t.Fatalf("deployment not found after re-reconcile: %v", err)
	}
	hashAfter := deploy.Spec.Template.Annotations[v1beta1.SpecHashAnnotation]
	if hashAfter == hashBefore {
		t.Error("expected spec-hash to change after TLS certificate rotation")
	}
}

func TestComputeSpecHash_StableWithoutTLS(t *testing.T) {
	fg := newTestFG()
	site := fg.Spec.Sites[0]
	h1 := ComputeSpecHash(fg, site, "", testPITRRender(fg))
	h2 := ComputeSpecHash(fg, site, "", testPITRRender(fg))
	if h1 != h2 {
		t.Errorf("hash should be stable: got %s and %s", h1, h2)
	}

	// Adding TLS data should change the hash.
	key := make([]byte, digestKeyBytes)
	h3 := ComputeSpecHash(fg, site, secretContentDigest(key, map[string]map[string][]byte{"tls": {"tls.crt": []byte("cert")}}), testPITRRender(fg))
	if h3 == h1 {
		t.Error("hash should differ when TLS data is provided")
	}
}

func TestComputeSpecHash_IncludesAllPeerAddresses(t *testing.T) {
	fg := newTestFG()
	site := fg.Spec.Sites[0]
	twoSiteHash := ComputeSpecHash(fg, site, "", testPITRRender(fg))

	reader := v1beta1.SiteSpec{Name: "reader", ServerID: 103, Role: v1beta1.SiteRoleReadOnly}
	fg.Spec.Sites = append(fg.Spec.Sites, reader)
	threeSiteHash := ComputeSpecHash(fg, site, "", testPITRRender(fg))
	if threeSiteHash == twoSiteHash {
		t.Fatal("adding a reader did not change an existing site's pod hash")
	}
	if got, want := strings.Join(sitePeerAddresses(fg, "dc1"), ","),
		"mysql-lion-dc2-internal.shared-lion.svc.cluster.local:8080,mysql-lion-reader-internal.shared-lion.svc.cluster.local:8080"; got != want {
		t.Fatalf("peer addresses = %q, want %q", got, want)
	}
	r, c := newReconciler(fg)
	if err := r.reconcileDeployment(context.Background(), fg, site, 101, fg.Spec.Image, testGroupPITRRender(fg)); err != nil {
		t.Fatal(err)
	}
	var deployment appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Name: resourceName(fg.Name, site.Name), Namespace: fg.Namespace}, &deployment); err != nil {
		t.Fatal(err)
	}
	var renderedPeers string
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name != "sidecar" {
			continue
		}
		for _, env := range container.Env {
			if env.Name == "PEER_ADDRESSES" {
				renderedPeers = env.Value
			}
		}
	}
	if renderedPeers != strings.Join(sitePeerAddresses(fg, site.Name), ",") {
		t.Fatalf("rendered PEER_ADDRESSES = %q", renderedPeers)
	}

	fg.Spec.Sites = fg.Spec.Sites[:2]
	if got := ComputeSpecHash(fg, site, "", testPITRRender(fg)); got != twoSiteHash {
		t.Fatalf("removing reader did not restore deterministic surviving-site hash: got %s want %s", got, twoSiteHash)
	}
}

func TestReaderServicesAndSiteOverrides(t *testing.T) {
	fg := newTestFG()
	reader := v1beta1.SiteSpec{
		Name: "reader", ServerID: 103, Role: v1beta1.SiteRoleReadOnly, Zone: "reader-zone",
		Storage: v1beta1.StorageSpec{StorageClassName: "local", Size: "10Gi"},
		ServiceTemplate: &v1beta1.SiteServiceTemplate{
			Type: corev1.ServiceTypeNodePort, ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
			NodePort: 31001, Annotations: map[string]string{"site": "reader"},
		},
	}
	fg.Spec.ServiceTemplate = &v1beta1.ServiceTemplate{Annotations: map[string]string{"group": "yes", "site": "group"}}
	r, c := newReconciler(fg)
	if err := r.reconcileSiteService(context.Background(), fg, reader); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileInternalSiteService(context.Background(), fg, reader); err != nil {
		t.Fatal(err)
	}
	var external corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{Name: "mysql-lion-reader", Namespace: fg.Namespace}, &external); err != nil {
		t.Fatal(err)
	}
	if external.Spec.Selector[v1beta1.HealthyLabel] != v1beta1.LabelValueTrue || len(external.Spec.Ports) != 1 || external.Spec.Ports[0].Name != "mysql" {
		t.Fatalf("reader service = %#v", external.Spec)
	}
	if external.Spec.Ports[0].NodePort != 31001 || external.Spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal {
		t.Fatalf("reader exposure not applied: %#v", external.Spec)
	}
	if external.Annotations["group"] != "yes" || external.Annotations["site"] != "reader" {
		t.Fatalf("annotations = %v", external.Annotations)
	}
	var internal corev1.Service
	if err := c.Get(context.Background(), types.NamespacedName{Name: "mysql-lion-reader-internal", Namespace: fg.Namespace}, &internal); err != nil {
		t.Fatal(err)
	}
	if internal.Spec.Type != corev1.ServiceTypeClusterIP || !internal.Spec.PublishNotReadyAddresses || internal.Spec.Selector[v1beta1.HealthyLabel] != "" || len(internal.Spec.Ports) != 2 {
		t.Fatalf("internal service = %#v", internal.Spec)
	}
}

func TestReaderLoadBalancerIPLifecycle(t *testing.T) {
	fg := newTestFG()
	reader := v1beta1.SiteSpec{
		Name: "reader", ServerID: 103, Role: v1beta1.SiteRoleReadOnly, LoadBalancerIP: "203.0.113.30",
		ServiceTemplate: &v1beta1.SiteServiceTemplate{Type: corev1.ServiceTypeLoadBalancer},
	}
	r, c := newReconciler(fg)
	ctx := context.Background()
	if err := r.reconcileSiteService(ctx, fg, reader); err != nil {
		t.Fatal(err)
	}
	var svc corev1.Service
	key := types.NamespacedName{Name: "mysql-lion-reader", Namespace: fg.Namespace}
	if err := c.Get(ctx, key, &svc); err != nil {
		t.Fatal(err)
	}
	if got := svc.Spec.LoadBalancerIP; got != reader.LoadBalancerIP {
		t.Fatalf("loadBalancerIP = %q, want %q", got, reader.LoadBalancerIP)
	}

	reader.ServiceTemplate.Type = corev1.ServiceTypeClusterIP
	if err := r.reconcileSiteService(ctx, fg, reader); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, key, &svc); err != nil {
		t.Fatal(err)
	}
	if svc.Spec.LoadBalancerIP != "" {
		t.Fatalf("loadBalancerIP was not cleared after ClusterIP transition: %q", svc.Spec.LoadBalancerIP)
	}
}

func TestMutateServiceSpecLifecycle(t *testing.T) {
	svc := &corev1.Service{Spec: corev1.ServiceSpec{
		ClusterIP: "10.0.0.10", ClusterIPs: []string{"10.0.0.10"}, Type: corev1.ServiceTypeNodePort,
		Ports:               []corev1.ServicePort{{Name: "mysql", Port: mysqlPort, NodePort: 31000}},
		HealthCheckNodePort: 32000, ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
	}}
	port := []corev1.ServicePort{{Name: "mysql", Port: mysqlPort}}
	mutateServiceSpec(svc, corev1.ServiceTypeLoadBalancer, corev1.ServiceExternalTrafficPolicyLocal, nil, port)
	if svc.Spec.Ports[0].NodePort != 31000 || svc.Spec.ClusterIP != "10.0.0.10" {
		t.Fatalf("allocated fields not preserved: %#v", svc.Spec)
	}
	port[0].NodePort = 31001
	mutateServiceSpec(svc, corev1.ServiceTypeNodePort, corev1.ServiceExternalTrafficPolicyCluster, nil, port)
	if svc.Spec.Ports[0].NodePort != 31001 {
		t.Fatalf("explicit nodePort not applied: %#v", svc.Spec.Ports)
	}
	mutateServiceSpec(svc, corev1.ServiceTypeClusterIP, "", nil, port)
	if svc.Spec.Ports[0].NodePort != 0 || svc.Spec.ExternalTrafficPolicy != "" || svc.Spec.HealthCheckNodePort != 0 || svc.Spec.ClusterIP != "10.0.0.10" {
		t.Fatalf("external to ClusterIP transition = %#v", svc.Spec)
	}
}

func TestGenerateMyCnfSitePrecedenceAndProtectedSettings(t *testing.T) {
	fg := newTestFG()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{"max_connections": "600", "sync-binlog": "0", "gtid_mode": "OFF"}
	site := fg.Spec.Sites[0]
	site.MysqlConf = map[string]v1beta1.MysqlConfValue{"max-connections": "700", "log_bin": "/unsafe"}
	cnf := generateMyCnf(fg, pitrEnabled(fg), site)
	for _, want := range []string{"max-connections=700", "sync-binlog=0", "gtid-mode=ON", "log-bin=/var/lib/mysql/mysql-bin"} {
		if !strings.Contains(cnf, want) {
			t.Fatalf("my.cnf missing %q:\n%s", want, cnf)
		}
	}
	fg2 := fg.DeepCopy()
	fg2.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{"max-connections": "600", "sync_binlog": "0", "gtid-mode": "OFF"}
	if ComputeSpecHash(fg, site, "", testPITRRender(fg)) != ComputeSpecHash(fg2, site, "", testPITRRender(fg2)) {
		t.Fatal("normalized equivalent MySQL settings must hash identically")
	}
}

func TestLegacyConfigMapCleanupIsReferenceDriven(t *testing.T) {
	fg := newTestFG()
	legacyName := "mysql-lion-config"
	legacy := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: legacyName, Namespace: fg.Namespace}}
	deployments := make([]client.Object, 0, len(fg.Spec.Sites))
	for _, site := range fg.Spec.Sites {
		deployments = append(deployments, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: resourceName(fg.Name, site.Name), Namespace: fg.Namespace, Labels: commonLabels(fg.Name, site.Name)},
			Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
				Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: legacyName}}},
			}}}}},
		})
	}
	objects := []client.Object{fg, legacy}
	objects = append(objects, deployments...)
	r, c := newReconciler(objects...)
	if err := r.reconcileSiteConfigMaps(context.Background(), fg, testGroupPITRRender(fg), nil); err != nil {
		t.Fatal(err)
	}
	if err := r.cleanupLegacyConfigMap(context.Background(), fg, testPITRRender(fg)); err != nil {
		t.Fatal(err)
	}
	var retained corev1.ConfigMap
	if err := c.Get(context.Background(), types.NamespacedName{Name: legacyName, Namespace: fg.Namespace}, &retained); err != nil {
		t.Fatalf("referenced legacy map was deleted: %v", err)
	}
	for _, site := range fg.Spec.Sites {
		var deployment appsv1.Deployment
		nn := types.NamespacedName{Name: resourceName(fg.Name, site.Name), Namespace: fg.Namespace}
		if err := c.Get(context.Background(), nn, &deployment); err != nil {
			t.Fatal(err)
		}
		deployment.Spec.Template.Spec.Volumes[0].ConfigMap.Name = siteConfigMapName(fg.Name, site.Name)
		if err := c.Update(context.Background(), &deployment); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.cleanupLegacyConfigMap(context.Background(), fg, testPITRRender(fg)); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: legacyName, Namespace: fg.Namespace}, &retained); err == nil {
		t.Fatal("unreferenced legacy map was retained")
	}
	if err := r.cleanupLegacyConfigMap(context.Background(), fg, testPITRRender(fg)); err != nil {
		t.Fatalf("idempotent cleanup after deletion failed: %v", err)
	}
}

func TestLegacyConfigMapCleanupRetentionMatrix(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind string
	}{
		{name: "missing desired configmap", kind: "missing-config"},
		{name: "missing desired deployment", kind: "missing-deployment"},
		{name: "desired deployment has unexpected reference", kind: "unexpected-reference"},
		{name: "removed site deployment still references legacy", kind: "extra-legacy"},
		{name: "uncached deployment list fails", kind: "list-error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			legacyName := "mysql-lion-config"
			objects := []client.Object{
				fg,
				&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: legacyName, Namespace: fg.Namespace}},
			}
			for i, site := range fg.Spec.Sites {
				if tc.kind != "missing-config" || i != 0 {
					objects = append(objects, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: siteConfigMapName(fg.Name, site.Name), Namespace: fg.Namespace}})
				}
				if tc.kind == "missing-deployment" && i == 0 {
					continue
				}
				configName := siteConfigMapName(fg.Name, site.Name)
				if tc.kind == "unexpected-reference" && i == 0 {
					configName = "mysql-lion-wrong-config"
				}
				objects = append(objects, &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: resourceName(fg.Name, site.Name), Namespace: fg.Namespace, Labels: commonLabels(fg.Name, site.Name)},
					Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
						Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: configName}}},
					}}}}},
				})
			}
			if tc.kind == "extra-legacy" {
				objects = append(objects, &appsv1.Deployment{
					ObjectMeta: metav1.ObjectMeta{Name: resourceName(fg.Name, "removed"), Namespace: fg.Namespace, Labels: commonLabels(fg.Name, "removed")},
					Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
						Name: "config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: legacyName}}},
					}}}}},
				})
			}
			r, c := newReconciler(objects...)
			r.APIReader = c
			if tc.kind == "list-error" {
				r.APIReader = failingListReader{Reader: c}
			}
			if err := r.cleanupLegacyConfigMap(context.Background(), fg, testPITRRender(fg)); err != nil {
				t.Fatal(err)
			}
			var legacy corev1.ConfigMap
			if err := c.Get(context.Background(), types.NamespacedName{Name: legacyName, Namespace: fg.Namespace}, &legacy); err != nil {
				t.Fatalf("legacy ConfigMap was deleted without complete reference proof: %v", err)
			}
		})
	}
}

func TestSyncPodLabelsFailsSafeAndRecovers(t *testing.T) {
	lag0, lagHigh := int64(0), int64(301)
	base := func() *v1beta1.MysqlFailoverGroup {
		fg := newTestFG()
		fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{Name: "reader", ServerID: 103, Role: v1beta1.SiteRoleReadOnly})
		return fg
	}
	healthyStatuses := func() []v1beta1.SiteStatus {
		return []v1beta1.SiteStatus{
			{Name: "dc1", State: v1beta1.SiteStateWritable},
			{Name: "dc2", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
			{Name: "reader", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy, SourceHost: "mysql-lion-dc1-internal.shared-lion.svc.cluster.local", SourceConvergenceState: v1beta1.SourceConvergenceConverged, SecondsBehindSource: &lag0},
		}
	}
	for _, tc := range []struct {
		name          string
		configure     func(*v1beta1.MysqlFailoverGroup)
		wantPrimary   bool
		wantReaderYes bool
	}{
		{name: "empty active", configure: func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.Sites = healthyStatuses() }},
		{name: "non-promotable active", configure: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "reader"
			fg.Status.Sites = healthyStatuses()
			fg.Status.Sites[0].State = v1beta1.SiteStateReadOnly
			fg.Status.Sites[2].State = v1beta1.SiteStateWritable
		}},
		{name: "incomplete status", configure: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "dc1"
			fg.Status.Sites = healthyStatuses()[:2]
		}},
		{name: "source mismatch", configure: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "dc1"
			fg.Status.Sites = healthyStatuses()
			fg.Status.Sites[2].SourceHost = "wrong"
		}, wantPrimary: true},
		{name: "thread failure", configure: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "dc1"
			fg.Status.Sites = healthyStatuses()
			fg.Status.Sites[2].Replication = v1beta1.SiteReplicationBroken
		}, wantPrimary: true},
		{name: "lag failure", configure: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "dc1"
			fg.Status.Sites = healthyStatuses()
			fg.Status.Sites[2].SecondsBehindSource = &lagHigh
		}, wantPrimary: true},
		{name: "healthy recovery", configure: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.ActiveSite = "dc1"
			fg.Status.Sites = healthyStatuses()
		}, wantPrimary: true, wantReaderYes: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := base()
			tc.configure(fg)
			primaryPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "dc1-pod", Namespace: fg.Namespace, Labels: map[string]string{
				labelAppName: "mysql", labelInstance: fg.Name, v1beta1.SiteLabel: "dc1", v1beta1.RoleLabel: "primary", v1beta1.HealthyLabel: v1beta1.LabelValueTrue,
			}}}
			readerPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "reader-pod", Namespace: fg.Namespace, Labels: map[string]string{
				labelAppName: "mysql", labelInstance: fg.Name, v1beta1.SiteLabel: "reader", v1beta1.RoleLabel: "replica", v1beta1.HealthyLabel: v1beta1.LabelValueTrue,
			}}}
			r, c := newReconciler(fg, primaryPod, readerPod)
			if err := r.syncPodLabels(context.Background(), fg); err != nil {
				t.Fatal(err)
			}
			var gotPrimary, gotReader corev1.Pod
			if err := c.Get(context.Background(), types.NamespacedName{Name: primaryPod.Name, Namespace: fg.Namespace}, &gotPrimary); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(context.Background(), types.NamespacedName{Name: readerPod.Name, Namespace: fg.Namespace}, &gotReader); err != nil {
				t.Fatal(err)
			}
			if (gotPrimary.Labels[v1beta1.RoleLabel] == "primary") != tc.wantPrimary {
				t.Fatalf("primary role label = %q, wantPrimary=%t", gotPrimary.Labels[v1beta1.RoleLabel], tc.wantPrimary)
			}
			if (gotReader.Labels[v1beta1.HealthyLabel] == v1beta1.LabelValueTrue) != tc.wantReaderYes {
				t.Fatalf("reader healthy label = %q, wantHealthy=%t", gotReader.Labels[v1beta1.HealthyLabel], tc.wantReaderYes)
			}
		})
	}
}

func TestComputeSpecHash_IncludesCredentialData(t *testing.T) {
	fg := newTestFG()
	site := fg.Spec.Sites[0]
	h1 := ComputeSpecHash(fg, site, "", testPITRRender(fg))

	credData := map[string]map[string][]byte{
		"op-secret": {"username": []byte("admin"), "password": []byte("pass1")},
	}
	key := make([]byte, digestKeyBytes)
	h2 := ComputeSpecHash(fg, site, secretContentDigest(key, credData), testPITRRender(fg))
	if h2 == h1 {
		t.Error("hash should differ when credential data is provided")
	}

	credData2 := map[string]map[string][]byte{
		"op-secret": {"username": []byte("admin"), "password": []byte("pass2")},
	}
	h3 := ComputeSpecHash(fg, site, secretContentDigest(key, credData2), testPITRRender(fg))
	if h3 == h2 {
		t.Error("hash should differ when password changes")
	}
}

func TestReconcileDeployment_UsesStableRelayLogNames(t *testing.T) {
	fg := newTestFG()
	r, c := newReconciler(fg)
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace},
	}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	var d appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Name: "mysql-lion-dc1", Namespace: fg.Namespace}, &d); err != nil {
		t.Fatalf("deployment: %v", err)
	}
	args := strings.Join(d.Spec.Template.Spec.Containers[0].Args, "\n")
	for _, want := range []string{
		"--relay-log=/var/lib/mysql/mysql-relay-bin",
		"--relay-log-index=/var/lib/mysql/mysql-relay-bin.index",
	} {
		if !strings.Contains(args, want) {
			t.Fatalf("mysql args missing %q; args:\n%s", want, args)
		}
	}
}

func TestComputeSpecHash_IncludesPITRProfileStorage(t *testing.T) {
	fg := newTestFG()
	fg.Spec.Backup = &v1beta1.BackupSpec{
		PITR: &v1beta1.PITRSpec{Enabled: true, ProfileName: "nightly"},
		Profiles: []v1beta1.BackupProfile{{
			Name: "nightly",
			Storage: v1beta1.BackupStorage{
				Type: v1beta1.BackupStorageS3,
				S3: &v1beta1.S3Storage{
					Bucket:                "backups",
					Prefix:                "pitr/a",
					Region:                "us-east-1",
					EndpointURL:           "https://s3.example.com",
					CredentialsSecretName: "aws-creds",
				},
			},
		}},
	}
	site := fg.Spec.Sites[0]
	h1 := ComputeSpecHash(fg, site, "", testPITRRender(fg))

	fg2 := fg.DeepCopy()
	fg2.Spec.Backup.Profiles[0].Storage.S3.Prefix = "pitr/b"
	h2 := ComputeSpecHash(fg2, site, "", testPITRRender(fg2))
	if h2 == h1 {
		t.Error("hash should differ when the PITR profile storage prefix changes")
	}

	fg3 := fg.DeepCopy()
	fg3.Spec.Backup.Profiles[0].Storage.S3.CredentialsSecretName = "aws-creds-v2"
	h3 := ComputeSpecHash(fg3, site, "", testPITRRender(fg3))
	if h3 == h1 {
		t.Error("hash should differ when the PITR profile credentials secret changes")
	}
}

func newTestFGWithCredentials() *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Spec.Credentials = v1beta1.CredentialsSpec{
		OperatorSecretName: "mysql-operator-creds",
		AppSecretName:      "mysql-app-creds",
		BackupSecretName:   "mysql-backup-creds",
	}
	return fg
}

func newTestCredentialSecrets() []*corev1.Secret {
	return []*corev1.Secret{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mysql-operator-creds",
				Namespace: "shared-lion",
			},
			Data: map[string][]byte{
				"username":            []byte("bloodraven"),
				"password":            []byte("operator-pass"),
				"MYSQL_ROOT_PASSWORD": []byte("root-pass"),
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mysql-app-creds",
				Namespace: "shared-lion",
			},
			Data: map[string][]byte{
				"username": []byte("app"),
				"password": []byte("app-pass"),
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mysql-backup-creds",
				Namespace: "shared-lion",
			},
			Data: map[string][]byte{
				"username": []byte("backup"),
				"password": []byte("backup-pass"),
			},
		},
	}
}

func TestReconcile_CredentialsMode_CreatesDeployment(t *testing.T) {
	fg := newTestFGWithCredentials()
	objs := []client.Object{fg}
	for _, s := range newTestCredentialSecrets() {
		objs = append(objs, s)
	}
	r, c := newReconciler(objs...)

	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	// First reconcile adds the finalizer.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	// Second reconcile creates resources.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var deploy appsv1.Deployment
	deployNN := types.NamespacedName{Name: "mysql-lion-dc1", Namespace: "shared-lion"}
	if err := c.Get(context.Background(), deployNN, &deploy); err != nil {
		t.Fatalf("get deployment: %v", err)
	}

	// Verify the MySQL container uses individual env vars, not envFrom.
	mysqlContainer := deploy.Spec.Template.Spec.Containers[0]
	if mysqlContainer.Name != "mysql" {
		t.Fatalf("expected mysql container, got %s", mysqlContainer.Name)
	}
	if len(mysqlContainer.EnvFrom) != 0 {
		t.Error("credentials mode should not use envFrom")
	}
	foundRootPw := false
	for _, e := range mysqlContainer.Env {
		if e.Name == "MYSQL_ROOT_PASSWORD" {
			foundRootPw = true
			if e.ValueFrom == nil || e.ValueFrom.SecretKeyRef == nil {
				t.Error("MYSQL_ROOT_PASSWORD should be a secretKeyRef")
			} else if e.ValueFrom.SecretKeyRef.Name != "mysql-operator-creds" {
				t.Errorf("MYSQL_ROOT_PASSWORD should ref operator secret, got %s", e.ValueFrom.SecretKeyRef.Name)
			}
		}
	}
	if !foundRootPw {
		t.Error("expected MYSQL_ROOT_PASSWORD env var in credentials mode")
	}

	// Verify the sidecar reads the operator credentials from the mounted
	// Secret files, never from env.
	sidecar := deploy.Spec.Template.Spec.Containers[1]
	if sidecar.Name != "sidecar" {
		t.Fatalf("expected sidecar container, got %s", sidecar.Name)
	}
	foundCredsDir := false
	for _, e := range sidecar.Env {
		switch e.Name {
		case "MYSQL_CREDS_DIR":
			foundCredsDir = e.Value == "/etc/mysql/creds/operator"
		case "MYSQL_DSN", "MYSQL_USER", "MYSQL_PASSWORD":
			t.Errorf("sidecar should not have %s in credentials mode", e.Name)
		}
	}
	if !foundCredsDir {
		t.Error("expected MYSQL_CREDS_DIR=/etc/mysql/creds/operator in sidecar")
	}
	foundSidecarCredsMount := false
	for _, m := range sidecar.VolumeMounts {
		if m.Name == "creds-operator" && m.MountPath == "/etc/mysql/creds/operator" && m.ReadOnly {
			foundSidecarCredsMount = true
		}
	}
	if !foundSidecarCredsMount {
		t.Error("expected creds-operator mounted read-only into the sidecar")
	}

	// Verify credential volumes exist.
	foundCredsOperator := false
	foundInitUsers := false
	for _, v := range deploy.Spec.Template.Spec.Volumes {
		if v.Name == "creds-operator" {
			foundCredsOperator = true
		}
		if v.Name == "init-users" {
			foundInitUsers = true
		}
	}
	if !foundCredsOperator {
		t.Error("expected creds-operator volume")
	}
	if !foundInitUsers {
		t.Error("expected init-users volume")
	}
}

func TestReconcile_CredentialsMode_PreStopKeepsPasswordOffArgv(t *testing.T) {
	fg := newTestFGWithCredentials()
	objs := []client.Object{fg}
	for _, s := range newTestCredentialSecrets() {
		objs = append(objs, s)
	}
	r, c := newReconciler(objs...)
	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}
	for i := 0; i < 2; i++ {
		if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
			t.Fatalf("reconcile failed: %v", err)
		}
	}
	var deploy appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Name: "mysql-lion-dc1", Namespace: "shared-lion"}, &deploy); err != nil {
		t.Fatalf("get deployment: %v", err)
	}
	mysqlContainer := deploy.Spec.Template.Spec.Containers[0]
	if mysqlContainer.Lifecycle == nil || mysqlContainer.Lifecycle.PreStop == nil || mysqlContainer.Lifecycle.PreStop.Exec == nil {
		t.Fatal("expected credentials-mode preStop exec hook")
	}
	preStop := strings.Join(mysqlContainer.Lifecycle.PreStop.Exec.Command, " ")
	if strings.Contains(preStop, " -p") || !strings.Contains(preStop, "MYSQL_PWD=") {
		t.Errorf("preStop must pass the password via MYSQL_PWD, not argv: %s", preStop)
	}
}

func TestReconcile_CredentialsMode_CreatesInitUsersConfigMap(t *testing.T) {
	fg := newTestFGWithCredentials()
	objs := []client.Object{fg}
	for _, s := range newTestCredentialSecrets() {
		objs = append(objs, s)
	}
	r, c := newReconciler(objs...)

	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	// First reconcile adds finalizer, second creates resources.
	r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var cm corev1.ConfigMap
	cmNN := types.NamespacedName{Name: "mysql-lion-init-users", Namespace: "shared-lion"}
	if err := c.Get(context.Background(), cmNN, &cm); err != nil {
		t.Fatalf("get init-users configmap: %v", err)
	}

	script, ok := cm.Data["01-bloodraven-users.sh"]
	if !ok {
		t.Fatal("missing init script key")
	}
	if !strings.Contains(script, "create_user_with_grants operator") {
		t.Error("init script should create operator user")
	}
	if !strings.Contains(script, "create_user_with_grants app") {
		t.Error("init script should create app user")
	}
	if !strings.Contains(script, "create_user_with_grants backup") {
		t.Error("init script should create backup user")
	}
}

func TestSecretToFailoverGroup_CredentialsMode(t *testing.T) {
	fg := newTestFGWithCredentials()
	objs := []client.Object{fg}
	for _, s := range newTestCredentialSecrets() {
		objs = append(objs, s)
	}
	r, _ := newReconciler(objs...)

	tests := []struct {
		secretName string
		wantMatch  bool
	}{
		{"mysql-operator-creds", true},
		{"mysql-app-creds", true},
		{"mysql-backup-creds", true},
		{"unrelated-secret", false},
	}

	for _, tt := range tests {
		t.Run(tt.secretName, func(t *testing.T) {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      tt.secretName,
					Namespace: "shared-lion",
				},
			}
			requests := r.secretToFailoverGroup(context.Background(), secret)
			if tt.wantMatch && len(requests) == 0 {
				t.Error("expected match")
			}
			if !tt.wantMatch && len(requests) > 0 {
				t.Error("expected no match")
			}
		})
	}
}

func TestBuildSiteDSNFromCreds(t *testing.T) {
	fg := newTestFG()
	dsn := buildSiteDSNFromCreds("myuser", "mypass", fg, fg.Spec.Sites[0], "")
	if !strings.Contains(dsn, "myuser:mypass@") {
		t.Errorf("DSN should contain credentials: %s", dsn)
	}
	if !strings.Contains(dsn, "mysql-lion-dc1-internal.shared-lion.svc.cluster.local") {
		t.Errorf("DSN should contain site host: %s", dsn)
	}
	dsn = buildSiteDSNFromCreds("myuser", "mypass", fg, fg.Spec.Sites[0], "bloodraven-test-tls")
	if !strings.Contains(dsn, "tls=bloodraven-test-tls") {
		t.Errorf("DSN should contain TLS config name: %s", dsn)
	}
}

// TestReconcile_DefersDeploymentUpdateWhenManagerRunning verifies that when a
// topology manager is registered for a CR, the reconciler skips per-site
// Deployment updates so the ordered update path can pick them up via
// checkSpecDrift. This prevents the "both Deployments restart simultaneously"
// race that causes a TOTAL LOSS window during rolling updates.
func TestReconcile_DefersDeploymentUpdateWhenManagerRunning(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	r, c := newReconciler(fg)
	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	// Initial reconcile creates Deployments via the fast path (no manager).
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}

	captureSite := func(site string) (string, string) {
		t.Helper()
		var d appsv1.Deployment
		if err := c.Get(ctx, types.NamespacedName{Name: "mysql-lion-" + site, Namespace: "shared-lion"}, &d); err != nil {
			t.Fatalf("get deployment %s: %v", site, err)
		}
		if len(d.Spec.Template.Spec.Containers) == 0 {
			t.Fatalf("deployment %s has no containers", site)
		}
		return d.Annotations[v1beta1.SpecHashAnnotation], d.Spec.Template.Spec.Containers[0].Image
	}

	hashDC1Before, imgDC1Before := captureSite("dc1")
	hashDC2Before, imgDC2Before := captureSite("dc2")
	if hashDC1Before == "" || hashDC2Before == "" {
		t.Fatal("expected initial spec hash on Deployment annotations")
	}

	// Wire a runner with a registered manager.
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := &TopologyManagerRunner{
		client:   c,
		logger:   discardLog,
		managers: make(map[types.NamespacedName]*managedTopology),
	}
	site0 := &mockMySQL{readOnly: false}
	site1 := &mockMySQL{readOnly: true}
	fc := NewFailoverController(discardLog)
	cfg := testTopologyConfig()
	tm := NewTopologyManager(cfg, []internalmysql.Checker{site0, site1}, fc, nil, nil, BootstrapConfig{},
		newMockTainter(), platform.NewHub(discardLog), &mockDNS{}, discardLog)
	runner.managers[nn] = &managedTopology{tm: tm, cancel: func() {}}
	r.Runner = runner

	// Mutate spec to trigger drift.
	var fresh v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fresh); err != nil {
		t.Fatalf("get CR for mutation: %v", err)
	}
	fresh.Spec.Image = "mysql:9.7.1"
	if err := c.Update(ctx, &fresh); err != nil {
		t.Fatalf("update CR: %v", err)
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}

	// Both Deployments must be untouched by the reconciler.
	if h, img := captureSite("dc1"); h != hashDC1Before || img != imgDC1Before {
		t.Errorf("dc1 deployment was modified: hash %s->%s, image %s->%s",
			hashDC1Before, h, imgDC1Before, img)
	}
	if h, img := captureSite("dc2"); h != hashDC2Before || img != imgDC2Before {
		t.Errorf("dc2 deployment was modified: hash %s->%s, image %s->%s",
			hashDC2Before, h, imgDC2Before, img)
	}

	// checkSpecDrift must surface both sites to the topology manager.
	runner.checkSpecDrift(ctx, &fresh, tm)
	tm.mu.RLock()
	drift := append([]string(nil), tm.specDriftSites...)
	tm.mu.RUnlock()
	if len(drift) != 2 {
		t.Fatalf("expected 2 drift sites, got %d: %v", len(drift), drift)
	}
	gotDC1, gotDC2 := false, false
	for _, s := range drift {
		switch s {
		case "dc1":
			gotDC1 = true
		case "dc2":
			gotDC2 = true
		}
	}
	if !gotDC1 || !gotDC2 {
		t.Errorf("expected drift sites [dc1, dc2], got %v", drift)
	}
}

// TestReconcile_DefersExistingDeploymentWhenRunnerUnavailable verifies the
// fail-safe behavior does not depend on manager wiring.
func TestReconcile_DefersExistingDeploymentWhenRunnerUnavailable(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	r, c := newReconciler(fg)
	nn := types.NamespacedName{Name: "lion", Namespace: "shared-lion"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}

	var fresh v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fresh); err != nil {
		t.Fatalf("get CR for mutation: %v", err)
	}
	fresh.Spec.Image = "mysql:9.7.1"
	if err := c.Update(ctx, &fresh); err != nil {
		t.Fatalf("update CR: %v", err)
	}

	// No runner and no manager must still not permit a bulk existing update.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}

	var d appsv1.Deployment
	if err := c.Get(ctx, types.NamespacedName{Name: "mysql-lion-dc1", Namespace: "shared-lion"}, &d); err != nil {
		t.Fatalf("get deployment: %v", err)
	}
	if d.Spec.Template.Spec.Containers[0].Image == "mysql:9.7.1" {
		t.Errorf("existing deployment was updated outside the ordered path")
	}
}

func TestReconcile_RecreateUpdatesExistingDeployments(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.Spec.UpdateStrategy = v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreate}
	r, c := newReconciler(fg)
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	var fresh v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fresh); err != nil {
		t.Fatalf("get failover group: %v", err)
	}
	fresh.Spec.Image = "mysql:9.7.1"
	if err := c.Update(ctx, &fresh); err != nil {
		t.Fatalf("update failover group: %v", err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile recreate update: %v", err)
	}

	for _, site := range []string{"dc1", "dc2"} {
		var deployment appsv1.Deployment
		if err := c.Get(ctx, types.NamespacedName{
			Name: resourceName(fg.Name, site), Namespace: fg.Namespace,
		}, &deployment); err != nil {
			t.Fatalf("get deployment %s: %v", site, err)
		}
		if got := deployment.Spec.Template.Spec.Containers[0].Image; got != "mysql:9.7.1" {
			t.Errorf("deployment %s image = %q, want recreated image", site, got)
		}
	}
}

func TestCheckSpecDrift_RecreateClearsOrderedDrift(t *testing.T) {
	fg := newTestFG()
	fg.Spec.UpdateStrategy = v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreate}
	logger := testLogger()
	tm := NewTopologyManager(testTopologyConfig(), []internalmysql.Checker{
		&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true},
	}, NewFailoverController(logger), nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger)
	tm.SetSpecDriftSites([]string{"dc1", "dc2"})

	runner := &TopologyManagerRunner{logger: logger}
	runner.checkSpecDrift(context.Background(), fg, tm)

	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if len(tm.specDriftSites) != 0 {
		t.Fatalf("Recreate left ordered drift queued: %v", tm.specDriftSites)
	}
}

func TestReconcile_StartupDefersExistingDeploymentsBeforeManagerRegistration(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	r, c := newReconciler(fg)
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatal(err)
	}

	// The runner is wired as it is in production, but startup synchronization
	// has not registered this group's manager yet.
	r.Runner = &TopologyManagerRunner{managers: make(map[types.NamespacedName]*managedTopology)}
	var fresh v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fresh); err != nil {
		t.Fatal(err)
	}
	fresh.Spec.Image = "mysql:startup-drift"
	fresh.Spec.Sites = append(fresh.Spec.Sites, v1beta1.SiteSpec{
		Name: "reader", ServerID: 103, Role: v1beta1.SiteRoleReadOnly,
		Storage: v1beta1.StorageSpec{StorageClassName: "local-reader", Size: "10Gi"},
	})
	if err := c.Update(ctx, &fresh); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatal(err)
	}
	for _, site := range []string{"dc1", "dc2"} {
		var deployment appsv1.Deployment
		if err := c.Get(ctx, types.NamespacedName{Name: resourceName(fg.Name, site), Namespace: fg.Namespace}, &deployment); err != nil {
			t.Fatal(err)
		}
		if got := deployment.Spec.Template.Spec.Containers[0].Image; got == "mysql:startup-drift" {
			t.Fatalf("existing deployment %s was patched before ordered updater registration", site)
		}
	}
	var reader appsv1.Deployment
	if err := c.Get(ctx, types.NamespacedName{Name: resourceName(fg.Name, "reader"), Namespace: fg.Namespace}, &reader); err != nil {
		t.Fatalf("genuinely missing reader deployment was not created: %v", err)
	}
}

func TestReconcile_HashlessLegacyDeploymentsQueueOrderedDrift(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	objects := []client.Object{fg}
	for _, site := range fg.Spec.Sites {
		objects = append(objects, &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name: resourceName(fg.Name, site.Name), Namespace: fg.Namespace,
				Labels: commonLabels(fg.Name, site.Name),
			},
			Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "mysql", Image: "mysql:legacy"}},
			}}},
		})
	}
	r, c := newReconciler(objects...)
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatal(err)
	}

	// Bulk reconciliation must leave both hashless legacy Deployments untouched.
	for _, site := range fg.Spec.Sites {
		var deployment appsv1.Deployment
		if err := c.Get(ctx, types.NamespacedName{Name: resourceName(fg.Name, site.Name), Namespace: fg.Namespace}, &deployment); err != nil {
			t.Fatal(err)
		}
		if got := deployment.Annotations[v1beta1.SpecHashAnnotation]; got != "" {
			t.Fatalf("hashless deployment %s was bulk-patched with hash %q", site.Name, got)
		}
		if got := deployment.Spec.Template.Spec.Containers[0].Image; got != "mysql:legacy" {
			t.Fatalf("legacy deployment %s was bulk-patched to %q", site.Name, got)
		}
	}

	logger := testLogger()
	runner := &TopologyManagerRunner{client: c, logger: logger, managers: make(map[types.NamespacedName]*managedTopology)}
	tm := NewTopologyManager(testTopologyConfig(), []internalmysql.Checker{
		&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true},
	}, NewFailoverController(logger), nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger)
	runner.checkSpecDrift(ctx, fg, tm)
	tm.mu.RLock()
	drift := append([]string(nil), tm.specDriftSites...)
	tm.mu.RUnlock()
	if strings.Join(drift, ",") != "dc1,dc2" {
		t.Fatalf("hashless existing deployments queued drift %v, want [dc1 dc2]", drift)
	}
}

type failingListReader struct {
	client.Reader
}

func (r failingListReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("list failed")
}

// TestWaitForDeploymentRollout_ReadyReturnsImmediately verifies the wait
// returns without error when the Deployment's status already matches "rolled
// out" (ObservedGeneration caught up, desired replicas updated and available).
func TestWaitForDeploymentRollout_ReadyReturnsImmediately(t *testing.T) {
	replicas := int32(1)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "mysql-lion-dc1",
			Namespace:  "shared-lion",
			Generation: 3,
		},
		Spec: appsv1.DeploymentSpec{Replicas: &replicas},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 3,
			Replicas:           1,
			UpdatedReplicas:    1,
			AvailableReplicas:  1,
		},
	}
	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(dep).Build()
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: scheme}

	nn := types.NamespacedName{Namespace: "shared-lion", Name: "mysql-lion-dc1"}
	start := time.Now()
	if err := r.waitForDeploymentRollout(context.Background(), nn, 5*time.Second); err != nil {
		t.Fatalf("waitForDeploymentRollout should return nil when rollout is complete: %v", err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("waitForDeploymentRollout should return immediately when ready, took %v", d)
	}
}

// TestWaitForDeploymentRollout_StaleGenerationTimesOut verifies the wait
// does not falsely succeed when the Deployment controller hasn't yet observed
// the latest generation — this is the shape that causes the rolling-update
// race (old pod serves the Service while the new pod is still starting).
func TestWaitForDeploymentRollout_StaleGenerationTimesOut(t *testing.T) {
	replicas := int32(1)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "mysql-lion-dc1",
			Namespace:  "shared-lion",
			Generation: 3,
		},
		Spec: appsv1.DeploymentSpec{Replicas: &replicas},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 2,
			Replicas:           1,
			UpdatedReplicas:    0,
			AvailableReplicas:  0,
		},
	}
	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(dep).Build()
	r := &MysqlFailoverGroupReconciler{
		Client:              c,
		Scheme:              scheme,
		rolloutPollInterval: 10 * time.Millisecond,
	}

	nn := types.NamespacedName{Namespace: "shared-lion", Name: "mysql-lion-dc1"}
	err := r.waitForDeploymentRollout(context.Background(), nn, 100*time.Millisecond)
	if err == nil {
		t.Fatal("waitForDeploymentRollout should time out when rollout incomplete")
	}
	if !strings.Contains(err.Error(), "timeout") {
		t.Errorf("expected timeout error, got: %v", err)
	}
}

// TestWaitForDeploymentRollout_UpdatedButNotAvailable verifies a Deployment
// whose new ReplicaSet has been created but whose pods aren't Ready yet (i.e.
// MySQL is still starting up) does NOT count as a complete rollout. Letting
// this satisfy the wait would recreate the bug where the ordered update
// proceeds to failover against a half-started pod.
func TestWaitForDeploymentRollout_UpdatedButNotAvailable(t *testing.T) {
	replicas := int32(1)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "mysql-lion-dc1",
			Namespace:  "shared-lion",
			Generation: 1,
		},
		Spec: appsv1.DeploymentSpec{Replicas: &replicas},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 1,
			Replicas:           1,
			UpdatedReplicas:    1,
			AvailableReplicas:  0,
		},
	}
	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(dep).Build()
	r := &MysqlFailoverGroupReconciler{
		Client:              c,
		Scheme:              scheme,
		rolloutPollInterval: 10 * time.Millisecond,
	}

	nn := types.NamespacedName{Namespace: "shared-lion", Name: "mysql-lion-dc1"}
	if err := r.waitForDeploymentRollout(context.Background(), nn, 100*time.Millisecond); err == nil {
		t.Fatal("waitForDeploymentRollout must not return nil while AvailableReplicas < desired")
	}
}

// Pod role labels route the primary and replica Services, so a failing
// backup step must not keep them from syncing. The schedule trigger RBAC
// step fails persistently here; the primary pod must still be relabeled.
func TestReconcile_SyncsPodLabelsBeforeBackupSchedules(t *testing.T) {
	fg := newTestFG()
	fg.Spec.Backup = &v1beta1.BackupSpec{
		Profiles: []v1beta1.BackupProfile{{
			Name: "nightly",
			Storage: v1beta1.BackupStorage{
				Type: v1beta1.BackupStoragePVC,
				PVC:  &v1beta1.PVCStorage{Provisioned: &v1beta1.ProvisionedVolumeSpec{StorageClassName: new("fast"), Size: "50Gi"}},
			},
		}},
		Schedules: []v1beta1.BackupSchedule{{Name: "nightly", ProfileName: "nightly", Schedule: "0 2 * * *"}},
	}
	fg.Status.ActiveSite = "dc1"
	fg.Status.Sites = []v1beta1.SiteStatus{
		{Name: "dc1", State: v1beta1.SiteStateWritable},
		{Name: "dc2", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "dc1-pod", Namespace: fg.Namespace, Labels: map[string]string{
		labelAppName: "mysql", labelInstance: fg.Name, v1beta1.SiteLabel: "dc1", v1beta1.RoleLabel: "replica",
	}}}
	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(newTestSecret(), fg, pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*rbacv1.Role); ok {
					return errors.New("injected role create failure")
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).Build()
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(100)}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}})
	if err == nil || !strings.Contains(err.Error(), "schedule trigger rbac") {
		t.Fatalf("Reconcile error = %v, want the injected schedule trigger RBAC failure", err)
	}
	var got corev1.Pod
	if err := c.Get(context.Background(), types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Labels[v1beta1.RoleLabel] != "primary" {
		t.Fatalf("active site pod role label = %q, want primary despite the backup step failing", got.Labels[v1beta1.RoleLabel])
	}
}
