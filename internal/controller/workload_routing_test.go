package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func workloadRoutingTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	if err := v1beta1.AddToScheme(s); err != nil {
		t.Fatalf("add v1beta1: %v", err)
	}
	return s
}

func workloadRoutingFG(enabled bool, active string, namespaces []string) *v1beta1.MysqlFailoverGroup {
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "main",
			Namespace: "bloodraven",
		},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Sites: []v1beta1.SiteSpec{
				{Name: "dc1", Role: v1beta1.SiteRolePrimaryCandidate},
				{Name: "dc2", Role: v1beta1.SiteRolePrimaryCandidate},
			},
		},
		Status: v1beta1.MysqlFailoverGroupStatus{
			ActiveSite: active,
			Sites: []v1beta1.SiteStatus{
				{Name: "dc1", State: v1beta1.SiteStateReadOnly},
				{Name: "dc2", State: v1beta1.SiteStateReadOnly},
			},
		},
	}
	for i := range fg.Status.Sites {
		if fg.Status.Sites[i].Name == active {
			fg.Status.Sites[i].State = v1beta1.SiteStateWritable
		}
	}
	if enabled {
		fg.Spec.WorkloadRouting = &v1beta1.WorkloadRoutingSpec{
			Enabled:    true,
			Namespaces: namespaces,
		}
	}
	return fg
}

func workloadAppPod(ns, name, site, role string) *corev1.Pod {
	lbls := map[string]string{
		v1beta1.WorkloadGroupLabel:          "main",
		v1beta1.WorkloadGroupNamespaceLabel: "bloodraven",
		v1beta1.SiteLabel:                   site,
	}
	if role != "" {
		lbls[v1beta1.WorkloadRoleLabel] = role
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    lbls,
		},
	}
}

func TestSyncWorkloadPodLabels_DisabledIsNoOp(t *testing.T) {
	pod := workloadAppPod("tenant-acme", "acme-web-dc1", "dc1", "")
	cl := fake.NewClientBuilder().WithScheme(workloadRoutingTestScheme(t)).WithObjects(pod).Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(false, "dc1", nil)); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}
	var got corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "acme-web-dc1"}, &got); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got.Labels[v1beta1.WorkloadRoleLabel] != "" {
		t.Fatalf("workload-role = %q when disabled, want empty", got.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestSyncWorkloadPodLabels_DemotesStandbyBeforePromotingActive(t *testing.T) {
	p1 := workloadAppPod("tenant-acme", "acme-web-dc1", "dc1", v1beta1.WorkloadRoleActive)
	p2 := workloadAppPod("tenant-acme", "acme-web-dc2", "dc2", v1beta1.WorkloadRoleStandby)

	var patchOrder []string
	cl := fake.NewClientBuilder().
		WithScheme(workloadRoutingTestScheme(t)).
		WithObjects(p1, p2).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if pod, ok := obj.(*corev1.Pod); ok {
					patchOrder = append(patchOrder, pod.Name+"="+pod.Labels[v1beta1.WorkloadRoleLabel])
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	// Switch active site from dc1 to dc2.
	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(true, "dc2", nil)); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}
	if len(patchOrder) != 2 || patchOrder[0] != "acme-web-dc1=standby" || patchOrder[1] != "acme-web-dc2=active" {
		t.Fatalf("patch order = %v, want [acme-web-dc1=standby acme-web-dc2=active]", patchOrder)
	}
}

func TestSyncWorkloadPodLabels_FencingStripsActiveAndNamespacesFilter(t *testing.T) {
	pAllowed := workloadAppPod("tenant-acme", "acme-web-dc1", "dc1", v1beta1.WorkloadRoleActive)
	pIgnored := workloadAppPod("tenant-other", "other-web-dc1", "dc1", "")
	cl := fake.NewClientBuilder().
		WithScheme(workloadRoutingTestScheme(t)).
		WithObjects(pAllowed, pIgnored).
		Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	// Planned failover fencing dc1 must demote tenant-acme's dc1 pod while
	// leaving tenant-other untouched due to the namespace allowlist.
	fg := workloadRoutingFG(true, "dc1", []string{"tenant-acme"})
	fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{
		RunID:      "run-1",
		SourceSite: "dc1",
		TargetSite: "dc2",
		Phase:      v1beta1.PlannedFailoverPhaseDraining,
	}
	if err := r.syncWorkloadPodLabels(context.Background(), fg); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}

	var gotAllowed, gotIgnored corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "acme-web-dc1"}, &gotAllowed); err != nil {
		t.Fatalf("get allowed pod: %v", err)
	}
	if gotAllowed.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleStandby {
		t.Fatalf("fenced dc1 pod workload-role = %q, want standby", gotAllowed.Labels[v1beta1.WorkloadRoleLabel])
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-other", Name: "other-web-dc1"}, &gotIgnored); err != nil {
		t.Fatalf("get ignored pod: %v", err)
	}
	if gotIgnored.Labels[v1beta1.WorkloadRoleLabel] != "" {
		t.Fatalf("unlisted namespace pod workload-role = %q, want empty", gotIgnored.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestWorkloadPodWatchPredicateAndMapper(t *testing.T) {
	pred := workloadPodPredicate()
	optedIn := workloadAppPod("tenant-acme", "acme-web-dc1", "dc1", "")
	plain := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "plain", Namespace: "tenant-acme"}}

	if !pred.Create(event.CreateEvent{Object: optedIn}) {
		t.Fatal("predicate rejected opted-in pod create")
	}
	if pred.Create(event.CreateEvent{Object: plain}) {
		t.Fatal("predicate accepted plain pod create")
	}

	// Unchanged routing labels on update must not enqueue.
	optedInCopy := optedIn.DeepCopy()
	optedInCopy.Status.Phase = corev1.PodRunning
	if pred.Update(event.UpdateEvent{ObjectOld: optedIn, ObjectNew: optedInCopy}) {
		t.Fatal("predicate accepted pod update with unchanged routing labels")
	}

	// Clearing workload-role label on update must enqueue so Bloodraven restores it.
	relabelled := optedIn.DeepCopy()
	relabelled.Labels[v1beta1.WorkloadRoleLabel] = v1beta1.WorkloadRoleActive
	if !pred.Update(event.UpdateEvent{ObjectOld: optedIn, ObjectNew: relabelled}) {
		t.Fatal("predicate rejected pod update with changed workload-role label")
	}

	r := &MysqlFailoverGroupReconciler{}
	reqs := r.mapWorkloadPodToGroup(context.Background(), optedIn)
	if len(reqs) != 1 || reqs[0].Namespace != "bloodraven" || reqs[0].Name != "main" {
		t.Fatalf("mapped requests = %+v, want [{bloodraven/main}]", reqs)
	}
}
