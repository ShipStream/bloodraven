package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
			UID:       types.UID("uid-" + ns + "-" + name),
			Labels:    lbls,
		},
	}
}

func TestSyncWorkloadPodLabels_DisabledIsNoOpAndStripsStaleActive(t *testing.T) {
	unlabeled := workloadAppPod("tenant-acme", "acme-web-dc1", "dc1", "")
	staleActive := workloadAppPod("tenant-acme", "acme-web-dc2", "dc2", v1beta1.WorkloadRoleActive)
	cl := fake.NewClientBuilder().WithScheme(workloadRoutingTestScheme(t)).WithObjects(unlabeled, staleActive).Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(false, "dc1", nil)); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}
	var gotUnlabeled, gotStale corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "acme-web-dc1"}, &gotUnlabeled); err != nil {
		t.Fatalf("get unlabeled pod: %v", err)
	}
	if gotUnlabeled.Labels[v1beta1.WorkloadRoleLabel] != "" {
		t.Fatalf("unlabeled pod workload-role = %q when disabled, want empty", gotUnlabeled.Labels[v1beta1.WorkloadRoleLabel])
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "acme-web-dc2"}, &gotStale); err != nil {
		t.Fatalf("get stale pod: %v", err)
	}
	if _, exists := gotStale.Labels[v1beta1.WorkloadRoleLabel]; exists {
		t.Fatalf("stale active pod still has workload-role=%q after disabling workloadRouting, want removed", gotStale.Labels[v1beta1.WorkloadRoleLabel])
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
	pRemovedNSStale := workloadAppPod("tenant-removed", "removed-web-dc1", "dc1", v1beta1.WorkloadRoleActive)
	cl := fake.NewClientBuilder().
		WithScheme(workloadRoutingTestScheme(t)).
		WithObjects(pAllowed, pIgnored, pRemovedNSStale).
		Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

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

	var gotAllowed, gotIgnored, gotRemoved corev1.Pod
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
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-removed", Name: "removed-web-dc1"}, &gotRemoved); err != nil {
		t.Fatalf("get removed-ns pod: %v", err)
	}
	if _, exists := gotRemoved.Labels[v1beta1.WorkloadRoleLabel]; exists {
		t.Fatalf("pod in narrowed-out namespace kept workload-role=%q, want stripped", gotRemoved.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestSyncWorkloadPodLabels_NotFoundIgnoredAndPartialFailureIsolatesTenants(t *testing.T) {
	// Vanished pod during demotion must not block promoting incoming site.
	pVanished := workloadAppPod("tenant-a", "a-dc1", "dc1", v1beta1.WorkloadRoleActive)
	pGoodIn := workloadAppPod("tenant-b", "b-dc2", "dc2", v1beta1.WorkloadRoleStandby)
	pBadIn := workloadAppPod("tenant-a", "a-dc2", "dc2", v1beta1.WorkloadRoleStandby)

	cl := fake.NewClientBuilder().
		WithScheme(workloadRoutingTestScheme(t)).
		WithObjects(pVanished, pGoodIn, pBadIn).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				switch obj.GetName() {
				case "a-dc1":
					return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, obj.GetName())
				case "a-dc2":
					return errors.New("webhook refused tenant-a pod")
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	// Best-effort wrapper must return a bounded retry duration (not abort)
	// while tenant-b still gets promoted despite tenant-a's error.
	requeue := r.syncWorkloadPodLabelsBestEffort(context.Background(), workloadRoutingFG(true, "dc2", nil), false)
	if requeue != workloadRoutingRetryInterval {
		t.Fatalf("best-effort requeue = %v, want %v", requeue, workloadRoutingRetryInterval)
	}
	var gotGood corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-b", Name: "b-dc2"}, &gotGood); err != nil {
		t.Fatalf("get tenant-b pod: %v", err)
	}
	if gotGood.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleActive {
		t.Fatalf("tenant-b pod workload-role = %q, want active despite tenant-a failure", gotGood.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestSyncWorkloadPodLabels_DemotionFailureWithholdsPromotion(t *testing.T) {
	pOutBad := workloadAppPod("tenant-a", "a-dc1", "dc1", v1beta1.WorkloadRoleActive)
	pOutGood := workloadAppPod("tenant-b", "b-dc1", "dc1", v1beta1.WorkloadRoleActive)
	pIn := workloadAppPod("tenant-b", "b-dc2", "dc2", v1beta1.WorkloadRoleStandby)

	cl := fake.NewClientBuilder().
		WithScheme(workloadRoutingTestScheme(t)).
		WithObjects(pOutBad, pOutGood, pIn).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if obj.GetName() == "a-dc1" {
					return errors.New("admission denied")
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(true, "dc2", nil)); err == nil {
		t.Fatal("expected error when demotion fails")
	}

	var gotOutGood, gotIn corev1.Pod
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-b", Name: "b-dc1"}, &gotOutGood)
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-b", Name: "b-dc2"}, &gotIn)
	if gotOutGood.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleStandby {
		t.Fatalf("independent outgoing pod b-dc1 = %q, want standby", gotOutGood.Labels[v1beta1.WorkloadRoleLabel])
	}
	if gotIn.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleStandby {
		t.Fatalf("incoming pod b-dc2 = %q, want standby while outgoing demotion failed", gotIn.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestSyncWorkloadPodLabels_TerminatingActivePodDemotedNeverPromoted(t *testing.T) {
	now := metav1.Now()
	pOutTerm := workloadAppPod("tenant-acme", "web-dc1", "dc1", v1beta1.WorkloadRoleActive)
	pOutTerm.DeletionTimestamp = &now
	pOutTerm.Finalizers = []string{"test/hold"}
	pInTerm := workloadAppPod("tenant-acme", "web-dc2", "dc2", v1beta1.WorkloadRoleStandby)
	pInTerm.DeletionTimestamp = &now
	pInTerm.Finalizers = []string{"test/hold"}

	cl := fake.NewClientBuilder().WithScheme(workloadRoutingTestScheme(t)).WithObjects(pOutTerm, pInTerm).Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(true, "dc2", nil)); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}
	var gotOut, gotIn corev1.Pod
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "web-dc1"}, &gotOut)
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "web-dc2"}, &gotIn)
	if gotOut.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleStandby {
		t.Fatalf("terminating outgoing pod = %q, want standby", gotOut.Labels[v1beta1.WorkloadRoleLabel])
	}
	if gotIn.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleStandby {
		t.Fatalf("terminating incoming pod = %q, want standby (must not promote terminating pod)", gotIn.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestSyncWorkloadPodLabels_ConflictReevaluatesLabels(t *testing.T) {
	pod := workloadAppPod("tenant-acme", "web-dc2", "dc2", v1beta1.WorkloadRoleStandby)
	var firstConflict atomic.Bool
	cl := fake.NewClientBuilder().
		WithScheme(workloadRoutingTestScheme(t)).
		WithObjects(pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if !firstConflict.Swap(true) {
					// Simulate concurrent relabeling of pod to another group before patch lands.
					var live corev1.Pod
					_ = c.Get(ctx, client.ObjectKeyFromObject(obj), &live)
					live.Labels[v1beta1.WorkloadGroupLabel] = "other-group"
					_ = c.Update(ctx, &live)
					return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New("rv mismatch"))
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(true, "dc2", nil)); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}
	var got corev1.Pod
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "web-dc2"}, &got)
	if got.Labels[v1beta1.WorkloadRoleLabel] != v1beta1.WorkloadRoleStandby {
		t.Fatalf("reassigned pod received stale workload-role=%q, want standby", got.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestSyncWorkloadPodLabels_StripsOptOutLabelsAndDeletion(t *testing.T) {
	pNoSite := workloadAppPod("tenant-acme", "no-site", "dc1", v1beta1.WorkloadRoleActive)
	delete(pNoSite.Labels, v1beta1.SiteLabel)
	pOrphan := workloadAppPod("tenant-acme", "orphan", "dc1", v1beta1.WorkloadRoleActive)
	delete(pOrphan.Labels, v1beta1.WorkloadGroupLabel)

	cl := fake.NewClientBuilder().WithScheme(workloadRoutingTestScheme(t)).WithObjects(pNoSite, pOrphan).Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	if err := r.syncWorkloadPodLabels(context.Background(), workloadRoutingFG(true, "dc1", nil)); err != nil {
		t.Fatalf("syncWorkloadPodLabels: %v", err)
	}
	for _, name := range []string{"no-site", "orphan"} {
		var got corev1.Pod
		_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: name}, &got)
		if _, exists := got.Labels[v1beta1.WorkloadRoleLabel]; exists {
			t.Fatalf("pod %s still has workload-role=%q, want stripped", name, got.Labels[v1beta1.WorkloadRoleLabel])
		}
	}

	// Group deletion strips remaining active pods.
	pLive := workloadAppPod("tenant-acme", "live-dc1", "dc1", v1beta1.WorkloadRoleActive)
	_ = cl.Create(context.Background(), pLive)
	r.cleanupWorkloadPodLabelsOnDelete(context.Background(), workloadRoutingFG(true, "dc1", nil))
	var gotLive corev1.Pod
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-acme", Name: "live-dc1"}, &gotLive)
	if _, exists := gotLive.Labels[v1beta1.WorkloadRoleLabel]; exists {
		t.Fatalf("deleted group left pod workload-role=%q, want stripped", gotLive.Labels[v1beta1.WorkloadRoleLabel])
	}
}

func TestWorkloadRoutingActiveSite_PublishingSourceLeftFencedAndCloningReader(t *testing.T) {
	// Publishing must keep the fenced source excluded until status.activeSite moves to target.
	fgPub := workloadRoutingFG(true, "dc1", nil)
	fgPub.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{
		RunID:      "run-pub",
		SourceSite: "dc1",
		TargetSite: "dc2",
		Phase:      v1beta1.PlannedFailoverPhasePublishing,
	}
	if got := workloadRoutingActiveSite(fgPub, ""); got != "" {
		t.Fatalf("Publishing with stale activeSite=dc1 returned %q, want empty", got)
	}
	fgPub.Status.ActiveSite = "dc2"
	fgPub.Status.Sites[0].State = v1beta1.SiteStateReadOnly
	fgPub.Status.Sites[1].State = v1beta1.SiteStateWritable
	if got := workloadRoutingActiveSite(fgPub, ""); got != "dc2" {
		t.Fatalf("Publishing with updated activeSite=dc2 returned %q, want dc2", got)
	}

	// Terminal marker SourceLeftFenced must keep stale source excluded.
	fgMarked := workloadRoutingFG(true, "dc1", nil)
	fgMarked.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{
		RunID:      "run-stall",
		SourceSite: "dc1",
		TargetSite: "dc2",
		Phase:      v1beta1.PlannedFailoverPhaseDraining,
	}
	fgMarked.Annotations = map[string]string{
		v1beta1.PlannedFailoverTerminalAnnotation: (TerminalMarker{
			RunID:   "run-stall",
			Outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced,
			Reason:  v1beta1.PlannedFailoverReasonStatusStalled,
		}).String(),
	}
	if got := workloadRoutingActiveSite(fgMarked, ""); got != "" {
		t.Fatalf("SourceLeftFenced terminal marker with stale activeSite=dc1 returned %q, want empty", got)
	}

	// A cloning ReadOnly reader transiently answering Writable must not drop activeSite.
	fgClone := workloadRoutingFG(true, "dc1", nil)
	fgClone.Spec.Sites = append(fgClone.Spec.Sites, v1beta1.SiteSpec{Name: "ro1", Role: v1beta1.SiteRoleReadOnly})
	fgClone.Status.Sites = append(fgClone.Status.Sites, v1beta1.SiteStatus{Name: "ro1", State: v1beta1.SiteStateWritable})
	if got := workloadRoutingActiveSite(fgClone, ""); got != "" {
		t.Fatalf("unexpected writable reader without clone exemption returned %q, want empty", got)
	}
	if got := workloadRoutingActiveSite(fgClone, "ro1"); got != "dc1" {
		t.Fatalf("cloning reader exemption returned %q, want dc1", got)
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

	// Stripping opt-in site label while still carrying active must enqueue for cleanup.
	stripped := relabelled.DeepCopy()
	delete(stripped.Labels, v1beta1.SiteLabel)
	if !pred.Update(event.UpdateEvent{ObjectOld: relabelled, ObjectNew: stripped}) {
		t.Fatal("predicate rejected pod update dropping site label while workload-role=active")
	}

	// Mapper checks cached FG enabled state and namespace allowlist.
	fgEnabled := workloadRoutingFG(true, "dc1", []string{"tenant-acme"})
	fgDisabled := workloadRoutingFG(false, "dc1", nil)
	fgDisabled.Name = "disabled-grp"

	cl := fake.NewClientBuilder().WithScheme(workloadRoutingTestScheme(t)).WithObjects(fgEnabled, fgDisabled).Build()
	r := &MysqlFailoverGroupReconciler{Client: cl}

	// Allowed namespace enqueues.
	reqs := r.mapWorkloadPodToGroup(context.Background(), optedIn)
	if len(reqs) != 1 || reqs[0].Namespace != "bloodraven" || reqs[0].Name != "main" {
		t.Fatalf("mapped requests = %+v, want [{bloodraven/main}]", reqs)
	}

	// Excluded namespace without active label is ignored (no cross-namespace DoS).
	excluded := workloadAppPod("tenant-unlisted", "unlisted-web", "dc1", "")
	if reqs := r.mapWorkloadPodToGroup(context.Background(), excluded); len(reqs) != 0 {
		t.Fatalf("unlisted namespace pod enqueued %+v, want nil", reqs)
	}

	// Disabled group without active label is ignored.
	forDisabled := workloadAppPod("tenant-acme", "disabled-web", "dc1", "")
	forDisabled.Labels[v1beta1.WorkloadGroupLabel] = "disabled-grp"
	if reqs := r.mapWorkloadPodToGroup(context.Background(), forDisabled); len(reqs) != 0 {
		t.Fatalf("disabled group pod enqueued %+v, want nil", reqs)
	}

	// Non-existent group is ignored.
	forMissing := workloadAppPod("tenant-acme", "missing-web", "dc1", "")
	forMissing.Labels[v1beta1.WorkloadGroupLabel] = "does-not-exist"
	if reqs := r.mapWorkloadPodToGroup(context.Background(), forMissing); len(reqs) != 0 {
		t.Fatalf("missing group pod enqueued %+v, want nil", reqs)
	}

	// Memo skip-if-clean avoids redundant lists when nothing changed.
	if d := r.syncWorkloadPodLabelsBestEffort(context.Background(), fgEnabled, true); d != 0 {
		t.Fatalf("initial best-effort sync returned %v, want 0", d)
	}
	if d := r.syncWorkloadPodLabelsBestEffort(context.Background(), fgEnabled, true); d != 0 {
		t.Fatalf("clean memo sync returned %v, want 0", d)
	}
}
