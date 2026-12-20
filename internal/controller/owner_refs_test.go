package controller

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/ownerrefs"
)

// Every kind the operator creates with an owner reference to a group is
// checked on the group's reconcile, and every cached kind is one the
// operator's scheme knows (a list of it is built from the scheme).
func TestOwnerRefSourcesCoverEveryDependent(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	inGroup := map[string]bool{}
	for _, s := range groupOwnerRefSources {
		inGroup[s.resource.Kind] = true
		if !s.cached {
			continue
		}
		gvk := s.resource.GVK()
		if _, err := scheme.New(gvk.GroupVersion().WithKind(gvk.Kind + "List")); err != nil {
			t.Errorf("%s is listed from the cache, but the scheme has no list of it: %v", gvk, err)
		}
	}
	for _, r := range ownerrefs.Dependents {
		if !inGroup[r.Kind] {
			t.Errorf("%s is a dependent kind the group reconcile does not check", r.Kind)
		}
	}
	for kind := range cachedOwnerRefKinds {
		found := false
		for _, r := range ownerrefs.Dependents {
			found = found || r.Kind == kind
		}
		if !found {
			t.Errorf("cached kind %s is not a dependent", kind)
		}
	}
	// A dependent kind nobody listed as cached is read through the API
	// server, never through a new cluster-wide informer.
	for _, kind := range []string{"ServiceAccount", "Role", "RoleBinding", "Lease", "DNSEndpoint"} {
		if cachedOwnerRefKinds[kind] {
			t.Errorf("%s is listed from the cache, but the manager does not watch it", kind)
		}
	}
	kindsOf := func(sources []ownerRefSource) []string {
		var out []string
		for _, s := range sources {
			if !s.cached {
				t.Errorf("%s: a backup's or verification's dependents are all cached kinds", s.resource.Kind)
			}
			out = append(out, s.resource.Kind)
		}
		return out
	}
	if got := strings.Join(kindsOf(backupOwnerRefSources), ","); got != "Secret,Job" {
		t.Errorf("backup sources = %s, want Secret,Job", got)
	}
	if got := strings.Join(kindsOf(verificationOwnerRefSources), ","); got != "Secret,PersistentVolumeClaim,Job" {
		t.Errorf("verification sources = %s, want Secret,PersistentVolumeClaim,Job", got)
	}
}

func ownerRefTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func ownerRef(apiVersion, kind, name string, uid types.UID, controller bool) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: uid, Controller: &controller, BlockOwnerDeletion: &controller}
}

func TestOwnerRefRewriter(t *testing.T) {
	const ns = "orders"
	old := v1beta1.DeprecatedGroupVersion.String()
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: ns, UID: "fg-uid"}}
	other := ownerRef(old, "MysqlBackup", "art", "backup-uid", false)
	meta := func(name string, refs ...metav1.OwnerReference) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: ns, OwnerReferences: refs}
	}
	objects := []client.Object{
		fg,
		// Created by v1.7.0: names the group through v1alpha1, beside a
		// second owner that is not this reconcile's to touch.
		&corev1.ConfigMap{ObjectMeta: meta("cm", ownerRef(old, "MysqlFailoverGroup", "lion", "fg-uid", true), other)},
		&batchv1.Job{ObjectMeta: meta("job", ownerRef(old, "MysqlFailoverGroup", "lion", "fg-uid", true))},
		// Not cached by the manager: read through the API server.
		&coordinationv1.Lease{ObjectMeta: meta("lease", ownerRef(old, "MysqlFailoverGroup", "lion", "fg-uid", false))},
		&corev1.ServiceAccount{ObjectMeta: meta("sa", ownerRef(old, "MysqlFailoverGroup", "lion", "fg-uid", true))},
		// Already current.
		&corev1.Secret{ObjectMeta: meta("current", ownerRef(ownerrefs.Target, "MysqlFailoverGroup", "lion", "fg-uid", true))},
		// Another namespace's object with the same owner UID is never
		// read: dependents live in their owner's namespace.
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "elsewhere", Namespace: "other",
			OwnerReferences: []metav1.OwnerReference{ownerRef(old, "MysqlFailoverGroup", "lion", "fg-uid", true)}}},
	}
	lists, patches, failPatches := 0, 0, 1
	c := fake.NewClientBuilder().WithScheme(ownerRefTestScheme(t)).WithObjects(objects...).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				lists++
				return c.List(ctx, list, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				patches++
				if _, ok := obj.(*metav1.PartialObjectMetadata); !ok {
					t.Errorf("patched a %T: the rewrite patches the metadata only", obj)
				}
				if obj.GetName() == "job" && failPatches > 0 {
					failPatches--
					return errors.New("injected")
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).Build()

	refsOf := func(obj client.Object) []metav1.OwnerReference {
		t.Helper()
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(obj), obj); err != nil {
			t.Fatal(err)
		}
		return obj.GetOwnerReferences()
	}

	var w ownerRefRewriter
	ctx := context.Background()

	// First pass: the Job's patch fails, everything else is rewritten.
	// The reconcile ends to let the cache catch up, and the owner is
	// requeued for the backoff.
	sweep := w.run(ctx, c, c, fg, groupOwnerRefSources)
	if !sweep.patched || sweep.retryAfter != ownerRefRetryMin {
		t.Fatalf("first sweep = %+v, want patched and a retry after %s", sweep, ownerRefRetryMin)
	}
	if w.due(fg.UID, time.Now()) || !w.due(fg.UID, time.Now().Add(ownerRefRetryMin)) {
		t.Fatal("a failed rewrite is not retried after the backoff")
	}
	if got := refsOf(&batchv1.Job{ObjectMeta: meta("job")})[0].APIVersion; got != old {
		t.Fatalf("the Job's reference = %s after a failed patch", got)
	}

	// Second pass, once due, rewrites the Job and marks the owner clean.
	w.state[fg.UID] = ownerRefState{next: time.Now().Add(-time.Second), failures: 1}
	sweep = w.run(ctx, c, c, fg, groupOwnerRefSources)
	if !sweep.patched || sweep.retryAfter != 0 {
		t.Fatalf("second sweep = %+v, want patched without a retry", sweep)
	}
	if w.due(fg.UID, time.Now()) || w.due(fg.UID, time.Now().Add(ownerRefSweepInterval-time.Minute)) {
		t.Fatal("the owner is not marked clean for the interval after every dependent was rewritten")
	}

	cm := refsOf(&corev1.ConfigMap{ObjectMeta: meta("cm")})
	if cm[0].APIVersion != ownerrefs.Target || cm[0].UID != "fg-uid" || cm[0].Kind != "MysqlFailoverGroup" || cm[0].Name != "lion" ||
		cm[0].Controller == nil || !*cm[0].Controller || cm[0].BlockOwnerDeletion == nil || !*cm[0].BlockOwnerDeletion {
		t.Errorf("ConfigMap reference to the group = %+v, want only its apiVersion changed", cm[0])
	}
	if cm[1].APIVersion != old {
		t.Errorf("the reference to another owner was changed to %s", cm[1].APIVersion)
	}
	for _, obj := range []client.Object{&batchv1.Job{ObjectMeta: meta("job")}, &coordinationv1.Lease{ObjectMeta: meta("lease")},
		&corev1.ServiceAccount{ObjectMeta: meta("sa")}, &corev1.Secret{ObjectMeta: meta("current")}} {
		if got := refsOf(obj)[0].APIVersion; got != ownerrefs.Target {
			t.Errorf("%T %s names %s", obj, obj.GetName(), got)
		}
	}
	if got := refsOf(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "elsewhere", Namespace: "other"}})[0].APIVersion; got != old {
		t.Errorf("an object in another namespace was rewritten to %s", got)
	}
	// ConfigMap, Lease, ServiceAccount; then the Job twice.
	if patches != 5 {
		t.Errorf("%d patches, want 5: only stale dependents are patched", patches)
	}

	// A clean owner is not listed again within the interval.
	lists = 0
	if sweep := w.run(ctx, c, c, fg, groupOwnerRefSources); sweep != (ownerRefSweep{}) {
		t.Errorf("sweep of an owner checked clean a moment ago = %+v", sweep)
	}
	if lists != 0 {
		t.Errorf("%d lists for an owner checked clean a moment ago", lists)
	}

	// Once due, a sweep that finds nothing does not end the reconcile.
	w.state[fg.UID] = ownerRefState{next: time.Now().Add(-time.Second)}
	if sweep := w.run(ctx, c, c, fg, groupOwnerRefSources); sweep != (ownerRefSweep{}) {
		t.Errorf("sweep that found nothing = %+v", sweep)
	}
}

func TestOwnerRefRewriterForgetsOldEntries(t *testing.T) {
	var w ownerRefRewriter
	start := time.Now()
	w.record("a", start, false)
	w.record("b", start.Add(ownerRefSweepInterval), false)
	if _, ok := w.state["a"]; ok {
		t.Error("an entry that is due again was kept")
	}
	if !w.due("a", start.Add(ownerRefSweepInterval)) || w.due("b", start.Add(ownerRefSweepInterval)) {
		t.Error("due does not follow the interval")
	}
}

// Failures that may heal back off from ownerRefRetryMin, doubling up to the
// interval; a clean check resets the count.
func TestOwnerRefRewriterBackoff(t *testing.T) {
	var w ownerRefRewriter
	now := time.Now()
	var got []time.Duration
	for i := 0; i < 9; i++ {
		got = append(got, w.record("a", now, true))
	}
	want := []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute,
		16 * time.Minute, 32 * time.Minute, time.Hour, time.Hour}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("backoff = %v, want %v", got, want)
	}
	w.record("a", now, false)
	if d := w.record("a", now, true); d != ownerRefRetryMin {
		t.Errorf("backoff after a clean check = %s, want %s", d, ownerRefRetryMin)
	}
}

func TestOwnerRefSweepResult(t *testing.T) {
	retry := ownerRefSweep{retryAfter: time.Minute}
	for _, tc := range []struct {
		name  string
		sweep ownerRefSweep
		in    ctrl.Result
		err   error
		want  time.Duration
	}{
		{name: "no retry keeps the result", sweep: ownerRefSweep{}, in: ctrl.Result{RequeueAfter: time.Hour}, want: time.Hour},
		{name: "retry sets a requeue", sweep: retry, want: time.Minute},
		{name: "a sooner requeue is kept", sweep: retry, in: ctrl.Result{RequeueAfter: time.Second}, want: time.Second},
		{name: "a later requeue is shortened", sweep: retry, in: ctrl.Result{RequeueAfter: time.Hour}, want: time.Minute},
		{name: "an error requeues by itself", sweep: retry, err: errors.New("x")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.sweep.result(tc.in, tc.err).RequeueAfter; got != tc.want {
				t.Errorf("RequeueAfter = %s, want %s", got, tc.want)
			}
		})
	}
}

// A kind the operator may not list (RBAC maintained by hand without the
// rule) or a write admission denies is not retried before the interval and
// asks for no requeue. Any other failure is retried after the backoff, for
// which the owner is requeued.
func TestOwnerRefRewriterRefusalWaitsForTheInterval(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "orders", UID: "fg-uid"}}
	for _, tc := range []struct {
		name      string
		err       error
		wantRetry time.Duration
	}{
		{name: "forbidden", err: apierrors.NewForbidden(schema.GroupResource{Resource: "serviceaccounts"}, "", errors.New("no list"))},
		{name: "denied by admission", err: apierrors.NewBadRequest("admission webhook denied the request")},
		{name: "invalid", err: apierrors.NewInvalid(schema.GroupKind{Kind: "ServiceAccount"}, "sa", nil)},
		{name: "transient", err: errors.New("connection refused"), wantRetry: ownerRefRetryMin},
		{name: "unavailable", err: apierrors.NewServiceUnavailable("etcd leader change"), wantRetry: ownerRefRetryMin},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(ownerRefTestScheme(t)).WithObjects(fg.DeepCopy()).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if pl, ok := list.(*metav1.PartialObjectMetadataList); ok && pl.Kind == "ServiceAccountList" {
							return tc.err
						}
						return c.List(ctx, list, opts...)
					},
				}).Build()
			var w ownerRefRewriter
			sweep := w.run(context.Background(), c, c, fg, groupOwnerRefSources)
			if sweep.retryAfter != tc.wantRetry {
				t.Errorf("retry after a %s list error = %s, want %s", tc.name, sweep.retryAfter, tc.wantRetry)
			}
			wantNext := ownerRefSweepInterval
			if tc.wantRetry > 0 {
				wantNext = tc.wantRetry
			}
			if w.due(fg.UID, time.Now().Add(wantNext-time.Second)) || !w.due(fg.UID, time.Now().Add(wantNext+time.Second)) {
				t.Errorf("after a %s list error the owner is not due again after %s", tc.name, wantNext)
			}
		})
	}
}

// The verification reconciler sweeps its own dependents: a failed rewrite on
// a verification that has nothing else to do (its group is gone, so it
// fails for good) still requeues it for the backoff, and the retry rewrites
// the reference and ends the reconcile for the cache to catch up.
func TestVerificationReconcileRewritesOwnerReferences(t *testing.T) {
	old := v1beta1.DeprecatedGroupVersion.String()
	v := verifyCR("orphan", "ghost", "x")
	v.UID = "v-uid"
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "orphan-creds", Namespace: "ns",
		OwnerReferences: []metav1.OwnerReference{ownerRef(old, "MysqlBackupVerification", "orphan", "v-uid", true)}}}
	failPatches := 1
	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.MysqlBackupVerification{}).
		WithObjects(v, secret).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*metav1.PartialObjectMetadata); ok && failPatches > 0 {
					failPatches--
					return apierrors.NewServiceUnavailable("injected")
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).Build()
	r := &MysqlBackupVerificationReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(10)}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "orphan", Namespace: "ns"}}

	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > ownerRefRetryMin {
		t.Fatalf("RequeueAfter = %s after a failed rewrite, want at most %s", res.RequeueAfter, ownerRefRetryMin)
	}

	r.ownerRefs.state["v-uid"] = ownerRefState{next: time.Now().Add(-time.Second), failures: 1}
	res, err = r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res.RequeueAfter != ownerRefSettleDelay {
		t.Errorf("RequeueAfter = %s after a rewrite, want %s", res.RequeueAfter, ownerRefSettleDelay)
	}
	var got corev1.Secret
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(secret), &got); err != nil {
		t.Fatal(err)
	}
	if got.OwnerReferences[0].APIVersion != ownerrefs.Target {
		t.Errorf("the Secret names %s", got.OwnerReferences[0].APIVersion)
	}
}
