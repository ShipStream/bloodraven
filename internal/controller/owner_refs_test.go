package controller

import (
	"context"
	"errors"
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
	for kind := range uncachedOwnerRefKinds {
		found := false
		for _, r := range ownerrefs.Dependents {
			found = found || r.Kind == kind
		}
		if !found {
			t.Errorf("uncached kind %s is not a dependent", kind)
		}
	}
	for _, sources := range [][]ownerRefSource{backupOwnerRefSources, verificationOwnerRefSources} {
		if len(sources) != 3 {
			t.Errorf("backup and verification sources = %d kinds, want Job, Secret and PersistentVolumeClaim", len(sources))
		}
		for _, s := range sources {
			if !s.cached {
				t.Errorf("%s: a backup's dependents are all cached kinds", s.resource.Kind)
			}
		}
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

	// First pass: the Job's patch fails, everything else is rewritten,
	// and the owner is not marked clean.
	w.run(ctx, c, c, fg, groupOwnerRefSources)
	if !w.due(fg.UID, time.Now()) {
		t.Fatal("an owner with a dependent that failed to rewrite was marked clean")
	}
	if got := refsOf(&batchv1.Job{ObjectMeta: meta("job")})[0].APIVersion; got != old {
		t.Fatalf("the Job's reference = %s after a failed patch", got)
	}

	// Second pass rewrites the Job and marks the owner clean.
	w.run(ctx, c, c, fg, groupOwnerRefSources)
	if w.due(fg.UID, time.Now()) {
		t.Fatal("the owner is not marked clean after every dependent was rewritten")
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
	w.run(ctx, c, c, fg, groupOwnerRefSources)
	if lists != 0 {
		t.Errorf("%d lists for an owner checked clean a moment ago", lists)
	}
}

func TestOwnerRefRewriterForgetsOldEntries(t *testing.T) {
	var w ownerRefRewriter
	start := time.Now()
	w.markClean("a", start)
	w.markClean("b", start.Add(ownerRefSweepInterval))
	if _, ok := w.last["a"]; ok {
		t.Error("an entry that is due again was kept")
	}
	if !w.due("a", start.Add(ownerRefSweepInterval)) || w.due("b", start.Add(ownerRefSweepInterval)) {
		t.Error("due does not follow the interval")
	}
}

// A kind the operator may not list (RBAC maintained by hand without the
// rule) is not retried on every reconcile: the owner is checked again after
// the interval. Any other failure is retried on the next reconcile.
func TestOwnerRefRewriterForbiddenWaitsForTheInterval(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "orders", UID: "fg-uid"}}
	for _, tc := range []struct {
		name    string
		err     error
		wantDue bool
	}{
		{name: "forbidden", err: apierrors.NewForbidden(schema.GroupResource{Resource: "serviceaccounts"}, "", errors.New("no list")), wantDue: false},
		{name: "transient", err: errors.New("connection refused"), wantDue: true},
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
			w.run(context.Background(), c, c, fg, groupOwnerRefSources)
			if got := w.due(fg.UID, time.Now()); got != tc.wantDue {
				t.Errorf("due after a %s list error = %v, want %v", tc.name, got, tc.wantDue)
			}
		})
	}
}
