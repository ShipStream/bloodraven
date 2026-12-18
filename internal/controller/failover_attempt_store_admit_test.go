package controller

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/shipstream/bloodraven/api/v1beta1"
)

// integration F7: a write the API server accepts is a durable marker only
// when the object it admitted holds the marker as written. A mutating
// admission policy that strips or rewrites it makes the write fail, so the
// other store is tried and the clears are not sent on a marker no store
// holds.
func TestAttemptStoreRefusesAnAdmittedObjectWithoutTheMarker(t *testing.T) {
	const uid = types.UID("test-uid-123")
	a := astAttempt("a1", AttemptPhasePrepared, 3, 9)
	stripAnnotation := func(obj client.Object) {
		ann := obj.GetAnnotations()
		delete(ann, v1beta1.EmergencyPromotionAttemptAnnotation)
		obj.SetAnnotations(ann)
	}
	rewriteData := func(obj client.Object) {
		if cm, ok := obj.(*corev1.ConfigMap); ok {
			cm.Data = map[string]string{emergencyAttemptDataKey: "[]"}
		}
	}
	for _, tc := range []struct {
		name string
		kind AttemptStoreKind
		fns  interceptor.Funcs
	}{
		{"annotation stripped by the patch's admission", AttemptStoreAnnotation, interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				stripAnnotation(obj)
				return c.Patch(ctx, obj, patch, opts...)
			}}},
		{"ConfigMap data rewritten on create", AttemptStoreConfigMap, interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				rewriteData(obj)
				return c.Create(ctx, obj, opts...)
			}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
			c := interceptor.NewClient(base, tc.fns)
			nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
			store := NewAPIAttemptStore(c, base, nn, uid)
			err := store.WriteAttempt(context.Background(), tc.kind, a)
			if !errors.Is(err, errAttemptStoreNotAdmitted) {
				t.Fatalf("write: %v, want errAttemptStoreNotAdmitted", err)
			}
		})
	}

	// An update of the ConfigMap that admission rewrites fails too.
	fg := newTestFG()
	base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	if err := NewAPIAttemptStore(base, nil, nn, uid).WriteAttempt(context.Background(), AttemptStoreConfigMap, astAttempt("a0", AttemptPhaseIntent, 2, 0)); err != nil {
		t.Fatal(err)
	}
	c := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			rewriteData(obj)
			return c.Update(ctx, obj, opts...)
		}})
	if err := NewAPIAttemptStore(c, base, nn, uid).WriteAttempt(context.Background(), AttemptStoreConfigMap, a); !errors.Is(err, errAttemptStoreNotAdmitted) {
		t.Fatalf("update: %v, want errAttemptStoreNotAdmitted", err)
	}
}

// Through the manager: with the annotation stripped on admission, the
// marker is made durable in the ConfigMap, which then holds it.
func TestAttemptWriteFallsBackWhenTheAnnotationIsNotAdmitted(t *testing.T) {
	const uid = types.UID("test-uid-123")
	fg := newTestFG()
	fg.UID = uid
	base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			ann := obj.GetAnnotations()
			delete(ann, v1beta1.EmergencyPromotionAttemptAnnotation)
			obj.SetAnnotations(ann)
			return c.Patch(ctx, obj, patch, opts...)
		}})
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	f := newEatFixture(t)
	store := NewAPIAttemptStore(c, base, nn, uid)
	f.tm.SetAttemptStore(store, "leader-b")
	ctx := context.Background()
	hooks, _ := f.tm.newEmergencyAttempt(ctx, "dc2", "", []string{"dc1"}, nil, nil)
	if err := hooks.intent().await(ctx, f.clk, attemptWriteBound*4); err != nil {
		t.Fatalf("intent: %v", err)
	}
	if as, err := store.ReadAttempts(ctx, AttemptStoreConfigMap); err != nil || len(as) != 1 {
		t.Fatalf("ConfigMap markers %+v (%v), want the intent marker", as, err)
	}
	if as, _ := store.ReadAttempts(ctx, AttemptStoreAnnotation); len(as) != 0 {
		t.Fatalf("annotation markers %+v, want none", as)
	}
}
