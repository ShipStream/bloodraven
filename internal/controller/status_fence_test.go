package controller

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

func statusFenceTestClient(fg *v1beta1.MysqlFailoverGroup, funcs interceptor.Funcs) client.WithWatch {
	return fake.NewClientBuilder().
		WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg).
		WithInterceptorFuncs(funcs).
		Build()
}

func TestStatusFence_AdvancesResourceVersionAndFencesLateWrite(t *testing.T) {
	ctx := context.Background()
	fg := plannedFailoverFG("")
	c := statusFenceTestClient(fg, interceptor.Funcs{})
	nn := fgNN(fg)

	var base v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &base); err != nil {
		t.Fatal(err)
	}
	baseSnapshot := base.DeepCopy()
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

	if err := fenceStatusWrites(ctx, c, &base, v1beta1.EncryptionStatusFenceAnnotation, now, nil); err != nil {
		t.Fatalf("fenceStatusWrites: %v", err)
	}

	// base must not be mutated.
	if base.ResourceVersion != baseSnapshot.ResourceVersion || !maps.Equal(base.Annotations, baseSnapshot.Annotations) {
		t.Fatalf("base was modified: got rv=%q annotations=%v, want rv=%q annotations=%v",
			base.ResourceVersion, base.Annotations, baseSnapshot.ResourceVersion, baseSnapshot.Annotations)
	}

	var after v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion == base.ResourceVersion {
		t.Fatalf("resourceVersion did not advance: stayed %q", after.ResourceVersion)
	}
	if got := after.Annotations[v1beta1.EncryptionStatusFenceAnnotation]; got != FormatStatusFenceValue(now) {
		t.Fatalf("fence annotation = %q, want %q", got, FormatStatusFenceValue(now))
	}

	// A late status write conditioned on base's resourceVersion must conflict.
	late := base.DeepCopy()
	late.Status.ActiveSite = "iad"
	if err := c.Status().Update(ctx, late); !apierrors.IsConflict(err) {
		t.Fatalf("late status write = %v, want conflict", err)
	}
}

func TestStatusFence_ConflictOnStaleResourceVersion(t *testing.T) {
	ctx := context.Background()
	fg := plannedFailoverFG("")
	c := statusFenceTestClient(fg, interceptor.Funcs{})
	nn := fgNN(fg)

	var stale v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &stale); err != nil {
		t.Fatal(err)
	}

	// Advance the stored object concurrently.
	concurrent := stale.DeepCopy()
	concurrent.Status.ActiveSite = "pdx"
	if err := c.Status().Update(ctx, concurrent); err != nil {
		t.Fatal(err)
	}

	err := fenceStatusWrites(ctx, c, &stale, v1beta1.PlannedFailoverStatusFenceAnnotation, time.Now(), nil)
	if !apierrors.IsConflict(err) {
		t.Fatalf("fenceStatusWrites on stale RV = %v, want conflict", err)
	}
}

func TestStatusFence_RejectsNoOpResourceVersion(t *testing.T) {
	for _, tc := range []struct {
		name     string
		returnRV func(curRV string) string
	}{
		{
			name:     "unchanged resourceVersion",
			returnRV: func(curRV string) string { return curRV },
		},
		{
			name:     "empty resourceVersion",
			returnRV: func(string) string { return "" },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fg := plannedFailoverFG("")
			c := statusFenceTestClient(fg, interceptor.Funcs{
				Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
					var cur v1beta1.MysqlFailoverGroup
					if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
						return err
					}
					cur.ResourceVersion = tc.returnRV(cur.ResourceVersion)
					cur.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
					return nil
				},
			})
			var base v1beta1.MysqlFailoverGroup
			if err := c.Get(ctx, fgNN(fg), &base); err != nil {
				t.Fatal(err)
			}
			err := fenceStatusWrites(ctx, c, &base, v1beta1.EncryptionStatusFenceAnnotation, time.Now(), nil)
			if !errors.Is(err, errStatusFenceUnmoved) {
				t.Fatalf("fenceStatusWrites = %v, want errStatusFenceUnmoved", err)
			}
		})
	}
}

func TestStatusFence_MissingBaseResourceVersion(t *testing.T) {
	ctx := context.Background()
	fg := plannedFailoverFG("")
	patched := false
	c := statusFenceTestClient(fg, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patched = true
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	unversioned := fg.DeepCopy()
	unversioned.ResourceVersion = ""
	if err := fenceStatusWrites(ctx, c, unversioned, v1beta1.EncryptionStatusFenceAnnotation, time.Now(), nil); err == nil {
		t.Fatal("fenceStatusWrites accepted an empty base resourceVersion")
	}
	if patched {
		t.Fatal("Patch was called with an empty base resourceVersion")
	}
}

func TestStatusFence_ByteChangingBumpWithinSameTick(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

	// Unit check of nextStatusFenceValue across frozen, backward, and non-layout values.
	v1 := nextStatusFenceValue("", now)
	v2 := nextStatusFenceValue(v1, now)
	v3 := nextStatusFenceValue(v2, now.Add(-time.Minute))
	v4 := nextStatusFenceValue("2026-11-04T12:00:00.000000000Z", now) // legacy RFC3339Nano
	v5 := nextStatusFenceValue("arbitrary", now)
	if v1 == v2 {
		t.Fatalf("same-tick bump did not change: %q", v1)
	}
	if v2 == v3 {
		t.Fatalf("backward-clock bump did not change: %q", v2)
	}
	if v4 == "2026-11-04T12:00:00.000000000Z" || v5 == "arbitrary" {
		t.Fatalf("non-layout values were not replaced: v4=%q v5=%q", v4, v5)
	}

	// Simulate an API server that skips patches whose annotations are identical.
	fg := plannedFailoverFG("")
	fg.Annotations = map[string]string{
		v1beta1.EncryptionStatusFenceAnnotation: now.Format(time.RFC3339Nano),
	}
	c := statusFenceTestClient(fg, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			var cur v1beta1.MysqlFailoverGroup
			if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
				return err
			}
			if maps.Equal(cur.GetAnnotations(), obj.GetAnnotations()) {
				cur.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
				return nil
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	nn := fgNN(fg)

	for i := 0; i < 3; i++ {
		var base v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &base); err != nil {
			t.Fatal(err)
		}
		if err := fenceStatusWrites(ctx, c, &base, v1beta1.EncryptionStatusFenceAnnotation, now, nil); err != nil {
			t.Fatalf("fence %d in same tick: %v", i, err)
		}
		var after v1beta1.MysqlFailoverGroup
		if err := c.Get(ctx, nn, &after); err != nil {
			t.Fatal(err)
		}
		if after.ResourceVersion == base.ResourceVersion {
			t.Fatalf("fence %d did not move resourceVersion", i)
		}
		if after.Annotations[v1beta1.EncryptionStatusFenceAnnotation] == base.Annotations[v1beta1.EncryptionStatusFenceAnnotation] {
			t.Fatalf("fence %d did not change annotation value", i)
		}
	}
}

func TestStatusFence_EditMutatesAnnotationsAndEnforcesRVMove(t *testing.T) {
	ctx := context.Background()
	fg := plannedFailoverFG("")
	fg.Annotations = map[string]string{v1beta1.PlannedFailoverAnnotation: "pdx"}
	c := statusFenceTestClient(fg, interceptor.Funcs{})
	nn := fgNN(fg)

	var base v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &base); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

	err := fenceStatusWrites(ctx, c, &base, v1beta1.PlannedFailoverStatusFenceAnnotation, now, func(a map[string]string) {
		a[v1beta1.PlannedFailoverTerminalAnnotation] = "marker-value"
		delete(a, v1beta1.PlannedFailoverAnnotation)
	})
	if err != nil {
		t.Fatalf("fenceStatusWrites with edit: %v", err)
	}

	var after v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion == base.ResourceVersion {
		t.Fatalf("resourceVersion did not advance")
	}
	if after.Annotations[v1beta1.PlannedFailoverTerminalAnnotation] != "marker-value" {
		t.Fatalf("terminal annotation = %q, want marker-value", after.Annotations[v1beta1.PlannedFailoverTerminalAnnotation])
	}
	if _, ok := after.Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("request annotation was not deleted")
	}
	if _, ok := after.Annotations[v1beta1.PlannedFailoverStatusFenceAnnotation]; ok {
		t.Fatal("fence annotation was needlessly written when edit already changed annotations")
	}
}

func TestStatusFence_NoOpEditFallsBackToFenceBump(t *testing.T) {
	ctx := context.Background()
	fg := plannedFailoverFG("")
	fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: "marker-value"}
	c := statusFenceTestClient(fg, interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			var cur v1beta1.MysqlFailoverGroup
			if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
				return err
			}
			if maps.Equal(cur.GetAnnotations(), obj.GetAnnotations()) {
				cur.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
				return nil
			}
			return cl.Patch(ctx, obj, patch, opts...)
		},
	})
	nn := fgNN(fg)

	var base v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &base); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

	err := fenceStatusWrites(ctx, c, &base, v1beta1.PlannedFailoverStatusFenceAnnotation, now, func(a map[string]string) {
		a[v1beta1.PlannedFailoverTerminalAnnotation] = "marker-value"
	})
	if err != nil {
		t.Fatalf("fenceStatusWrites with no-op edit: %v", err)
	}

	var after v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion == base.ResourceVersion {
		t.Fatal("resourceVersion did not advance on no-op edit")
	}
	if got := after.Annotations[v1beta1.PlannedFailoverStatusFenceAnnotation]; got != FormatStatusFenceValue(now) {
		t.Fatalf("fence annotation = %q, want %q", got, FormatStatusFenceValue(now))
	}
}

func TestStatusFence_EncryptionSettlementRejectsNoOpFence(t *testing.T) {
	ctx := context.Background()
	fg := sealedGroupWithActive("dc1")
	digest := siteStatus(fg, "dc2").KeyringDigest
	r, c := encReconciler(t, scriptedKeyring(map[string]*internalmysql.KeyringStatus{
		"dc1": liveKeyring(digest, true), "dc2": liveKeyring(digest, true),
	}), fg)
	seedEscrow(t, c, fg)
	tm := rotationRunner(r, c)
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}

	// Simulate an API server that returns nil on Patch without moving resourceVersion.
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			var cur v1beta1.MysqlFailoverGroup
			if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
				return err
			}
			cur.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
			return nil
		},
	})

	if ok, why := r.Runner.ReserveKeyringRotation(nn, "", "dc2"); !ok {
		t.Fatalf("setup: %s", why)
	}
	if settled := r.settleKeyringRotationReservations(ctx, nn); settled {
		t.Fatal("settleKeyringRotationReservations succeeded although the fence did not move resourceVersion")
	}
	if tm.liveHandoffRefusal("dc2")() == nil {
		t.Fatal("promotion hold was released without a proved resourceVersion advance")
	}
}

func TestStatusFence_TerminalMarkerRejectsNoOpAndBumpsWhenIdentical(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	m := TerminalMarker{
		RunID:   "run-1",
		Outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced,
		Reason:  v1beta1.PlannedFailoverReasonStatusStalled,
	}

	t.Run("no-op server RV rejected as Unknown", func(t *testing.T) {
		fg := plannedFailoverFG("")
		fg.Status.PlannedFailover = pfRunAt(v1beta1.PlannedFailoverPhaseWaitingForLag, now)
		c := statusFenceTestClient(fg, interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
				var cur v1beta1.MysqlFailoverGroup
				if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
					return err
				}
				cur.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
				return nil
			},
		})
		store := newAPIPlannedFailoverStore(c, c, clock.NewFakeClock(now))
		base, err := store.Load(ctx, fgNN(fg))
		if err != nil {
			t.Fatal(err)
		}
		out, err := store.WriteTerminalMarker(ctx, base, m)
		if out != WriteUnknown || !errors.Is(err, errStatusFenceUnmoved) {
			t.Fatalf("WriteTerminalMarker = (%s, %v), want (Unknown, errStatusFenceUnmoved)", out, err)
		}
	})

	t.Run("identical marker still bumps fence and advances RV", func(t *testing.T) {
		fg := plannedFailoverFG("")
		fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: m.String()}
		fg.Status.PlannedFailover = pfRunAt(v1beta1.PlannedFailoverPhaseWaitingForLag, now)
		c := statusFenceTestClient(fg, interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				var cur v1beta1.MysqlFailoverGroup
				if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), &cur); err != nil {
					return err
				}
				if maps.Equal(cur.GetAnnotations(), obj.GetAnnotations()) {
					cur.DeepCopyInto(obj.(*v1beta1.MysqlFailoverGroup))
					return nil
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		})
		store := newAPIPlannedFailoverStore(c, c, clock.NewFakeClock(now))
		base, err := store.Load(ctx, fgNN(fg))
		if err != nil {
			t.Fatal(err)
		}
		out, err := store.WriteTerminalMarker(ctx, base, m)
		if out != WriteCommitted || err != nil {
			t.Fatalf("WriteTerminalMarker = (%s, %v), want (Committed, nil)", out, err)
		}
		after, err := store.Load(ctx, fgNN(fg))
		if err != nil {
			t.Fatal(err)
		}
		if after.ResourceVersion == base.ResourceVersion {
			t.Fatal("WriteTerminalMarker did not advance resourceVersion when marker was already identical")
		}
		if after.Annotations[v1beta1.PlannedFailoverStatusFenceAnnotation] == "" {
			t.Fatal("expected fallback fence annotation bump")
		}
	})
}
