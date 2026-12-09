package controller

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// #270: the standby finds dumps in both layouts, the namespace directories
// ("<prefix>/ns_<namespace>/<name>/") and the legacy one ("<prefix>/<name>/"),
// and picks the newest across them. Other nesting is still not a dump.
func TestMysqlStandbyCluster_DiscoversBothDumpLayouts(t *testing.T) {
	manifest := []byte(`{"version":2,"archiveId":"ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa","site":"dc1","files":[]}`)
	for _, tc := range []struct {
		name         string
		objects      map[string][]byte
		wantName     string
		wantLocation string
	}{
		{
			name: "namespace directory newest",
			objects: map[string][]byte{
				"orders/legacy-nightly/@.json":           []byte(`{"end":"2026-05-19T04:00:00Z"}`),
				"orders/ns_shop/nightly-1/@.json":        []byte(`{"end":"2026-05-20T04:00:00Z","gtidExecuted":"new:1-9"}`),
				"orders/ns_billing/nightly-0/@.json":     []byte(`{"end":"2026-05-18T04:00:00Z"}`),
				"orders/ns_shop/nightly-1/shop@t@@0.zst": []byte("x"),
			},
			wantName: "nightly-1", wantLocation: "orders/ns_shop/nightly-1/",
		},
		{
			name: "legacy dump newest",
			objects: map[string][]byte{
				"orders/legacy-nightly/@.json":    []byte(`{"end":"2026-05-21T04:00:00Z","gtidExecuted":"old:1-9"}`),
				"orders/ns_shop/nightly-1/@.json": []byte(`{"end":"2026-05-20T04:00:00Z"}`),
			},
			wantName: "legacy-nightly", wantLocation: "orders/legacy-nightly/",
		},
		{
			name: "other nesting is ignored",
			objects: map[string][]byte{
				"orders/ns_shop/nightly-1/@.json":     []byte(`{"end":"2026-05-20T04:00:00Z"}`),
				"orders/shop/nightly-2/@.json":        []byte(`{"end":"2026-05-22T04:00:00Z"}`),
				"orders/ns_shop/nested/deep/@.json":   []byte(`{"end":"2026-05-22T04:00:00Z"}`),
				"orders/ns_/nightly-3/@.json":         []byte(`{"end":"2026-05-22T04:00:00Z"}`),
				"orders/binlogs/dc1/nightly-4/@.json": []byte(`{"end":"2026-05-22T04:00:00Z"}`),
			},
			wantName: "nightly-1", wantLocation: "orders/ns_shop/nightly-1/",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cr := minimalStandbyCR("test-sc", "default")
			objects := map[string][]byte{
				"orders/binlogs/archive.json":      standbyTestDescriptor(),
				"orders/binlogs/manifest-dc1.json": manifest,
			}
			for k, v := range tc.objects {
				objects[k] = v
			}
			r, _ := newTestReconciler(t, []client.Object{cr}, &fakeStore{Objects: objects})
			updated, _ := reconcileStandby(t, r, "test-sc", "default")
			d := updated.Status.Discovered
			if d == nil {
				t.Fatal("status.discovered is nil")
			}
			if got := discoveredDump(d); got.Name != tc.wantName || got.Location != tc.wantLocation {
				t.Fatalf("latestDump = %s at %s, want %s at %s", got.Name, got.Location, tc.wantName, tc.wantLocation)
			}
		})
	}
}

// The @.json cache of a dump in a namespace directory is pruned once the
// dump is gone, as a legacy dump's is.
func TestMysqlStandbyCluster_DumpMetaCachePrunesNamespaceDirectories(t *testing.T) {
	cr := minimalStandbyCR("test-sc", "default")
	oldKey := "orders/ns_shop/orders-old/@.json"
	newKey := "orders/ns_shop/orders-new/@.json"
	store := &fakeStore{Objects: map[string][]byte{
		oldKey:                             []byte(`{"end":"2026-05-19T04:00:00Z"}`),
		newKey:                             []byte(`{"end":"2026-05-20T04:00:00Z"}`),
		"orders/binlogs/archive.json":      standbyTestDescriptor(),
		"orders/binlogs/manifest-dc1.json": []byte(`{"version":2,"archiveId":"ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa","site":"dc1","files":[]}`),
	}}
	r, _ := newTestReconciler(t, []client.Object{cr}, store)
	reconcileStandby(t, r, "test-sc", "default")
	if _, ok := r.dumpMetaCache[oldKey]; !ok {
		t.Fatalf("expected %q cached after the first scan", oldKey)
	}
	delete(store.Objects, oldKey)
	reconcileStandby(t, r, "test-sc", "default")
	if _, ok := r.dumpMetaCache[oldKey]; ok {
		t.Errorf("removed dump %q is still cached", oldKey)
	}
	if _, ok := r.dumpMetaCache[newKey]; !ok {
		t.Errorf("present dump %q should stay cached", newKey)
	}
}
