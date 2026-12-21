package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// Review C4 (#270): mysqlsh writes the completion time to @.done.json, not
// @.json. The newest dump is chosen by that time across both layouts; a dump
// without @.done.json (still running, or failed) loses to every finished
// one, and once it finishes a later scan picks it up.
func TestMysqlStandbyCluster_NewestDumpByDoneJSONAcrossLayouts(t *testing.T) {
	cr := minimalStandbyCR("test-sc", "default")
	store := &fakeStore{Objects: map[string][]byte{
		"orders/binlogs/archive.json":      standbyTestDescriptor(),
		"orders/binlogs/manifest-dc1.json": []byte(`{"version":2,"archiveId":"ar1-aaaaaaaaaaaaaaaaaaaaaaaaaa","site":"dc1","files":[]}`),
		// Legacy and lexicographically first, but older.
		"orders/a-legacy/@.json":      []byte(`{"gtidExecuted":"old:1-5"}`),
		"orders/a-legacy/@.done.json": []byte(`{"end":"2026-05-19 04:00:00"}`),
		// The newest finished dump.
		"orders/ns_shop/nightly-2/@.json":      []byte(`{"gtidExecuted":"new:1-9"}`),
		"orders/ns_shop/nightly-2/@.done.json": []byte(`{"end":"2026-05-20 04:00:00"}`),
		// Lexicographically last, still running.
		"orders/ns_zoo/nightly-3/@.json": []byte(`{"gtidExecuted":"running:1-1"}`),
	}}
	r, _ := newTestReconciler(t, []client.Object{cr}, store)
	updated, _ := reconcileStandby(t, r, "test-sc", "default")
	got := discoveredDump(updated.Status.Discovered)
	if got.Location != "orders/ns_shop/nightly-2/" || got.GtidExecuted != "new:1-9" || got.CompletionTime == nil ||
		!got.CompletionTime.Equal(&metav1.Time{Time: time.Date(2026, 5, 20, 4, 0, 0, 0, time.UTC)}) {
		t.Fatalf("latestDump = %+v, want the finished ns_shop/nightly-2 ending 2026-05-20T04:00:00Z", got)
	}

	store.Objects["orders/ns_zoo/nightly-3/@.done.json"] = []byte(`{"end":"2026-05-21 04:00:00"}`)
	updated, _ = reconcileStandby(t, r, "test-sc", "default")
	if got := discoveredDump(updated.Status.Discovered); got.Location != "orders/ns_zoo/nightly-3/" {
		t.Fatalf("latestDump = %s, want the dump that has finished since the last scan", got.Location)
	}
}
