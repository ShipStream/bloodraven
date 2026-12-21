package controller

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// fenceGateTiming is a sidecarTiming record as the reconciler writes it.
func fenceGateTiming() *v1beta1.SidecarFenceTimingRecord {
	return &v1beta1.SidecarFenceTimingRecord{
		LeaseTimeout:      metav1.Duration{Duration: time.Minute},
		PeerCheckInterval: metav1.Duration{Duration: 5 * time.Second},
		Peers:             1,
		WitnessSites:      []string{"dc1", "dc2"},
		LegacyPossible:    true,
		UpdatedAt:         metav1.NewTime(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)),
	}
}

func fenceGateSnap(active, pod string, failures ...FenceFailureEntry) TopologySnapshot {
	return TopologySnapshot{
		Sites: []SiteSnapshot{
			{Name: "dc1", State: state.StateWritable},
			{Name: "dc2", State: state.StateReadOnly},
		},
		ActiveSite:     active,
		ActivePod:      pod,
		ObservedAt:     time.Date(2026, 12, 1, 12, 5, 0, 0, time.UTC),
		FenceGateKnown: true,
		FenceFailures:  failures,
	}
}

// The merge writes lastPrimary and the fence failures, keeps sidecarTiming
// (the reconciler's), and NoPrimary never clears lastPrimary.
func TestStatusMerge_PreservesFenceGateOwnership(t *testing.T) {
	st := &v1beta1.MysqlFailoverGroupStatus{FenceGate: &v1beta1.FenceGateStatus{SidecarTiming: fenceGateTiming()}}
	failure := FenceFailureEntry{Site: "dc2", Pod: "mysql-dc2-b", ReportedAt: time.Date(2026, 12, 1, 12, 4, 0, 0, time.UTC)}
	if !MergeTopologySnapshotStatus(st, fenceGateSnap("dc1", "mysql-dc1-a", failure)) {
		t.Fatal("merge refused")
	}
	fg := st.FenceGate
	if fg == nil || fg.LastPrimary == nil || fg.LastPrimary.Site != "dc1" || fg.LastPrimary.Pod != "mysql-dc1-a" {
		t.Fatalf("lastPrimary = %+v, want dc1/mysql-dc1-a", fg)
	}
	if fg.SidecarTiming == nil || fg.SidecarTiming.LeaseTimeout.Duration != time.Minute || !fg.SidecarTiming.LegacyPossible {
		t.Fatalf("the merge changed sidecarTiming: %+v", fg.SidecarTiming)
	}
	if len(fg.UnresolvedFenceFailures) != 1 || fg.UnresolvedFenceFailures[0].Pod != "mysql-dc2-b" {
		t.Fatalf("unresolvedFenceFailures = %+v", fg.UnresolvedFenceFailures)
	}
	observed := fg.LastPrimary.ObservedAt

	// The same primary again does not move the record (no write per poll).
	later := fenceGateSnap("dc1", "mysql-dc1-a")
	later.ObservedAt = later.ObservedAt.Add(time.Minute)
	MergeTopologySnapshotStatus(st, later)
	if !st.FenceGate.LastPrimary.ObservedAt.Equal(&observed) {
		t.Errorf("an unchanged primary rewrote lastPrimary.observedAt: %v -> %v", observed, st.FenceGate.LastPrimary.ObservedAt)
	}
	if len(st.FenceGate.UnresolvedFenceFailures) != 0 {
		t.Errorf("a lifted failure stayed in status: %+v", st.FenceGate.UnresolvedFenceFailures)
	}

	// NoPrimary keeps it.
	MergeTopologySnapshotStatus(st, fenceGateSnap("", ""))
	if lp := st.FenceGate.LastPrimary; lp == nil || lp.Site != "dc1" || lp.Pod != "mysql-dc1-a" {
		t.Errorf("NoPrimary changed lastPrimary: %+v", lp)
	}
	// A primary whose pod is not known keeps the same site's pod; another
	// site replaces the record.
	MergeTopologySnapshotStatus(st, fenceGateSnap("dc1", ""))
	if lp := st.FenceGate.LastPrimary; lp.Pod != "mysql-dc1-a" {
		t.Errorf("an unknown pod of the same site cleared lastPrimary.pod: %+v", lp)
	}
	MergeTopologySnapshotStatus(st, fenceGateSnap("dc2", ""))
	if lp := st.FenceGate.LastPrimary; lp.Site != "dc2" || lp.Pod != "" {
		t.Errorf("another primary site = %+v, want dc2 with no pod", lp)
	}

	// A snapshot not built by a TopologyManager leaves the subtree alone.
	before := st.FenceGate.DeepCopy()
	MergeTopologySnapshotStatus(st, TopologySnapshot{ActiveSite: "dc1", ActivePod: "x", Sites: later.Sites})
	if st.FenceGate.LastPrimary.Site != before.LastPrimary.Site {
		t.Errorf("a snapshot without the fence gate wrote lastPrimary: %+v", st.FenceGate.LastPrimary)
	}
}

// concurrentTimingWriter simulates the group reconciler raising the
// sidecar timing ceiling between the topology write's read and its write.
func concurrentTimingWriter(nn types.NamespacedName, timing *v1beta1.SidecarFenceTimingRecord) interceptor.Funcs {
	fired := false
	return interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if !fired {
				fired = true
				var latest v1beta1.MysqlFailoverGroup
				if err := c.Get(ctx, nn, &latest); err != nil {
					return err
				}
				if latest.Status.FenceGate == nil {
					latest.Status.FenceGate = &v1beta1.FenceGateStatus{}
				}
				latest.Status.FenceGate.SidecarTiming = timing.DeepCopy()
				if err := c.Status().Update(ctx, &latest); err != nil {
					return err
				}
			}
			return c.Status().Update(ctx, obj, opts...)
		},
	}
}

// The runner's full status write keeps the reconciler's sidecarTiming even
// when the reconciler wrote it after the runner read the object.
func TestUpdateCRStatus_KeepsConcurrentSidecarTiming(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	c := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg).
		WithInterceptorFuncs(concurrentTimingWriter(nn, fenceGateTiming())).
		Build()
	runner := &TopologyManagerRunner{
		client:   c,
		logger:   slog.New(slog.NewJSONHandler(os.Stderr, nil)),
		managers: make(map[types.NamespacedName]*managedTopology),
	}
	if err := runner.updateCRStatus(context.Background(), nn, fenceGateSnap("dc1", "mysql-dc1-a")); err != nil {
		t.Fatalf("updateCRStatus: %v", err)
	}
	var after v1beta1.MysqlFailoverGroup
	if err := c.Get(context.Background(), nn, &after); err != nil {
		t.Fatal(err)
	}
	g := after.Status.FenceGate
	if g == nil || g.SidecarTiming == nil || g.SidecarTiming.LeaseTimeout.Duration != time.Minute {
		t.Fatalf("the topology write erased the reconciler's sidecarTiming: %+v", g)
	}
	if g.LastPrimary == nil || g.LastPrimary.Pod != "mysql-dc1-a" {
		t.Fatalf("lastPrimary = %+v", g.LastPrimary)
	}
}

// A fence failure the manager persisted and an administrator then removed
// from status is not written back, and the manager forgets it.
func TestUpdateCRStatus_AdministratorRemovedFenceFailureStaysRemoved(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	reported := clk.Now()
	tm.restoreFenceGateStatus(&v1beta1.FenceGateStatus{UnresolvedFenceFailures: []v1beta1.PodFenceFailure{
		{Site: "dc1", Pod: "mysql-dc1-a", ReportedAt: metav1.NewTime(reported)},
	}})
	tm.mu.RLock()
	snap := TopologySnapshot{ActiveSite: "", Sites: []SiteSnapshot{{Name: "dc1"}, {Name: "dc2"}}, ObservedAt: clk.Now()}
	tm.fenceGateSnapshotLocked(&snap)
	tm.mu.RUnlock()
	if len(snap.FenceFailures) != 1 || !snap.FenceFailures[0].Persisted {
		t.Fatalf("restored failure not in the snapshot as persisted: %+v", snap.FenceFailures)
	}

	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	// The administrator's patch: the failure is gone from status.
	c := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg).
		Build()
	runner := &TopologyManagerRunner{
		client:   c,
		logger:   slog.New(slog.NewJSONHandler(os.Stderr, nil)),
		managers: make(map[types.NamespacedName]*managedTopology),
	}
	mt := &managedTopology{tm: tm, uid: fg.UID}
	if err := runner.updateCRStatusFor(context.Background(), nn, snap, mt); err != nil {
		t.Fatalf("updateCRStatus: %v", err)
	}
	var after v1beta1.MysqlFailoverGroup
	if err := c.Get(context.Background(), nn, &after); err != nil {
		t.Fatal(err)
	}
	if g := after.Status.FenceGate; g != nil && len(g.UnresolvedFenceFailures) > 0 {
		t.Fatalf("the removed failure was written back: %+v", g.UnresolvedFenceFailures)
	}
	tm.fence.mu.Lock()
	failures := tm.fenceFailuresLocked()
	tm.fence.mu.Unlock()
	if len(failures) != 0 {
		t.Fatalf("the manager still holds the removed failure: %+v", failures)
	}
}
