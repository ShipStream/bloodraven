package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// Coalesced divergence transitions between two status writes: both
// audit-detected (DivergentReplicaDetected -> DivergenceResolved) and
// recovery-detected (DataLossDetected -> OldPrimaryRecovered) emit both
// Events in Seq order even though neither stored status shows the block.
func TestTopologyEventOutbox_CoalescedDivergenceTransitions(t *testing.T) {
	t.Run("audit divergence detected and resolved before status write", func(t *testing.T) {
		fg := newTestFG()
		nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
		rec := record.NewFakeRecorder(20)
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
		mt := &managedTopology{tm: tm}
		r := &TopologyManagerRunner{client: c, recorder: rec, logger: testLogger(),
			managers: map[types.NamespacedName]*managedTopology{nn: mt}}

		// Initial status write so existingStatus has clean sites.
		if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
			t.Fatal(err)
		}
		drainEvents(rec)

		// Divergence detected by replica audit and then cleared before any
		// status write lands.
		const extraGTID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-7"
		tm.mu.Lock()
		tm.noteDivergenceDetectedLocked("dc2", extraGTID, 7, divergenceDetectedByAudit, "dc1")
		tm.noteDivergenceResolvedLocked("dc2")
		tm.mu.Unlock()

		if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(drainEvents(rec), "\n")
		det := strings.Index(got, "Warning DivergentReplicaDetected 7 transactions on dc2 are missing from the primary dc1")
		res := strings.Index(got, "Normal DivergenceResolved Replica dc2 no longer holds transactions the primary lacks")
		if det < 0 || res < det || strings.Count(got, "\n") != 1 {
			t.Fatalf("events = %q, want DivergentReplicaDetected then DivergenceResolved", got)
		}
		tm.mu.RLock()
		left := len(tm.eventOutbox.entries)
		tm.mu.RUnlock()
		if left != 0 {
			t.Fatalf("%d outbox entries left, want 0", left)
		}
	})

	t.Run("recovery data loss detected and recovered before status write", func(t *testing.T) {
		fg := newTestFG()
		nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
		c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
		rec := record.NewFakeRecorder(20)
		tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
		mt := &managedTopology{tm: tm}
		r := &TopologyManagerRunner{client: c, recorder: rec, logger: testLogger(),
			managers: map[types.NamespacedName]*managedTopology{nn: mt}}

		if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
			t.Fatal(err)
		}
		drainEvents(rec)

		tm.mu.Lock()
		tm.noteDivergenceDetectedLocked("dc1", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-4", 4, divergenceDetectedByRecovery, "dc2")
		tm.noteOldPrimaryRecoveredLocked("dc1")
		tm.mu.Unlock()

		if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(drainEvents(rec), "\n")
		det := strings.Index(got, "Warning DataLossDetected 4 divergent transactions on dc1 did not replicate before failover")
		recov := strings.Index(got, "Normal OldPrimaryRecovered Old primary dc1 recovered and is now replicating")
		if det < 0 || recov < det || strings.Count(got, "\n") != 1 {
			t.Fatalf("events = %q, want DataLossDetected then OldPrimaryRecovered", got)
		}
	})
}

// Two FailoverExecuted promotions between status writes — including a
// round-trip dc1 -> dc2 -> dc1 where the final LastFailoverTarget matches
// the previously persisted target — emit both FailoverExecuted Events in
// order. Re-recording the same promotion (same second and target) does not
// duplicate the Event.
func TestTopologyEventOutbox_MultipleFailoversBetweenStatusWrites(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
	rec := record.NewFakeRecorder(20)
	tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	mt := &managedTopology{tm: tm}
	r := &TopologyManagerRunner{client: c, recorder: rec, logger: testLogger(),
		managers: map[types.NamespacedName]*managedTopology{nn: mt}}

	// Start with dc1 already persisted as lastFailoverTarget.
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	tm.SetLastFailover(t0)
	tm.SetLastFailoverTarget("dc1")
	if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
		t.Fatal(err)
	}
	if evs := drainEvents(rec); len(evs) != 0 {
		t.Fatalf("restored failover target emitted events = %v, want none", evs)
	}

	// Two promotions happen before any status write lands: dc2, then back to dc1.
	// Also re-record the dc2 promotion at the same second to verify sameEvent dedup.
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)
	tm.recordPromotion(context.Background(), t1, "dc2", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10", "dc1")
	tm.recordPromotion(context.Background(), t1, "dc2", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10", "dc1")
	tm.recordPromotion(context.Background(), t2, "dc1", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-15", "dc2")

	if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(drainEvents(rec), "\n")
	first := strings.Index(got, "Normal FailoverExecuted Failover completed: dc2 promoted as new primary")
	second := strings.Index(got, "Normal FailoverExecuted Failover completed: dc1 promoted as new primary")
	if first < 0 || second < first || strings.Count(got, "FailoverExecuted") != 2 {
		t.Fatalf("events = %q, want dc2 then dc1 FailoverExecuted once each", got)
	}

	// A subsequent write with no new promotions emits nothing.
	if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
		t.Fatal(err)
	}
	if evs := drainEvents(rec); len(evs) != 0 {
		t.Fatalf("second write emitted duplicate events: %v", evs)
	}
}

// A failed status write while an old primary is in recovery followed by
// recovery completion still emits OldPrimaryRecovered once a status write
// lands (even though the persisted status never showed RecoveryInProgress).
func TestTopologyEventOutbox_FailedWriteFollowedByOldPrimaryRecovery(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	failWrites := true
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if failWrites {
					return errors.New("etcdserver: request timed out")
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	rec := record.NewFakeRecorder(20)
	primary := &mockMySQL{readOnly: false}
	oldPrimary := &mockMySQL{readOnly: true}
	tm, _, _ := newTestTopologyManager(primary, oldPrimary)
	mt := &managedTopology{tm: tm}
	r := &TopologyManagerRunner{client: c, recorder: rec, logger: testLogger(),
		managers: map[types.NamespacedName]*managedTopology{nn: mt}}

	// Persist baseline healthy status.
	failWrites = false
	if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
		t.Fatal(err)
	}
	drainEvents(rec)

	// Mark the follower in recovery and fail the status write that would persist it.
	site := tm.sites[1].name
	failWrites = true
	tm.SetRecoveryInProgress(site)
	if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err == nil {
		t.Fatal("expected status write failure")
	}

	// Follower finishes replicating and clears recovery via clearHealthyRecoverySites.
	tm.mu.Lock()
	tm.sites[1].state = state.StateReadOnly
	tm.sites[1].sourceConvergenceState = sourceConvergenceConverged
	tm.recovery[site].drainComplete = true
	tm.mu.Unlock()
	cleared := tm.clearHealthyRecoverySites(context.Background(), []*mysql.ReplicaStatus{
		nil,
		{IORunning: true, SQLRunning: true, SourceHost: "dc1"},
	})
	if !cleared {
		t.Fatalf("expected clearHealthyRecoverySites to clear %s", site)
	}
	if evs := drainEvents(rec); len(evs) != 0 {
		t.Fatalf("events before any write succeeded = %v, want none", evs)
	}

	// Writes recover: OldPrimaryRecovered is emitted even though stored
	// status never saw RecoveryInProgress.
	failWrites = false
	if err := r.updateCRStatusFor(context.Background(), nn, tm.buildSnapshot(nil), mt); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(drainEvents(rec), "\n")
	if strings.Count(got, "Normal OldPrimaryRecovered Old primary "+site+" recovered and is now replicating") != 1 {
		t.Fatalf("events = %q, want one OldPrimaryRecovered Event", got)
	}
}

// Replacement manager in the same process carries unacknowledged outbox
// entries across retirement (including delayed start from retiredTopologyState)
// and does not re-emit entries already announced by the retired manager.
func TestTopologyEventOutbox_CarryAcrossReplacementManager(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
	rec := record.NewFakeRecorder(20)
	r := &TopologyManagerRunner{client: c, recorder: rec, logger: testLogger(),
		managers: map[types.NamespacedName]*managedTopology{}}

	oldTM, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	oldMT := &managedTopology{tm: oldTM, uid: fg.UID}
	r.managers[nn] = oldMT

	// Seq 1 is announced before retirement.
	oldTM.mu.Lock()
	oldTM.noteFailoverExecutedLocked("dc2")
	oldTM.mu.Unlock()
	if err := r.updateCRStatusFor(context.Background(), nn, oldTM.buildSnapshot(nil), oldMT); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(drainEvents(rec), "\n"); strings.Count(got, "FailoverExecuted") != 1 {
		t.Fatalf("first manager events = %q, want one FailoverExecuted", got)
	}

	// Seq 2 and 3 happen on oldTM without any status write before retirement.
	oldTM.mu.Lock()
	oldTM.noteDivergenceDetectedLocked("dc1", "cccccccc-cccc-cccc-cccc-cccccccccccc:1-3", 3, divergenceDetectedByAudit, "dc2")
	oldTM.noteDivergenceResolvedLocked("dc1")
	oldTM.mu.Unlock()

	r.mu.Lock()
	r.retireManagerLocked(nn, oldMT)
	stashed := r.retiredTopologyState[nn]
	r.mu.Unlock()
	if stashed != oldMT {
		t.Fatal("retired manager not stashed in retiredTopologyState")
	}

	// Replacement manager carries unacknowledged entries and announced Seq.
	newTM, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	newTM.carryOwnLossReports(stashed.tm)
	announced, announcedSeq := stashed.eventAnnouncedCopy()
	newMT := &managedTopology{tm: newTM, uid: fg.UID, ownLossAnnounced: announced, eventAnnouncedSeq: announcedSeq}
	r.registerManager(nn, newMT)

	if err := r.updateCRStatusFor(context.Background(), nn, newTM.buildSnapshot(nil), newMT); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(drainEvents(rec), "\n")
	if strings.Contains(got, "FailoverExecuted") {
		t.Fatalf("replacement re-emitted already-announced FailoverExecuted: %q", got)
	}
	det := strings.Index(got, "Warning DivergentReplicaDetected 3 transactions on dc1")
	res := strings.Index(got, "Normal DivergenceResolved Replica dc1")
	if det < 0 || res < det {
		t.Fatalf("replacement events = %q, want carried DivergentReplicaDetected then DivergenceResolved", got)
	}
}

// Unchanged status with pending non-own-loss outbox entries confirms the
// stored status via an uncached read, emits and acknowledges the entries,
// and emits nothing on subsequent passes.
func TestTopologyEventOutbox_UncachedNoOpConfirmationDrainsOnce(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	var updates, uncachedReads int
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				updates++
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	reader := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			uncachedReads++
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	rec := record.NewFakeRecorder(20)
	tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	mt := &managedTopology{tm: tm}
	r := &TopologyManagerRunner{client: c, apiReader: reader, recorder: rec, logger: testLogger(),
		managers: map[types.NamespacedName]*managedTopology{nn: mt}}

	// Initial write persists baseline status.
	baseSnap := tm.buildSnapshot(nil)
	if err := r.updateCRStatusFor(context.Background(), nn, baseSnap, mt); err != nil {
		t.Fatal(err)
	}
	drainEvents(rec)
	updatesBefore := updates

	// Coalesced divergence + resolution leaves status identical to stored.
	tm.mu.Lock()
	tm.noteDivergenceDetectedLocked("dc2", "dddddddd-dddd-dddd-dddd-dddddddddddd:1-2", 2, divergenceDetectedByAudit, "dc1")
	tm.noteDivergenceResolvedLocked("dc2")
	tm.mu.Unlock()
	snap := baseSnap
	snap.TopologyEvents, snap.TopologyEventSeq = tm.topologyEventOutboxLocked()

	if err := r.updateCRStatusFor(context.Background(), nn, snap, mt); err != nil {
		t.Fatal(err)
	}
	if updates != updatesBefore {
		t.Fatalf("status writes = %d, want 0 on unchanged status", updates-updatesBefore)
	}
	if uncachedReads != 1 {
		t.Fatalf("uncached reads = %d, want 1", uncachedReads)
	}
	got := strings.Join(drainEvents(rec), "\n")
	det := strings.Index(got, "Warning DivergentReplicaDetected 2 transactions on dc2")
	res := strings.Index(got, "Normal DivergenceResolved Replica dc2")
	if det < 0 || res < det {
		t.Fatalf("events = %q, want DivergentReplicaDetected then DivergenceResolved", got)
	}

	// Subsequent pass with the same snapshot or a fresh snapshot emits nothing.
	if err := r.updateCRStatusFor(context.Background(), nn, snap, mt); err != nil {
		t.Fatal(err)
	}
	freshSnap := baseSnap
	freshSnap.TopologyEvents, freshSnap.TopologyEventSeq = tm.topologyEventOutboxLocked()
	if err := r.updateCRStatusFor(context.Background(), nn, freshSnap, mt); err != nil {
		t.Fatal(err)
	}
	if evs := drainEvents(rec); len(evs) != 0 {
		t.Fatalf("subsequent passes emitted duplicate events: %v", evs)
	}
}
