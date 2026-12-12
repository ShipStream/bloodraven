package controller

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/platform"
)

// staleListClient wraps a live client.Client and optionally serves a pinned
// snapshot from List() to simulate a lagging informer cache while Get/Patch/
// Update still hit the live API server (and apiReader reads uncached).
type staleListClient struct {
	client.Client
	mu    sync.RWMutex
	stale *v1beta1.MysqlFailoverGroupList
}

func (s *staleListClient) setStaleList(items ...v1beta1.MysqlFailoverGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(items) == 0 {
		s.stale = nil
		return
	}
	cp := make([]v1beta1.MysqlFailoverGroup, len(items))
	for i := range items {
		cp[i] = *items[i].DeepCopy()
	}
	s.stale = &v1beta1.MysqlFailoverGroupList{Items: cp}
}

func (s *staleListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	s.mu.RLock()
	stale := s.stale
	s.mu.RUnlock()
	if stale != nil {
		if fgList, ok := list.(*v1beta1.MysqlFailoverGroupList); ok {
			stale.DeepCopyInto(fgList)
			return nil
		}
	}
	return s.Client.List(ctx, list, opts...)
}

func newObservationRunner(t *testing.T, cached client.Client, apiReader client.Reader) *TopologyManagerRunner {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	r := NewTopologyManagerRunner(cached, nil, platform.NewHub(logger), nil, logger)
	r.SetAPIReader(apiReader)
	t.Cleanup(r.stopAll)
	return r
}

func managerAwaitingObservation(mt *managedTopology) bool {
	if mt == nil || mt.tm == nil {
		return false
	}
	mt.tm.mu.RLock()
	defer mt.tm.mu.RUnlock()
	return mt.tm.awaitingPrimaryObservation
}

// TestRunnerSync_StaleInformerSnapshotsAcrossTwoPasses verifies C17:
//  1. A stale informer snapshot across two sync passes cannot clear an active
//     primary-observation hold (even if the stale snapshot still shows an old
//     intact status or predates the marker).
//  2. Once the hold is cleared with current authority on the live API server,
//     a subsequent sync pass that receives a stale informer snapshot with lost
//     status does not re-arm the hold because sync verifies via apiReader.
func TestRunnerSync_StaleInformerSnapshotsAcrossTwoPasses(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.UID = "uid-stale-1"
	fg.Status = v1beta1.MysqlFailoverGroupStatus{}
	fg.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}

	secret := newTestSecret()
	secret.Data = lifecycleSecretData()

	live := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg, secret).Build()
	cached := &staleListClient{Client: live}
	r := newObservationRunner(t, cached, live)
	nn := FailoverGroupNamespacedName(fg)

	// Pass 1: live group has lost status; sync starts the manager and persists
	// the durable awaiting-primary-observation marker.
	mustSync(t, r)
	mt := registeredManager(r, nn)
	if mt == nil || !managerAwaitingObservation(mt) {
		t.Fatalf("pass 1: manager should hold primary observation (mt=%v)", mt)
	}
	armed := getFG(t, live, fg)
	if _, marked, unsupported := primaryObservationState(armed); !marked || unsupported {
		t.Fatalf("pass 1: marker not persisted on live object: annotations=%v", armed.Annotations)
	}

	// Pass 2 & Pass 3: informer cache lags and returns a stale snapshot that
	// still shows an old intact status (ActiveSite="dc1", TopologyGeneration=5,
	// no observation annotation). Across two sync passes, the hold must remain
	// armed both in memory and on the live API server.
	staleIntact := fg.DeepCopy()
	staleIntact.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}
	staleIntact.Status = v1beta1.MysqlFailoverGroupStatus{
		ActiveSite:         "dc1",
		TopologyGeneration: 5,
	}
	cached.setStaleList(*staleIntact)

	mustSync(t, r)
	mustSync(t, r)

	if !managerAwaitingObservation(registeredManager(r, nn)) {
		t.Fatal("stale intact informer snapshots cleared the in-memory observation hold")
	}
	afterStale := getFG(t, live, fg)
	if _, marked, _ := primaryObservationState(afterStale); !marked {
		t.Fatal("stale intact informer snapshots cleared the durable observation marker")
	}

	// Now clear the hold with current authority (simulating an observed unique
	// writable primary candidate).
	cleared, err := r.clearPrimaryObservation(ctx, nn, fg.UID, true)
	if err != nil || !cleared {
		t.Fatalf("clearPrimaryObservation(observed=true) = (%v, %v), want (true, nil)", cleared, err)
	}
	mt.tm.mu.Lock()
	mt.tm.awaitingPrimaryObservation = false
	mt.tm.mu.Unlock()

	// Next two sync passes receive a stale informer snapshot that still has
	// lost status + failover annotation (predating the clear). Because sync
	// reads uncached via apiReader, it must NOT re-arm the hold.
	staleLost := fg.DeepCopy()
	staleLost.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}
	staleLost.Status = v1beta1.MysqlFailoverGroupStatus{}
	cached.setStaleList(*staleLost)

	mustSync(t, r)
	mustSync(t, r)

	if managerAwaitingObservation(registeredManager(r, nn)) {
		t.Fatal("stale lost-status informer snapshot re-armed the observation hold after authoritative clear")
	}
	finalFG := getFG(t, live, fg)
	if needsPrimaryObservation(finalFG) {
		t.Fatalf("live object re-armed observation hold from stale snapshot: annotations=%v status=%+v", finalFG.Annotations, finalFG.Status)
	}
}

// TestRunnerSync_OperatorAndLeaderReplacementPreservesHold verifies that when
// a leader/operator runner stops and a brand-new runner takes over leadership,
// the primary-observation hold survives even if status fields were written in
// the meantime, and clears only when current authority is observed.
func TestRunnerSync_OperatorAndLeaderReplacementPreservesHold(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.UID = "uid-leader-1"
	fg.Status = v1beta1.MysqlFailoverGroupStatus{}
	fg.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}

	secret := newTestSecret()
	secret.Data = lifecycleSecretData()

	live := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg, secret).Build()
	nn := FailoverGroupNamespacedName(fg)

	// Leader 1 discovers the group and persists the observation hold.
	leader1 := newObservationRunner(t, live, live)
	mustSync(t, leader1)
	if !managerAwaitingObservation(registeredManager(leader1, nn)) {
		t.Fatal("leader 1 did not arm primary observation hold")
	}

	// Simulate a status write landing before leader 1 steps down.
	fresh := getFG(t, live, fg)
	fresh.Status.ActiveSite = "dc1"
	fresh.Status.TopologyGeneration = 4
	if err := live.Status().Update(ctx, fresh); err != nil {
		t.Fatalf("update status: %v", err)
	}

	// Leader 1 loses leadership / operator restarts.
	leader1.stopAll()

	// Leader 2 starts fresh with no in-memory state from leader 1.
	leader2 := newObservationRunner(t, live, live)
	mustSync(t, leader2)
	mt2 := registeredManager(leader2, nn)
	if mt2 == nil || !managerAwaitingObservation(mt2) {
		t.Fatal("replacement leader did not preserve primary observation hold across restart")
	}

	// Without observed primary authority, clearing must be refused.
	cleared, err := leader2.clearPrimaryObservation(ctx, nn, fg.UID, false)
	if err != nil || cleared {
		t.Fatalf("replacement leader cleared hold without authority: cleared=%v err=%v", cleared, err)
	}
	if DeploymentUnstableReason(getFG(t, live, fg)) != v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("deployment reason = %q, want %q", DeploymentUnstableReason(getFG(t, live, fg)), v1beta1.ReasonAwaitingPrimaryObservation)
	}

	// With current authority observed, the hold clears cleanly.
	cleared, err = leader2.clearPrimaryObservation(ctx, nn, fg.UID, true)
	if err != nil || !cleared {
		t.Fatalf("replacement leader failed to clear hold with authority: cleared=%v err=%v", cleared, err)
	}
	if needsPrimaryObservation(getFG(t, live, fg)) {
		t.Fatal("hold still active after authoritative clear on replacement leader")
	}
}

// TestRunnerSync_RecreatedGroupNewUID verifies that recreating a group under
// the same NamespacedName with a new UID retires the old manager, does not
// inherit the old incarnation's observation hold, and prevents the old
// incarnation's callbacks from clearing a hold belonging to the new UID.
func TestRunnerSync_RecreatedGroupNewUID(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.UID = "uid-incarnation-1"
	fg.Status = v1beta1.MysqlFailoverGroupStatus{}
	fg.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}

	secret := newTestSecret()
	secret.Data = lifecycleSecretData()

	live := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg, secret).Build()
	r := newObservationRunner(t, live, live)
	nn := FailoverGroupNamespacedName(fg)

	mustSync(t, r)
	mt1 := registeredManager(r, nn)
	if mt1 == nil || !managerAwaitingObservation(mt1) {
		t.Fatal("incarnation 1 did not arm observation hold")
	}
	oldMarker := getFG(t, live, fg).Annotations[v1beta1.AwaitingPrimaryObservationAnnotation]
	if oldMarker == "" {
		t.Fatal("incarnation 1 marker missing")
	}

	// Delete incarnation 1 and recreate under the same name with a new UID,
	// carrying the stale marker from incarnation 1 (e.g. from a manifest backup)
	// but no failover annotations of its own.
	if err := live.Delete(ctx, getFG(t, live, fg)); err != nil {
		t.Fatalf("delete incarnation 1: %v", err)
	}
	fg2 := newTestFG()
	fg2.UID = "uid-incarnation-2"
	fg2.Annotations = map[string]string{
		v1beta1.AwaitingPrimaryObservationAnnotation: oldMarker,
	}
	if err := live.Create(ctx, fg2); err != nil {
		t.Fatalf("create incarnation 2: %v", err)
	}

	mustSync(t, r)
	mt2 := registeredManager(r, nn)
	if mt2 == nil || mt2 == mt1 || !managerStopped(mt1) {
		t.Fatalf("recreation did not replace manager (same=%v oldStopped=%v)", mt2 == mt1, managerStopped(mt1))
	}
	if managerAwaitingObservation(mt2) {
		t.Fatal("incarnation 2 inherited incarnation 1's observation hold despite a new UID")
	}

	// Now suppose incarnation 2 itself loses status and gets its own hold.
	// Incarnation 1's clearPrimaryObservation (bound to uid-incarnation-1)
	// must NOT clear incarnation 2's hold.
	cur2 := getFG(t, live, fg2)
	cur2.Annotations[v1beta1.LastFailoverTargetAnnotation] = "dc1"
	if err := live.Update(ctx, cur2); err != nil {
		t.Fatalf("annotate incarnation 2: %v", err)
	}
	mustSync(t, r)
	if !managerAwaitingObservation(mt2) {
		t.Fatal("incarnation 2 did not arm its own observation hold after status loss")
	}
	clearedByOld, err := r.clearPrimaryObservation(ctx, nn, "uid-incarnation-1", true)
	if err != nil || clearedByOld {
		t.Fatalf("incarnation 1 cleared incarnation 2's hold: cleared=%v err=%v", clearedByOld, err)
	}
	if !needsPrimaryObservation(getFG(t, live, fg2)) {
		t.Fatal("incarnation 2 hold was cleared by incarnation 1 UID")
	}
}

// TestRunnerSync_IntactStatusControlDoesNotArmHold verifies the control case:
// a group with intact status (ActiveSite and TopologyGeneration set) starts
// without arming the primary-observation hold across multiple sync passes and
// across leader replacement.
func TestRunnerSync_IntactStatusControlDoesNotArmHold(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.UID = "uid-intact-control"
	fg.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}
	fg.Status = v1beta1.MysqlFailoverGroupStatus{
		ActiveSite:         "dc1",
		TopologyGeneration: 3,
		Conditions: []metav1.Condition{{
			Type:   v1beta1.ConditionReady,
			Status: metav1.ConditionTrue,
			Reason: v1beta1.ReasonHealthy,
		}},
	}

	secret := newTestSecret()
	secret.Data = lifecycleSecretData()

	live := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg, secret).Build()
	nn := FailoverGroupNamespacedName(fg)

	r1 := newObservationRunner(t, live, live)
	mustSync(t, r1)
	mustSync(t, r1)

	if managerAwaitingObservation(registeredManager(r1, nn)) {
		t.Fatal("intact-status control armed primary observation hold")
	}
	stored := getFG(t, live, fg)
	if _, marked, _ := primaryObservationState(stored); marked {
		t.Fatalf("intact-status control persisted observation marker: %v", stored.Annotations)
	}

	// Leader replacement on intact status also remains unheld.
	r1.stopAll()
	r2 := newObservationRunner(t, live, live)
	mustSync(t, r2)
	if managerAwaitingObservation(registeredManager(r2, nn)) {
		t.Fatal("replacement leader armed observation hold on intact-status control")
	}
	_ = ctx
}
