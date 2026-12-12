package component

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// A-89 (R11): the status fields marked Durable carry state the operator
// cannot reconstruct from the sites. These cases pin what a lost status
// does and does not cause. The PITR archive bindings' case is
// TestPITRBindingStatusWipeAndIntegrity.

func durableTestGroup(annotations map[string]string) *v1beta1.MysqlFailoverGroup {
	return &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "default", UID: "lion-uid", Annotations: annotations},
		Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{
			{Name: "dc1", ServerID: 101, Role: v1beta1.SiteRolePrimaryCandidate},
			{Name: "dc2", ServerID: 102, Role: v1beta1.SiteRolePrimaryCandidate},
		}},
	}
}

func noopRecorder() controller.FailoverStateRecorder {
	return recorderFunc(func(context.Context, controller.FailoverRecord) error { return nil })
}

// runningGroupSites are two sites that hold data: a writable primary and a
// replica with replication metadata.
func runningGroupSites() (*mockMySQL, *mockMySQL) {
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100"}
	dc2 := &mockMySQL{
		readOnly: true, gtidExecuted: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-100",
		replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-lion-dc1.default.svc.cluster.local"},
	}
	return dc1, dc2
}

// Status emptied on a running group whose sites hold data, with the
// out-of-band annotation copy of the failover record present: the
// operator rehydrates the record from the annotations, does not take the
// group for a fresh deploy (no bootstrap clone), and fences deployment
// leases while status names no active site.
func TestDurableStatus_LostStatusOnRunningGroup(t *testing.T) {
	dc1, dc2 := runningGroupSites()
	h := newBootstrapHarness(t, dc1, dc2)
	failedAt := h.clock.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	ann, err := controller.FailoverRecordAnnotations(controller.FailoverRecord{
		LastFailover: failedAt, LastFailoverTarget: "dc1", PromotionGtidExecuted: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-90",
	})
	if err != nil {
		t.Fatal(err)
	}
	fg := durableTestGroup(ann) // status is empty: lost
	if reason := controller.DeploymentUnstableReason(fg); reason == "" {
		t.Fatal("deployment leases are not fenced while status names no active site")
	}

	h.tm.RestoreFailoverStateForSim(fg, noopRecorder())
	rec, ok := h.tm.FailoverRecordForSim()
	if !ok || rec.LastFailoverTarget != "dc1" || !rec.LastFailover.Equal(failedAt) ||
		rec.PromotionGtidExecuted != "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-90" {
		t.Fatalf("failover record not rehydrated from the annotations: %+v (ok=%t)", rec, ok)
	}

	h.pollN(6)
	time.Sleep(50 * time.Millisecond) // a wrongly started bootstrap runs in a goroutine
	for name, m := range map[string]*mockMySQL{"dc1": dc1, "dc2": dc2} {
		m.mu.Lock()
		cloned := m.cloneInstanceCalled
		m.mu.Unlock()
		if cloned {
			t.Errorf("%s was recloned: a lost status made a running group look like a fresh deploy", name)
		}
	}
	if phase := h.tm.BootstrapPhase(); phase != controller.BootstrapPhaseNone {
		t.Errorf("bootstrap phase %q, want none", phase)
	}
	if dc1.isReadOnly() || !dc2.isReadOnly() {
		t.Errorf("roles changed: dc1 read-only=%t dc2 read-only=%t", dc1.isReadOnly(), dc2.isReadOnly())
	}
}

// publishStatus records every snapshot tm publishes into fg's status the way
// the runner's status write does, so a later manager can be restored from
// what the first one wrote. Poll calls the callback synchronously; the
// lock guards fg against a callback from a background goroutine.
func publishStatus(tm *controller.TopologyManager, fg *v1beta1.MysqlFailoverGroup, mu *sync.Mutex) {
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		mu.Lock()
		defer mu.Unlock()
		controller.MergeTopologySnapshotStatus(&fg.Status, snap)
	}
}

// A true fresh deploy: no status, no annotations and no replication
// metadata. Bootstrap proceeds as it always has.
func TestDurableStatus_FreshDeployBootstraps(t *testing.T) {
	dc1 := &mockMySQL{readOnly: false}
	dc2 := &mockMySQL{readOnly: false}
	h := newBootstrapHarness(t, dc1, dc2)
	fg := durableTestGroup(nil)
	h.tm.RestoreFailoverStateForSim(fg, noopRecorder())
	if _, ok := h.tm.FailoverRecordForSim(); ok {
		t.Fatal("a fresh deploy restored a failover record")
	}
	h.pollN(3)
	waitForPhase(t, h.tm, controller.BootstrapPhaseDone, 2*time.Second)
	dc2.mu.Lock()
	cloned := dc2.cloneInstanceCalled
	dc2.mu.Unlock()
	if !cloned {
		t.Fatal("a fresh deploy was not bootstrapped")
	}
}

// status.plannedFailoverHold and the AutomaticFailoverHeld condition lost
// together: the planned-failover-terminal marker, the hold's out-of-band
// copy, keeps automation held and deployment leases fenced until the hold
// is acknowledged. With every copy gone nothing holds: that is why the
// hold is Durable.
func TestDurableStatus_LostHoldKeptByTerminalMarker(t *testing.T) {
	marker := controller.TerminalMarker{
		RunID:   "6c1f3e8a-0d7b-4c41-9d25-6a1c2f6e9b10",
		Outcome: v1beta1.PlannedFailoverOutcomeManualRecoveryRequired,
		Reason:  v1beta1.PlannedFailoverReasonPromotionUnconfirmed,
	}
	fg := durableTestGroup(map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: marker.String()})
	fg.Status.ActiveSite = "dc1"
	fg.Status.Sites = []v1beta1.SiteStatus{
		{Name: "dc1", State: v1beta1.SiteStateWritable, Replication: v1beta1.SiteReplicationNotApplicable},
		{Name: "dc2", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
	}
	fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy}}

	hold := controller.PlannedHoldFrom(fg)
	if hold == nil || !hold.FromMarker || hold.RunID != marker.RunID {
		t.Fatalf("the terminal marker did not keep the hold: %+v", hold)
	}
	leases := controller.NewDeploymentLeaseManager(nil, nil, nil)
	if reason := leases.UnstableReason(fg); reason != v1beta1.UnstableReasonAutomaticFailoverHeld {
		t.Fatalf("deployment leases are not fenced by a hold the marker keeps: unstable reason %q", reason)
	}

	delete(fg.Annotations, v1beta1.PlannedFailoverTerminalAnnotation)
	if hold := controller.PlannedHoldFrom(fg); hold != nil {
		t.Fatalf("a hold survived losing every copy: %+v", hold)
	}
	if reason := leases.UnstableReason(fg); reason != "" {
		t.Fatalf("control: the group without any hold copy is unstable (%q), so the assertion above proves nothing", reason)
	}
}

// lostStatusAnnotations is the annotation copy of a failover record that
// names target an hour before now.
func lostStatusAnnotations(t *testing.T, now time.Time, target string) map[string]string {
	t.Helper()
	ann, err := controller.FailoverRecordAnnotations(controller.FailoverRecord{
		LastFailover: now.Add(-time.Hour).UTC().Truncate(time.Second), LastFailoverTarget: target,
	})
	if err != nil {
		t.Fatal(err)
	}
	return ann
}

// A lost status beside a healthy unique primary: the status names it once
// it is classified, and a later loss of it fails over normally.
func TestDurableStatus_LostStatusBesideHealthyPrimaryFailsOver(t *testing.T) {
	dc1, dc2 := runningGroupSites()
	h := newBootstrapHarness(t, dc1, dc2)
	fg := durableTestGroup(lostStatusAnnotations(t, h.clock.Now(), "dc1"))
	var mu sync.Mutex
	publishStatus(h.tm, fg, &mu)
	h.tm.RestoreFailoverStateForSim(fg.DeepCopy(), noopRecorder())
	h.pollN(2) // RecoveryThreshold
	mu.Lock()
	active, gen := fg.Status.ActiveSite, fg.Status.TopologyGeneration
	mu.Unlock()
	if active != "dc1" || gen == 0 {
		t.Fatalf("a healthy unique primary was not published: activeSite %q, topologyGeneration %d", active, gen)
	}
	dc1.setError(errDown)
	h.pollN(10)
	if dc2.isReadOnly() {
		t.Fatal("no failover after the healthy primary was lost")
	}
}

// An initFromBackup restore into a new group (no status, no annotations)
// is not a lost status: its seed is made writable and published.
func TestDurableStatus_RestoreSeedIsMadeWritable(t *testing.T) {
	dc1 := &mockMySQL{readOnly: true, superReadOnly: true}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true}
	h := newBootstrapHarness(t, dc1, dc2)
	h.tm.SetAutoBootstrapSuppressed(true)
	h.tm.RestoreFailoverStateForSim(durableTestGroup(nil), noopRecorder())
	h.pollN(6)
	if seedFenced(dc1) {
		t.Fatal("the initFromBackup seed was not made writable")
	}
	if got := h.tm.Status().ActiveSite; got != "dc1" {
		t.Fatalf("active site = %q, want the seed dc1", got)
	}
}

func TestDurableStatus_ProductionStatusWriterPreservesObservationHold(t *testing.T) {
	ctx := context.Background()
	dc1, dc2 := runningGroupSites()
	dc1.setError(errDown)
	h := newBootstrapHarness(t, dc1, dc2)
	fg := durableTestGroup(lostStatusAnnotations(t, h.clock.Now(), "dc1"))
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(fg).WithObjects(fg).Build()
	r := controller.NewTopologyManagerRunner(c, nil, nil, nil, slog.New(slog.DiscardHandler))
	r.SetAPIReader(c)
	nn := client.ObjectKeyFromObject(fg)
	bind := func() {
		t.Helper()
		if err := c.Get(ctx, nn, fg); err != nil {
			t.Fatal(err)
		}
		r.SetManagerForTest(nn, h.tm)
		if err := r.BindPrimaryObservation(ctx, h.tm, fg); err != nil {
			t.Fatal(err)
		}
		h.tm.RestoreFailoverStateForSim(fg, noopRecorder())
		h.tm.StatusCallback = func(snap controller.TopologySnapshot) {
			if err := r.WriteStatusForTest(ctx, nn, snap); err != nil {
				t.Error(err)
			}
		}
	}
	bind()
	h.pollN(6)
	h = newBootstrapHarness(t, dc1, dc2)
	bind()
	h.pollN(6)
	if !dc2.isReadOnly() {
		t.Fatal("the replacement promoted without observing a primary")
	}
	if err := c.Get(ctx, nn, fg); err != nil {
		t.Fatal(err)
	}
	if controller.DeploymentUnstableReason(fg) != v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("leases lost their observation hold after the status writes: %+v", fg.Status)
	}
}
