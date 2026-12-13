package controller

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The ordering of the two status writers that report a bootstrap (#366):
// the full status write, computed from a poll's snapshot, and the
// bootstrap goroutine's short write (updateBootstrappingCondition). A full
// write must never store an older bootstrap state over a newer one the
// short write stored, nor an attribution whose digest binds it to inputs
// it was not computed from.

// orderingFixture is a problemsFixture whose runner has a registered
// manager (origin) and whose client can run a hook before the next status
// write reaches the API server.
type orderingFixture struct {
	*problemsFixture
	tm     *TopologyManager
	mt     *managedTopology
	before atomic.Pointer[func()]
}

func newOrderingFixture(t *testing.T) *orderingFixture {
	t.Helper()
	f := &orderingFixture{problemsFixture: newProblemsFixture(t)}
	inner, ok := f.c.(client.WithWatch)
	if !ok {
		t.Fatal("the fixture's client does not watch")
	}
	wrapped := interceptor.NewClient(inner, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if hook := f.before.Swap(nil); hook != nil {
				(*hook)()
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	f.runner.client = wrapped
	f.c = wrapped
	// The manager's follower is the group's pdx: the clone target the
	// tests fail.
	f.tm, _, _ = newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	f.tm.sites[1].name = "pdx"
	f.mt = &managedTopology{tm: f.tm, uid: f.fg.UID}
	f.runner.managers[f.nn] = f.mt
	return f
}

// brokenRecipientSnapshot is a poll of the group while pdx, the clone's
// recipient, does not replicate.
func (f *orderingFixture) brokenRecipientSnapshot() TopologySnapshot {
	snap := f.baseSnapshot()
	pdx := site(&snap, "pdx")
	pdx.ReplicationHealthy = false
	pdx.Replication = &mysql.ReplicaStatus{}
	return snap
}

// beforeNextStatusWrite runs hook once, just before the next status write
// is sent: after the writer read the object and checked its inputs.
func (f *orderingFixture) beforeNextStatusWrite(hook func()) { f.before.Store(&hook) }

func (f *orderingFixture) get() *v1beta1.MysqlFailoverGroup {
	f.t.Helper()
	var got v1beta1.MysqlFailoverGroup
	if err := f.c.Get(context.Background(), f.nn, &got); err != nil {
		f.t.Fatal(err)
	}
	return &got
}

// failClone records, as the bootstrap goroutine does, that the clone into
// pdx failed, and stores it with the short write.
func (f *orderingFixture) failClone() *v1beta1.BootstrapFailureStatus {
	f.t.Helper()
	f.tm.mu.Lock()
	f.tm.markBootstrapFailedLocked("pdx", pdxUUID, errors.New("clone plugin error"))
	f.tm.mu.Unlock()
	if err := f.tm.persistBootstrapStatus(); err != nil {
		f.t.Fatalf("the short write did not store the failure: %v", err)
	}
	return f.tm.BootstrapFailure()
}

func (f *orderingFixture) cloning() {
	f.tm.mu.Lock()
	f.tm.bootstrapPhase, f.tm.bootstrapSource, f.tm.bootstrapRecipient = BootstrapPhaseCloning, "reclone", "pdx"
	f.tm.mu.Unlock()
	f.tm.BootstrapStatusCallback = func(v BootstrapView) error {
		return f.runner.updateBootstrappingCondition(context.Background(), f.nn, f.mt, f.generation(), v)
	}
}

func (f *orderingFixture) assertFailureStored(got *v1beta1.MysqlFailoverGroup, want *v1beta1.BootstrapFailureStatus) {
	f.t.Helper()
	if got.Status.BootstrapFailure == nil || got.Status.BootstrapFailure.Site != want.Site || got.Status.BootstrapFailure.Message != want.Message {
		f.t.Fatalf("status.bootstrapFailure = %+v, want %+v", got.Status.BootstrapFailure, want)
	}
	if r := conditionReason(got, v1beta1.ConditionBootstrapping); r != "False/"+v1beta1.ReasonBootstrapFailed {
		f.t.Fatalf("Bootstrapping = %s, want False/BootstrapFailed", r)
	}
	if why := attributionUnknown(got); why != "" {
		f.t.Fatalf("attribution after the full write: %s", why)
	}
	if !hasProblem(got.Status.TopologyProblems.Items, v1beta1.ConditionBootstrapping, v1beta1.ReasonBootstrapFailed) ||
		!hasProblem(got.Status.TopologyProblems.Items, v1beta1.ConditionDegraded, v1beta1.ReasonBootstrapFailed) {
		f.t.Fatalf("the full write's attribution lost the failure: %s", formatProblems(got.Status.TopologyProblems.Items))
	}
}

// A poll's snapshot from before the clone failed reaches the full write
// after the short write stored the failure: the full write reports the
// manager's live bootstrap state, not the snapshot's.
func TestStatusWrite_StaleSnapshotDoesNotEraseAStoredFailure(t *testing.T) {
	f := newOrderingFixture(t)
	f.cloning()
	snap := f.brokenRecipientSnapshot()
	snap.SetBootstrapView(f.tm.BootstrapView()) // Cloning pdx
	want := f.failClone()

	if err := f.runner.updateCRStatusFor(context.Background(), f.nn, snap, f.mt); err != nil {
		t.Fatal(err)
	}
	f.assertFailureStored(f.get(), want)
}

// The failure is stored while the full write is in flight: after it read
// the object and checked its inputs, before its update. The update
// conflicts; the retry finds the manager's bootstrap state moved and
// computes the write again, so the failure stays and the attribution
// lists it.
func TestStatusWrite_FailureStoredDuringTheFullWriteIsKept(t *testing.T) {
	f := newOrderingFixture(t)
	f.cloning()
	snap := f.brokenRecipientSnapshot()
	var want *v1beta1.BootstrapFailureStatus
	f.beforeNextStatusWrite(func() { want = f.failClone() })

	if err := f.runner.updateCRStatusFor(context.Background(), f.nn, snap, f.mt); err != nil {
		t.Fatal(err)
	}
	if want == nil {
		t.Fatal("the hook did not run")
	}
	f.assertFailureStored(f.get(), want)
}

// The restore-reclone queue changes while the full write is in flight:
// the write is computed again from the new queue, so the stored
// attribution is current and lists the queued peer.
func TestStatusWrite_QueueChangeDuringTheFullWriteRecomputes(t *testing.T) {
	f := newOrderingFixture(t)
	snap := f.baseSnapshot()
	f.beforeNextStatusWrite(func() {
		fg := f.get()
		fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{ConfirmToken: "t", Phase: v1beta1.RestoreReclonesDraining, Pending: []string{"dr"}}
		if err := f.c.Status().Update(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
	})
	if err := f.runner.updateCRStatusFor(context.Background(), f.nn, snap, f.mt); err != nil {
		t.Fatal(err)
	}
	got := f.get()
	if why := attributionUnknown(got); why != "" {
		t.Fatalf("attribution: %s", why)
	}
	if !hasProblem(got.Status.TopologyProblems.Items, v1beta1.ConditionDegraded, v1beta1.ReasonRestoreReclonePending) {
		t.Fatalf("the attribution was not computed from the new queue: %s", formatProblems(got.Status.TopologyProblems.Items))
	}
	if r := conditionReason(got, v1beta1.ConditionDegraded); r != "True/"+v1beta1.ReasonRestoreReclonePending {
		t.Fatalf("Degraded = %s, want the queue's reason from the recomputed write", r)
	}
}

// The short write writes only for the group's current manager, for the
// incarnation it was started for, and only the manager's current view.
func TestBootstrapWrite_GuardsAgainstRetiredWritersAndOlderViews(t *testing.T) {
	ctx := context.Background()
	f := newOrderingFixture(t)
	f.write(f.baseSnapshot())
	f.tm.mu.Lock()
	f.tm.markBootstrapFailedLocked("pdx", pdxUUID, errors.New("clone plugin error"))
	f.tm.mu.Unlock()
	view := f.tm.BootstrapView()
	before := f.get().ResourceVersion

	// A manager that is no longer the group's.
	retired := &managedTopology{tm: f.tm, uid: f.fg.UID}
	if err := f.runner.updateBootstrappingCondition(ctx, f.nn, retired, f.generation(), view); !errors.Is(err, errBootstrapWriterRetired) {
		t.Fatalf("retired manager: %v, want errBootstrapWriterRetired", err)
	}
	// The group was deleted and recreated under the same name.
	f.runner.managers[f.nn] = &managedTopology{tm: f.tm, uid: "another-incarnation"}
	if err := f.runner.updateBootstrappingCondition(ctx, f.nn, f.runner.managers[f.nn], f.generation(), view); !errors.Is(err, errBootstrapWriterRetired) {
		t.Fatalf("another incarnation: %v, want errBootstrapWriterRetired", err)
	}
	f.runner.managers[f.nn] = f.mt
	// A view the manager has moved past: a new clone started since.
	f.tm.mu.Lock()
	f.tm.bootstrapPhase, f.tm.bootstrapRecipient = BootstrapPhaseCloning, "pdx"
	f.tm.mu.Unlock()
	if err := f.runner.updateBootstrappingCondition(ctx, f.nn, f.mt, f.generation(), view); !errors.Is(err, errBootstrapViewMoved) {
		t.Fatalf("older view: %v, want errBootstrapViewMoved", err)
	}
	if got := f.get(); got.ResourceVersion != before || got.Status.BootstrapFailure != nil {
		t.Fatalf("a guarded write was stored: resourceVersion %s -> %s, bootstrapFailure %+v", before, got.ResourceVersion, got.Status.BootstrapFailure)
	}
	// The current view is stored.
	if err := f.runner.updateBootstrappingCondition(ctx, f.nn, f.mt, f.generation(), f.tm.BootstrapView()); err != nil {
		t.Fatal(err)
	}
	if r := conditionReason(f.get(), v1beta1.ConditionBootstrapping); r != "True/"+v1beta1.ReasonCloning {
		t.Fatalf("Bootstrapping = %s, want the current view", r)
	}
}

// --- A failed clone found after a restart -----------------------------------

// restartedWithFailedClone is a manager started after the one that issued a
// clone into dc2: the group holds the clone's record (the row before it
// was recordedBegin) and dc2's clone_status shows a failed clone.
func restartedWithFailedClone(t *testing.T, rec CloneIdentity, row *mysql.CloneStatus) (*cloneIdentityFixture, *memCloneIdentityStore, *testKeyringGate) {
	t.Helper()
	f, store, gate := holdFixture(t, cloneTestUUID0, cloneTestUUID0)
	store.set(func(s *memCloneIdentityStore) { s.records["dc2"] = rec })
	m := f.replica.mockMySQL
	m.mu.Lock()
	m.cloneCalls, m.cloneStatusVal = 1, row
	m.mu.Unlock()
	return f, store, gate
}

func lookAgain(tm *TopologyManager) {
	tm.cloneIdentity.mu.Lock()
	tm.cloneIdentity.nextLook = time.Time{}
	tm.cloneIdentity.mu.Unlock()
	tm.settlePendingCloneIdentities(context.Background())
	tm.releaseCloneHold(context.Background())
}

// The record of a clone whose Failed row a restarted manager finds is the
// only durable sign that the clone has no successful outcome: it is
// removed only after status.bootstrapFailure stores the failure, and the
// keyring hold kept for the clone is released at once all the same.
func TestCloneFailure_RestartStoresTheFailureBeforeDroppingTheRecord(t *testing.T) {
	failedRow := &mysql.CloneStatus{State: mysql.CloneStateFailed, ErrorNo: 3862, ErrorMessage: "Clone Donor Error", BeginTime: "t1"}
	f, store, gate := restartedWithFailedClone(t, CloneIdentity{ServerUUID: cloneTestUUID0, PreviousCloneBegin: cloneBegin("t0")}, failedRow)
	var stored []BootstrapView
	persistErr := errors.New("api unavailable")
	f.tm.BootstrapStatusCallback = func(v BootstrapView) error {
		stored = append(stored, v)
		return persistErr
	}

	lookAgain(f.tm)
	if n := gate.notifyCalls.Load(); n != 1 {
		t.Fatalf("NotifyCloneComplete calls = %d: settling the failure held up the keyring hold", n)
	}
	if _, ok := store.get("dc2"); !ok {
		t.Fatal("the record was dropped although the failure was not stored")
	}
	rec := f.tm.BootstrapFailure()
	if rec == nil || rec.Site != "dc2" || rec.ServerUUID != cloneTestUUID0 || !strings.Contains(rec.Message, "clone into dc2 failed") ||
		!strings.Contains(rec.Message, "3862") || rec.FailedAt == nil {
		t.Fatalf("bootstrapFailure = %+v, want the confirmed failure of dc2", rec)
	}
	if len(stored) == 0 || stored[len(stored)-1].Failure == nil || stored[len(stored)-1].Failure.Site != "dc2" {
		t.Fatalf("the failure was not sent to status: %+v", stored)
	}

	// Stored on the next look: the record goes, once; nothing is
	// released twice, and the failure is the same one, not recorded again.
	persistErr = nil
	lookAgain(f.tm)
	if _, ok := store.get("dc2"); ok {
		t.Fatal("the record stayed after the failure was stored")
	}
	if n := gate.notifyCalls.Load(); n != 1 {
		t.Fatalf("NotifyCloneComplete calls = %d, want 1", n)
	}
	if recs := f.records(t, "recorded a failed clone found in the recipient's clone status"); len(recs) != 1 || recs[0]["confirmed"] != true {
		t.Fatalf("failure records = %v, want one, confirmed", recs)
	}
	if again := f.tm.BootstrapFailure(); again == nil || again.Message != rec.Message || !again.FailedAt.Equal(rec.FailedAt) {
		t.Fatalf("the failure changed: %+v, want %+v", again, rec)
	}
	if len(f.reported) != 0 {
		t.Fatalf("a failed clone was reported as a kept server_uuid: %v", f.reported)
	}
}

// With no clone_status row from before the record, a Failed row may be an
// earlier clone's. The failure is still recorded (the clone has no
// successful outcome either way), worded as unconfirmed and without an
// identity: only replication or writability resolves it.
func TestCloneFailure_UnconfirmedRowIsNotClaimedAsTheAttempts(t *testing.T) {
	f, store, _ := restartedWithFailedClone(t, CloneIdentity{ServerUUID: cloneTestUUID0},
		&mysql.CloneStatus{State: mysql.CloneStateFailed, ErrorNo: 1317, BeginTime: "t1"})
	lookAgain(f.tm)
	rec := f.tm.BootstrapFailure()
	if rec == nil || rec.Site != "dc2" || rec.ServerUUID != "" || !strings.Contains(rec.Message, "no confirmed outcome") ||
		!strings.Contains(rec.Message, "may be an earlier clone's") {
		t.Fatalf("bootstrapFailure = %+v, want an unconfirmed failure without an identity", rec)
	}
	if _, ok := store.get("dc2"); ok {
		t.Fatal("the record stayed after the failure was recorded")
	}
	f.tm.mu.Lock()
	f.tm.sites[1].serverUUID = cloneTestUUID1
	f.tm.latchBootstrapFailureResolutionLocked()
	f.tm.mu.Unlock()
	if f.tm.BootstrapFailure() == nil {
		t.Fatal("a server_uuid sample resolved a failure recorded without an identity")
	}
}

// A failed clone's record does not replace a newer outcome the manager
// knows for the site, and waits while another site's failure holds the
// one status slot.
func TestCloneFailure_NewerOutcomesWin(t *testing.T) {
	row := &mysql.CloneStatus{State: mysql.CloneStateFailed, ErrorNo: 1317, BeginTime: "t1"}
	rec := CloneIdentity{ServerUUID: cloneTestUUID0, PreviousCloneBegin: cloneBegin("t0")}

	t.Run("a later bootstrap of the site succeeded", func(t *testing.T) {
		f, store, gate := restartedWithFailedClone(t, rec, row)
		f.tm.mu.Lock()
		f.tm.bootstrapPhase, f.tm.bootstrapRecipient = BootstrapPhaseDone, "dc2"
		f.tm.mu.Unlock()
		lookAgain(f.tm)
		if _, ok := store.get("dc2"); ok || f.tm.BootstrapFailure() != nil || gate.notifyCalls.Load() != 1 {
			t.Fatalf("record kept = %v, failure = %+v, releases = %d", ok, f.tm.BootstrapFailure(), gate.notifyCalls.Load())
		}
	})
	t.Run("a bootstrap is running", func(t *testing.T) {
		f, store, _ := restartedWithFailedClone(t, rec, row)
		f.tm.mu.Lock()
		f.tm.bootstrapPhase, f.tm.bootstrapRecipient = BootstrapPhaseSetupRepl, "dc2"
		f.tm.mu.Unlock()
		f.tm.settleCloneIdentity(context.Background(), f.replica, "dc2")
		if _, ok := store.get("dc2"); !ok || f.tm.BootstrapPhase() != BootstrapPhaseSetupRepl {
			t.Fatalf("record kept = %v, phase = %s", ok, f.tm.BootstrapPhase())
		}
		if p, _ := f.tm.pendingCloneIdentity("dc2"); !p.failed || f.tm.cloneRestartUnconfirmed(context.Background(), f.replica, "dc2") {
			t.Fatalf("record %+v: a failed clone must not keep the keyring hold", p)
		}
	})
	t.Run("another failure stands", func(t *testing.T) {
		f, store, gate := restartedWithFailedClone(t, rec, row)
		f.tm.mu.Lock()
		f.tm.markBootstrapFailedLocked("", "", errors.New("no recipient site available for bootstrap"))
		f.tm.mu.Unlock()
		lookAgain(f.tm)
		if _, ok := store.get("dc2"); !ok {
			t.Fatal("the record was dropped while its failure could not be recorded")
		}
		if got := f.tm.BootstrapFailure(); got == nil || got.Site != "" {
			t.Fatalf("the standing failure was replaced: %+v", got)
		}
		if n := gate.notifyCalls.Load(); n != 1 {
			t.Fatalf("NotifyCloneComplete calls = %d, want the hold released while the record waits", n)
		}
	})
}

// --- The identity a failed attempt records ----------------------------------

// A bootstrap that installed a clone and then failed to set up
// replication records the identity the clone installed. The poll's next
// sample, which reports that identity, does not resolve the failure; only
// the poll's cached pre-clone value would have.
func TestBootstrapFailure_SetupFailureAfterCloneRecordsTheInstalledIdentity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		afterErr error
		want     string
	}{
		{name: "installed identity read", want: cloneTestUUID1},
		{name: "installed identity unreadable", afterErr: errors.New("connection refused"), want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _, _ := holdFixture(t, cloneTestUUID0, cloneTestUUID1)
			f.tm.mu.Lock()
			f.tm.sites[1].serverUUID = cloneTestUUID0 // the poll's sample, from before the clone
			f.tm.mu.Unlock()
			m := f.replica.mockMySQL
			m.mu.Lock()
			m.changeSourceErr = errors.New("change replication source: access denied")
			m.mu.Unlock()
			f.replica.afterErr = tc.afterErr
			recloneThroughGate(t, context.Background(), f.tm)
			rec := f.tm.BootstrapFailure()
			if rec == nil || rec.Site != "dc2" || !strings.Contains(rec.Message, "setup replication") {
				t.Fatalf("bootstrapFailure = %+v, want the setup failure of dc2", rec)
			}
			if rec.ServerUUID != tc.want {
				t.Fatalf("recorded server_uuid = %q, want %q (never the pre-clone %q)", rec.ServerUUID, tc.want, cloneTestUUID0)
			}
			// The poll reads the identity the clone installed.
			f.tm.mu.Lock()
			f.tm.sites[1].serverUUID = cloneTestUUID1
			latched := f.tm.latchBootstrapFailureResolutionLocked()
			f.tm.mu.Unlock()
			if latched || f.tm.BootstrapFailure() == nil {
				t.Fatal("the attempt's own clone resolved its setup failure")
			}
		})
	}
}

// The bootstrap-only status write is what a restarted operator reads the
// failure from; status.sites can be older. A failure recorded with the
// installed identity is restored even though the stored site still
// carries the pre-clone one, and stands while the site reports the
// installed identity.
func TestBootstrapFailure_RestoredDespiteAnOlderStoredIdentity(t *testing.T) {
	rec := &v1beta1.BootstrapFailureStatus{Site: "dc2", Source: "reclone", Message: "setup replication: access denied", ServerUUID: cloneTestUUID1}
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	if !tm.RestoreBootstrapFailure(rec) {
		t.Fatal("not restored")
	}
	tm.mu.Lock()
	tm.sites[1].serverUUID = cloneTestUUID1
	tm.latchBootstrapFailureResolutionLocked()
	tm.mu.Unlock()
	if tm.BootstrapFailure() == nil {
		t.Fatal("the restored failure was resolved by the identity it was recorded with")
	}
}

// The attribution is unknown after a write that changes only the
// restore-reclone queue: the queue decides which causes are listed.
func TestTopologyProblems_DigestCoversTheRestoreRecloneQueue(t *testing.T) {
	fg := nonActiveRecoveryGroup()
	fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{ConfirmToken: "t", Phase: v1beta1.RestoreReclonesDraining, Pending: []string{"dr"}}
	attribute(fg)
	if why := attributionUnknown(fg); why != "" {
		t.Fatalf("attribution: %s", why)
	}
	fg.Status.RestoreReclones.Pending = nil
	if why := attributionUnknown(fg); why != "digest mismatch" {
		t.Fatalf("queue changed: attributionUnknown = %q, want a digest mismatch", why)
	}
	// Fields of the queue the attribution does not depend on may change.
	fg.Status.RestoreReclones.Pending = []string{"dr"}
	fg.Status.RestoreReclones.Phase = v1beta1.RestoreReclonesArmed
	if why := attributionUnknown(fg); why != "" {
		t.Fatalf("queue phase changed: attributionUnknown = %q", why)
	}
}

// The first informer snapshot on a replacement leader can predate the
// previous leader's final bootstrap-only write.
func TestStartManager_RestoresFailureFromUncachedGroup(t *testing.T) {
	r, c, cached, _ := lifecycleRunner(t)
	r.apiReader = c
	nn := FailoverGroupNamespacedName(cached)
	var live v1beta1.MysqlFailoverGroup
	if err := c.Get(context.Background(), nn, &live); err != nil {
		t.Fatal(err)
	}
	live.Status.BootstrapFailure = &v1beta1.BootstrapFailureStatus{Site: "dc2", Source: "reclone", Message: "setup failed"}
	if err := c.Status().Update(context.Background(), &live); err != nil {
		t.Fatal(err)
	}
	if err := r.startManager(context.Background(), cached, mustTopologyConfig(cached), nil); err != nil {
		t.Fatal(err)
	}
	mt := registeredManager(r, nn)
	if mt == nil {
		t.Fatal("no manager registered")
	}
	if got := mt.tm.BootstrapFailure(); got == nil || got.Site != "dc2" {
		t.Fatalf("lost the uncached failure: %+v", got)
	}
}
