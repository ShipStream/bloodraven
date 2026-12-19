package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// Regression tests of the emergency promotion attempt marker: the retired
// marker's stores, a terminating ConfigMap, a watermark admission
// stripped, and the reclone recipient's guard.

// eatAnnotationTooLarge is the API server's refusal of a group whose
// annotations exceed their size limit.
func eatAnnotationTooLarge() error {
	return apierrors.NewInvalid(schema.GroupKind{Group: v1beta1.GroupVersion.Group, Kind: "MysqlFailoverGroup"}, "lion",
		field.ErrorList{field.TooLong(field.NewPath("metadata", "annotations"), "", 262144)})
}

// The annotation takes the small intent marker and
// refuses the prepared one (a 60 KiB watermark past the annotations' size
// limit); the ConfigMap takes the prepared one. A clear whose answer was
// lost is then proven not landed. The retired marker must reach the
// ConfigMap only: the annotation never held the prepared marker, and the
// retired copy, as large, would be refused there for good.
func TestEmergencyAttemptFix5_RetireSkipsAStoreThatHoldsOnlyTheIntent(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	hooks, run := f.tm.newEmergencyAttempt(ctx, "dc2", "", []string{"dc1"}, nil, nil)
	if err := hooks.intent().await(ctx, f.clk, attemptWriteBound); err != nil {
		t.Fatalf("intent: %v", err)
	}
	f.store.mu.Lock()
	f.store.deny[AttemptStoreAnnotation] = eatAnnotationTooLarge()
	f.store.mu.Unlock()
	p := attemptPrepared{hostname: "mysql-dc2-a", serverUUID: eatUUID, bootTime: eatBoot, connID: eatConnID, watermark: eatWatermark, watermarkKnown: true}
	if err := hooks.prepare(p).await(ctx, f.clk, attemptWriteBound); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	id := run.id()
	if got := eatStoredPhases(t, f.store, id); got[AttemptStoreAnnotation] != AttemptPhaseIntent || got[AttemptStoreConfigMap] != AttemptPhasePrepared {
		t.Fatalf("setup: stored phases %v, want the intent in the annotation and the prepared marker in the ConfigMap", got)
	}
	hooks.clearsSent(f.clk.Now().Add(attemptClearBudget))
	f.tm.noteAttemptUnconfirmed(run, "the read_only clear's answer was lost")
	if f.tm.attemptHold() == "" {
		t.Fatal("setup: the unconfirmed attempt holds nothing")
	}
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q: the retired marker was required where only the intent was", got, AttemptNotLanded)
	}
	if h := f.tm.attemptHold(); h != "" {
		t.Fatalf("the group is still held after the attempt was proven not landed: %s", h)
	}
	if n := f.store.count(); n != 0 {
		t.Fatalf("%d markers left; the annotation's intent must be cleaned up with the rest", n)
	}
}

// A prepared write whose outcome is unknown still makes its store one the
// retired marker must reach, whatever the intent there.
func TestEmergencyAttemptFix5_RetireKinds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		durable map[AttemptStoreKind]AttemptPhase
		mayHold map[AttemptStoreKind]AttemptPhase
		want    []AttemptStoreKind
	}{
		{"intent only", map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhaseIntent}, nil, nil},
		{"intent beside prepared", map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhaseIntent, AttemptStoreConfigMap: AttemptPhasePrepared},
			nil, []AttemptStoreKind{AttemptStoreConfigMap}},
		{"intent with a prepared write unknown", map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhaseIntent},
			map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhasePrepared}, []AttemptStoreKind{AttemptStoreAnnotation}},
		{"an intent write unknown", nil, map[AttemptStoreKind]AttemptPhase{AttemptStoreConfigMap: AttemptPhaseIntent}, nil},
		{"retired already", map[AttemptStoreKind]AttemptPhase{AttemptStoreAnnotation: AttemptPhaseRetired}, nil, []AttemptStoreKind{AttemptStoreAnnotation}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := &trackedAttempt{durable: tc.durable, mayHold: tc.mayHold}
			tr.mu.Lock()
			got := tr.retireKindsLocked()
			tr.mu.Unlock()
			if len(got) != len(tc.want) {
				t.Fatalf("retire kinds %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("retire kinds %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// eatAPIStore is the production attempt store over a fake API server
// holding the group (UID eatGroupUID).
func eatAPIStore(t *testing.T) (client.Client, AttemptStore, types.NamespacedName) {
	t.Helper()
	fg := newTestFG()
	fg.UID = eatGroupUID
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	return c, NewAPIAttemptStore(c, c, nn, fg.UID), nn
}

// eatHoldConfigMap adds a finalizer to the attempt ConfigMap, as a policy
// or another tool may: a DELETE then only marks it for deletion.
func eatHoldConfigMap(t *testing.T, c client.Client, nn types.NamespacedName) {
	t.Helper()
	cm, ok := astGetCM(t, c, nn, eatGroupUID)
	if !ok {
		t.Fatal("no attempt ConfigMap")
	}
	cm.Finalizers = append(cm.Finalizers, "example.com/hold")
	if err := c.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
}

// eatSuccessorOn is eatSuccessor on another store.
func eatSuccessorOn(t *testing.T, f *eatFixture, store AttemptStore, identity string) *TopologyManager {
	t.Helper()
	tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{f.dc1, f.dc2}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), f.clk)
	tm.failoverCooldown = 0
	tm.SetAttemptStore(store, identity)
	if err := tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	return tm
}

// A crash left a retired annotation beside a
// prepared ConfigMap that has a finalizer. The restarted operator removes
// the ConfigMap's copy first and the retired one last; the ConfigMap is
// only marked for deletion. Replication then moves the candidate past the
// watermark, and another restart before the finalizer goes must not find
// the prepared copy in the terminating ConfigMap and record a promotion
// that never happened.
func TestEmergencyAttemptFix5_TerminatingConfigMapResurrectsNothing(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	c, store, nn := eatAPIStore(t)
	a := f.prepared()
	r := a
	r.Phase, r.Outcome = AttemptPhaseRetired, AttemptNotLanded
	if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, r); err != nil {
		t.Fatal(err)
	}
	if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	eatHoldConfigMap(t, c, nn)
	first := eatSuccessorOn(t, f, store, "leader-b")
	eatNoRecord(t, first, "first process")
	first.detachedWork.Wait()
	cm, ok := astGetCM(t, c, nn, eatGroupUID)
	if !ok || cm.DeletionTimestamp == nil {
		t.Fatalf("setup: the ConfigMap is not waiting for its finalizer (present %v)", ok)
	}
	if raw := cm.Data[emergencyAttemptDataKey]; raw != "" {
		t.Fatalf("the ConfigMap being deleted still holds %s", raw)
	}
	if as, err := store.ReadAttempts(ctx, AttemptStoreAnnotation); err != nil || len(as) != 0 {
		t.Fatalf("annotation markers %+v (%v), want none", as, err)
	}
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted = eatPastWatermark
	f.dc2.mu.Unlock()
	eatNoRecord(t, eatSuccessorOn(t, f, store, "leader-c"), "a process restored while the ConfigMap waits for its finalizer")

	// A new marker is not acknowledged by the ConfigMap being deleted: the
	// refusal is definite, so the promotion falls back on (or waits for)
	// the annotation.
	other := f.prepared()
	other.ID = "attempt-2"
	err := store.WriteAttempt(ctx, AttemptStoreConfigMap, other)
	if !errors.Is(err, errAttemptStoreTerminating) || !attemptWriteRefused(err) {
		t.Fatalf("write to the terminating ConfigMap: %v, want a definite errAttemptStoreTerminating", err)
	}
	if as, err := store.ReadAttempts(ctx, AttemptStoreConfigMap); err != nil || len(as) != 0 {
		t.Fatalf("ConfigMap markers %+v (%v), want none", as, err)
	}
}

// A ConfigMap that holds a prepared marker and is being deleted (someone
// deleted it; a finalizer keeps it) refuses the retired marker. The retire
// removes the attempt's copy from it instead, so the attempt is not held
// for good, and nothing is left there to resurrect.
func TestEmergencyAttemptFix5_RetireRemovesTheMarkerFromATerminatingConfigMap(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	c, store, nn := eatAPIStore(t)
	a := f.prepared()
	for _, kind := range attemptStoreKinds {
		if err := store.WriteAttempt(ctx, kind, a); err != nil {
			t.Fatal(err)
		}
	}
	eatHoldConfigMap(t, c, nn)
	cm, _ := astGetCM(t, c, nn, eatGroupUID)
	if err := c.Delete(ctx, cm); err != nil {
		t.Fatal(err)
	}
	tm := eatSuccessorOn(t, f, store, "leader-b")
	ts := tm.trackedAttempts()
	if len(ts) != 1 {
		t.Fatalf("%d attempts restored, want 1", len(ts))
	}
	if got := tm.resolveEmergencyAttempt(ctx, ts[0]); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	tm.detachedWork.Wait()
	if h := tm.attemptHold(); h != "" {
		t.Fatalf("still held: %s", h)
	}
	for _, kind := range attemptStoreKinds {
		if as, err := store.ReadAttempts(ctx, kind); err != nil || len(as) != 0 {
			t.Fatalf("%s markers %+v (%v), want none", kind, as, err)
		}
	}
}

// The ConfigMap is emptied before it is deleted, also without a finalizer,
// and an empty one a removal finds is deleted.
func TestAttemptStoreAPIConfigMapEmptiedBeforeDelete(t *testing.T) {
	ctx := context.Background()
	c, store, nn := eatAPIStore(t)
	a := astAttempt("a1", AttemptPhasePrepared, 1, 0)
	if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	var deletes []string
	ic := &eatRecordingClient{Client: c, deletes: &deletes}
	s2 := NewAPIAttemptStore(ic, c, nn, eatGroupUID)
	if err := s2.DeleteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	if len(deletes) != 1 || deletes[0] != "" {
		t.Fatalf("deletes %q, want one delete of an object holding no marker", deletes)
	}
	if _, ok := astGetCM(t, c, nn, eatGroupUID); ok {
		t.Fatal("the emptied ConfigMap was not deleted")
	}
	// An empty ConfigMap left behind is deleted by the next removal.
	if err := store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	cm, _ := astGetCM(t, c, nn, eatGroupUID)
	cm.Data = map[string]string{}
	if err := c.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	if _, ok := astGetCM(t, c, nn, eatGroupUID); ok {
		t.Fatal("an empty ConfigMap a removal found was left")
	}
}

// eatRecordingClient records the marker data of every ConfigMap deleted.
type eatRecordingClient struct {
	client.Client
	deletes *[]string
}

func (c *eatRecordingClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if cm, ok := obj.(*corev1.ConfigMap); ok {
		var stored corev1.ConfigMap
		if err := c.Get(ctx, client.ObjectKeyFromObject(cm), &stored); err == nil {
			*c.deletes = append(*c.deletes, stored.Data[emergencyAttemptDataKey])
		}
	}
	return c.Client.Delete(ctx, obj, opts...)
}

// eatStripWatermark is an admission that strips only the record's
// watermark from every patch of the group while strip is set: the time,
// target and number are stored.
func eatStripWatermark(strip *bool) interceptor.Funcs {
	return interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if *strip {
				ann := obj.GetAnnotations()
				delete(ann, v1beta1.PromotionGtidExecutedAnnotation)
				obj.SetAnnotations(ann)
			}
			return c.Patch(ctx, obj, patch, opts...)
		}}
}

// The record of a landed attempt is written with
// its watermark stripped by admission (time, target and number stored),
// status writes fail, and the operator restarts before the retry. The
// restart takes the record from the annotation and the watermark from the
// status copy of an older event. The marker, the only durable copy of the
// event's watermark, must not be removed as stale: its watermark is
// restored as the record's and written again, and the marker goes only
// once a durable record holds it.
func TestEmergencyAttemptFix5_RestartKeepsTheWatermarkAnAdmissionStripped(t *testing.T) {
	ctx := context.Background()
	const olderWatermark = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"
	f := newEatFixture(t)
	fg := newTestFG()
	fg.UID = eatGroupUID
	older := metav1.NewTime(f.at.Add(-24 * time.Hour))
	fg.Status.SetLastFailover(&older, "dc1", olderWatermark)
	fg.Status.SetLastFailoverSequence(1)
	base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	strip := false
	c := interceptor.NewClient(base, eatStripWatermark(&strip))
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	store := NewAPIAttemptStore(c, base, nn, fg.UID)
	a := f.prepared()
	a.PriorSequence, a.PriorEvent = 1, AttemptPriorEvent{Time: older.Time, Target: "dc1"}
	if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
		t.Fatal(err)
	}
	start := func(identity string) *TopologyManager {
		t.Helper()
		tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{f.dc1, f.dc2}, NewFailoverController(testLogger()), nil, nil,
			BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), f.clk)
		tm.failoverCooldown = 0
		tm.SetFailoverStateRecorder(NewAnnotationFailoverStateRecorderFor(c, base, nn, fg.UID, f.clk))
		tm.restoreFailoverRecordFrom(getFGByKey(t, base, nn), nn, testLogger(), nil)
		tm.SetAttemptStore(store, identity)
		if err := tm.RestoreAttempts(ctx); err != nil {
			t.Fatalf("restore: %v", err)
		}
		return tm
	}
	markers := func() []EmergencyAttempt {
		t.Helper()
		as, err := store.ReadAttempts(ctx, AttemptStoreAnnotation)
		if err != nil {
			t.Fatal(err)
		}
		return as
	}

	// The attempt landed; its record's watermark is stripped at admission.
	first := start("leader-a")
	f.dc2.mu.Lock()
	f.dc2.readOnly, f.dc2.superReadOnly = false, false
	f.dc2.mu.Unlock()
	strip = true
	if !first.resolveEmergencyAttempts(ctx) {
		t.Fatal("setup: the landed attempt was not recorded")
	}
	first.flushFailoverState(ctx, true)
	first.detachedWork.Wait()
	stored, err := FailoverRecordFromAnnotations(getFGByKey(t, base, nn).Annotations)
	if err != nil || stored.LastFailoverTarget != "dc2" || stored.Sequence != 2 || stored.PromotionGtidExecuted != "" {
		t.Fatalf("setup: stored record %+v (%v), want dc2 numbered 2 without its watermark", stored, err)
	}
	if got := markers(); len(got) != 1 {
		t.Fatalf("setup: markers %+v after a record write admission stripped", got)
	}

	// Restarts before the retry: each keeps the marker and judges by the
	// attempt's watermark, not the older event's.
	for _, identity := range []string{"leader-b", "leader-c"} {
		tm := start(identity)
		tm.mu.RLock()
		restored := tm.promotionGtidExecuted
		tm.mu.RUnlock()
		if restored != olderWatermark {
			t.Fatalf("%s: setup: restored watermark %q, want the status copy's %q", identity, restored, olderWatermark)
		}
		// Two polls: the second finds the attempt committed and must not
		// take the restored number for a durable copy of its watermark.
		for range 2 {
			if tm.resolveEmergencyAttempts(ctx) {
				t.Fatalf("%s: the recorded attempt was recorded again", identity)
			}
			tm.detachedWork.Wait()
		}
		tm.mu.RLock()
		w, dirty, desired := tm.promotionGtidExecuted, tm.failoverStateDirty, tm.desiredFailoverState
		tm.mu.RUnlock()
		if w != eatWatermark {
			t.Fatalf("%s: the manager judges by watermark %q, want the attempt's %q", identity, w, eatWatermark)
		}
		if !dirty || desired == nil || desired.PromotionGtidExecuted != eatWatermark || desired.Sequence != 2 {
			t.Fatalf("%s: the record is not written again with the watermark (dirty %v, desired %+v)", identity, dirty, desired)
		}
		if got := markers(); len(got) != 1 || got[0].ID != a.ID {
			t.Fatalf("%s: markers %+v: the watermark's only durable copy was removed", identity, got)
		}
		if h := tm.attemptHold(); h != "" {
			t.Fatalf("%s: the recorded attempt holds the group: %s", identity, h)
		}
		if identity == "leader-c" {
			// The write is admitted as sent: the marker goes.
			strip = false
			tm.flushFailoverState(ctx, true)
			tm.detachedWork.Wait()
			stored, err := FailoverRecordFromAnnotations(getFGByKey(t, base, nn).Annotations)
			if err != nil || stored.PromotionGtidExecuted != eatWatermark || stored.Sequence != 2 {
				t.Fatalf("stored record %+v (%v), want the attempt's watermark", stored, err)
			}
			if got := markers(); len(got) != 0 {
				t.Fatalf("markers %+v once the record holds the watermark, want none", got)
			}
		}
	}
}

// A repaired attempt is covered by a durable record of its event that
// holds its watermark, or by one of a later event; a record of its event
// without the watermark, or an older one, covers nothing.
func TestEmergencyAttemptFix5_RecordCovers(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	tr := &trackedAttempt{a: EmergencyAttempt{AttemptAt: at, Candidate: AttemptCandidate{Site: "dc2"}}, committedSeq: 2, recordWatermark: eatWatermark}
	ev := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", Sequence: 2}
	for _, tc := range []struct {
		name    string
		durable FailoverRecord
		want    bool
	}{
		{"the event without its watermark", ev, false},
		{"the event with another watermark", FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", Sequence: 2, PromotionGtidExecuted: "x:1"}, false},
		{"the event with its watermark", FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", Sequence: 2, PromotionGtidExecuted: eatWatermark}, true},
		{"a later event", FailoverRecord{LastFailover: at.Add(time.Minute), LastFailoverTarget: "dc1", Sequence: 3}, true},
		{"an older event", FailoverRecord{LastFailover: at.Add(-time.Hour), LastFailoverTarget: "dc1", Sequence: 1, PromotionGtidExecuted: eatWatermark}, false},
		{"nothing", FailoverRecord{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr.mu.Lock()
			got := tr.recordCoversLocked(tc.durable.Sequence, tc.durable)
			tr.mu.Unlock()
			if got != tc.want {
				t.Fatalf("covers %v, want %v", got, tc.want)
			}
		})
	}
}

// A poll's resolution that runs while the
// administrator's reclone of a diverged attempt's candidate has lowered
// its super_read_only, before CLONE INSTANCE, raises nothing on the
// recipient: the clone's window from lowering super_read_only to its
// end is serialized with the resolution of attempts naming the
// recipient, and an attempt so skipped keeps its supersedable state.
func TestEmergencyAttemptFix5_ResolutionLeavesTheRecloneRecipientAlone(t *testing.T) {
	f, _ := rxFixture(t)
	f.tm.SetRecloneRunnerForSim(nil) // the production clone
	ctx := context.Background()
	polled := false
	f.dc2.mu.Lock()
	f.dc2.onDonorList = func() {
		if sro, _ := f.dc2.CheckSuperReadOnly(ctx); sro {
			t.Error("BootstrapReplica set the donor list with super_read_only ON")
		}
		f.tm.resolveEmergencyAttempts(ctx)
		polled = true
		if sro, _ := f.dc2.CheckSuperReadOnly(ctx); sro {
			t.Error("the poll's resolution raised super_read_only on the clone recipient before CLONE INSTANCE")
		}
		if got := f.tm.liveWriterAttempts(); len(got) != 0 {
			t.Errorf("during the clone the attempt is a live writer again: %v", got)
		}
		if !f.tm.recloneExitStill("dc2") {
			t.Error("during the clone the attempt no longer admits its reclone")
		}
	}
	f.dc2.onClone = func() {
		f.dc2.mu.Lock()
		f.dc2.identity.ServerUUID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
		f.dc2.gtidExecuted = eatWatermark
		f.dc2.mu.Unlock()
	}
	f.dc2.mu.Unlock()
	if !f.tm.SetRecloneSiteFor("dc2", "") {
		t.Fatal("the request was not queued")
	}
	if !f.tm.checkReclone(ctx) {
		t.Fatal("the reclone did not start")
	}
	f.tm.detachedWork.Wait()
	if !polled {
		t.Fatal("no poll ran inside the clone's window")
	}
	f.dc2.mu.Lock()
	clones := f.dc2.cloneCalls
	f.dc2.mu.Unlock()
	if clones != 1 || f.tm.bootstrapErr != nil {
		t.Fatalf("CLONE INSTANCE ran %d times (bootstrap error: %v), want once and no error", clones, f.tm.bootstrapErr)
	}
	if got := f.resolve(t); got != AttemptSuperseded {
		t.Fatalf("outcome after the clone %q, want %q", got, AttemptSuperseded)
	}
}

// The other order: a bootstrap's claim of its recipient waits for a
// resolution in flight (which may be raising the candidate's
// super_read_only), and a resolution of an attempt naming an owned
// recipient takes nothing.
func TestCloneRecipientGuard_ClaimWaitsForAResolutionInFlight(t *testing.T) {
	tm := &TopologyManager{}
	release, ok := tm.resolutionHoldsCandidate("dc2")
	if !ok {
		t.Fatal("an unowned candidate was refused")
	}
	claimed := make(chan func())
	go func() { claimed <- tm.ownCloneRecipient("dc2") }()
	select {
	case <-claimed:
		t.Fatal("the bootstrap claimed its recipient while a resolution of it was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	var done func()
	select {
	case done = <-claimed:
	case <-time.After(5 * time.Second):
		t.Fatal("the claim did not proceed after the resolution ended")
	}
	if _, ok := tm.resolutionHoldsCandidate("dc2"); ok {
		t.Fatal("a resolution of the owned recipient went on")
	}
	other, ok := tm.resolutionHoldsCandidate("dc1")
	if !ok {
		t.Fatal("a resolution of another site was refused")
	}
	other()
	done()
	again, ok := tm.resolutionHoldsCandidate("dc2")
	if !ok {
		t.Fatal("the recipient stays owned after the bootstrap ended")
	}
	again()
}
