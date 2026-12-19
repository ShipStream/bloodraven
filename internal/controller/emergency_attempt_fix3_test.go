package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// Regression tests of the emergency promotion attempt marker: the retired
// marker's stores, the failover record's admission, the re-assert and a
// supersedable attempt, and the reclone exit of a diverged attempt.

// eatPastWatermark is dc2's set once recovery replicated into it past the
// attempt's watermark.
const eatPastWatermark = eatWatermark + ",8a94f357-aab4-11df-86ab-c80aa9429563:1-30"

// eatSuccessor is a new operator process on f's servers, store and clock:
// it has restored the markers.
func eatSuccessor(t *testing.T, f *eatFixture, identity string) *TopologyManager {
	t.Helper()
	tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{f.dc1, f.dc2}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), f.clk)
	tm.failoverCooldown = 0
	tm.SetAttemptStore(f.store, identity)
	if err := tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
	return tm
}

// eatStoredPhases returns the phase each store holds for id ("" none).
func eatStoredPhases(t *testing.T, s *eatStore, id string) map[AttemptStoreKind]AttemptPhase {
	t.Helper()
	out := map[AttemptStoreKind]AttemptPhase{}
	for _, kind := range attemptStoreKinds {
		as, err := s.ReadAttempts(context.Background(), kind)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range as {
			if a.ID == id {
				out[kind] = a.Phase
			}
		}
	}
	return out
}

// eatNoRecord fails when tm records a failover after resolving what it
// restored: dc2 has replicated past the watermark of a marker that did not
// land.
func eatNoRecord(t *testing.T, tm *TopologyManager, when string) {
	t.Helper()
	if tm.resolveEmergencyAttempts(context.Background()) {
		t.Fatalf("%s: a marker that did not land was recorded as a promotion", when)
	}
	tm.mu.RLock()
	target := tm.lastFailoverTarget
	tm.mu.RUnlock()
	if target != "" {
		t.Fatalf("%s: the failover record names %q", when, target)
	}
}

// The retired phase goes to every store that holds
// the prepared marker before anything is released; a store that does not
// take it keeps the attempt retirePending, and the group held.
func TestEmergencyAttemptFix3_RetiredGoesToEveryStoreBeforeRelease(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	a := f.prepared()
	for _, kind := range attemptStoreKinds {
		if err := f.store.WriteAttempt(ctx, kind, a); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	f.store.mu.Lock()
	f.store.deny[AttemptStoreConfigMap] = errors.New("forbidden")
	f.store.mu.Unlock()
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q with the ConfigMap refusing the retired marker, want unresolved", got)
	}
	if h := f.tm.attemptHold(); h == "" {
		t.Fatal("the attempt released its holds while the ConfigMap still holds the prepared marker alone")
	}
	if got := eatStoredPhases(t, f.store, a.ID); got[AttemptStoreAnnotation] != AttemptPhaseRetired || got[AttemptStoreConfigMap] != AttemptPhasePrepared {
		t.Fatalf("stored phases %v", got)
	}
	f.store.mu.Lock()
	clear(f.store.deny)
	f.store.mu.Unlock()
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q once both stores take the retired marker, want %q", got, AttemptNotLanded)
	}
	if n := f.store.count(); n != 0 {
		t.Fatalf("%d markers left after the end", n)
	}
}

// A prepared write whose answer was lost may have landed: the retired
// marker goes to that store too, although it never acknowledged anything.
func TestEmergencyAttemptFix3_RetiredGoesWhereAWriteMayHaveLanded(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	f.store.mu.Lock()
	f.store.lost = map[AttemptStoreKind]error{AttemptStoreAnnotation: errors.New("context deadline exceeded")}
	f.store.mu.Unlock()
	hooks, run := f.tm.newEmergencyAttempt(ctx, "dc2", "", []string{"dc1"}, nil, nil)
	if err := hooks.intent().await(ctx, f.clk, attemptWriteBound); err != nil {
		t.Fatalf("intent: %v", err)
	}
	p := attemptPrepared{hostname: "mysql-dc2-a", serverUUID: eatUUID, bootTime: eatBoot, connID: eatConnID, watermark: eatWatermark, watermarkKnown: true}
	if err := hooks.prepare(p).await(ctx, f.clk, attemptWriteBound); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	id := run.id()
	if got := eatStoredPhases(t, f.store, id); got[AttemptStoreAnnotation] != AttemptPhasePrepared || got[AttemptStoreConfigMap] != AttemptPhasePrepared {
		t.Fatalf("setup: stored phases %v, want prepared in both (the annotation's answer lost)", got)
	}
	f.store.mu.Lock()
	f.store.lost = nil
	f.store.delErr[AttemptStoreAnnotation] = errors.New("forbidden")
	f.store.delErr[AttemptStoreConfigMap] = errors.New("forbidden")
	f.store.mu.Unlock()
	// The promotion is refused before its clears: the attempt is retired.
	f.tm.settleAttemptAfterRefusal(ctx, run, errors.New("gate refused"))
	if got := eatStoredPhases(t, f.store, id); got[AttemptStoreAnnotation] != AttemptPhaseRetired || got[AttemptStoreConfigMap] != AttemptPhaseRetired {
		t.Fatalf("stored phases %v: a store kept the prepared marker", got)
	}
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted = eatPastWatermark
	f.dc2.mu.Unlock()
	eatNoRecord(t, eatSuccessor(t, f, "leader-c"), "after a restart")
}

// Both stores hold the retired marker and one removal fails, either way
// round: the copy left is retired, so a restart after replication passed
// the watermark records nothing.
func TestEmergencyAttemptFix3_AsymmetricRemovalLeavesARetiredCopy(t *testing.T) {
	for _, failing := range attemptStoreKinds {
		t.Run(string(failing), func(t *testing.T) {
			ctx := context.Background()
			f := newEatFixture(t)
			a := f.prepared()
			for _, kind := range attemptStoreKinds {
				if err := f.store.WriteAttempt(ctx, kind, a); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.tm.RestoreAttempts(ctx); err != nil {
				t.Fatal(err)
			}
			f.store.mu.Lock()
			f.store.delErr[failing] = errors.New("forbidden")
			f.store.mu.Unlock()
			if got := f.resolve(t); got != AttemptNotLanded {
				t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
			}
			got := eatStoredPhases(t, f.store, a.ID)
			if len(got) != 1 || got[failing] != AttemptPhaseRetired {
				t.Fatalf("stored phases %v, want only the retired copy in %s", got, failing)
			}
			f.dc2.mu.Lock()
			f.dc2.gtidExecuted = eatPastWatermark
			f.dc2.mu.Unlock()
			eatNoRecord(t, eatSuccessor(t, f, "leader-c"), "after a restart")
		})
	}
}

// A retired copy beside a prepared one (an earlier process retired it in
// one store and stopped): the prepared copy is removed first, and the
// retired one only after it, so neither a failed removal nor a restart
// between the two leaves the prepared copy alone.
func TestEmergencyAttemptFix3_RetiredCopyRemovedLast(t *testing.T) {
	seed := func(t *testing.T) (*eatFixture, EmergencyAttempt) {
		t.Helper()
		f := newEatFixture(t)
		a := f.prepared()
		r := a
		r.Phase, r.Outcome = AttemptPhaseRetired, AttemptNotLanded
		if err := f.store.WriteAttempt(context.Background(), AttemptStoreAnnotation, r); err != nil {
			t.Fatal(err)
		}
		if err := f.store.WriteAttempt(context.Background(), AttemptStoreConfigMap, a); err != nil {
			t.Fatal(err)
		}
		f.dc2.mu.Lock()
		f.dc2.gtidExecuted = eatPastWatermark
		f.dc2.mu.Unlock()
		return f, a
	}
	t.Run("the prepared copy's removal fails", func(t *testing.T) {
		f, a := seed(t)
		f.store.mu.Lock()
		f.store.delErr[AttemptStoreConfigMap] = errors.New("forbidden")
		f.store.mu.Unlock()
		tm := eatSuccessor(t, f, "leader-b")
		eatNoRecord(t, tm, "first process")
		if got := eatStoredPhases(t, f.store, a.ID); got[AttemptStoreAnnotation] != AttemptPhaseRetired {
			t.Fatalf("stored phases %v: the retired copy was removed while the prepared one stays", got)
		}
		eatNoRecord(t, eatSuccessor(t, f, "leader-c"), "after a restart")
	})
	t.Run("a restart between the removals", func(t *testing.T) {
		f, a := seed(t)
		var order []AttemptStoreKind
		f.store.afterDelete = func(kind AttemptStoreKind) {
			order = append(order, kind)
			if len(order) == 1 {
				// The process stops right after its first removal: the
				// next one restores what is left.
				if got := eatStoredPhases(t, f.store, a.ID); len(got) != 1 || got[AttemptStoreAnnotation] != AttemptPhaseRetired {
					t.Errorf("after the first removal the stores hold %v, want the retired copy alone", got)
				}
				eatNoRecord(t, eatSuccessor(t, f, "leader-c"), "a process restored between the removals")
			}
		}
		eatNoRecord(t, eatSuccessor(t, f, "leader-b"), "first process")
		if len(order) == 0 || order[0] != AttemptStoreConfigMap {
			t.Fatalf("removal order %v, want the ConfigMap's prepared copy first", order)
		}
	})
}

// The capacity eviction drops no retired marker while the other store may
// hold a lower state of its id.
func TestApplyAttemptWrite_KeepsARetiredCopyBesideALowerOne(t *testing.T) {
	retired := astAttempt("r", AttemptPhaseRetired, 1, 0)
	stored := []EmergencyAttempt{retired, astAttempt("i1", AttemptPhaseIntent, 1, 10), astAttempt("i2", AttemptPhaseIntent, 1, 20),
		astAttempt("i3", AttemptPhaseIntent, 1, 30)}
	add := astAttempt("new", AttemptPhasePrepared, 1, 40)
	for _, tc := range []struct {
		name     string
		beside   AttemptsBeside
		wantDrop string
	}{
		{"no other copy", func() ([]EmergencyAttempt, error) { return nil, nil }, "r"},
		{"a retired copy beside", func() ([]EmergencyAttempt, error) { return []EmergencyAttempt{retired}, nil }, "r"},
		{"a prepared copy beside", func() ([]EmergencyAttempt, error) {
			return []EmergencyAttempt{astAttempt("r", AttemptPhasePrepared, 1, 0)}, nil
		}, "i1"},
		{"the other store unreadable", func() ([]EmergencyAttempt, error) { return nil, errors.New("forbidden") }, "i1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ApplyAttemptWrite(append([]EmergencyAttempt(nil), stored...), add, tc.beside)
			if err != nil {
				t.Fatal(err)
			}
			for _, a := range got {
				if a.ID == tc.wantDrop {
					t.Fatalf("kept %s: %v", tc.wantDrop, astIDs(got))
				}
			}
			if len(got) != maxStoredAttempts {
				t.Fatalf("%d markers, want %d", len(got), maxStoredAttempts)
			}
		})
	}
	// Only protected markers left to drop: the store is full.
	full := []EmergencyAttempt{retired, astAttempt("p1", AttemptPhasePrepared, 1, 10), astAttempt("p2", AttemptPhasePrepared, 1, 20),
		astAttempt("p3", AttemptPhasePrepared, 1, 30)}
	if _, err := ApplyAttemptWrite(full, add, func() ([]EmergencyAttempt, error) {
		return []EmergencyAttempt{astAttempt("r", AttemptPhasePrepared, 1, 0)}, nil
	}); !errors.Is(err, errAttemptStoreFull) {
		t.Fatalf("err %v, want errAttemptStoreFull", err)
	}
}

// eatStripRecord is an admission that strips the failover record's
// annotations from every patch of the group while strip is set.
func eatStripRecord(strip *bool) interceptor.Funcs {
	return interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if *strip {
				ann := obj.GetAnnotations()
				for _, k := range failoverRecordAnnotationKeys {
					delete(ann, k)
				}
				obj.SetAnnotations(ann)
			}
			return c.Patch(ctx, obj, patch, opts...)
		}}
}

// A record write whose admitted object lacks
// the record is no durable record.
func TestRecordFailoverStateRefusesAnAdmittedObjectWithoutTheRecord(t *testing.T) {
	fg := newTestFG()
	base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	strip := true
	c := interceptor.NewClient(base, eatStripRecord(&strip))
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	r := NewAnnotationFailoverStateRecorderFor(c, base, nn, fg.UID, clock.NewFakeClock(astBase.Add(time.Hour)))
	rec := FailoverRecord{LastFailover: astBase, LastFailoverTarget: "dc2", PromotionGtidExecuted: "uuid:1-10", Sequence: 2}
	if err := r.RecordFailoverState(context.Background(), rec); !errors.Is(err, errFailoverRecordNotAdmitted) {
		t.Fatalf("record: %v, want errFailoverRecordNotAdmitted", err)
	}
	strip = false
	if err := r.RecordFailoverState(context.Background(), rec); err != nil {
		t.Fatalf("record once admitted as written: %v", err)
	}
}

// The record of a landed attempt whose marker
// only the annotation holds. Admission strips the record from the patch:
// the record is not durable, so the marker stays (it is the attempt's only
// durable trace) and the record stays dirty. Once the record is admitted
// as written, the marker is removed.
func TestEmergencyAttemptFix3_MarkerStaysUntilTheAdmittedRecordHoldsIt(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.UID = eatGroupUID
	base := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(fg).Build()
	strip := false
	c := interceptor.NewClient(base, eatStripRecord(&strip))
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	f := newEatFixture(t)
	store := NewAPIAttemptStore(c, base, nn, fg.UID)
	f.tm.SetAttemptStore(store, "leader-b")
	f.tm.SetFailoverStateRecorder(NewAnnotationFailoverStateRecorderFor(c, base, nn, fg.UID, f.clk))
	a := f.prepared()
	if err := store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
		t.Fatal(err)
	}
	if err := f.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	f.dc2.mu.Lock()
	f.dc2.readOnly, f.dc2.superReadOnly = false, false
	f.dc2.mu.Unlock()
	strip = true
	if got := f.resolve(t); got != AttemptLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptLanded)
	}
	f.tm.flushFailoverState(ctx, true)
	f.tm.detachedWork.Wait()
	if as, err := store.ReadAttempts(ctx, AttemptStoreAnnotation); err != nil || len(as) != 1 || as[0].ID != a.ID {
		t.Fatalf("annotation markers %+v (%v): the attempt's only copy went with a record admission stripped", as, err)
	}
	f.tm.mu.RLock()
	dirty, durable := f.tm.failoverStateDirty, f.tm.attempt.durableSeq
	f.tm.mu.RUnlock()
	if !dirty || durable != 0 {
		t.Fatalf("dirty=%v durableSeq=%d after a stripped record write, want dirty and nothing durable", dirty, durable)
	}
	strip = false
	f.tm.flushFailoverState(ctx, true)
	f.tm.detachedWork.Wait() // the marker's removal
	if rec, err := FailoverRecordFromAnnotations(getFGByKey(t, base, nn).Annotations); err != nil || rec.LastFailoverTarget != "dc2" {
		t.Fatalf("stored record %+v (%v), want dc2", rec, err)
	}
	if as, err := store.ReadAttempts(ctx, AttemptStoreAnnotation); err != nil || len(as) != 0 {
		t.Fatalf("annotation markers %+v (%v) after the record is durable, want none", as, err)
	}
}

// The recorded failover target is the attempt's own
// candidate. It restarted on data older than the attempt's watermark (the
// attempt is supersedable: diverged), and its peer holds less. The
// re-assert compares it with the recorded watermark and the peer, both of
// which it passes, but it is the unresolved candidate: it is not lifted.
func TestEmergencyAttemptFix3_ReassertNeverLiftsTheAttemptsOwnCandidate(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-8" // the attempt's watermark is 1-10
	f.dc2.mu.Unlock()
	f.dc1.mu.Lock()
	f.dc1.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-7"
	f.dc1.mu.Unlock()
	f.tm.mu.Lock()
	f.tm.lastFailoverTarget = "dc2"
	f.tm.lastFailover = f.at.Add(-time.Hour)
	f.tm.promotionGtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"
	for i := range f.tm.sites {
		f.tm.sites[i].state = state.StateReadOnly
	}
	f.tm.mu.Unlock()
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved (diverged)", got)
	}
	if got := f.tm.attemptBlocksLift("dc2"); got != "dc2" {
		t.Fatalf("attemptBlocksLift(dc2) = %q, want dc2 (its own unresolved attempt)", got)
	}
	// dc2's pod is the last primary's: the lift's pod check passes.
	f.tm.mu.Lock()
	f.tm.lastPrimarySite, f.tm.lastPrimaryPod = "dc2", "mysql-dc2-a"
	f.tm.mu.Unlock()
	f.tm.checkPrimaryReassert(ctx)
	f.dc2.mu.Lock()
	ro := f.dc2.readOnly
	f.dc2.mu.Unlock()
	if !ro {
		t.Fatal("the re-assert lifted the candidate of an unresolved attempt")
	}
	// The administrator's exit: the reclone of dc2 takes dc1's data, the
	// data the re-assert accepts once dc2 holds it under a new server_uuid.
	donor, err := f.tm.recloneDonor(ctx, "dc2", true)
	if err != nil || donor.name != "dc1" {
		t.Fatalf("exit donor %v (%v), want dc1", donor, err)
	}
	// A peer that lacks the recorded promotion watermark is no donor: the
	// lift would refuse the recloned candidate too.
	f.tm.mu.Lock()
	f.tm.promotionGtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-8"
	f.tm.mu.Unlock()
	if donor, err := f.tm.recloneDonor(ctx, "dc2", true); !errors.Is(err, errNoRecloneExitDonor) {
		t.Fatalf("exit donor %v (%v) lacking the recorded watermark, want errNoRecloneExitDonor", donor, err)
	}
}

// eatStoredFlags returns the Supersedable flag of id's prepared copy in
// each store that holds one.
func eatStoredFlags(t *testing.T, s *eatStore, id string) map[AttemptStoreKind]bool {
	t.Helper()
	out := map[AttemptStoreKind]bool{}
	for _, kind := range attemptStoreKinds {
		as, err := s.ReadAttempts(context.Background(), kind)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range as {
			if a.ID == id && a.Phase == AttemptPhasePrepared {
				out[kind] = a.Supersedable
			}
		}
	}
	return out
}

// A supersedable attempt stays supersedable through polls that
// cannot reach its candidate (it publishes no demotion and keeps no lift
// from the recorded target), loses it only on evidence against it, and
// a restarted operator restores it from the marker before it publishes
// any demotion.
func TestEmergencyAttemptFix3_SupersedableSurvivesUnreachablePollsAndRestarts(t *testing.T) {
	ctx := context.Background()
	f, _ := rxFixture(t)
	f.tm.resolveEmergencyAttempts(ctx)
	if got := eatStoredFlags(t, f.store, "attempt-1"); !got[AttemptStoreAnnotation] {
		t.Fatalf("stored flags %v, want the supersedable flag persisted", got)
	}
	live := func(tm *TopologyManager, when string) {
		t.Helper()
		if got := tm.liveWriterAttempts(); len(got) != 0 {
			t.Fatalf("%s: live writer attempts %v, want none (supersedable)", when, got)
		}
		if got := tm.attemptBlocksLift("dc1"); got != "" {
			t.Fatalf("%s: attemptBlocksLift(dc1) = %q, want none", when, got)
		}
	}

	// The candidate unreachable: the dial fails, or this poll's probe did.
	f.dc2.mu.Lock()
	f.dc2.pinErr = errors.New("connection refused")
	f.dc2.mu.Unlock()
	f.tm.resolveEmergencyAttempts(ctx)
	live(f.tm, "dial failed")
	f.dc2.mu.Lock()
	f.dc2.pinErr = nil
	f.dc2.mu.Unlock()
	f.tm.mu.Lock()
	f.tm.sites[1].probeFailed = true
	f.tm.mu.Unlock()
	f.tm.resolveEmergencyAttempts(ctx)
	live(f.tm, "probe failed")
	f.tm.mu.Lock()
	f.tm.sites[1].probeFailed = false
	f.tm.mu.Unlock()

	// A restart: the new process restores the flag, and with the fence
	// gate on publishes no demotion of dc1 at its start.
	cfg := testTopologyConfig()
	cfg.SidecarFence.LeaseTimeout = 20 * time.Second
	tm2 := NewTopologyManagerWithClock(cfg, []mysql.Checker{f.dc1, f.dc2}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), f.clk)
	tm2.SetAttemptStore(f.store, "leader-c")
	if err := tm2.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	live(tm2, "restored")
	if got := tm2.demotionPendingSites(); len(got) != 0 {
		t.Fatalf("the restarted operator demoted %v for a supersedable attempt", got)
	}

	// Evidence against it: the attempt's session is listed and outlives
	// the KILL. The attempt blocks the lift again, and the flag is
	// cleared in the store too.
	f.dc2.mu.Lock()
	f.dc2.listed[eatConnID] = true
	f.dc2.stuck = true
	f.dc2.mu.Unlock()
	f.tm.SetKillWaitSleepForSim(func(context.Context, time.Duration) error { f.clk.Advance(time.Second); return nil })
	f.tm.resolveEmergencyAttempts(ctx)
	if got := f.tm.attemptBlocksLift("dc1"); got != "dc2" {
		t.Fatalf("attemptBlocksLift(dc1) = %q with the attempt's session listed, want dc2", got)
	}
	if got := eatStoredFlags(t, f.store, "attempt-1"); got[AttemptStoreAnnotation] {
		t.Fatalf("stored flags %v, want the flag cleared", got)
	}
}

// A restore takes the flag only when every prepared copy carries it.
func TestEmergencyAttemptFix3_RestoredFlagNeedsEveryCopy(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	a := f.prepared()
	flagged := a
	flagged.Supersedable = true
	if err := f.store.WriteAttempt(ctx, AttemptStoreAnnotation, flagged); err != nil {
		t.Fatal(err)
	}
	if err := f.store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	tm := eatSuccessor(t, f, "leader-c")
	if got := tm.liveWriterAttempts(); len(got) != 1 {
		t.Fatalf("live writer attempts %v, want the attempt: one copy lacks the flag", got)
	}
}

// An older attempt that landed
// (dc2 took writes past its watermark) waits behind a newer attempt whose
// candidate diverged (dc1), and the diverged attempt waits for an
// administrator's reclone, which another unresolved attempt used to refuse:
// the two held each other for good. The reclone of the diverged candidate
// is admitted once the resolution proved the older attempt landed with its
// candidate fenced (super_read_only raised on a partial clear), and its
// donor is that candidate, read-only. The older marker stays until its
// record is made, after the newer attempt is superseded; an unreachable
// landed candidate, or a reclone of the landed candidate itself, stays
// held. A restarted operator derives the same from its first resolution.
func TestEmergencyAttemptFix3_DivergedNewerAndLandedOlderHaveAnExit(t *testing.T) {
	f := newEatFixture(t)
	ctx := context.Background()
	older := f.prepared() // dc2: took writes, was fenced again partially
	newer := f.prepared() // dc1: diverged from its watermark
	newer.ID, newer.AttemptAt = "attempt-2", older.AttemptAt.Add(5*time.Second)
	newer.Candidate = AttemptCandidate{Site: "dc1", Hostname: "mysql-dc1-a", ServerUUID: eatOtherUUID, BootTime: eatBoot, ConnID: 77}
	newer.Members = []string{"dc2"}
	for _, a := range []EmergencyAttempt{older, newer} {
		if err := f.store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
			t.Fatal(err)
		}
	}
	landedSet := eatWatermark + ",8a94f357-aab4-11df-86ab-c80aa9429563:1-3"
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted, f.dc2.superReadOnly = landedSet, false
	f.dc2.mu.Unlock()
	f.dc1.mu.Lock()
	f.dc1.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-9,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-2"
	f.dc1.mu.Unlock()
	f.tm.mu.Lock()
	f.tm.bootstrap = NewBootstrapController(testLogger())
	f.tm.bootstrapCfg.ReplUser = "repl"
	f.tm.mu.Unlock()
	if err := f.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	if f.tm.resolveEmergencyAttempts(ctx) {
		t.Fatal("the older attempt was recorded behind the newer unresolved one")
	}
	if sro, _ := f.dc2.CheckSuperReadOnly(ctx); !sro {
		t.Fatal("the landed candidate's partial clear was not fenced again")
	}
	admitted := func(tm *TopologyManager, site string) bool {
		t.Helper()
		tm.mu.RLock()
		defer tm.mu.RUnlock()
		return tm.attemptRecloneExitLocked(site)
	}
	if !admitted(f.tm, "dc1") {
		t.Fatal("the administrator's reclone of the diverged candidate is refused behind the landed attempt")
	}
	if admitted(f.tm, "dc2") {
		t.Fatal("a reclone of the landed candidate is admitted: it would discard the landed transactions")
	}
	// The landed candidate unreachable: no donor is proven, the exit shuts.
	f.dc2.mu.Lock()
	f.dc2.pinErr = errors.New("connection refused")
	f.dc2.mu.Unlock()
	f.tm.resolveEmergencyAttempts(ctx)
	if admitted(f.tm, "dc1") {
		t.Fatal("the exit stays open while the landed candidate does not answer")
	}
	f.dc2.mu.Lock()
	f.dc2.pinErr = nil
	f.dc2.mu.Unlock()

	// A restarted operator decides the same from its first resolution.
	f2tm := eatSuccessor(t, f, "leader-c")
	if admitted(f2tm, "dc1") {
		t.Fatal("a restored operator admits the exit before any resolution")
	}
	f2tm.resolveEmergencyAttempts(ctx)
	if !admitted(f2tm, "dc1") {
		t.Fatal("a restarted operator refuses the exit after its first resolution")
	}

	// The administrator's reclone of dc1, through the production
	// bootstrap, from the read-only landed candidate.
	f.tm.resolveEmergencyAttempts(ctx)
	f.dc1.mu.Lock()
	f.dc1.onClone = func() {
		f.dc1.mu.Lock()
		f.dc1.identity.ServerUUID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
		f.dc1.gtidExecuted = landedSet
		f.dc1.mu.Unlock()
	}
	f.dc1.mu.Unlock()
	if !f.tm.SetRecloneSiteFor("dc1", "") {
		t.Fatal("the request was not queued")
	}
	if !f.tm.recloneExitPending() {
		t.Fatal("the administrator's reclone is not admitted past the hold")
	}
	if !f.tm.checkReclone(ctx) {
		t.Fatal("the reclone did not start")
	}
	f.tm.detachedWork.Wait()
	f.dc1.mu.Lock()
	clones, host := f.dc1.cloneCalls, f.dc1.clonePrimaryHost
	f.dc1.mu.Unlock()
	if clones != 1 || host != "mysql-dc2" {
		t.Fatalf("CLONE INSTANCE ran %d times from %q, want once from the landed candidate dc2 (bootstrap error: %v)", clones, host, f.tm.bootstrapErr)
	}
	if ro, _ := f.dc2.CheckReadOnly(ctx); !ro {
		t.Fatal("the donor was made writable by the clone")
	}
	if got := eatStoredPhases(t, f.store, older.ID); len(got) == 0 {
		t.Fatal("the landed attempt's marker is gone before its record is made")
	}
	// The next poll supersedes the diverged attempt and records the landed
	// one: dc2 is the authority.
	if !f.tm.resolveEmergencyAttempts(ctx) {
		t.Fatal("the landed attempt was not recorded once the diverged one was superseded")
	}
	if _, target, _ := f.record(); target != "dc2" {
		t.Fatalf("the record names %q, want dc2", target)
	}
}

// Both sites fenced before the reclone exit: a diverged candidate that reads
// read-only without super_read_only (a partial clear) is fenced again
// before the attempt counts as supersedable.
func TestEmergencyAttemptFix3_DivergedCandidateIsFencedAgain(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.mockMySQL.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-9,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-2"
	f.dc2.mockMySQL.superReadOnly = false
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved", got)
	}
	if sro, _ := f.dc2.CheckSuperReadOnly(context.Background()); !sro {
		t.Fatal("the diverged candidate's partial clear was not fenced again")
	}
	f.tm.mu.RLock()
	exit := f.tm.attemptRecloneExitLocked("dc2")
	f.tm.mu.RUnlock()
	if !exit {
		t.Fatal("the fenced diverged attempt does not admit the administrator's reclone")
	}
}
