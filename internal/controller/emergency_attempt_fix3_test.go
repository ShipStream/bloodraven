package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// Fix round 3 of the emergency promotion attempt marker.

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

// codex F3 / opus F2: the retired phase goes to every store that holds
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
