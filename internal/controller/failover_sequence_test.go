package controller

import (
	"context"
	"strconv"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// TestCompareFailoverRecords: two numbered records are ordered by number
// whatever their stamps; a pair where either is unnumbered, or both carry
// the same number, is ordered by time at second precision.
func TestCompareFailoverRecords(t *testing.T) {
	t0 := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	later := t0.Add(time.Minute)
	for _, tc := range []struct {
		name string
		a, b FailoverRecord
		want int
	}{
		{"higher number with an older stamp", FailoverRecord{LastFailover: t0, Sequence: 3}, FailoverRecord{LastFailover: later, Sequence: 2}, 1},
		{"lower number with a newer stamp", FailoverRecord{LastFailover: later, Sequence: 2}, FailoverRecord{LastFailover: t0, Sequence: 3}, -1},
		{"unnumbered against numbered: by time", FailoverRecord{LastFailover: later}, FailoverRecord{LastFailover: t0, Sequence: 9}, 1},
		{"numbered against unnumbered: by time", FailoverRecord{LastFailover: t0, Sequence: 9}, FailoverRecord{LastFailover: later}, -1},
		{"equal numbers: by time", FailoverRecord{LastFailover: later, Sequence: 4}, FailoverRecord{LastFailover: t0, Sequence: 4}, 1},
		{"same second", FailoverRecord{LastFailover: t0.Add(900 * time.Millisecond), Sequence: 4}, FailoverRecord{LastFailover: t0, Sequence: 4}, 0},
		{"no record is older than any", FailoverRecord{}, FailoverRecord{LastFailover: t0, Sequence: 1}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareFailoverRecords(tc.a, tc.b); got != tc.want {
				t.Fatalf("compareFailoverRecords = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestMergeFailoverRecord: the one merge rule every writer uses. The newer
// record wins; a tie is broken by the writer's rule; the same event keeps
// the higher number and a watermark either copy has.
func TestMergeFailoverRecord(t *testing.T) {
	t0 := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	stored := FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", PromotionGtidExecuted: "w1", Sequence: 4}
	for _, tc := range []struct {
		name     string
		stored   FailoverRecord
		incoming FailoverRecord
		tie      failoverTie
		want     FailoverRecord
	}{
		{"newer by number, older stamp", stored, FailoverRecord{LastFailover: t0.Add(-time.Minute), LastFailoverTarget: "dc2", Sequence: 5},
			tieKeepsStored, FailoverRecord{LastFailover: t0.Add(-time.Minute), LastFailoverTarget: "dc2", Sequence: 5}},
		{"older by number, newer stamp", stored, FailoverRecord{LastFailover: t0.Add(time.Minute), LastFailoverTarget: "dc2", Sequence: 3},
			tieTakesIncoming, stored},
		{"same event fills the number", FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", PromotionGtidExecuted: "w1"},
			FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", Sequence: 4}, tieKeepsStored, stored},
		{"same event fills the watermark", FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", Sequence: 4},
			FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", PromotionGtidExecuted: "w1"}, tieTakesIncoming, stored},
		{"same event with a higher number", stored, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", Sequence: 6},
			tieKeepsStored, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc1", PromotionGtidExecuted: "w1", Sequence: 6}},
		{"tie, other target: keeps stored", stored, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc2", Sequence: 4},
			tieKeepsStored, stored},
		{"tie, other target: takes the target (OPEN-2)", stored, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc2", PromotionGtidExecuted: "w2", Sequence: 4},
			tieTakesTarget, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc2", PromotionGtidExecuted: "w1", Sequence: 4}},
		{"tie, other target: takes incoming", stored, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc2", PromotionGtidExecuted: "w2", Sequence: 4},
			tieTakesIncoming, FailoverRecord{LastFailover: t0, LastFailoverTarget: "dc2", PromotionGtidExecuted: "w2", Sequence: 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mergeFailoverRecord(tc.stored, tc.incoming, tc.tie); got != tc.want {
				t.Fatalf("merge = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestFailoverSequenceAnnotation: the sequence annotation round-trips, is
// bound to its event, still counts toward the next promotion's number once
// an older operator advanced the record beside it, and is malformed outside
// 1..MaxFailoverSequence.
func TestFailoverSequenceAnnotation(t *testing.T) {
	at := time.Date(2030, 1, 1, 0, 0, 7, 0, time.UTC)
	rec := FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", PromotionGtidExecuted: opsUUIDA + ":1-5", Sequence: 7}
	ann, err := FailoverRecordAnnotations(rec)
	if err != nil {
		t.Fatal(err)
	}
	if got := ann[v1beta1.FailoverSequenceAnnotation]; got != "7 2030-01-01T00:00:07Z dc2" {
		t.Fatalf("sequence annotation = %q", got)
	}
	back, err := FailoverRecordFromAnnotations(ann)
	if err != nil || back != rec {
		t.Fatalf("round trip = %+v, %v; want %+v", back, err, rec)
	}
	unnumbered, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := unnumbered[v1beta1.FailoverSequenceAnnotation]; ok {
		t.Fatal("an unnumbered record wrote a sequence annotation")
	}

	t.Run("an older operator advanced the record", func(t *testing.T) {
		// It writes the two keys it knows and leaves the sequence behind.
		stale := map[string]string{}
		for k, v := range ann {
			stale[k] = v
		}
		stale[v1beta1.LastFailoverAnnotation] = failoverStampFormat(at.Add(time.Minute))
		stale[v1beta1.LastFailoverTargetAnnotation] = "dc1"
		got, err := FailoverRecordFromAnnotations(stale)
		if err != nil {
			t.Fatal(err)
		}
		if got.Sequence != 0 || got.LastFailoverTarget != "dc1" {
			t.Fatalf("record = %+v; want dc1 unnumbered", got)
		}
		fg := newTestFG()
		fg.Annotations = stale
		if floor := FailoverSequenceFloor(fg); floor != 7 {
			t.Fatalf("floor = %d; the stale number must still count", floor)
		}
	})
	tooBig := strconv.FormatInt(v1beta1.MaxFailoverSequence+1, 10)
	for _, bad := range []string{"7", "seven 2030-01-01T00:00:07Z dc2", "0 2030-01-01T00:00:07Z dc2", "-3 2030-01-01T00:00:07Z dc2",
		tooBig + " 2030-01-01T00:00:07Z dc2", "9223372036854775807 2030-01-01T00:00:07Z dc2"} {
		t.Run("malformed "+bad, func(t *testing.T) {
			corrupt := map[string]string{}
			for k, v := range ann {
				corrupt[k] = v
			}
			corrupt[v1beta1.FailoverSequenceAnnotation] = bad
			if _, err := FailoverRecordFromAnnotations(corrupt); err == nil {
				t.Fatal("a malformed sequence annotation was accepted")
			}
			fg := newTestFG()
			fg.Annotations = corrupt
			if floor := FailoverSequenceFloor(fg); floor != 0 {
				t.Fatalf("floor = %d from a malformed annotation", floor)
			}
		})
	}
}

// TestFailoverSequencer_Bound: a sequencer that reached MaxFailoverSequence
// gives no further number (the record stays unnumbered) instead of wrapping
// to a negative one the CRD refuses; a status number above the bound is
// none.
func TestFailoverSequencer_Bound(t *testing.T) {
	s := NewFailoverSequencer()
	s.observe(v1beta1.MaxFailoverSequence - 1)
	if n := s.next(); n != v1beta1.MaxFailoverSequence {
		t.Fatalf("next = %d, want the bound", n)
	}
	if n := s.next(); n != 0 {
		t.Fatalf("next past the bound = %d, want 0", n)
	}
	s.observe(-5)
	s.observe(v1beta1.MaxFailoverSequence + 7)
	if s.highest() != v1beta1.MaxFailoverSequence {
		t.Fatalf("an invalid number moved the sequencer to %d", s.highest())
	}

	fg := newTestFG()
	at := metav1.NewTime(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	fg.Status.SetLastFailover(&at, "dc1", "")
	fg.Status.SetLastFailoverSequence(v1beta1.MaxFailoverSequence + 1)
	if rec := FailoverRecordFromStatus(fg); rec.Sequence != 0 {
		t.Fatalf("status record numbered %d above the bound", rec.Sequence)
	}
	if floor := FailoverSequenceFloor(fg); floor != 0 {
		t.Fatalf("floor = %d above the bound", floor)
	}

	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	tm.SetLastFailoverSequence(0, v1beta1.MaxFailoverSequence)
	if n := tm.recordPromotion(context.Background(), time.Now(), "dc2", "", ""); n != 0 {
		t.Fatalf("an exhausted sequencer numbered the record %d", n)
	}
	if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 0 {
		t.Fatalf("record = %+v, want dc2 unnumbered", got)
	}
}

// sequenceTestCluster is one failover group in a fake API server that
// operator processes with their own clocks take turns leading: each
// restores from the group through the production restore, records
// promotions, and writes status through the production status write and
// the annotation copy through the production recorder. Each leader is a
// process of its own, with its own runner and so its own sequencer.
type sequenceTestCluster struct {
	t      *testing.T
	c      client.Client
	nn     types.NamespacedName
	runner *TopologyManagerRunner
}

func newSequenceTestCluster(t *testing.T, fg *v1beta1.MysqlFailoverGroup) *sequenceTestCluster {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
	return &sequenceTestCluster{t: t, c: c, nn: types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}}
}

func (s *sequenceTestCluster) group() *v1beta1.MysqlFailoverGroup {
	return getFGByKey(s.t, s.c, s.nn)
}

// lead starts an operator process whose clock reads now.
func (s *sequenceTestCluster) lead(now time.Time) *TopologyManager {
	s.t.Helper()
	clk := clock.NewFakeClock(now)
	s.runner = &TopologyManagerRunner{client: s.c, logger: testLogger(), recorder: record.NewFakeRecorder(64),
		managers: make(map[types.NamespacedName]*managedTopology)}
	tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{&mockMySQL{}, &mockMySQL{readOnly: true}},
		NewFailoverController(testLogger()), nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()),
		&mockDNS{}, testLogger(), clk)
	s.runner.restoreFailoverState(tm, s.group(), s.nn)
	tm.SetFailoverStateRecorder(NewAnnotationFailoverStateRecorderWithClock(s.c, s.c, s.nn, clk))
	return tm
}

// persist writes tm's snapshot to status as the runner does after a poll.
func (s *sequenceTestCluster) persist(tm *TopologyManager) {
	s.t.Helper()
	if err := s.runner.updateCRStatus(context.Background(), s.nn, tm.buildSnapshot(nil)); err != nil {
		s.t.Fatal(err)
	}
}

// copies returns the status and annotation copies of the record.
func (s *sequenceTestCluster) copies() (FailoverRecord, FailoverRecord) {
	s.t.Helper()
	fg := s.group()
	oob, err := FailoverRecordFromAnnotations(fg.GetAnnotations())
	if err != nil {
		s.t.Fatal(err)
	}
	return FailoverRecordFromStatus(fg), oob
}

// TestFailoverSequence_SkewedLeaders: a leader whose clock runs behind its
// predecessor's records a promotion stamped before the predecessor's. Both
// durable copies still move to it, and the next leader restores it. By
// time alone both copies would have kept the predecessor's record, and a
// restart would have named the wrong site as the last failover target.
func TestFailoverSequence_SkewedLeaders(t *testing.T) {
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	s := newSequenceTestCluster(t, newTestFG())
	ctx := context.Background()

	// Leader A's clock is three minutes fast. It fails over to dc2.
	a := s.lead(base.Add(3 * time.Minute))
	a.recordFailover(ctx, a.clock.Now(), "dc2", opsUUIDA+":1-10")
	s.persist(a)
	st, oob := s.copies()
	if st.LastFailoverTarget != "dc2" || st.Sequence != 1 || oob != st {
		t.Fatalf("after A: status %+v, annotations %+v; want dc2 #1 in both", st, oob)
	}

	// Leader B takes over a minute later in real time; its clock is right,
	// so it reads two minutes before A's stamp (inside the 5 minute grace:
	// A's record is restored, not discarded as future-dated). Its ordered
	// update hands dc2 back to dc1; that path is not cooldown-gated.
	b := s.lead(base.Add(time.Minute))
	if got, _ := b.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 1 {
		t.Fatalf("B restored %+v, want dc2 #1", got)
	}
	bStamp := b.clock.Now()
	b.recordPromotion(ctx, bStamp, "dc1", opsUUIDA+":1-20", "dc2")
	if compareFailoverRecords(FailoverRecord{LastFailover: bStamp}, FailoverRecord{LastFailover: st.LastFailover}) >= 0 {
		t.Fatal("the scenario is not skewed: B's stamp is not before A's")
	}
	s.persist(b)
	st, oob = s.copies()
	want := FailoverRecord{LastFailover: bStamp.UTC().Truncate(time.Second), LastFailoverTarget: "dc1",
		PromotionGtidExecuted: opsUUIDA + ":1-20", Sequence: 2}
	if st != want || oob != want {
		t.Fatalf("after B: status %+v, annotations %+v; want %+v in both", st, oob, want)
	}

	// Leader C restores B's record and numbers its own promotion above it.
	// Its cooldown runs from B's stamp: A's later stamp is in neither copy.
	c := s.lead(base.Add(2 * time.Minute))
	if got, _ := c.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 2 {
		t.Fatalf("C restored %+v, want dc1 #2", got)
	}
	c.recordFailover(ctx, c.clock.Now(), "dc2", opsUUIDA+":1-30")
	if _, oob = s.copies(); oob.Sequence != 3 || oob.LastFailoverTarget != "dc2" {
		t.Fatalf("C's promotion wrote %+v, want dc2 #3", oob)
	}
}

// TestFailoverSequence_RestartRehydration: a restart restores the record
// with the higher number, whatever the stamps say, numbers the next
// promotion above every number the group holds (copies the restore ignores
// included), keeps the cooldown on the later stamp, and converges the
// annotation copy on the restored record.
func TestFailoverSequence_RestartRehydration(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	t.Run("the higher number wins over the later stamp; the cooldown keeps the later stamp", func(t *testing.T) {
		fg := newTestFG()
		at := metav1.NewTime(now.Add(-time.Minute))
		fg.Status.SetLastFailover(&at, "dc1", opsUUIDA+":1-10")
		fg.Status.SetLastFailoverSequence(5)
		fg.Status.TopologyGeneration = 4
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: now.Add(-2 * time.Minute), LastFailoverTarget: "dc2",
			PromotionGtidExecuted: opsUUIDA + ":1-20", Sequence: 7})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		s := newSequenceTestCluster(t, fg)
		tm := s.lead(now)
		got, _ := tm.FailoverRecordForSim()
		if got.LastFailoverTarget != "dc2" || got.Sequence != 7 || got.PromotionGtidExecuted != opsUUIDA+":1-20" {
			t.Fatalf("restored %+v, want the annotation's dc2 #7", got)
		}
		if tm.topologyGeneration != 5 {
			t.Fatalf("topologyGeneration = %d; a record status never saw must invalidate older leases", tm.topologyGeneration)
		}
		if !tm.cooldownAnchor.Equal(at.Time) {
			t.Fatalf("cooldown anchor = %v, want the status copy's later stamp %v", tm.cooldownAnchor, at.Time)
		}
		if start := failoverCooldownStart(s.group(), now); !start.Equal(at.Time) {
			t.Fatalf("planned cooldown start = %v, want %v", start, at.Time)
		}
		tm.recordFailover(context.Background(), now, "dc1", "")
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 8 {
			t.Fatalf("next promotion numbered %d, want 8", got.Sequence)
		}
		if !tm.cooldownAnchor.IsZero() {
			t.Fatal("a local promotion kept the restored cooldown anchor")
		}
	})
	t.Run("an unnumbered status copy of the same event takes the annotation's number", func(t *testing.T) {
		fg := newTestFG()
		at := metav1.NewTime(now.Add(-time.Minute))
		fg.Status.SetLastFailover(&at, "dc2", opsUUIDA+":1-10")
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: at.Time, LastFailoverTarget: "dc2", Sequence: 4})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		rec, fromAnnotations, err := EffectiveFailoverRecord(fg, now)
		if err != nil || fromAnnotations || rec.Sequence != 4 || rec.PromotionGtidExecuted != opsUUIDA+":1-10" {
			t.Fatalf("effective record = %+v (fromAnnotations=%t, err=%v), want status's dc2 numbered 4", rec, fromAnnotations, err)
		}
	})
	t.Run("copies the restore ignores still raise the sequencer", func(t *testing.T) {
		fg := newTestFG()
		future := metav1.NewTime(now.Add(time.Hour)) // future-dated: ignored
		fg.Status.SetLastFailover(&future, "dc1", "")
		fg.Status.SetLastFailoverSequence(12)
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc2", Sequence: 9})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		s := newSequenceTestCluster(t, fg)
		tm := s.lead(now)
		if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 9 {
			t.Fatalf("restored %+v, want the annotation's dc2 #9", got)
		}
		tm.recordFailover(context.Background(), now, "dc1", "")
		_, oob := s.copies()
		if oob.Sequence != 13 {
			t.Fatalf("next promotion numbered %d, want 13 (above the ignored status copy's 12)", oob.Sequence)
		}
		// The status copy is future-dated (K023): the status write replaces
		// it, and it would have by number too.
		s.persist(tm)
		if st, _ := s.copies(); st.Sequence != 13 || st.LastFailoverTarget != "dc1" {
			t.Fatalf("status = %+v, want dc1 #13", st)
		}
	})
	t.Run("a number without a record does not win", func(t *testing.T) {
		fg := newTestFG()
		fg.Status.LastFailover = &v1beta1.FailoverRecord{FailoverRecordRef: v1beta1.FailoverRecordRef{Sequence: 9}}
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc2", Sequence: 3})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		rec, _, _ := EffectiveFailoverRecord(fg, now)
		if rec.LastFailoverTarget != "dc2" || rec.Sequence != 3 {
			t.Fatalf("effective record = %+v, want the annotation's dc2 #3", rec)
		}
		if floor := FailoverSequenceFloor(fg); floor != 9 {
			t.Fatalf("floor = %d, want the status number 9", floor)
		}
	})
	t.Run("the annotation copy converges on the restored record", func(t *testing.T) {
		fg := newTestFG()
		at := metav1.NewTime(now.Add(-time.Minute))
		fg.Status.SetLastFailover(&at, "dc1", opsUUIDA+":1-10")
		fg.Status.SetLastFailoverSequence(5)
		// An older operator's record, stamped later than status's.
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: now.Add(-2 * time.Minute), LastFailoverTarget: "dc2"})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		s := newSequenceTestCluster(t, fg)
		tm := s.lead(now)
		tm.flushFailoverState(context.Background(), true)
		if _, oob := s.copies(); oob.LastFailoverTarget != "dc1" || oob.Sequence != 5 {
			t.Fatalf("annotations = %+v, want status's dc1 #5 written over the stale copy", oob)
		}
	})
	t.Run("the restore reads the uncached view", func(t *testing.T) {
		cached := newTestFG()
		at := metav1.NewTime(now.Add(-2 * time.Minute))
		cached.Status.SetLastFailover(&at, "dc1", "")
		cached.Status.SetLastFailoverSequence(4)
		view := cached.DeepCopy()
		newer := metav1.NewTime(now.Add(-time.Minute))
		view.Status.SetLastFailover(&newer, "dc2", "")
		view.Status.SetLastFailoverSequence(5)
		if failoverRestoreSource(cached, view) != view {
			t.Fatal("the restore did not take the uncached view")
		}
		other := view.DeepCopy()
		other.UID = "another-incarnation"
		if failoverRestoreSource(cached, other) != cached || failoverRestoreSource(cached, nil) != cached {
			t.Fatal("the restore took a view of another incarnation or none")
		}
		s := newSequenceTestCluster(t, view)
		tm := s.lead(now)
		tm.recordFailover(context.Background(), now, "dc1", "")
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 6 {
			t.Fatalf("next promotion numbered %d, want 6 above the view's 5", got.Sequence)
		}
	})
}

// TestFailoverSequence_OlderRecords: records an operator from before the
// number wrote carry none. They are ordered by time, among themselves and
// against numbered records, so a downgrade's newer record still wins; the
// first promotion after the upgrade supersedes both copies and numbers
// itself from them.
func TestFailoverSequence_OlderRecords(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	t.Run("both copies unnumbered: by time, then numbered from 1", func(t *testing.T) {
		fg := newTestFG()
		older := metav1.NewTime(now.Add(-2 * time.Minute))
		fg.Status.SetLastFailover(&older, "dc1", "")
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc2"})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		s := newSequenceTestCluster(t, fg)
		tm := s.lead(now)
		if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 0 {
			t.Fatalf("restored %+v, want the later unnumbered dc2", got)
		}
		tm.recordFailover(context.Background(), now, "dc1", "")
		s.persist(tm)
		st, oob := s.copies()
		if st.Sequence != 1 || oob.Sequence != 1 || st.LastFailoverTarget != "dc1" || oob.LastFailoverTarget != "dc1" {
			t.Fatalf("after the first promotion: status %+v, annotations %+v; want dc1 #1 in both", st, oob)
		}
	})
	t.Run("a downgrade's newer unnumbered record wins over an older numbered one", func(t *testing.T) {
		// The new operator recorded dc1 #3 in both copies; after a
		// downgrade an older operator failed over to dc2 and only its
		// annotation write landed, leaving the sequence annotation bound
		// to dc1's event.
		fg := newTestFG()
		seqAt := metav1.NewTime(now.Add(-3 * time.Minute))
		fg.Status.SetLastFailover(&seqAt, "dc1", "")
		fg.Status.SetLastFailoverSequence(3)
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: seqAt.Time, LastFailoverTarget: "dc1", Sequence: 3})
		if err != nil {
			t.Fatal(err)
		}
		ann[v1beta1.LastFailoverAnnotation] = failoverStampFormat(now.Add(-time.Minute))
		ann[v1beta1.LastFailoverTargetAnnotation] = "dc2"
		fg.Annotations = ann
		rec, fromAnnotations, err := EffectiveFailoverRecord(fg, now)
		if err != nil || !fromAnnotations || rec.LastFailoverTarget != "dc2" || rec.Sequence != 0 {
			t.Fatalf("effective record = %+v (fromAnnotations=%t, err=%v), want the unnumbered dc2", rec, fromAnnotations, err)
		}
		s := newSequenceTestCluster(t, fg)
		tm := s.lead(now)
		tm.recordFailover(context.Background(), now, "dc1", "")
		if _, oob := s.copies(); oob.Sequence != 4 {
			t.Fatalf("next promotion numbered %d, want 4 (above the stale #3)", oob.Sequence)
		}
	})
	t.Run("the annotation writer adds a number to the same event", func(t *testing.T) {
		fg := failoverStateFG()
		at := time.Date(2030, 1, 1, 0, 0, 10, 0, time.UTC)
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: at, LastFailoverTarget: "beta", PromotionGtidExecuted: opsUUIDA + ":1-5"})
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range ann {
			fg.Annotations[k] = v
		}
		c := fake.NewClientBuilder().WithScheme(failoverStateScheme(t)).WithObjects(fg).Build()
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		rec := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(at))
		if err := rec.RecordFailoverState(context.Background(), FailoverRecord{LastFailover: at, LastFailoverTarget: "beta", Sequence: 2}); err != nil {
			t.Fatal(err)
		}
		got, err := FailoverRecordFromAnnotations(getFGByKey(t, c, nn).Annotations)
		if err != nil {
			t.Fatal(err)
		}
		if got.Sequence != 2 || got.PromotionGtidExecuted != opsUUIDA+":1-5" {
			t.Fatalf("stored = %+v; want #2 with the stored watermark", got)
		}
		if err := rec.RecordFailoverState(context.Background(), FailoverRecord{LastFailover: at, LastFailoverTarget: "beta"}); err != nil {
			t.Fatal(err)
		}
		if got, _ := FailoverRecordFromAnnotations(getFGByKey(t, c, nn).Annotations); got.Sequence != 2 {
			t.Fatalf("an unnumbered write of the same event dropped the number: %+v", got)
		}
	})
	t.Run("an unnumbered write keeps the stored number as a floor", func(t *testing.T) {
		fg := failoverStateFG()
		at := time.Date(2030, 1, 1, 0, 0, 10, 0, time.UTC)
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: at, LastFailoverTarget: "beta", Sequence: 6})
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range ann {
			fg.Annotations[k] = v
		}
		c := fake.NewClientBuilder().WithScheme(failoverStateScheme(t)).WithObjects(fg).Build()
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		rec := NewAnnotationFailoverStateRecorderWithClock(c, c, nn, clock.NewFakeClock(at.Add(time.Hour)))
		if err := rec.RecordFailoverState(context.Background(), FailoverRecord{LastFailover: at.Add(time.Hour), LastFailoverTarget: "alpha"}); err != nil {
			t.Fatal(err)
		}
		got := getFGByKey(t, c, nn)
		if r, _ := FailoverRecordFromAnnotations(got.Annotations); r.LastFailoverTarget != "alpha" || r.Sequence != 0 {
			t.Fatalf("stored = %+v, want the unnumbered alpha", r)
		}
		if floor := FailoverSequenceFloor(got); floor != 6 {
			t.Fatalf("floor = %d, want the earlier #6 kept", floor)
		}
	})
}

// TestFailoverSequence_StatusMerge: the status write orders by number and
// supplies a number the stored record lacks for the same event.
func TestFailoverSequence_StatusMerge(t *testing.T) {
	stored := time.Date(2030, 1, 1, 0, 1, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		storedSeq  int64
		snapAt     time.Time
		snapTarget string
		snapSeq    int64
		wantTarget string
		wantSeq    int64
	}{
		{"higher number, older stamp", 4, stored.Add(-time.Minute), "dc1", 5, "dc1", 5},
		{"lower number, newer stamp", 4, stored.Add(time.Minute), "dc1", 3, "dc2", 4},
		{"unnumbered stored: by time", 0, stored.Add(-time.Minute), "dc1", 5, "dc2", 0},
		{"same event fills the number", 0, stored, "dc2", 5, "dc2", 5},
		{"unnumbered snapshot of the same event keeps it", 4, stored, "dc2", 0, "dc2", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := metav1.NewTime(stored)
			var st v1beta1.MysqlFailoverGroupStatus
			st.SetLastFailover(&at, "dc2", "w")
			st.SetLastFailoverSequence(tc.storedSeq)
			mergeFailoverTriple(&st, TopologySnapshot{LastFailover: tc.snapAt, LastFailoverTarget: tc.snapTarget,
				LastFailoverSequence: tc.snapSeq, ObservedAt: stored})
			if st.LastFailoverTarget() != tc.wantTarget || st.LastFailoverSequence() != tc.wantSeq {
				t.Fatalf("merged %q #%d, want %q #%d", st.LastFailoverTarget(), st.LastFailoverSequence(), tc.wantTarget, tc.wantSeq)
			}
		})
	}
}

// TestFailoverSequence_PlannedTerminalRecord: a planned run's terminal
// write applies the run's record with the number the run recorded, so it
// never replaces a later failover, in status or only in annotations, and a
// later failover's status write replaces it.
func TestFailoverSequence_PlannedTerminalRecord(t *testing.T) {
	confirmed := time.Date(2030, 1, 1, 0, 2, 0, 0, time.UTC)
	gtid := opsUUIDA + ":1-50"
	run := func(seq int64) *v1beta1.PlannedFailoverStatus {
		return &v1beta1.PlannedFailoverStatus{RunID: "run-1", TargetSite: "dc2",
			Fence:     &v1beta1.PlannedFailoverFenceRecord{GtidSet: &gtid},
			Promotion: &v1beta1.PlannedFailoverPromotionRecord{ConfirmationTime: &metav1.Time{Time: confirmed}, FailoverSequence: seq},
			Result:    &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded}}
	}
	for _, tc := range []struct {
		name       string
		runSeq     int64
		managerRec *FailoverRecord // nil: no manager
		storedAt   time.Time
		storedTgt  string
		storedSeq  int64
		wantTarget string
		wantSeq    int64
	}{
		{"the run's number over an older record", 6, nil, confirmed.Add(-time.Hour), "dc1", 5, "dc2", 6},
		{"a later failover stamped earlier stays", 6, nil, confirmed.Add(-time.Minute), "dc1", 7, "dc1", 7},
		{"the manager's number when the block has none", 0, &FailoverRecord{LastFailover: confirmed, LastFailoverTarget: "dc2", Sequence: 6},
			confirmed.Add(-time.Hour), "dc1", 5, "dc2", 6},
		{"an older operator's run: by time", 0, nil, confirmed.Add(-time.Hour), "dc1", 0, "dc2", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topo := &pfFakeTopology{}
			if tc.managerRec != nil {
				topo.authority = &PlannedAuthority{Failover: *tc.managerRec}
			}
			e := &PlannedFailoverEngine{topo: topo, clk: clock.NewFakeClock(confirmed)}
			mutate := e.terminalMutate(newTestFG(), run(tc.runSeq), nil)
			at := metav1.NewTime(tc.storedAt)
			var st v1beta1.MysqlFailoverGroupStatus
			st.SetLastFailover(&at, tc.storedTgt, "")
			st.SetLastFailoverSequence(tc.storedSeq)
			mutate(&st)
			if st.LastFailoverTarget() != tc.wantTarget || st.LastFailoverSequence() != tc.wantSeq {
				t.Fatalf("status record %q #%d, want %q #%d", st.LastFailoverTarget(), st.LastFailoverSequence(), tc.wantTarget, tc.wantSeq)
			}
		})
	}
	t.Run("a later failover only in annotations", func(t *testing.T) {
		// The manager's handoff #7 (stamped earlier by a slower clock)
		// reached only the annotations; status still holds #5. The
		// terminal write puts the run's #6 in status, the manager's next
		// status write moves it to #7, and a restart in between restores
		// #7 from the annotations.
		fg := newTestFG()
		older := metav1.NewTime(confirmed.Add(-time.Hour))
		fg.Status.SetLastFailover(&older, "dc1", "")
		fg.Status.SetLastFailoverSequence(5)
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: confirmed.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 7})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		e := &PlannedFailoverEngine{topo: &pfFakeTopology{}, clk: clock.NewFakeClock(confirmed)}
		e.terminalMutate(fg, run(6), nil)(&fg.Status)
		if fg.Status.LastFailoverSequence() != 6 {
			t.Fatalf("status = #%d, want the run's #6", fg.Status.LastFailoverSequence())
		}
		if rec, _, _ := EffectiveFailoverRecord(fg, confirmed); rec.Sequence != 7 || rec.LastFailoverTarget != "dc1" {
			t.Fatalf("restore would take %+v, want the annotations' dc1 #7", rec)
		}
		mergeFailoverTriple(&fg.Status, TopologySnapshot{LastFailover: confirmed.Add(-time.Minute), LastFailoverTarget: "dc1",
			LastFailoverSequence: 7, ObservedAt: confirmed})
		if fg.Status.LastFailoverSequence() != 7 || fg.Status.LastFailoverTarget() != "dc1" {
			t.Fatalf("status after the manager's write = %q #%d, want dc1 #7", fg.Status.LastFailoverTarget(), fg.Status.LastFailoverSequence())
		}
	})
}

// TestFailoverSequence_PlannedRunNumber: the run's number travels with it:
// RecordPlannedPromotion returns it (and the same one again), the claim
// carries it, the planned-failover-confirmed annotation records it beside
// the confirmation time, and a run whose number reached neither block nor
// annotation takes it from its own durable record.
func TestFailoverSequence_PlannedRunNumber(t *testing.T) {
	f := newOpsFixture(t, "")
	f.hold(false)
	at := f.clk.Now()
	f.tm.SetLastFailoverSequence(0, 4)
	seq, err := f.topo.RecordPlannedPromotion(context.Background(), f.ref, at, opsF)
	if err != nil || seq != 5 {
		t.Fatalf("RecordPlannedPromotion = %d, %v; want 5", seq, err)
	}
	if again, _ := f.topo.RecordPlannedPromotion(context.Background(), f.ref, at, opsF); again != 5 {
		t.Fatalf("a repeated record returned %d, want 5", again)
	}
	if held, ok := f.tm.plannedSlot.snapshot(); !ok || held.promotion == nil || held.promotion.sequence != 5 {
		t.Fatalf("claim promotion = %+v, want #5", held.promotion)
	}

	v := FormatDeadlineStartWithSequence("run-1", at, 5)
	if got, ok := parseDeadlineStart(v, "run-1"); !ok || !got.Equal(at.UTC().Truncate(time.Second)) {
		t.Fatalf("confirmed annotation %q parsed to %v, %t", v, got, ok)
	}
	if deadlineStartSequence(v, "run-1") != 5 || deadlineStartSequence(v, "run-2") != 0 ||
		deadlineStartSequence(FormatDeadlineStart("run-1", at), "run-1") != 0 {
		t.Fatalf("deadlineStartSequence(%q) misread", v)
	}

	fg := newTestFG()
	pf := &v1beta1.PlannedFailoverStatus{RunID: "run-1", TargetSite: "dc2", Promotion: &v1beta1.PlannedFailoverPromotionRecord{}}
	fg.Annotations = map[string]string{v1beta1.PlannedFailoverConfirmedAnnotation: v}
	if n := plannedOwnRecordSequence(fg, pf, at, at); n != 5 {
		t.Fatalf("own record sequence from the annotation = %d, want 5", n)
	}
	ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2", Sequence: 8})
	if err != nil {
		t.Fatal(err)
	}
	fg.Annotations = ann
	if n := plannedOwnRecordSequence(fg, pf, at, at); n != 8 {
		t.Fatalf("own record sequence from the durable record = %d, want 8", n)
	}
}

// TestFailoverSequence_PlannedRestoreApply: a planned run a restart
// re-applies is ordered by the number it recorded: it never replaces a
// later failover numbered above it, whatever a faster leader stamped on
// it, and a run from an older operator (no number) is ordered by time.
func TestFailoverSequence_PlannedRestoreApply(t *testing.T) {
	at := time.Date(2030, 1, 1, 0, 0, 10, 0, time.UTC)
	restored := func(t *testing.T) *TopologyManager {
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		tm.SetLastFailover(at)
		tm.SetLastFailoverTarget("dc2")
		tm.SetLastFailoverSequence(9, 9)
		return tm
	}
	apply := func(tm *TopologyManager, confirmed time.Time, target string, seq int64) bool {
		tm.mu.Lock()
		defer tm.mu.Unlock()
		return tm.applyPlannedPromotionLocked(confirmed, target, opsUUIDA+":1-10", seq)
	}
	t.Run("an older run stamped later by a faster leader", func(t *testing.T) {
		tm := restored(t)
		if apply(tm, at.Add(time.Hour), "dc1", 8) {
			t.Fatal("run #8 replaced the restored #9")
		}
		if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 9 {
			t.Fatalf("record = %+v, want dc2 #9", got)
		}
	})
	t.Run("a newer run stamped earlier", func(t *testing.T) {
		tm := restored(t)
		if !apply(tm, at.Add(-time.Hour), "dc1", 10) {
			t.Fatal("run #10 did not replace the restored #9")
		}
		if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 10 {
			t.Fatalf("record = %+v, want dc1 #10", got)
		}
		tm.recordFailover(context.Background(), at.Add(2*time.Hour), "dc2", "")
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 11 {
			t.Fatalf("next promotion numbered %d, want 11", got.Sequence)
		}
	})
	t.Run("the same event fills the number", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		tm.SetLastFailover(at)
		tm.SetLastFailoverTarget("dc2")
		apply(tm, at.Add(400*time.Millisecond), "dc2", 6)
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 6 {
			t.Fatalf("record = %+v, want dc2 numbered 6", got)
		}
	})
	t.Run("an older operator's run: by time", func(t *testing.T) {
		tm := restored(t)
		if !apply(tm, at.Add(time.Minute), "dc1", 0) {
			t.Fatal("a later unnumbered run was not applied")
		}
		if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 0 {
			t.Fatalf("record = %+v, want dc1 unnumbered", got)
		}
	})
}

// TestFailoverRecordedAfterRun: a failover numbered above the record the
// run claimed against was recorded after the run started, even when a
// slower clock stamped it before the run's start; the claimed record
// itself and an unnumbered record are judged by time.
func TestFailoverRecordedAfterRun(t *testing.T) {
	start := time.Date(2030, 1, 1, 10, 2, 0, 0, time.UTC)
	baseAt := metav1.NewTime(start.Add(-time.Hour))
	pf := &v1beta1.PlannedFailoverStatus{StartTime: metav1.NewTime(start),
		ClaimBaseline: &v1beta1.FailoverRecordRef{Time: &baseAt, Target: "dc1", Sequence: 4}}
	for _, tc := range []struct {
		name string
		rec  FailoverRecord
		want bool
	}{
		{"numbered above the baseline, stamped before the start", FailoverRecord{LastFailover: start.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 5}, true},
		{"the baseline record", FailoverRecord{LastFailover: baseAt.Time, LastFailoverTarget: "dc1", Sequence: 4}, false},
		{"unnumbered, after the start", FailoverRecord{LastFailover: start.Add(time.Minute), LastFailoverTarget: "dc2"}, true},
		{"unnumbered, before the start", FailoverRecord{LastFailover: start.Add(-time.Minute), LastFailoverTarget: "dc2"}, false},
		{"no record", FailoverRecord{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := failoverRecordedAfterRun(tc.rec, pf); got != tc.want {
				t.Fatalf("failoverRecordedAfterRun = %t, want %t", got, tc.want)
			}
		})
	}

	// A SourceLeftFenced block cleared by a later failover stays cleared
	// when a slower clock stamped that failover before the run started.
	fg := newTestFG()
	pf.Phase = v1beta1.PlannedFailoverPhaseFailed
	pf.SourceSite, pf.TargetSite = "dc1", "dc2"
	pf.Result = &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced}
	fg.Status.PlannedFailover = pf
	later := metav1.NewTime(start.Add(-time.Minute))
	fg.Status.SetLastFailover(&later, "dc2", "")
	fg.Status.SetLastFailoverSequence(5)
	if plannedSourceLeftFencedStanding(fg, start.Add(time.Hour)) {
		t.Fatal("a later failover numbered above the claim did not clear the SourceLeftFenced block")
	}
}

// TestFailoverSequence_Carry: a retired manager's record is carried by the
// failover record order, a number both managers gave is settled by time,
// and only a record a manager of this process stamped keeps the local
// time guard.
func TestFailoverSequence_Carry(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	t.Run("by number", func(t *testing.T) {
		repl, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		repl.clock = clock.NewFakeClock(now)
		repl.recordFailover(context.Background(), now, "dc2", "")
		if repl.carryFailoverRecord(RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 1}, Local: true}) {
			t.Fatal("a retired record with the same number and an older stamp was carried")
		}
		if !repl.carryFailoverRecord(RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 9}, Local: true}) {
			t.Fatal("a retired record with a higher number was not carried")
		}
		if got, _ := repl.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 9 {
			t.Fatalf("record = %+v, want the carried dc1 #9", got)
		}
		repl.recordFailover(context.Background(), now.Add(time.Second), "dc2", "")
		if got, _ := repl.FailoverRecordForSim(); got.Sequence != 10 {
			t.Fatalf("next promotion numbered %d, want 10", got.Sequence)
		}
	})
	t.Run("a carried foreign stamp does not refuse a local promotion", func(t *testing.T) {
		repl, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		repl.clock = clock.NewFakeClock(now)
		// The retired manager restored a record a faster leader stamped
		// an hour ahead of this process's clock.
		repl.carryFailoverRecord(RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now.Add(time.Hour), LastFailoverTarget: "dc1", Sequence: 3}})
		if n := repl.recordPromotion(context.Background(), now, "dc2", "", "dc1"); n != 4 {
			t.Fatalf("the handoff was numbered %d, want 4: the carried foreign stamp refused it", n)
		}
	})
	t.Run("a target no longer in the sites still raises the sequencer", func(t *testing.T) {
		repl, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		repl.clock = clock.NewFakeClock(now)
		if repl.carryFailoverRecord(RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now, LastFailoverTarget: "gone", Sequence: 12}, Local: true}) {
			t.Fatal("a record naming a removed site was carried")
		}
		repl.recordFailover(context.Background(), now, "dc2", "")
		if got, _ := repl.FailoverRecordForSim(); got.Sequence != 13 {
			t.Fatalf("next promotion numbered %d, want 13", got.Sequence)
		}
	})
	t.Run("the stash keeps the newer by number", func(t *testing.T) {
		var stash *RetiredFailoverRecord
		KeepNewerRetiredFailover(&stash, RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now, LastFailoverTarget: "dc1", Sequence: 4}})
		KeepNewerRetiredFailover(&stash, RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc2", Sequence: 5}, Local: true})
		KeepNewerRetiredFailover(&stash, RetiredFailoverRecord{FailoverRecord: FailoverRecord{LastFailover: now.Add(time.Minute), LastFailoverTarget: "dc1", Sequence: 3}})
		if stash.LastFailoverTarget != "dc2" || stash.Sequence != 5 || !stash.Local {
			t.Fatalf("stash = %+v, want dc2 #5", *stash)
		}
	})
}

// TestFailoverSequence_SharedSequencer: the managers of one group in one
// process share a sequencer, so a replacement never gives a number a
// retired manager gave, even one it never carried.
func TestFailoverSequence_SharedSequencer(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	r := &TopologyManagerRunner{}
	nn := types.NamespacedName{Namespace: "ns", Name: "lion"}
	seq := r.failoverSequencerFor(nn, "uid-1")
	if r.failoverSequencerFor(nn, "uid-1") != seq || r.failoverSequencerFor(nn, "uid-2") == seq {
		t.Fatal("the sequencer is not shared within an incarnation, or is shared across incarnations")
	}
	seq = r.failoverSequencerFor(nn, "uid-1")
	old, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	repl, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	old.SetFailoverSequencer(seq)
	repl.SetFailoverSequencer(seq)
	old.recordFailover(context.Background(), now, "dc2", "")
	repl.recordFailover(context.Background(), now.Add(time.Second), "dc1", "")
	a, _ := old.FailoverRecordForSim()
	b, _ := repl.FailoverRecordForSim()
	if a.Sequence != 1 || b.Sequence != 2 {
		t.Fatalf("numbers %d and %d, want 1 and 2", a.Sequence, b.Sequence)
	}
}

// TestFailoverSequence_RecordPromotionOneDecision: a local promotion is
// accepted or ignored as a whole: an older local sample that arrives second
// gets no number and changes neither the anti-flap pair nor the durable
// record.
func TestFailoverSequence_RecordPromotionOneDecision(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	stub := &stubFailoverRecorder{}
	tm := failoverStateTestManager(stub)
	tm.recordFailover(context.Background(), now, "gamma", "")
	if n := tm.recordPromotion(context.Background(), now.Add(-time.Second), "beta", "", ""); n != 0 {
		t.Fatalf("an older local sample was numbered %d", n)
	}
	got, _ := tm.FailoverRecordForSim()
	if got.LastFailoverTarget != "gamma" || got.Sequence != 1 || tm.desiredFailoverState.LastFailoverTarget != "gamma" {
		t.Fatalf("record %+v, desired %+v; want gamma #1 in both", got, *tm.desiredFailoverState)
	}
}

// TestFailoverSequence_ForeignHigherNumber: a number another operator
// process gave after this one restored (a lost leader's late write) is
// renumbered over when the manager's record is its own, and only observed
// otherwise.
func TestFailoverSequence_ForeignHigherNumber(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	foreign := func() *v1beta1.MysqlFailoverGroup {
		fg := newTestFG()
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 7})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		return fg
	}
	t.Run("own record", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		tm.SetLastFailoverSequence(0, 2)
		tm.recordFailover(context.Background(), now, "dc2", "")
		if !tm.renumberAboveForeignFailover(foreign()) {
			t.Fatal("not renumbered")
		}
		got, _ := tm.FailoverRecordForSim()
		if got.LastFailoverTarget != "dc2" || got.Sequence != 8 || !tm.failoverStateDirty || tm.desiredFailoverState.Sequence != 8 {
			t.Fatalf("record %+v (dirty=%t), want dc2 #8 queued for both copies", got, tm.failoverStateDirty)
		}
		if tm.renumberAboveForeignFailover(foreign()) {
			t.Fatal("renumbered again for a number already seen")
		}
	})
	t.Run("a restored record", func(t *testing.T) {
		tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		tm.SetLastFailover(now)
		tm.SetLastFailoverTarget("dc2")
		tm.SetLastFailoverSequence(3, 3)
		if tm.renumberAboveForeignFailover(foreign()) {
			t.Fatal("a restored record was renumbered over another process's later write")
		}
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 3 {
			t.Fatalf("record = %+v, want #3", got)
		}
		tm.recordFailover(context.Background(), now.Add(time.Minute), "dc1", "")
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 8 {
			t.Fatalf("next promotion numbered %d, want 8", got.Sequence)
		}
	})
}

// TestFailoverSequence_DragonflyUpgradeSupersede: a snapshot upgrade that
// recorded the failover sequence at its start is superseded by a MySQL
// failover numbered above it, whatever the stamps of the record and of the
// start say, and never by one at or below it. A run without the recorded
// sequence (an older operator started it) keeps the time rule. An
// unfinished run's number is part of the floor.
func TestFailoverSequence_DragonflyUpgradeSupersede(t *testing.T) {
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	seq := func(n int64) *int64 { return &n }
	for _, tc := range []struct {
		name       string
		startSeq   *int64
		failedAt   time.Time
		recSeq     int64
		superseded bool
	}{
		{"numbered above the start, stamped before it (slow clock)", seq(4), start.Add(-time.Minute), 5, true},
		{"numbered at the start, stamped after it (fast clock)", seq(4), start.Add(time.Minute), 4, false},
		{"no sequence at the start: by time, after", nil, start.Add(10 * time.Second), 5, true},
		{"no sequence at the start: by time, before", nil, start.Add(-time.Minute), 5, false},
		{"an unnumbered record: by time", seq(4), start.Add(-time.Minute), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := upgradeDuringEmergency(v1beta1.DragonflyUpgradePhaseSavingSnapshot, start, tc.failedAt)
			fg.Status.SetLastFailoverSequence(tc.recSeq)
			fg.Status.Dragonfly.Upgrade.FailoverSequence = tc.startSeq
			r, c := newReconciler(fg)
			r.Runner = &TopologyManagerRunner{logger: testLogger(), managers: make(map[types.NamespacedName]*managedTopology)}
			r.dragonflyConnector = func(context.Context, string, string) (DragonflyConnection, error) { return &fakeDragonflyConn{}, nil }
			_, _ = r.reconcileDragonflySnapshotUpgrade(context.Background(), fg)
			up := getFGByKey(t, c, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}).Status.Dragonfly.Upgrade
			if got := up.Reason == v1beta1.DragonflyUpgradeReasonActiveSiteChanged; got != tc.superseded {
				t.Fatalf("upgrade %s/%s; superseded=%t, want %t", up.Phase, up.Reason, got, tc.superseded)
			}
		})
	}
	t.Run("an unfinished run's number is in the floor", func(t *testing.T) {
		fg := upgradeDuringEmergency(v1beta1.DragonflyUpgradePhaseSavingSnapshot, start, time.Time{})
		fg.Status.Dragonfly.Upgrade.FailoverSequence = seq(11)
		if floor := FailoverSequenceFloor(fg); floor != 11 {
			t.Fatalf("floor = %d, want 11", floor)
		}
		done := metav1.NewTime(start)
		fg.Status.Dragonfly.Upgrade.CompletionTime = &done
		if floor := FailoverSequenceFloor(fg); floor != 0 {
			t.Fatalf("floor = %d from a finished run", floor)
		}
	})
}
