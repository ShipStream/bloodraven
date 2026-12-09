package controller

import (
	"context"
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

// TestCompareFailoverRecords: two sequenced records are ordered by sequence
// whatever their stamps; a pair where either is unsequenced, or both carry
// the same sequence, is ordered by time at second precision.
func TestCompareFailoverRecords(t *testing.T) {
	t0 := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	later := t0.Add(time.Minute)
	for _, tc := range []struct {
		name string
		a, b FailoverRecord
		want int
	}{
		{"higher sequence with an older stamp", FailoverRecord{LastFailover: t0, Sequence: 3}, FailoverRecord{LastFailover: later, Sequence: 2}, 1},
		{"lower sequence with a newer stamp", FailoverRecord{LastFailover: later, Sequence: 2}, FailoverRecord{LastFailover: t0, Sequence: 3}, -1},
		{"unsequenced against sequenced: by time", FailoverRecord{LastFailover: later}, FailoverRecord{LastFailover: t0, Sequence: 9}, 1},
		{"sequenced against unsequenced: by time", FailoverRecord{LastFailover: t0, Sequence: 9}, FailoverRecord{LastFailover: later}, -1},
		{"equal sequences: by time", FailoverRecord{LastFailover: later, Sequence: 4}, FailoverRecord{LastFailover: t0, Sequence: 4}, 1},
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

// TestFailoverSequenceAnnotation: the sequence annotation round-trips, is
// bound to its event, and still counts toward the next promotion's number
// once an older operator advanced the record beside it.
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
	unsequenced, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: at, LastFailoverTarget: "dc2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := unsequenced[v1beta1.FailoverSequenceAnnotation]; ok {
		t.Fatal("an unsequenced record wrote a sequence annotation")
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
			t.Fatalf("record = %+v; want dc1 unsequenced", got)
		}
		fg := newTestFG()
		fg.Annotations = stale
		if floor := failoverSequenceFloor(fg); floor != 7 {
			t.Fatalf("floor = %d; the stale sequence must still count", floor)
		}
	})
	for _, bad := range []string{"7", "seven 2030-01-01T00:00:07Z dc2", "0 2030-01-01T00:00:07Z dc2", "-3 2030-01-01T00:00:07Z dc2"} {
		t.Run("malformed "+bad, func(t *testing.T) {
			corrupt := map[string]string{}
			for k, v := range ann {
				corrupt[k] = v
			}
			corrupt[v1beta1.FailoverSequenceAnnotation] = bad
			if _, err := FailoverRecordFromAnnotations(corrupt); err == nil {
				t.Fatal("a malformed sequence annotation was accepted")
			}
		})
	}
}

// sequenceTestCluster is one failover group in a fake API server that
// operator processes with their own clocks take turns leading: each
// restores from the group through the production restore, records
// promotions, and writes status through the production status write and
// the annotation copy through the production recorder.
type sequenceTestCluster struct {
	t      *testing.T
	c      client.Client
	nn     types.NamespacedName
	runner *TopologyManagerRunner
}

func newSequenceTestCluster(t *testing.T, fg *v1beta1.MysqlFailoverGroup) *sequenceTestCluster {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
	return &sequenceTestCluster{t: t, c: c, nn: types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name},
		runner: &TopologyManagerRunner{client: c, logger: testLogger(), recorder: record.NewFakeRecorder(64),
			managers: make(map[types.NamespacedName]*managedTopology)}}
}

func (s *sequenceTestCluster) group() *v1beta1.MysqlFailoverGroup {
	return getFGByKey(s.t, s.c, s.nn)
}

// lead starts an operator process whose clock reads now.
func (s *sequenceTestCluster) lead(now time.Time) *TopologyManager {
	s.t.Helper()
	clk := clock.NewFakeClock(now)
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
// with the higher sequence, whatever the stamps say, and numbers the next
// promotion above every sequence either copy holds, including copies the
// restore does not use.
func TestFailoverSequence_RestartRehydration(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	t.Run("the higher sequence wins over the later stamp", func(t *testing.T) {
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
		tm.recordFailover(context.Background(), now, "dc1", "")
		if got, _ := tm.FailoverRecordForSim(); got.Sequence != 8 {
			t.Fatalf("next promotion numbered %d, want 8", got.Sequence)
		}
	})
	t.Run("an unsequenced status copy of the same event takes the annotation's number", func(t *testing.T) {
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
	t.Run("copies the restore ignores still raise the counter", func(t *testing.T) {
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
		// it, and it would have by sequence too.
		s.persist(tm)
		if st, _ := s.copies(); st.Sequence != 13 || st.LastFailoverTarget != "dc1" {
			t.Fatalf("status = %+v, want dc1 #13", st)
		}
	})
}

// TestFailoverSequence_OlderRecords: records an operator from before the
// sequence wrote carry none. They are ordered by time, among themselves and
// against sequenced records, so a downgrade's newer record still wins; the
// first promotion after the upgrade supersedes both copies and numbers
// itself from them.
func TestFailoverSequence_OlderRecords(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	t.Run("both copies unsequenced: by time, then numbered from 1", func(t *testing.T) {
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
			t.Fatalf("restored %+v, want the later unsequenced dc2", got)
		}
		tm.recordFailover(context.Background(), now, "dc1", "")
		s.persist(tm)
		st, oob := s.copies()
		if st.Sequence != 1 || oob.Sequence != 1 || st.LastFailoverTarget != "dc1" || oob.LastFailoverTarget != "dc1" {
			t.Fatalf("after the first promotion: status %+v, annotations %+v; want dc1 #1 in both", st, oob)
		}
	})
	t.Run("a downgrade's newer unsequenced record wins over an older sequenced one", func(t *testing.T) {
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
			t.Fatalf("effective record = %+v (fromAnnotations=%t, err=%v), want the unsequenced dc2", rec, fromAnnotations, err)
		}
		s := newSequenceTestCluster(t, fg)
		tm := s.lead(now)
		tm.recordFailover(context.Background(), now, "dc1", "")
		if _, oob := s.copies(); oob.Sequence != 4 {
			t.Fatalf("next promotion numbered %d, want 4 (above the stale #3)", oob.Sequence)
		}
	})
	t.Run("the annotation writer adds a sequence to the same event", func(t *testing.T) {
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
		// The same event, sequenced, without the watermark: the sequence is
		// added and the stored watermark kept.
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
		// The same event again, unsequenced, with a new watermark field
		// missing on neither side: a no-op, the sequence stays.
		if err := rec.RecordFailoverState(context.Background(), FailoverRecord{LastFailover: at, LastFailoverTarget: "beta"}); err != nil {
			t.Fatal(err)
		}
		if got, _ := FailoverRecordFromAnnotations(getFGByKey(t, c, nn).Annotations); got.Sequence != 2 {
			t.Fatalf("an unsequenced write of the same event dropped the sequence: %+v", got)
		}
	})
}

// TestFailoverSequence_StatusMerge: the status write orders by sequence
// and supplies a sequence the stored record lacks for the same event.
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
		{"higher sequence, older stamp", 4, stored.Add(-time.Minute), "dc1", 5, "dc1", 5},
		{"lower sequence, newer stamp", 4, stored.Add(time.Minute), "dc1", 3, "dc2", 4},
		{"unsequenced stored: by time", 0, stored.Add(-time.Minute), "dc1", 5, "dc2", 0},
		{"same event fills the sequence", 0, stored, "dc2", 5, "dc2", 5},
		{"unsequenced snapshot of the same event keeps it", 4, stored, "dc2", 0, "dc2", 4},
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
// write takes the sequence the manager numbered the run's promotion with,
// and never moves status to it over a record with a higher sequence, even
// one stamped earlier by a slower clock.
func TestFailoverSequence_PlannedTerminalRecord(t *testing.T) {
	confirmed := time.Date(2030, 1, 1, 0, 2, 0, 0, time.UTC)
	gtid := opsUUIDA + ":1-50"
	next := &v1beta1.PlannedFailoverStatus{RunID: "run-1", TargetSite: "dc2",
		Fence:     &v1beta1.PlannedFailoverFenceRecord{GtidSet: &gtid},
		Promotion: &v1beta1.PlannedFailoverPromotionRecord{ConfirmationTime: &metav1.Time{Time: confirmed}},
		Result:    &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded}}
	for _, tc := range []struct {
		name       string
		managerRec *FailoverRecord // nil: no manager
		storedAt   time.Time
		storedSeq  int64
		wantTarget string
		wantSeq    int64
	}{
		{"the manager's number for the run", &FailoverRecord{LastFailover: confirmed.Add(300 * time.Millisecond), LastFailoverTarget: "dc2", Sequence: 6},
			confirmed.Add(-time.Hour), 5, "dc2", 6},
		{"a failover the manager numbered since, stamped earlier, stays", &FailoverRecord{LastFailover: confirmed.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 7},
			confirmed.Add(-time.Minute), 7, "dc1", 7},
		{"an unsequenced manager record: by time", &FailoverRecord{LastFailover: confirmed.Add(-time.Hour), LastFailoverTarget: "dc1"},
			confirmed.Add(-time.Hour), 0, "dc2", 0},
		{"no manager: unsequenced, by time", nil, confirmed.Add(-time.Hour), 5, "dc2", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topo := &pfFakeTopology{}
			if tc.managerRec != nil {
				topo.authority = &PlannedAuthority{Failover: *tc.managerRec}
			}
			e := &PlannedFailoverEngine{topo: topo, clk: clock.NewFakeClock(confirmed)}
			base := newTestFG()
			mutate := e.terminalMutate(base, next, nil)
			at := metav1.NewTime(tc.storedAt)
			var st v1beta1.MysqlFailoverGroupStatus
			st.SetLastFailover(&at, "dc1", "")
			st.SetLastFailoverSequence(tc.storedSeq)
			mutate(&st)
			if st.LastFailoverTarget() != tc.wantTarget || st.LastFailoverSequence() != tc.wantSeq {
				t.Fatalf("status record %q #%d, want %q #%d", st.LastFailoverTarget(), st.LastFailoverSequence(), tc.wantTarget, tc.wantSeq)
			}
		})
	}
}

// TestFailoverSequence_Carry: a retired manager's record is carried by
// sequence, a number both managers gave (each missed the other's record)
// is settled by time, and the replacement numbers its next promotion above
// what the retired one gave.
func TestFailoverSequence_Carry(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	repl, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	repl.clock = clock.NewFakeClock(now)
	repl.recordFailover(context.Background(), now, "dc2", "")
	if repl.carryFailoverRecord(FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 1}) {
		t.Fatal("a retired record with the same number and an older stamp was carried")
	}
	if !repl.carryFailoverRecord(FailoverRecord{LastFailover: now.Add(-time.Minute), LastFailoverTarget: "dc1", Sequence: 9}) {
		t.Fatal("a retired record with a higher number was not carried")
	}
	if got, _ := repl.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 9 {
		t.Fatalf("record = %+v, want the carried dc1 #9", got)
	}
	repl.recordFailover(context.Background(), now.Add(time.Second), "dc2", "")
	if got, _ := repl.FailoverRecordForSim(); got.Sequence != 10 {
		t.Fatalf("next promotion numbered %d, want 10", got.Sequence)
	}
}

// TestFailoverSequence_DragonflyUpgradeSupersede: a snapshot upgrade that
// recorded the failover sequence at its start is superseded by a MySQL
// failover numbered above it, whatever the stamps of the record and of the
// start say, and never by one at or below it. A run without the recorded
// sequence (an older operator started it) keeps the time rule.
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
		{"an unsequenced record: by time", seq(4), start.Add(-time.Minute), 0, false},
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
}

// TestFailoverSequence_PlannedRestoreApply: a planned run's promotion that
// a restart re-applies keeps the restored record's sequence when it is
// that record, and is unsequenced when it replaces another: the run does
// not record its number, and numbering it above the restored record could
// order it after a failover that came later.
func TestFailoverSequence_PlannedRestoreApply(t *testing.T) {
	at := time.Date(2030, 1, 1, 0, 0, 10, 0, time.UTC)
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	tm.SetLastFailover(at)
	tm.SetLastFailoverTarget("dc2")
	tm.SetLastFailoverSequence(4, 6)
	tm.mu.Lock()
	tm.applyPlannedPromotionLocked(at.Add(400*time.Millisecond), "dc2", opsUUIDA+":1-9")
	tm.mu.Unlock()
	if got, _ := tm.FailoverRecordForSim(); got.Sequence != 4 {
		t.Fatalf("re-applying the restored record changed its sequence: %+v", got)
	}
	tm.mu.Lock()
	tm.applyPlannedPromotionLocked(at.Add(time.Minute), "dc1", opsUUIDA+":1-10")
	tm.mu.Unlock()
	if got, _ := tm.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 0 {
		t.Fatalf("record = %+v, want the run's dc1 unsequenced", got)
	}
	tm.recordFailover(context.Background(), at.Add(2*time.Minute), "dc2", "")
	if got, _ := tm.FailoverRecordForSim(); got.Sequence != 7 {
		t.Fatalf("next promotion numbered %d, want 7 (above the floor 6)", got.Sequence)
	}
}
