package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
)

// Regressions for the P1 findings of the review of the durable promotion
// sequence change (#248): the planned failover's stall release, the
// watermark hold, and equal failover numbers beside Dragonfly. The
// recorder's and the store's are in failover_watermark_test.go.

// stallReleaseHarness is a planned-failover engine harness whose group has a UID
// (a watermark ConfigMap is proved against it) and whose engine reads
// watermark references as production does.
func stallReleaseHarness(t *testing.T, phase v1beta1.PlannedFailoverPhase, c func(*pfEngineHarness) client.Client) *pfEngineHarness {
	t.Helper()
	fg := plannedFailoverFG("")
	fg.UID = "uid-stall"
	h := newPFEngineHarness(t, fg)
	h.setBlock(pfRunAt(phase, h.clk.Now()))
	if phase != v1beta1.PlannedFailoverPhasePublishing {
		h.topo.setHeld("run-1", false)
	}
	var api client.Client = h.c
	if c != nil {
		api = c(h)
		h.e = NewPlannedFailoverEngine(newAPIPlannedFailoverStore(api, api, h.clk), h.topo, h.sink, h.clk, SimHooks{})
	}
	h.e.SetFailoverWatermarkResolver(func(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*v1beta1.MysqlFailoverGroup, error) {
		return ResolveFailoverWatermark(ctx, api, api, fg)
	})
	return h
}

func (h *pfEngineHarness) marker() string {
	return h.fg().GetAnnotations()[v1beta1.PlannedFailoverTerminalAnnotation]
}

// nameWatermarkByReference writes the run's out-of-band failover record
// with its watermark named by reference, as the recorder does for a set
// above the annotation's limit, without the ConfigMap.
func (h *pfEngineHarness) nameWatermarkByReference(confirmedAt time.Time, set string) FailoverRecord {
	h.t.Helper()
	rec := FailoverRecord{LastFailover: confirmedAt.UTC().Truncate(time.Second), LastFailoverTarget: "pdx", PromotionGtidExecuted: set}
	h.setAnnotation(v1beta1.LastFailoverAnnotation, failoverStampFormat(confirmedAt))
	h.setAnnotation(v1beta1.LastFailoverTargetAnnotation, "pdx")
	h.setAnnotation(v1beta1.PromotionGtidExecutedRefAnnotation, newFailoverWatermarkRef(rec).String())
	return rec
}

const stallMarkerSucceeded = `{"schemaVersion":1,"runID":"run-1","outcome":"Succeeded","warnings":["StatusStalled"]}`

// TestReviewP1_StallReleaseNeedsThePayload: a confirmed run whose status
// writes stall is not ended by the terminal marker on a watermark reference
// whose digest matches its fenced set. The reference is written also when
// no object holds the set, so the marker would retire the live Promoting
// block, the only other record of the set, through a dangling reference,
// and a restart would hold promotion. The marker waits for the set itself:
// read uncached from a ConfigMap that is the group's.
func TestReviewP1_StallReleaseNeedsThePayload(t *testing.T) {
	ctx := context.Background()
	h := stallReleaseHarness(t, v1beta1.PlannedFailoverPhasePromoting, nil)
	confirmedAt := h.clk.Now()
	h.step() // Confirmed
	h.faults.statusDenied = true
	h.step() // record, DNS, release, Publishing denied: the stall starts
	h.clk.Advance(plannedFailoverStatusStallDeadline + time.Second)

	rec := h.nameWatermarkByReference(confirmedAt, "uuid-iad:1-10")
	fg := h.fg()
	if !ownFailoverRecord(fg, FailoverRecord{LastFailover: rec.LastFailover, LastFailoverTarget: "pdx"}, h.pf()) {
		t.Fatal("setup: the reference does not match the run's fenced set")
	}
	for range 3 {
		h.step()
	}
	if m := h.marker(); m != "" {
		t.Fatalf("the stall ended the run with marker %q through a reference no ConfigMap backs", m)
	}

	// A ConfigMap of that name that is not the group's copy (the conflict
	// the recorder reports and writes the reference over) is no payload.
	name, ok := FailoverWatermarkConfigMapName(fg)
	if !ok {
		t.Fatal("setup: no reference")
	}
	squatter := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: fg.Namespace, Name: name}, Data: map[string]string{"x": "y"}}
	if err := h.c.Create(ctx, squatter); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		h.step()
	}
	if m := h.marker(); m != "" {
		t.Fatalf("the stall ended the run with marker %q on a ConfigMap that does not hold the watermark", m)
	}
	if pf := h.pf(); pf.Phase != v1beta1.PlannedFailoverPhasePromoting {
		t.Fatalf("block = %+v, want the live Promoting record kept", pf)
	}

	// The group's own object, holding the set: now the record is durable.
	if err := h.c.Delete(ctx, squatter); err != nil {
		t.Fatal(err)
	}
	if _, err := newFailoverWatermarkStore(h.c, h.c).Put(ctx, fg, rec); err != nil {
		t.Fatal(err)
	}
	h.step()
	if m := h.marker(); m != stallMarkerSucceeded {
		t.Fatalf("marker = %q, want run-1/Succeeded once the watermark's ConfigMap holds the set", m)
	}
}

// TestReviewP1_StallReleaseSameEventStatus: the same failover in status,
// with the set, is the evidence too, whatever the reference names.
func TestReviewP1_StallReleaseSameEventStatus(t *testing.T) {
	h := stallReleaseHarness(t, v1beta1.PlannedFailoverPhasePromoting, nil)
	confirmedAt := h.clk.Now()
	h.step()
	h.faults.statusDenied = true
	h.step()
	h.clk.Advance(plannedFailoverStatusStallDeadline + time.Second)
	h.nameWatermarkByReference(confirmedAt, "uuid-iad:1-10")
	h.step()
	if m := h.marker(); m != "" {
		t.Fatalf("marker %q before any payload evidence", m)
	}
	// The topology manager's status write of the record lands (the run's
	// own status writes are what stalls).
	fg := h.fg()
	at := metav1.NewTime(confirmedAt)
	fg.Status.SetLastFailover(&at, "pdx", "uuid-iad:1-10")
	h.faults.statusDenied = false
	if err := h.c.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	h.faults.statusDenied = true
	h.step()
	if m := h.marker(); m != stallMarkerSucceeded {
		t.Fatalf("marker = %q, want run-1/Succeeded on the same event's status watermark", m)
	}
}

// TestReviewP1_StallReleaseRecheckedAfterConflict: the evidence is read for
// the object each marker attempt is conditioned on. The ConfigMap is
// deleted after the check and the marker's write conflicts; the retry reads
// again, finds no payload and writes no marker.
func TestReviewP1_StallReleaseRecheckedAfterConflict(t *testing.T) {
	ctx := context.Background()
	deleteOnMarker := false
	conflicts := 0
	h := stallReleaseHarness(t, v1beta1.PlannedFailoverPhasePromoting, func(h *pfEngineHarness) client.Client {
		return interceptor.NewClient(h.c, interceptor.Funcs{
			Patch: func(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				_, marks := obj.GetAnnotations()[v1beta1.PlannedFailoverTerminalAnnotation]
				if fg, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && marks && deleteOnMarker {
					deleteOnMarker = false
					conflicts++
					var cms corev1.ConfigMapList
					if err := cl.List(ctx, &cms, client.InNamespace(fg.Namespace),
						client.MatchingLabels{v1beta1.ResourceLabel: failoverWatermarkResource}); err != nil {
						return err
					}
					for i := range cms.Items {
						if err := cl.Delete(ctx, &cms.Items[i]); err != nil {
							return err
						}
					}
					return apierrors.NewConflict(pfGroupResource, obj.GetName(), errors.New("modified"))
				}
				return cl.Patch(ctx, obj, patch, opts...)
			},
		})
	})
	confirmedAt := h.clk.Now()
	h.step()
	h.faults.statusDenied = true
	h.step()
	h.clk.Advance(plannedFailoverStatusStallDeadline + time.Second)
	rec := h.nameWatermarkByReference(confirmedAt, "uuid-iad:1-10")
	if _, err := newFailoverWatermarkStore(h.c, h.c).Put(ctx, h.fg(), rec); err != nil {
		t.Fatal(err)
	}
	deleteOnMarker = true
	h.step()
	if conflicts != 1 {
		t.Fatalf("setup: %d marker attempts conflicted, want 1", conflicts)
	}
	if m := h.marker(); m != "" {
		t.Fatalf("marker %q written on a retry after the watermark's ConfigMap was deleted", m)
	}
	// Restored, the run ends.
	if _, err := newFailoverWatermarkStore(h.c, h.c).Put(ctx, h.fg(), rec); err != nil {
		t.Fatal(err)
	}
	h.step()
	if m := h.marker(); m != stallMarkerSucceeded {
		t.Fatalf("marker = %q after the ConfigMap was restored", m)
	}
}

// TestReviewP1_StallReleasePublishing: the evidence rule for a run whose
// Publishing record is in status. It is held to the same payload evidence,
// and is also ended once a later failover's record has replaced its own
// (it was released; that record's watermark is what a restart needs).
func TestReviewP1_StallReleasePublishing(t *testing.T) {
	ctx := context.Background()
	build := func(t *testing.T) (*pfEngineHarness, *v1beta1.PlannedFailoverStatus, time.Time) {
		h := stallReleaseHarness(t, v1beta1.PlannedFailoverPhasePublishing, nil)
		return h, h.pf(), h.clk.Now()
	}
	t.Run("no failover record", func(t *testing.T) {
		h, pf, _ := build(t)
		if h.e.stallReleaseProven(ctx, h.fg(), pf, time.Time{}) {
			t.Fatal("proven without a durable failover record")
		}
		if h.e.stallReleaseProven(ctx, nil, pf, time.Time{}) {
			t.Fatal("proven without a read of the group")
		}
	})
	t.Run("a dangling reference, then its ConfigMap", func(t *testing.T) {
		h, pf, confirmedAt := build(t)
		rec := h.nameWatermarkByReference(confirmedAt, "uuid-iad:1-10")
		if h.e.stallReleaseProven(ctx, h.fg(), pf, time.Time{}) {
			t.Fatal("proven through a reference no ConfigMap backs")
		}
		if _, err := newFailoverWatermarkStore(h.c, h.c).Put(ctx, h.fg(), rec); err != nil {
			t.Fatal(err)
		}
		if !h.e.stallReleaseProven(ctx, h.fg(), pf, time.Time{}) {
			t.Fatal("not proven although the ConfigMap holds the set")
		}
		// Without the resolver (the simulator) a reference is never enough.
		h.e.SetFailoverWatermarkResolver(nil)
		if h.e.stallReleaseProven(ctx, h.fg(), pf, time.Time{}) {
			t.Fatal("a reference was counted without a read of its ConfigMap")
		}
	})
	t.Run("the inline record", func(t *testing.T) {
		h, pf, confirmedAt := build(t)
		h.setAnnotation(v1beta1.LastFailoverAnnotation, failoverStampFormat(confirmedAt))
		h.setAnnotation(v1beta1.LastFailoverTargetAnnotation, "pdx")
		h.setAnnotation(v1beta1.PromotionGtidExecutedAnnotation, "uuid-iad:1-10")
		h.setAnnotation(v1beta1.PromotionGtidExecutedForAnnotation, failoverWatermarkBinding(confirmedAt, "pdx"))
		if !h.e.stallReleaseProven(ctx, h.fg(), pf, time.Time{}) {
			t.Fatal("not proven with the record inline")
		}
	})
	t.Run("a later failover replaced the run's record", func(t *testing.T) {
		h, pf, confirmedAt := build(t)
		later := confirmedAt.Add(time.Minute)
		h.setAnnotation(v1beta1.LastFailoverAnnotation, failoverStampFormat(later))
		h.setAnnotation(v1beta1.LastFailoverTargetAnnotation, "iad")
		h.setAnnotation(v1beta1.FailoverSequenceAnnotation, "7 "+failoverWatermarkBinding(later, "iad"))
		h.clk.Advance(2 * time.Minute)
		if !h.e.stallReleaseProven(ctx, h.fg(), pf, time.Time{}) {
			t.Fatal("not proven after a later failover's record replaced the run's")
		}
		// A run that has not published is not released on another record.
		promoting := pf.DeepCopy()
		promoting.Phase = v1beta1.PlannedFailoverPhasePromoting
		if h.e.stallReleaseProven(ctx, h.fg(), promoting, confirmedAt) {
			t.Fatal("a Promoting run was proven by another failover's record")
		}
	})
}

// TestReviewP1_WatermarkHoldKeptOnAnotherEvent: the watermark hold is for
// one failover. When the group records another one by now, or is another
// incarnation, that the held event is gone answers nothing: the hold stays,
// with no watermark installed, and the manager asks to be started again
// from the group. The restart installs the record the group holds and its
// own hold.
func TestReviewP1_WatermarkHoldKeptOnAnotherEvent(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	watermark := largeGTIDSet(1800, 7)
	held := func(t *testing.T) (*sequenceTestCluster, *TopologyManager) {
		t.Helper()
		fg := newTestFG()
		old := metav1.NewTime(base.Add(-time.Hour))
		fg.Status.SetLastFailover(&old, "dc1", opsUUIDA+":1-10")
		fg.Status.SetLastFailoverSequence(1)
		s := newSequenceTestCluster(t, fg)
		a := s.lead(base)
		a.recordFailover(ctx, a.clock.Now(), "dc2", watermark) // event E, #2
		for _, cm := range watermarkConfigMaps(t, s.c, fg.Namespace) {
			if err := s.c.Delete(ctx, &cm); err != nil {
				t.Fatal(err)
			}
		}
		b := s.lead(base.Add(time.Minute))
		if b.PromotionWatermarkUnavailable() == "" {
			t.Fatal("setup: no hold")
		}
		return s, b
	}
	stillHeld := func(t *testing.T, b *TopologyManager) {
		t.Helper()
		if b.PromotionWatermarkUnavailable() == "" {
			t.Fatal("the hold was released although no watermark of the applicable failover was installed")
		}
		if b.promotionGtidExecuted != "" {
			t.Fatalf("a watermark (%d bytes) was installed for a failover the group no longer records", len(b.promotionGtidExecuted))
		}
		if got, _ := b.FailoverRecordForSim(); got.LastFailoverTarget != "dc2" || got.Sequence != 2 {
			t.Fatalf("the manager's record changed in place: %+v", got)
		}
		pick, _, _ := newTestTopologyManager(&mockMySQL{readOnly: true, gtidExecuted: watermark}, &mockMySQL{readOnly: true, gtidExecuted: watermark})
		pick.promotionWatermarkUnavailable = b.PromotionWatermarkUnavailable()
		if winner := pick.pickFreshestCandidate(ctx, []string{"dc1", "dc2"}); winner != "" {
			t.Fatalf("picked %q under the hold", winner)
		}
	}

	t.Run("a higher-numbered failover with a missing ConfigMap", func(t *testing.T) {
		s, b := held(t)
		// Event F, #3, committed out of band (another leader's write that
		// landed late), its watermark by a reference nothing backs.
		f := FailoverRecord{LastFailover: base.Add(2 * time.Minute), LastFailoverTarget: "dc1", PromotionGtidExecuted: largeGTIDSet(1800, 9), Sequence: 3}
		ann, err := FailoverRecordAnnotations(f)
		if err != nil {
			t.Fatal(err)
		}
		fg := s.group()
		for k, v := range ann {
			fg.Annotations[k] = v
		}
		if err := s.c.Update(ctx, fg); err != nil {
			t.Fatal(err)
		}
		b.retryPromotionWatermark(ctx)
		stillHeld(t, b)
		if b.RehydrationRequested() == "" {
			t.Fatal("the manager did not ask to be started again from the group")
		}
		// The restart: F's authority, and a hold for F.
		c := s.lead(base.Add(3 * time.Minute))
		if got, _ := c.FailoverRecordForSim(); got.LastFailoverTarget != "dc1" || got.Sequence != 3 {
			t.Fatalf("the restarted manager restored %+v, want dc1 #3", got)
		}
		if c.PromotionWatermarkUnavailable() == "" || c.promotionGtidExecuted != "" || c.RehydrationRequested() != "" {
			t.Fatalf("the restarted manager: hold %q, %d-byte watermark, rehydration %q; want a hold for the new failover",
				c.PromotionWatermarkUnavailable(), len(c.promotionGtidExecuted), c.RehydrationRequested())
		}
	})
	t.Run("a higher-numbered failover with its watermark", func(t *testing.T) {
		s, b := held(t)
		f := FailoverRecord{LastFailover: base.Add(2 * time.Minute), LastFailoverTarget: "dc1", PromotionGtidExecuted: opsUUIDA + ":1-99", Sequence: 3}
		if err := NewAnnotationFailoverStateRecorderWithClock(s.c, s.c, s.nn, clock.NewFakeClock(base.Add(2*time.Minute))).RecordFailoverState(ctx, f); err != nil {
			t.Fatal(err)
		}
		b.retryPromotionWatermark(ctx)
		// Not F's watermark beside E's authority either: the manager is
		// started again instead.
		stillHeld(t, b)
		if b.RehydrationRequested() == "" {
			t.Fatal("the manager did not ask to be started again from the group")
		}
		c := s.lead(base.Add(3 * time.Minute))
		if got, _ := c.FailoverRecordForSim(); got != f || c.PromotionWatermarkUnavailable() != "" || c.promotionGtidExecuted != f.PromotionGtidExecuted {
			t.Fatalf("the restarted manager restored %+v (hold %q), want %+v", got, c.PromotionWatermarkUnavailable(), f)
		}
	})
	t.Run("the group was replaced under the same name", func(t *testing.T) {
		s, b := held(t)
		old := s.group()
		if err := s.c.Delete(ctx, old); err != nil {
			t.Fatal(err)
		}
		fresh := newTestFG()
		fresh.UID = "another-incarnation"
		if err := s.c.Create(ctx, fresh); err != nil {
			t.Fatal(err)
		}
		b.retryPromotionWatermark(ctx)
		stillHeld(t, b)
		if b.RehydrationRequested() == "" {
			t.Fatal("the manager of a replaced group did not ask to be retired")
		}
	})
	t.Run("the hold is carried by a retired manager's record", func(t *testing.T) {
		_, b := held(t)
		rec, ok := b.retiredFailoverRecord()
		if !ok || rec.WatermarkUnavailable == "" {
			t.Fatalf("retired record %+v does not carry the hold", rec)
		}
		// The replacement restored an older record with a watermark.
		next, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
		next.SetLastFailover(base.Add(-time.Hour))
		next.SetLastFailoverTarget("dc1")
		next.SetLastFailoverSequence(1, 1)
		next.promotionGtidExecuted = opsUUIDA + ":1-10"
		if !next.carryFailoverRecord(rec) {
			t.Fatal("setup: the newer record was not carried")
		}
		if next.PromotionWatermarkUnavailable() == "" || next.promotionGtidExecuted != "" {
			t.Fatalf("the carried record kept the older failover's watermark (hold %q, watermark %q)",
				next.PromotionWatermarkUnavailable(), next.promotionGtidExecuted)
		}
	})
}

// TestReviewP1_SyncRestartsARehydratingManager: the runner's sync restarts
// a manager that asked to be started again from the group, as it restarts
// one whose configuration changed, and the replacement holds the record
// the group holds now. A read that fails asks for nothing.
func TestReviewP1_SyncRestartsARehydratingManager(t *testing.T) {
	ctx := context.Background()
	r, c, fg, _ := lifecycleRunner(t)
	r.SetAPIReader(c)
	nn := FailoverGroupNamespacedName(fg)
	base := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)

	// The group records failover E (#2, to dc2) with a watermark by a
	// reference no ConfigMap backs.
	e := FailoverRecord{LastFailover: base, LastFailoverTarget: "dc2", PromotionGtidExecuted: largeGTIDSet(1800, 7), Sequence: 2}
	ann, err := FailoverRecordAnnotations(e)
	if err != nil {
		t.Fatal(err)
	}
	stored := getFGByKey(t, c, nn)
	stored.Annotations = ann
	if err := c.Update(ctx, stored); err != nil {
		t.Fatal(err)
	}
	mustSync(t, r)
	mt1 := registeredManager(r, nn)
	if mt1 == nil || managerStopped(mt1) || mt1.tm.PromotionWatermarkUnavailable() == "" {
		t.Fatalf("setup: want a running manager under the watermark hold, got %+v", mt1)
	}
	// Syncs do not restart a manager that only holds.
	mustSync(t, r)
	if registeredManager(r, nn) != mt1 || managerStopped(mt1) {
		t.Fatal("a manager under the hold was restarted although the group still records the held failover")
	}

	// Another process's failover F (#3, to dc1) lands in the annotations.
	f := FailoverRecord{LastFailover: base.Add(time.Minute), LastFailoverTarget: "dc1", PromotionGtidExecuted: opsUUIDA + ":1-99", Sequence: 3}
	if err := NewAnnotationFailoverStateRecorder(c, c, nn).RecordFailoverState(ctx, f); err != nil {
		t.Fatal(err)
	}
	mt1.tm.retryPromotionWatermark(ctx)
	if mt1.tm.RehydrationRequested() == "" || mt1.tm.PromotionWatermarkUnavailable() == "" {
		t.Fatalf("rehydration %q, hold %q; want the hold kept and a restart asked for",
			mt1.tm.RehydrationRequested(), mt1.tm.PromotionWatermarkUnavailable())
	}
	mustSync(t, r)
	if !managerStopped(mt1) {
		t.Fatal("the manager that asked to be started again was left running")
	}
	mt2 := registeredManager(r, nn)
	if mt2 == nil || mt2 == mt1 || managerStopped(mt2) {
		t.Fatalf("no replacement manager is running: %+v", mt2)
	}
	got, _ := mt2.tm.FailoverRecordForSim()
	mt2.tm.mu.RLock()
	watermark := mt2.tm.promotionGtidExecuted
	mt2.tm.mu.RUnlock()
	if got.LastFailoverTarget != "dc1" || got.Sequence != 3 || watermark != f.PromotionGtidExecuted ||
		mt2.tm.PromotionWatermarkUnavailable() != "" || mt2.tm.RehydrationRequested() != "" {
		t.Fatalf("the replacement holds %+v, a %d-byte watermark, hold %q; want dc1 #3 with its watermark and no hold",
			got, len(watermark), mt2.tm.PromotionWatermarkUnavailable())
	}

	// A read that fails keeps the hold and asks for nothing.
	other, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	other.mu.Lock()
	other.promotionWatermarkUnavailable = "gone"
	other.promotionWatermarkEvent = e
	other.lastFailover, other.lastFailoverTarget, other.lastFailoverSequence = e.LastFailover, "dc2", 2
	other.resolvePromotionWatermark = func(context.Context, FailoverRecord) (string, bool, error) {
		return "", false, apierrors.NewServiceUnavailable("busy")
	}
	other.mu.Unlock()
	other.retryPromotionWatermark(ctx)
	if other.RehydrationRequested() != "" || other.PromotionWatermarkUnavailable() == "" {
		t.Fatalf("a failed read: rehydration %q, hold %q", other.RehydrationRequested(), other.PromotionWatermarkUnavailable())
	}
}

// TestReviewP1_DragonflyUpgradeEqualSequenceAmbiguity: a failover record
// with the very number the upgrade started with, for another site and not
// the record the upgrade started with, is neither before nor after the
// upgrade by its number. With no manager to name the active site the
// upgrade changes nothing in Dragonfly, neither proceeding toward its
// retained site nor abandoning, until the record is settled.
func TestReviewP1_DragonflyUpgradeEqualSequenceAmbiguity(t *testing.T) {
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	seq := int64(4)
	build := func(t *testing.T, phase v1beta1.DragonflyUpgradePhase) (*MysqlFailoverGroupReconciler, client.Client, *v1beta1.MysqlFailoverGroup, *int) {
		// Status: active dc1, the record the upgrade started with (dc1 #4).
		// Annotations: another failover, to dc2, also #4, stamped later.
		fg := upgradeDuringEmergency(phase, start, time.Time{})
		baseAt := metav1.NewTime(start.Add(-time.Hour))
		fg.Status.SetLastFailover(&baseAt, "dc1", "")
		fg.Status.SetLastFailoverSequence(seq)
		fg.Status.Dragonfly.Upgrade.FailoverSequence = &seq
		fg.Status.Dragonfly.Upgrade.FailoverBaseline = &v1beta1.FailoverRecordRef{Time: &baseAt, Target: "dc1", Sequence: seq}
		ann, err := FailoverRecordAnnotations(FailoverRecord{LastFailover: start.Add(30 * time.Second), LastFailoverTarget: "dc2", Sequence: seq})
		if err != nil {
			t.Fatal(err)
		}
		fg.Annotations = ann
		if rec, _, _ := EffectiveFailoverRecord(fg, time.Now()); rec.LastFailoverTarget != "dc2" || rec.Sequence != seq {
			t.Fatalf("setup: effective record %+v, want dc2 #%d", rec, seq)
		}
		r, c := newReconciler(fg)
		r.Runner = &TopologyManagerRunner{logger: testLogger(), managers: make(map[types.NamespacedName]*managedTopology)}
		dials := new(int)
		r.dragonflyConnector = func(context.Context, string, string) (DragonflyConnection, error) {
			*dials++
			return &fakeDragonflyConn{}, nil
		}
		return r, c, fg, dials
	}
	for _, phase := range []v1beta1.DragonflyUpgradePhase{v1beta1.DragonflyUpgradePhaseSavingSnapshot, v1beta1.DragonflyUpgradePhaseReattachingReplicas} {
		t.Run(string(phase), func(t *testing.T) {
			r, c, fg, dials := build(t, phase)
			nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
			why, active, ambiguous := r.dragonflyUpgradeSupersededByMySQL(fg, fg.Status.Dragonfly.Upgrade)
			if why != "" || active != "" || ambiguous == "" {
				t.Fatalf("verdict (%q, %q, %q), want only an ambiguity", why, active, ambiguous)
			}
			for range 2 {
				step, err := r.reconcileDragonflySnapshotUpgrade(context.Background(), fg)
				if err != nil || step.wait <= 0 {
					t.Fatalf("step = %+v, %v; want a wait", step, err)
				}
			}
			up := getFGByKey(t, c, nn).Status.Dragonfly.Upgrade
			if up.Phase != phase || up.Reason != "" {
				t.Fatalf("upgrade moved to %s/%s on an ambiguous failover record", up.Phase, up.Reason)
			}
			if *dials != 0 {
				t.Fatalf("%d Dragonfly connections under the hold", *dials)
			}
			events := r.Recorder.(*record.FakeRecorder).Events
			if len(events) != 1 || !strings.Contains(<-events, "held") {
				t.Fatalf("want one Warning for the hold, got %d events", len(events))
			}

			// The leader's manager settles it by numbering its record above:
			// to dc2 #5 the upgrade is superseded.
			at := metav1.NewTime(start.Add(30 * time.Second))
			settled := getFGByKey(t, c, nn)
			settled.Status.SetLastFailover(&at, "dc2", "")
			settled.Status.SetLastFailoverSequence(seq + 1)
			if err := c.Status().Update(context.Background(), settled); err != nil {
				t.Fatal(err)
			}
			settled = getFGByKey(t, c, nn)
			if _, err := r.reconcileDragonflySnapshotUpgrade(context.Background(), settled); err != nil {
				t.Fatal(err)
			}
			if up := getFGByKey(t, c, nn).Status.Dragonfly.Upgrade; up.Reason != v1beta1.DragonflyUpgradeReasonActiveSiteChanged {
				t.Fatalf("upgrade %s/%s after the record was settled above the run's number", up.Phase, up.Reason)
			}
		})
	}
	t.Run("the run records the failover it started with", func(t *testing.T) {
		fg := fgWithDragonflySnapshotUpgrade()
		at := metav1.NewTime(start.Add(-time.Hour))
		fg.Status.SetLastFailover(&at, "dc1", "")
		fg.Status.SetLastFailoverSequence(seq)
		fg.Status.Dragonfly.Upgrade = nil
		r, c := newReconciler(fg)
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
		if _, err := r.startDragonflySnapshotUpgrade(context.Background(), fg, nn, dragonflyUpgradeDecision{target: fg.Spec.Dragonfly.Image}); err != nil {
			t.Fatal(err)
		}
		up := getFGByKey(t, c, nn).Status.Dragonfly.Upgrade
		if up == nil || up.FailoverBaseline == nil || up.FailoverBaseline.Target != "dc1" || up.FailoverBaseline.Sequence != seq ||
			up.FailoverBaseline.Time == nil || !up.FailoverBaseline.Time.Time.Equal(at.Time) || up.FailoverSequence == nil || *up.FailoverSequence != seq {
			t.Fatalf("upgrade = %+v, want the failover record dc1 #%d as its baseline", up, seq)
		}
	})
}

// TestReviewP1_PromotionRequestEqualSequence: an emergency Dragonfly
// promotion that follows the failover record #n for its target is not
// carried out while the group's record names another site with that same
// number, whatever the stamps.
func TestReviewP1_PromotionRequestEqualSequence(t *testing.T) {
	// Stamps in the past: a record ahead of the wall clock is ignored.
	issued := time.Now().Add(-time.Hour).Truncate(time.Second)
	fg := newTestFG()
	for _, tc := range []struct {
		name   string
		at     time.Time
		seq    int64
		target string
		drop   bool
	}{
		{"the same number, another site, stamped before the request", issued.Add(-time.Minute), 5, "dc1", true},
		{"the same number, another site, stamped after the request", issued.Add(time.Minute), 5, "dc1", true},
		{"a lower number, stamped after the request", issued.Add(time.Minute), 4, "dc1", false},
		{"the request's own record", issued, 5, "dc2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := fg.DeepCopy()
			at := metav1.NewTime(tc.at)
			g.Status.SetLastFailover(&at, tc.target, "")
			g.Status.SetLastFailoverSequence(tc.seq)
			req := &dragonflyPromotionRequest{target: "dc2", oldSource: "dc1", issued: issued, failoverSequence: 5}
			if why := supersededPromotionRequest(g, req); (why != "") != tc.drop {
				t.Fatalf("superseded = %q, want dropped=%t", why, tc.drop)
			}
		})
	}
}

// TestReviewP1_DragonflyPromotionRefAtSaturation: at the highest number
// every later Dragonfly promotion record keeps it, so equal numbers do not
// make two records the same one: the stamp and the target do.
func TestReviewP1_DragonflyPromotionRefAtSaturation(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	t1 := metav1.NewTime(t0.Add(time.Minute))
	max := v1beta1.MaxFailoverSequence
	base := &v1beta1.DragonflyPromotionRef{Sequence: max, Time: &t0, Target: "dc1"}
	for _, tc := range []struct {
		name  string
		df    v1beta1.DragonflyStatus
		since bool
	}{
		{"the same record", v1beta1.DragonflyStatus{LastPromotionSequence: max, LastPromotionTime: &t0, LastPromotionTarget: "dc1"}, false},
		{"the next promotion, to another site", v1beta1.DragonflyStatus{LastPromotionSequence: max, LastPromotionTime: &t1, LastPromotionTarget: "dc2"}, true},
		{"the next promotion, in the same second", v1beta1.DragonflyStatus{LastPromotionSequence: max, LastPromotionTime: &t0, LastPromotionTarget: "dc2"}, true},
		{"the next promotion, to the same site", v1beta1.DragonflyStatus{LastPromotionSequence: max, LastPromotionTime: &t1, LastPromotionTarget: "dc1"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := dragonflyPromotedSince(&tc.df, base, time.Time{}); got != tc.since {
				t.Fatalf("promoted since = %t, want %t", got, tc.since)
			}
		})
	}
	// The upgrade that started at the highest number sees the next
	// promotion elsewhere.
	fg := fgWithDragonflySnapshotUpgrade()
	fg.Status.Dragonfly.ActiveSite = "dc2"
	fg.Status.Dragonfly.LastPromotionSequence, fg.Status.Dragonfly.LastPromotionTime, fg.Status.Dragonfly.LastPromotionTarget = max, &t1, "dc2"
	up := &v1beta1.DragonflyUpgradeStatus{ActiveSite: "dc1", StartTime: &t0, PromotionBaseline: base}
	if why := dragonflyUpgradeSuperseded(fg, up); why == "" {
		t.Fatal("an upgrade whose baseline is at the highest number missed the next promotion to another site")
	}
}
