package controller

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/metrics/labels"
)

// A run reports its admission wait once, when its grant's Fencing write
// commits, and its write pause from the fence this process sent to the
// promotion it confirmed.
func TestPlannedFailoverMetrics_HappyPathSamples(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG("pdx"))
	var fencedAt, confirmedAt time.Time
	h.topo.fence = func(PlannedRunRef) (FenceProof, error) {
		// The facade reports when it sent the SET; the readback and the
		// post-fence proof come after it.
		fencedAt = h.clk.Now()
		h.clk.Advance(300 * time.Millisecond)
		return FenceProof{Kind: FenceApplied, SourceServerUUID: "uuid-iad", GtidSet: "uuid-iad:1-10", Attribution: FenceByMemo,
			Sent: true, SentAt: fencedAt}, nil
	}
	h.topo.promote = func(PlannedRunRef) (PromoteOutcome, error) {
		confirmedAt = h.clk.Now()
		return PromoteOutcome{Kind: PromoteConfirmed, Stage: PromotionStageWritable, TargetReachable: true, MayHaveWritten: true}, nil
	}
	h.step()
	if pf := h.pf(); pf.Phase != v1beta1.PlannedFailoverPhaseAdmitting {
		t.Fatalf("first pass = %+v, want Admitting", pf)
	}
	h.clk.Advance(7 * time.Second)
	h.step()
	if pf := h.pf(); pf.Phase != v1beta1.PlannedFailoverPhaseFencing {
		t.Fatalf("second pass = %+v, want Fencing", pf)
	}
	if len(h.sink.admissionWaits) != 1 || h.sink.admissionWaits[0] != 7*time.Second {
		t.Fatalf("admission waits = %v, want [7s]", h.sink.admissionWaits)
	}
	// The fence goes out well after the grant (its fence intent).
	h.clk.Advance(5*time.Second + 400*time.Millisecond)
	h.stepUntil(20, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	if pf := h.pf(); pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeSucceeded {
		t.Fatalf("final = %+v", pf)
	}
	if len(h.sink.admissionWaits) != 1 {
		t.Errorf("admission waits = %v, want one sample per run", h.sink.admissionWaits)
	}
	if len(h.sink.writePauses) != 1 {
		t.Fatalf("write pauses = %v, want one", h.sink.writePauses)
	}
	want := confirmedAt.Sub(fencedAt)
	if p := h.sink.writePauses[0]; p.target != "pdx" || p.outcome != v1beta1.PlannedFailoverOutcomeSucceeded || p.d != want {
		t.Errorf("write pause = %+v, want pdx/Succeeded %s: from the SET the facade sent to the confirmation, not from the fence intent", p, want)
	}
	if h.sink.watermarks != 0 {
		t.Errorf("watermark mismatches = %d on a clean run", h.sink.watermarks)
	}
}

// pfGetFailingClient fails the next getErrs reads after a status update
// returns, so a status write's settlement cannot read the group.
type pfGetFailingClient struct {
	client.WithWatch
	armNext bool
	getErrs int
}

func (c *pfGetFailingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c.getErrs > 0 {
		c.getErrs--
		return errPFTimeout
	}
	return c.WithWatch.Get(ctx, key, obj, opts...)
}

func (c *pfGetFailingClient) Status() client.SubResourceWriter {
	return pfArmingStatusWriter{SubResourceWriter: c.WithWatch.Status(), c: c}
}

type pfArmingStatusWriter struct {
	client.SubResourceWriter
	c *pfGetFailingClient
}

func (w pfArmingStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	err := w.SubResourceWriter.Update(ctx, obj, opts...)
	if w.c.armNext {
		w.c.armNext = false
		w.c.getErrs = plannedStoreSettleAttempts
	}
	return err
}

// A grant whose Fencing write is ambiguous and stays unsettled reports its
// admission wait only when a later settlement finds it committed, once.
func TestPlannedFailoverMetrics_AdmissionWaitAfterSettledGrant(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG("pdx"))
	gc := &pfGetFailingClient{WithWatch: h.c}
	h.c = gc
	h.restart()
	h.step()
	if pf := h.pf(); pf.Phase != v1beta1.PlannedFailoverPhaseAdmitting {
		t.Fatalf("first pass = %+v, want Admitting", pf)
	}
	h.clk.Advance(3 * time.Second)
	// The grant's Fencing write commits and its response is lost; every
	// read of the in-line settlement fails, so the write stays Unknown.
	h.faults.statusFaults = []pfWriteFault{pfWriteCommitTimeout}
	gc.armNext = true
	h.step()
	if len(h.sink.admissionWaits) != 0 {
		t.Fatalf("admission waits = %v before the grant was known to commit", h.sink.admissionWaits)
	}
	h.clk.Advance(time.Second)
	h.step()
	if len(h.sink.admissionWaits) != 1 || h.sink.admissionWaits[0] != 3*time.Second {
		t.Fatalf("admission waits = %v, want [3s] once the settlement found the grant committed", h.sink.admissionWaits)
	}
	h.stepUntil(20, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	if len(h.sink.admissionWaits) != 1 {
		t.Fatalf("admission waits = %v, want one per run", h.sink.admissionWaits)
	}
}

// A grant whose Fencing write never committed reports nothing; the grant
// that follows reports its own wait.
func TestPlannedFailoverMetrics_NoAdmissionWaitForUncommittedGrant(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG("pdx"))
	h.step()
	h.clk.Advance(2 * time.Second)
	h.faults.statusFaults = []pfWriteFault{pfWriteForbidden}
	h.step()
	if len(h.sink.admissionWaits) != 0 || h.pf().Phase != v1beta1.PlannedFailoverPhaseAdmitting {
		t.Fatalf("after a refused grant write: waits %v, block %+v", h.sink.admissionWaits, h.pf())
	}
	h.clk.Advance(3 * time.Second)
	h.step()
	if len(h.sink.admissionWaits) != 1 || h.sink.admissionWaits[0] != 5*time.Second {
		t.Fatalf("admission waits = %v, want [5s]", h.sink.admissionWaits)
	}
}

// A rolled-back run reports its write pause from the durable records when
// another process sent the fence: from the fence intent to the terminal
// record.
func TestPlannedFailoverMetrics_RolledBackWritePause(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhaseWaitingForLag)
	intent := h.pf().Fence.IntentTime.Time
	h.topo.probe = func(PlannedRunRef) (LagProbe, error) {
		return LagProbe{SourceReachable: true, TargetReachable: true}, nil
	}
	h.clk.Advance(time.Minute)
	h.stepUntil(10, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	pf := h.pf()
	if pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeRolledBack {
		t.Fatalf("final = %+v, want RolledBack", pf)
	}
	if len(h.sink.writePauses) != 1 {
		t.Fatalf("write pauses = %v, want one", h.sink.writePauses)
	}
	// The sink sees the terminal record before it is stored at second
	// precision.
	want := pf.Result.CompletionTime.Sub(intent)
	if p := h.sink.writePauses[0]; p.outcome != v1beta1.PlannedFailoverOutcomeRolledBack || p.d < want || p.d >= want+time.Second {
		t.Errorf("write pause = %+v, want RolledBack within a second of %s", p, want)
	}
}

func TestPlannedWritePause(t *testing.T) {
	t0 := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *metav1.Time { m := metav1.NewTime(t0.Add(d)); return &m }
	run := func(outcome v1beta1.PlannedFailoverOutcome, fence v1beta1.PlannedFailoverFenceState) *v1beta1.PlannedFailoverStatus {
		return &v1beta1.PlannedFailoverStatus{
			TargetSite: "pdx",
			Fence:      &v1beta1.PlannedFailoverFenceRecord{State: fence, IntentTime: *at(0)},
			Promotion:  &v1beta1.PlannedFailoverPromotionRecord{ConfirmationTime: at(4 * time.Second)},
			Result:     &v1beta1.PlannedFailoverResult{Outcome: outcome, CompletionTime: *at(9 * time.Second)},
		}
	}
	applied, intended := v1beta1.PlannedFailoverFenceApplied, v1beta1.PlannedFailoverFenceIntended
	type own = plannedWritePauseTimes
	for _, tc := range []struct {
		name string
		pf   *v1beta1.PlannedFailoverStatus
		own  own
		want time.Duration
		ok   bool
	}{
		{"succeeded, this process's times", run(v1beta1.PlannedFailoverOutcomeSucceeded, applied),
			own{fenceSentAt: t0.Add(1500 * time.Millisecond), confirmedAt: t0.Add(3700 * time.Millisecond)}, 2200 * time.Millisecond, true},
		{"succeeded, durable records", run(v1beta1.PlannedFailoverOutcomeSucceeded, applied), own{}, 4 * time.Second, true},
		{"rolled back by another process ends at the terminal record", run(v1beta1.PlannedFailoverOutcomeRolledBack, applied), own{}, 9 * time.Second, true},
		{"rolled back here ends when the source was found writable, not at a later terminal record",
			run(v1beta1.PlannedFailoverOutcomeRolledBack, applied), own{fenceSentAt: t0.Add(time.Second), resumedAt: t0.Add(3 * time.Second)}, 2 * time.Second, true},
		{"rolled back, fence proven here though not recorded applied", run(v1beta1.PlannedFailoverOutcomeRolledBack, intended),
			own{fenceSentAt: t0.Add(time.Second), fenceApplied: true}, 8 * time.Second, true},
		{"rolled back, a rollback here lifted a fence another process sent", run(v1beta1.PlannedFailoverOutcomeRolledBack, intended),
			own{fenceApplied: true, resumedAt: t0.Add(6 * time.Second)}, 6 * time.Second, true},
		{"rolled back, a SET sent here that never applied", run(v1beta1.PlannedFailoverOutcomeRolledBack, intended),
			own{fenceSentAt: t0.Add(time.Second), resumedAt: t0.Add(40 * time.Second)}, 0, false},
		{"fence never proven sent", run(v1beta1.PlannedFailoverOutcomeRolledBack, intended), own{}, 0, false},
		{"source left fenced: writes did not resume", run(v1beta1.PlannedFailoverOutcomeSourceLeftFenced, applied), own{}, 0, false},
		{"promoted unconfirmed", run(v1beta1.PlannedFailoverOutcomePromotedUnconfirmed, applied), own{}, 0, false},
		{"manual recovery", run(v1beta1.PlannedFailoverOutcomeManualRecoveryRequired, applied), own{}, 0, false},
		{"not started: no fence", &v1beta1.PlannedFailoverStatus{Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeNotStarted}},
			own{}, 0, false},
		{"not terminal", &v1beta1.PlannedFailoverStatus{Fence: run("", applied).Fence}, own{}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, ok := plannedWritePause(tc.pf, tc.own)
			if ok != tc.ok || d != tc.want {
				t.Fatalf("plannedWritePause = %s, %v; want %s, %v", d, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestPlannedRecordWatermarkMismatch(t *testing.T) {
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	pf := pfRunAt(v1beta1.PlannedFailoverPhasePromoting, now) // F = uuid-iad:1-10, promotion intent at now
	for _, tc := range []struct {
		name      string
		at        time.Time
		target    string
		watermark string
		want      bool
	}{
		{"the run's own record", now.Add(time.Second), "pdx", "uuid-iad:1-10", false},
		{"the same set written differently", now.Add(time.Second), "pdx", "uuid-iad:1-5:6-10", false},
		{"the run's promotion with another watermark", now.Add(time.Second), "pdx", "uuid-iad:1-11", true},
		{"another target", now.Add(time.Second), "iad", "uuid-iad:1-11", false},
		{"before the promotion intent", now.Add(-time.Minute), "pdx", "uuid-iad:1-11", false},
		{"no watermark", now.Add(time.Second), "pdx", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := plannedFailoverFG("")
			rec := metav1.NewTime(tc.at)
			fg.Status.SetLastFailover(&rec, tc.target, tc.watermark)
			if got := plannedRecordWatermarkMismatch(fg, pf, time.Time{}, now.Add(time.Minute)); got != tc.want {
				t.Fatalf("mismatch = %v, want %v", got, tc.want)
			}
			if tc.want && ownFailoverRecord(fg, FailoverRecordFromStatus(fg), pf) {
				t.Fatal("a mismatched record was taken for the run's own")
			}
		})
	}
	if plannedRecordWatermarkMismatch(nil, pf, time.Time{}, now) || plannedRecordWatermarkMismatch(plannedFailoverFG(""), nil, time.Time{}, now) {
		t.Fatal("nil input reported a mismatch")
	}
}

// The confirmed tail that finds the run's promotion recorded with another
// watermark ends the run AuthorityChanged and reports the mismatch once; a
// record of another target is a changed authority without a mismatch.
func TestPlannedFailoverMetrics_WatermarkMismatchAtConfirmedTail(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target string
		want   int
	}{
		{"own promotion, other watermark", "pdx", 1},
		{"another target", "iad", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := pfHarnessAt(t, v1beta1.PlannedFailoverPhasePromoting)
			h.step() // confirms the promotion in memory
			rec := metav1.NewTime(h.clk.Now().Add(time.Second))
			h.setStatus(func(st *v1beta1.MysqlFailoverGroupStatus) { st.SetLastFailover(&rec, tc.target, "uuid-iad:1-11") })
			h.clk.Advance(2 * time.Second)
			h.step()
			pf := h.pf()
			if pf.Result == nil || pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeManualRecoveryRequired ||
				pf.Result.Reason != v1beta1.PlannedFailoverReasonAuthorityChanged {
				t.Fatalf("block = %+v, want ManualRecoveryRequired{AuthorityChanged}", pf)
			}
			if h.sink.watermarks != tc.want {
				t.Fatalf("watermark mismatches = %d, want %d", h.sink.watermarks, tc.want)
			}
			// A later check of the same run does not count it again.
			h.e.noteWatermarkMismatch(context.Background(), h.fg(), pf)
			if h.sink.watermarks != tc.want {
				t.Fatalf("watermark mismatches after a second check = %d, want %d", h.sink.watermarks, tc.want)
			}
		})
	}
}

// Every settlement of an ambiguous status write is counted by its result.
func TestStore_SettlementsCounted(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*pfFaults)
		label string
	}{
		{"committed then the response lost", func(f *pfFaults) { f.statusFaults = []pfWriteFault{pfWriteCommitTimeout} }, "committed"},
		{"dropped and fenced", func(f *pfFaults) { f.statusFaults = []pfWriteFault{pfWriteDropTimeout} }, "not-committed"},
		{"the fence fails", func(f *pfFaults) {
			f.statusFaults = []pfWriteFault{pfWriteDropTimeout}
			f.metaFaults = []pfWriteFault{pfWriteForbidden}
		}, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, faults, _, load := pfStoreFixture(t)
			base := load()
			tc.setup(faults)
			counter := metrics.PlannedFailoverStatusSettlementsTotal.WithLabelValues(tc.label)
			before := testutil.ToFloat64(counter)
			if _, err := store.Write(context.Background(), base, pfNextRevision(base), nil); tc.label != "committed" && err == nil {
				t.Fatal("an unsettled or uncommitted write returned no error")
			}
			if got := testutil.ToFloat64(counter) - before; got != 1 {
				t.Fatalf("settlements{outcome=%q} increased by %v, want 1", tc.label, got)
			}
		})
	}
	// A write that needs no settlement is not counted.
	store, _, _, load := pfStoreFixture(t)
	base := load()
	before := settlementTotal()
	if out, err := store.Write(context.Background(), base, pfNextRevision(base), nil); out != WriteCommitted || err != nil {
		t.Fatalf("Write = %s, %v", out, err)
	}
	if got := settlementTotal() - before; got != 0 {
		t.Fatalf("a definite write was counted as %v settlements", got)
	}
}

func settlementTotal() float64 {
	total := 0.0
	for _, l := range []string{"committed", "not-committed", "gone", "unknown"} {
		total += testutil.ToFloat64(metrics.PlannedFailoverStatusSettlementsTotal.WithLabelValues(l))
	}
	return total
}

func TestSettlementOutcomeLabel(t *testing.T) {
	for o, want := range map[WriteOutcome]string{
		WriteCommitted: "committed", WriteNotCommitted: "not-committed", WriteGone: "gone", WriteUnknown: "unknown",
		WriteConflict: "unknown",
	} {
		if got := settlementOutcomeLabel(o); got != want {
			t.Errorf("%s -> %q, want %q", o, got, want)
		}
	}
}

// The production sink counts a terminal run by outcome and reason next to
// the unchanged result counter, and maps the timing callbacks onto their
// histograms.
func TestReconcilerPlannedSinkMetrics(t *testing.T) {
	sink := reconcilerPlannedSink{r: &MysqlFailoverGroupReconciler{}}
	nn := types.NamespacedName{Namespace: "ns-sink", Name: "orders"}
	outcomes := metrics.PlannedFailoverOutcomesTotal.WithLabelValues("rolled-back", "LagTimeout")
	results := metrics.PlannedFailoversTotal.WithLabelValues("pdx-sink", "rolled-back")
	none := metrics.PlannedFailoverOutcomesTotal.WithLabelValues("succeeded", "")
	o0, r0, n0 := testutil.ToFloat64(outcomes), testutil.ToFloat64(results), testutil.ToFloat64(none)

	sink.RunTerminal(nn, &v1beta1.PlannedFailoverStatus{TargetSite: "pdx-sink", Result: &v1beta1.PlannedFailoverResult{
		Outcome: v1beta1.PlannedFailoverOutcomeRolledBack, Reason: v1beta1.PlannedFailoverReasonLagTimeout}})
	sink.RunTerminal(nn, &v1beta1.PlannedFailoverStatus{TargetSite: "pdx-sink", Result: &v1beta1.PlannedFailoverResult{
		Outcome: v1beta1.PlannedFailoverOutcomeSucceeded}})
	if testutil.ToFloat64(outcomes)-o0 != 1 || testutil.ToFloat64(results)-r0 != 1 || testutil.ToFloat64(none)-n0 != 1 {
		t.Fatalf("outcomes +%v, results +%v, succeeded with no reason +%v; want +1 each",
			testutil.ToFloat64(outcomes)-o0, testutil.ToFloat64(results)-r0, testutil.ToFloat64(none)-n0)
	}

	sink.AdmissionGranted(nn, "pdx-sink", 3*time.Second)
	sink.WritePauseObserved(nn, "pdx-sink", v1beta1.PlannedFailoverOutcomeSucceeded, 2*time.Second)
	if n := testutil.CollectAndCount(metrics.PlannedFailoverAdmissionWaitSeconds, "bloodraven_planned_failover_admission_wait_seconds"); n == 0 {
		t.Error("no admission-wait series")
	}
	if n := testutil.CollectAndCount(metrics.PlannedFailoverWritePauseSeconds, "bloodraven_planned_failover_write_pause_seconds"); n == 0 {
		t.Error("no write-pause series")
	}
	t.Cleanup(func() {
		metrics.PlannedFailoverAdmissionWaitSeconds.DeleteLabelValues("pdx-sink")
		metrics.PlannedFailoverWritePauseSeconds.DeleteLabelValues("pdx-sink", "succeeded")
		metrics.PlannedFailoversTotal.DeleteLabelValues("pdx-sink", "rolled-back")
		metrics.PlannedFailoversTotal.DeleteLabelValues("pdx-sink", "succeeded")
		forgetPlannedFailoverMetrics(nn)
	})

	mismatch := metrics.PlannedFailoverWatermarkMismatchTotal.WithLabelValues(nn.Namespace, nn.Name)
	m0 := testutil.ToFloat64(mismatch)
	sink.WatermarkMismatch(nn)
	if testutil.ToFloat64(mismatch)-m0 != 1 {
		t.Fatal("watermark mismatch not counted for the group")
	}
}

// The hold gauge follows every durable form of the hold, is removed when
// the hold is acknowledged, and is removed with the group.
func TestAutomaticFailoverHeldMetricSync(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.AutomaticFailoverHeld)
	held := func(fg *v1beta1.MysqlFailoverGroup) map[string]float64 {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]float64{}
		for _, f := range families {
			for _, m := range f.Metric {
				l := map[string]string{}
				for _, p := range m.Label {
					l[p.GetName()] = p.GetValue()
				}
				if l["namespace"] == fg.Namespace && l["group"] == fg.Name {
					out[l["group"]] = m.GetGauge().GetValue()
				}
			}
		}
		return out
	}
	fg := plannedFailoverFG("")
	fg.Namespace, fg.Name = "ns-held", "orders"
	t.Cleanup(func() { forgetPlannedFailoverMetrics(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}) })

	syncPlannedFailoverGroupMetrics(fg, false)
	if got := held(fg); len(got) != 0 {
		t.Fatalf("series without a hold = %v", got)
	}

	setPlannedHold(&fg.Status, v1beta1.PlannedFailoverHold{RunID: "run-1", Reason: v1beta1.PlannedFailoverReasonForeignWritable,
		HoldTime: metav1.Now()}, 1)
	syncPlannedFailoverGroupMetrics(fg, false)
	if got := held(fg); len(got) != 1 || got[fg.Name] != 1 {
		t.Fatalf("series with a status hold = %v", got)
	}

	ClearPlannedHold(&fg.Status, "run-1", 1, time.Now())
	syncPlannedFailoverGroupMetrics(fg, false)
	if got := held(fg); len(got) != 0 {
		t.Fatalf("series after the acknowledgement = %v", got)
	}

	// A True condition without the hold record still holds (fail closed).
	apimeta.SetStatusCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionAutomaticFailoverHeld,
		Status: metav1.ConditionTrue, Reason: v1beta1.ReasonPlannedFailoverManualRecoveryRequired})
	syncPlannedFailoverGroupMetrics(fg, false)
	if got := held(fg); len(got) != 1 || got[fg.Name] != 1 {
		t.Fatalf("series with a bare condition = %v", got)
	}

	// A run that ended ManualRecoveryRequired while status writes stalled
	// is recorded only by the terminal marker: no condition, no hold record.
	apimeta.RemoveStatusCondition(&fg.Status.Conditions, v1beta1.ConditionAutomaticFailoverHeld)
	syncPlannedFailoverGroupMetrics(fg, false)
	if got := held(fg); len(got) != 0 {
		t.Fatalf("series after the condition was removed = %v", got)
	}
	fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: `{"schemaVersion":1,"runID":"run-2","outcome":"ManualRecoveryRequired"}`}
	fg.Status.PlannedFailover = pfRunAt(v1beta1.PlannedFailoverPhasePromoting, time.Now())
	fg.Status.PlannedFailover.RunID = "run-2"
	syncPlannedFailoverGroupMetrics(fg, false)
	if got := held(fg); len(got) != 1 || got[fg.Name] != 1 {
		t.Fatalf("series with a marker-only hold = %v", got)
	}

	// The acknowledgement cleared every durable record, but the Hold-mode
	// claim that blocks emergency failover is released on a later pass:
	// the hold stands until then.
	fg.Annotations = nil
	syncPlannedFailoverGroupMetrics(fg, true)
	if got := held(fg); len(got) != 1 || got[fg.Name] != 1 {
		t.Fatalf("series with only a Hold-mode claim = %v", got)
	}

	forgetPlannedFailoverMetrics(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name})
	if got := held(fg); len(got) != 0 {
		t.Fatalf("series after the group was deleted = %v", got)
	}
}

// Reconcile of a live group exports its hold before anything else the
// reconcile does, and removes it once the hold is acknowledged.
func TestReconcileExportsAutomaticFailoverHeld(t *testing.T) {
	fg := plannedFailoverFG("")
	fg.Namespace, fg.Name = "ns-reconcile-held", "orders"
	nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
	setPlannedHold(&fg.Status, v1beta1.PlannedFailoverHold{RunID: "run-1", Reason: v1beta1.PlannedFailoverReasonForeignWritable,
		HoldTime: metav1.Now()}, 1)
	t.Cleanup(func() { forgetPlannedFailoverMetrics(nn) })
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).Build()
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: testScheme(), Recorder: record.NewFakeRecorder(100)}
	gauge := func() float64 {
		reg := prometheus.NewRegistry()
		reg.MustRegister(metrics.AutomaticFailoverHeld)
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range families {
			for _, m := range f.Metric {
				l := map[string]string{}
				for _, p := range m.Label {
					l[p.GetName()] = p.GetValue()
				}
				if l["namespace"] == nn.Namespace && l["group"] == nn.Name {
					return m.GetGauge().GetValue()
				}
			}
		}
		return -1
	}
	// The rest of the reconcile may fail in this bare fixture; the hold is
	// exported first.
	_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if got := gauge(); got != 1 {
		t.Fatalf("hold gauge after reconciling a held group = %v, want 1", got)
	}
	var cur v1beta1.MysqlFailoverGroup
	if err := c.Get(context.Background(), nn, &cur); err != nil {
		t.Fatal(err)
	}
	ClearPlannedHold(&cur.Status, "run-1", 1, time.Now())
	if err := c.Status().Update(context.Background(), &cur); err != nil {
		t.Fatal(err)
	}
	_, _ = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	if got := gauge(); got != -1 {
		t.Fatalf("hold gauge after the acknowledgement = %v, want no series", got)
	}
}

// Reconciling a group that is gone removes its hold and watermark series.
func TestReconcileForgetsPlannedFailoverMetricsOfDeletedGroup(t *testing.T) {
	nn := types.NamespacedName{Namespace: "ns-gone", Name: "orders"}
	metrics.SetAutomaticFailoverHeld(nn.Namespace, nn.Name)
	metrics.PlannedFailoverWatermarkMismatchTotal.WithLabelValues(nn.Namespace, nn.Name).Inc()
	t.Cleanup(func() { forgetPlannedFailoverMetrics(nn) })
	r := &MysqlFailoverGroupReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme()).Build(), Scheme: testScheme()}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.AutomaticFailoverHeld, metrics.PlannedFailoverWatermarkMismatchTotal)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		for _, m := range f.Metric {
			for _, l := range m.Label {
				if l.GetName() == "namespace" && l.GetValue() == nn.Namespace {
					t.Fatalf("%s kept a series of the deleted group: %v", f.GetName(), m)
				}
			}
		}
	}
}

// The outcome counter's reason label is the API reason itself, empty for
// none, and empty for a value outside the enum, so it stays bounded.
func TestPlannedReasonLabel(t *testing.T) {
	for _, r := range plannedFailoverReasons {
		if got := plannedReasonLabel(r); got != string(r) {
			t.Errorf("%s -> %q", r, got)
		}
	}
	if got := plannedReasonLabel(""); got != "" {
		t.Errorf("no reason -> %q, want empty", got)
	}
	if got := plannedReasonLabel("SomethingNew"); got != "" {
		t.Errorf("unknown reason -> %q, want empty", got)
	}
}

// A grant whose Fencing write committed with its reply lost, and whose
// settlement could not tell, reports its admission wait on the pass that
// reads the run past Admitting, even when that pass ends the run before
// the fence (here a refused claim).
func TestPlannedFailoverMetrics_AdmissionWaitOnReadBackBeforeFence(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG("pdx"))
	gc := &pfGetFailingClient{WithWatch: h.c}
	h.c = gc
	h.restart()
	h.step()
	h.clk.Advance(3 * time.Second)
	h.faults.statusFaults = []pfWriteFault{pfWriteCommitTimeout}
	gc.armNext = true
	h.step()
	if len(h.sink.admissionWaits) != 0 {
		t.Fatalf("admission waits = %v before the grant was known to commit", h.sink.admissionWaits)
	}
	h.topo.ensure = func(PlannedRunRef) (PlannedClaimDecision, error) {
		return PlannedClaimDecision{Kind: ClaimReject, RejectReason: v1beta1.PlannedFailoverReasonAuthorityChanged}, nil
	}
	h.clk.Advance(time.Second)
	h.stepUntil(10, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	if h.topo.count("fence") != 0 {
		t.Fatal("fixture: the run reached the fence")
	}
	if len(h.sink.admissionWaits) != 1 || h.sink.admissionWaits[0] != 3*time.Second {
		t.Fatalf("admission waits = %v, want [3s] from the pass that read the grant back", h.sink.admissionWaits)
	}
}

// A rolled-back run's write pause ends when the rollback found the source
// writable, not when its terminal record finally lands.
func TestPlannedFailoverMetrics_RolledBackPauseEndsAtTheUnfence(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhaseRollingBack)
	intent := h.pf().Fence.IntentTime.Time
	h.clk.Advance(time.Minute)
	unfencedAt := h.clk.Now()
	// The terminal write is refused twice; the rollback is repeated (and
	// finds the source writable again) on the passes that follow.
	h.faults.statusFaults = []pfWriteFault{pfWriteForbidden, pfWriteForbidden}
	h.step()
	h.clk.Advance(20 * time.Second)
	h.step()
	h.clk.Advance(20 * time.Second)
	h.stepUntil(10, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	if pf := h.pf(); pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeRolledBack {
		t.Fatalf("final = %+v, want RolledBack", pf)
	}
	if len(h.sink.writePauses) != 1 {
		t.Fatalf("write pauses = %v, want one", h.sink.writePauses)
	}
	if p, want := h.sink.writePauses[0], unfencedAt.Sub(intent); p.d != want {
		t.Fatalf("write pause = %s, want %s (to the first rollback that found the source writable)", p.d, want)
	}
}

// A terminal status write that committed with its reply lost, and whose
// in-line settlement could not tell, is reported once by the pass that
// reads the terminal block.
func TestPlannedFailoverMetrics_TerminalReportedAfterLostReply(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhaseRollingBack)
	gc := &pfGetFailingClient{WithWatch: h.c}
	h.c = gc
	h.restart()
	h.faults.statusFaults = []pfWriteFault{pfWriteCommitTimeout}
	gc.armNext = true
	h.step()
	if pf := h.pf(); !plannedFailoverTerminal(pf) {
		t.Fatalf("fixture: the terminal write did not commit: %+v", pf)
	}
	if len(h.sink.terminals) != 0 {
		t.Fatalf("terminals = %v before the write was known to commit", h.sink.terminals)
	}
	h.clk.Advance(time.Second)
	h.step()
	h.clk.Advance(time.Second)
	h.step()
	if len(h.sink.terminals) != 1 || h.sink.terminals[0].Outcome != v1beta1.PlannedFailoverOutcomeRolledBack {
		t.Fatalf("terminals = %v, want the RolledBack run once", h.sink.terminals)
	}
	if len(h.sink.writePauses) != 1 {
		t.Fatalf("write pauses = %v, want one", h.sink.writePauses)
	}
	// Another process reading the same terminal block reports nothing.
	h.restart()
	h.step()
	if len(h.sink.terminals) != 1 {
		t.Fatalf("terminals = %v after a restart, want no report from a process that did not write it", h.sink.terminals)
	}
}

// A replaced target rolled back because the run's own record is not
// durable: a record naming the run's promotion with another watermark is
// counted; one of another target is not.
func TestPlannedFailoverMetrics_WatermarkMismatchOnReplacedTargetRollback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target string
		want   int
	}{
		{"own promotion, other watermark", "pdx", 1},
		{"another target", "iad", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := pfHarnessAt(t, v1beta1.PlannedFailoverPhasePromoting)
			h.topo.promote = func(PlannedRunRef) (PromoteOutcome, error) {
				return PromoteOutcome{Kind: PromoteInconsistent, Reason: v1beta1.PlannedFailoverReasonTargetChanged,
					RollbackIfUnrecorded: true, TargetServerUUID: "uuid-other"}, nil
			}
			rec := metav1.NewTime(h.clk.Now().Add(time.Second))
			h.setStatus(func(st *v1beta1.MysqlFailoverGroupStatus) { st.SetLastFailover(&rec, tc.target, "uuid-iad:1-11") })
			h.clk.Advance(2 * time.Second)
			h.step()
			if pf := h.pf(); pf.Phase != v1beta1.PlannedFailoverPhaseRollingBack {
				t.Fatalf("block = %+v, want RollingBack", pf)
			}
			if h.sink.watermarks != tc.want {
				t.Fatalf("watermark mismatches = %d, want %d", h.sink.watermarks, tc.want)
			}
		})
	}
}

// A request refused while a hold stands is counted once, however many
// passes it takes to remove its annotation; the same request made again
// after the removal is counted again.
func TestPlannedFailoverMetrics_HeldRefusalCountedOnce(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhasePromoting)
	h.topo.promote = func(PlannedRunRef) (PromoteOutcome, error) {
		return PromoteOutcome{Kind: PromoteInconsistent, Reason: v1beta1.PlannedFailoverReasonForeignWritable, MayHaveWritten: true}, nil
	}
	h.step()
	if PlannedHoldFrom(h.fg()) == nil {
		t.Fatal("fixture: no hold")
	}
	refusals := func() int {
		n := 0
		for _, r := range h.sink.terminals {
			if r.Reason == v1beta1.PlannedFailoverReasonManualRecoveryPending {
				n++
			}
		}
		return n
	}
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
	h.faults.metaFaults = []pfWriteFault{pfWriteForbidden, pfWriteForbidden}
	for i := 0; i < 4; i++ {
		h.step()
		h.clk.Advance(time.Second)
	}
	if _, ok := h.fg().Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Fatal("fixture: the request was never removed")
	}
	if got := refusals(); got != 1 {
		t.Fatalf("refusals counted = %d over removal retries, want 1", got)
	}
	h.setAnnotation(v1beta1.PlannedFailoverAnnotation, "pdx")
	h.step()
	if got := refusals(); got != 2 {
		t.Fatalf("refusals counted = %d after the request was made again, want 2", got)
	}
}

// The watermark predicate does not take a failover recorded after the one
// this process recorded for the run for the run's own.
func TestPlannedRecordWatermarkMismatchAfterOwnRecord(t *testing.T) {
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	pf := pfRunAt(v1beta1.PlannedFailoverPhasePromoting, now)
	recordedAt := now.Add(2 * time.Second)
	for _, tc := range []struct {
		name string
		at   time.Time
		want bool
	}{
		{"the run's own event", recordedAt, true},
		{"between the intent and the run's record", now.Add(time.Second), true},
		{"a later failover to the same target", recordedAt.Add(time.Minute), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := plannedFailoverFG("")
			rec := metav1.NewTime(tc.at)
			fg.Status.SetLastFailover(&rec, "pdx", "uuid-iad:1-11")
			if got := plannedRecordWatermarkMismatch(fg, pf, recordedAt, now.Add(time.Hour)); got != tc.want {
				t.Fatalf("mismatch = %v, want %v", got, tc.want)
			}
		})
	}
}

// The bounded counters exist at zero before any event, so the first event
// is an increase; a group's watermark series exists from its first
// reconcile.
func TestPlannedFailoverSeriesCreatedAtZero(t *testing.T) {
	InitPlannedFailoverMetrics()
	series := func(c prometheus.Collector) map[string]bool {
		t.Helper()
		reg := prometheus.NewRegistry()
		reg.MustRegister(c)
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]bool{}
		for _, f := range families {
			for _, m := range f.Metric {
				key := ""
				for _, p := range m.Label {
					key += p.GetName() + "=" + p.GetValue() + ","
				}
				out[key] = true
			}
		}
		return out
	}
	outcomes := series(metrics.PlannedFailoverOutcomesTotal)
	for _, o := range plannedFailoverOutcomes {
		for _, r := range append([]v1beta1.PlannedFailoverReason{""}, plannedFailoverReasons...) {
			if key := "outcome=" + labels.PlannedFailoverOutcome(o) + ",reason=" + string(r) + ","; !outcomes[key] {
				t.Errorf("no series %s", key)
			}
		}
	}
	settlements := series(metrics.PlannedFailoverStatusSettlementsTotal)
	for _, o := range []string{"committed", "not-committed", "gone", "unknown"} {
		if !settlements["outcome="+o+","] {
			t.Errorf("no settlement series %s", o)
		}
	}
	fg := plannedFailoverFG("")
	fg.Namespace, fg.Name = "ns-zero", "orders"
	t.Cleanup(func() { forgetPlannedFailoverMetrics(types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}) })
	syncPlannedFailoverGroupMetrics(fg, false)
	reg := prometheus.NewRegistry()
	reg.MustRegister(metrics.PlannedFailoverWatermarkMismatchTotal)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range families {
		for _, m := range f.Metric {
			l := map[string]string{}
			for _, p := range m.Label {
				l[p.GetName()] = p.GetValue()
			}
			if l["namespace"] == fg.Namespace && l["group"] == fg.Name {
				found = m.GetCounter().GetValue() == 0
			}
		}
	}
	if !found {
		t.Fatal("no watermark series at zero for a reconciled group")
	}
}

// A fence whose SET was sent but never read back applied paused no writes:
// the run that rolls back at the fence deadline reports no write pause.
func TestPlannedFailoverMetrics_NoWritePauseForAFenceThatNeverApplied(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhaseFencing)
	h.topo.fence = func(PlannedRunRef) (FenceProof, error) {
		return FenceProof{Kind: FenceRetry, Reason: v1beta1.PlannedFailoverReasonFenceFailed, SourceServerUUID: "uuid-iad",
			Sent: true, SentAt: h.clk.Now()}, nil
	}
	h.topo.prove = h.topo.fence
	h.stepUntil(40, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	pf := h.pf()
	if pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeRolledBack || pf.Result.Reason != v1beta1.PlannedFailoverReasonFenceFailed {
		t.Fatalf("final = %+v, want RolledBack{FenceFailed}", pf.Result)
	}
	if len(h.sink.writePauses) != 0 {
		t.Fatalf("write pauses = %v for a fence that never applied", h.sink.writePauses)
	}
}

// A rollback that lifted the run's fence proves the fence was on the
// source, also after a restart lost the memo and the fence record still
// reads Intended: the pause runs from the fence intent to the unfence.
func TestPlannedFailoverMetrics_WritePauseFromARollbackThatUnfenced(t *testing.T) {
	h := pfHarnessAt(t, v1beta1.PlannedFailoverPhaseRollingBack)
	h.setStatus(func(st *v1beta1.MysqlFailoverGroupStatus) {
		st.PlannedFailover.Fence.State = v1beta1.PlannedFailoverFenceIntended
		st.PlannedFailover.Fence.ApplyTime = nil
	})
	h.topo.rollback = func(PlannedRunRef) (RollbackResult, error) {
		return RollbackResult{Outcome: v1beta1.PlannedFailoverOutcomeRolledBack, Unfenced: true}, nil
	}
	h.clk.Advance(45 * time.Second)
	h.stepUntil(10, func(fg *v1beta1.MysqlFailoverGroup) bool { return plannedFailoverTerminal(fg.Status.PlannedFailover) })
	if len(h.sink.writePauses) != 1 || h.sink.writePauses[0].d != 45*time.Second {
		t.Fatalf("write pauses = %v, want one of %s", h.sink.writePauses, 45*time.Second)
	}
}

// The admission wait runs from the acceptance at full precision, not from
// the second-precision startTime the API stores: a grant 200ms after an
// acceptance late in a second is a 200ms wait.
func TestPlannedFailoverMetrics_AdmissionWaitSubSecond(t *testing.T) {
	h := newPFEngineHarness(t, plannedFailoverFG("pdx"))
	h.clk.Advance(900 * time.Millisecond)
	h.step()
	if pf := h.pf(); pf.Phase != v1beta1.PlannedFailoverPhaseAdmitting {
		t.Fatalf("first pass = %+v, want Admitting", pf)
	}
	h.clk.Advance(200 * time.Millisecond)
	h.step()
	if len(h.sink.admissionWaits) != 1 || h.sink.admissionWaits[0] != 200*time.Millisecond {
		t.Fatalf("admission waits = %v, want [200ms]", h.sink.admissionWaits)
	}
}

// The left-fenced gauge stands while the latest run ended SourceLeftFenced
// and its source has not taken writes since, from the terminal record or a
// marker, and ends when the source is writable or a failover was recorded.
func TestPlannedSourceLeftFencedStanding(t *testing.T) {
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	ended := func(outcome v1beta1.PlannedFailoverOutcome) *v1beta1.MysqlFailoverGroup {
		fg := plannedFailoverFG("")
		pf := pfRunAt(v1beta1.PlannedFailoverPhaseDraining, now)
		pf.Phase = v1beta1.PlannedFailoverPhaseFailed
		pf.Result = &v1beta1.PlannedFailoverResult{Outcome: outcome, Reason: v1beta1.PlannedFailoverReasonLagTimeout,
			CompletionTime: metav1.NewTime(now.Add(time.Minute))}
		fg.Status.PlannedFailover = pf
		fg.Status.Sites[0].State = v1beta1.SiteStateReadOnly // the fenced source
		return fg
	}
	setSite := func(fg *v1beta1.MysqlFailoverGroup, state v1beta1.SiteState) {
		for i := range fg.Status.Sites {
			if fg.Status.Sites[i].Name == "iad" {
				fg.Status.Sites[i].State = state
				return
			}
		}
		fg.Status.Sites = append(fg.Status.Sites, v1beta1.SiteStatus{Name: "iad", State: state})
	}
	for _, tc := range []struct {
		name string
		fg   func() *v1beta1.MysqlFailoverGroup
		want bool
	}{
		{"left fenced", func() *v1beta1.MysqlFailoverGroup { return ended(v1beta1.PlannedFailoverOutcomeSourceLeftFenced) }, true},
		{"rolled back", func() *v1beta1.MysqlFailoverGroup { return ended(v1beta1.PlannedFailoverOutcomeRolledBack) }, false},
		{"source writable again", func() *v1beta1.MysqlFailoverGroup {
			fg := ended(v1beta1.PlannedFailoverOutcomeSourceLeftFenced)
			setSite(fg, v1beta1.SiteStateWritable)
			return fg
		}, false},
		{"a failover recorded since", func() *v1beta1.MysqlFailoverGroup {
			fg := ended(v1beta1.PlannedFailoverOutcomeSourceLeftFenced)
			rec := metav1.NewTime(now.Add(5 * time.Minute))
			fg.Status.SetLastFailover(&rec, "pdx", "uuid-iad:1-10")
			return fg
		}, false},
		{"ended by the terminal marker", func() *v1beta1.MysqlFailoverGroup {
			fg := plannedFailoverFG("")
			fg.Status.Sites[0].State = v1beta1.SiteStateReadOnly
			fg.Status.PlannedFailover = pfRunAt(v1beta1.PlannedFailoverPhaseDraining, now)
			fg.Annotations = map[string]string{v1beta1.PlannedFailoverTerminalAnnotation: TerminalMarker{RunID: "run-1",
				Outcome: v1beta1.PlannedFailoverOutcomeSourceLeftFenced, Reason: v1beta1.PlannedFailoverReasonStatusStalled}.String()}
			return fg
		}, true},
		{"no run", func() *v1beta1.MysqlFailoverGroup {
			fg := plannedFailoverFG("")
			fg.Status.Sites[0].State = v1beta1.SiteStateReadOnly
			return fg
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := plannedSourceLeftFencedStanding(tc.fg(), now.Add(10*time.Minute)); got != tc.want {
				t.Fatalf("standing = %v, want %v", got, tc.want)
			}
		})
	}
}
