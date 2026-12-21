package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
)

// plannedFailoverFG returns a two-site failover group with activeSite=iad,
// pdx as a healthy replicating read-only replica, and an annotation
// requesting failover to pdx. Tests may further mutate status before
// calling into the reconciler.
func plannedFailoverFG(annotationValue string) *v1beta1.MysqlFailoverGroup {
	fg := newTestFG()
	fg.Spec.Sites[0].Name = "iad"
	fg.Spec.Sites[1].Name = "pdx"
	fg.Spec.FailoverCooldown = &metav1.Duration{Duration: 5 * time.Minute}
	fg.Status.ActiveSite = "iad"
	fg.Status.Sites = []v1beta1.SiteStatus{
		{Name: "iad", State: v1beta1.SiteStateWritable, Replication: v1beta1.SiteReplicationNotApplicable},
		{Name: "pdx", State: v1beta1.SiteStateReadOnly, Replication: v1beta1.SiteReplicationHealthy},
	}
	if annotationValue != "" {
		fg.SetAnnotations(map[string]string{
			v1beta1.PlannedFailoverAnnotation: annotationValue,
		})
	}
	return fg
}

func fetchFG(t *testing.T, r *MysqlFailoverGroupReconciler, nn types.NamespacedName) *v1beta1.MysqlFailoverGroup {
	t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := r.Get(context.Background(), nn, &fg); err != nil {
		t.Fatalf("fetch fg: %v", err)
	}
	return &fg
}

func fgNN(fg *v1beta1.MysqlFailoverGroup) types.NamespacedName {
	return types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}
}

// pfReconciler returns a reconciler over fg with a scripted topology facade
// and a fake clock.
func pfReconciler(t *testing.T, fg *v1beta1.MysqlFailoverGroup) (*MysqlFailoverGroupReconciler, *pfFakeTopology) {
	t.Helper()
	r, _ := newReconciler(fg)
	r.Recorder = record.NewFakeRecorder(64)
	topo := newPFFakeTopology()
	r.PlannedTopology = topo
	r.plannedClock = clock.NewFakeClock(time.Now())
	return r, topo
}

// --- the adapter ---------------------------------------------------------

func TestReconcilePlannedFailover_NoopWhenIdle(t *testing.T) {
	fg := plannedFailoverFG("")
	r, topo := pfReconciler(t, fg)
	d, err := r.reconcilePlannedFailover(context.Background(), fg)
	if err != nil || d != 0 {
		t.Fatalf("expected no-op, got d=%s err=%v", d, err)
	}
	if fetched := fetchFG(t, r, fgNN(fg)); fetched.Status.PlannedFailover != nil {
		t.Errorf("status stamped on an idle group: %+v", fetched.Status.PlannedFailover)
	}
	if len(topo.calls) != 0 {
		t.Errorf("idle pass reached the topology: %v", topo.calls)
	}
}

func TestReconcilePlannedFailover_NoopTerminalStatusWithoutAnnotation(t *testing.T) {
	fg := plannedFailoverFG("")
	now := metav1.Now()
	fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{RunID: "run-0", Revision: 3, Phase: v1beta1.PlannedFailoverPhaseSucceeded,
		TargetSite: "pdx", StartTime: now, Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded, CompletionTime: now}}
	r, _ := pfReconciler(t, fg)
	if plannedFailoverPassDue(fg) {
		t.Fatal("a terminal block with no annotation needs no pass")
	}
	if d, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil || d != 0 {
		t.Fatalf("d=%s err=%v", d, err)
	}
	if pf := fetchFG(t, r, fgNN(fg)).Status.PlannedFailover; pf.Revision != 3 {
		t.Errorf("terminal block rewritten: %+v", pf)
	}
}

// A terminal block that still keeps the digest of a decided request makes
// a pass due without a request annotation; the pass clears the digest (the
// leftover is gone) and then nothing is due.
func TestReconcilePlannedFailover_DecidedRequestDigestCleared(t *testing.T) {
	fg := plannedFailoverFG("")
	now := metav1.Now()
	fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{RunID: "run-0", Revision: 3, Phase: v1beta1.PlannedFailoverPhaseSucceeded,
		TargetSite: "pdx", StartTime: now, Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeSucceeded, CompletionTime: now},
		DecidedRequestDigest: plannedRequestDigest("iad")}
	r, _ := pfReconciler(t, fg)
	if !plannedFailoverInFlightDue(fg) {
		t.Fatal("a terminal block keeping a decided request's digest needs a pass")
	}
	if _, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	got := fetchFG(t, r, fgNN(fg))
	if pf := got.Status.PlannedFailover; pf.DecidedRequestDigest != "" || pf.Revision != 4 || pf.Phase != v1beta1.PlannedFailoverPhaseSucceeded {
		t.Fatalf("block after the pass = %+v, want the digest cleared and nothing else changed", pf)
	}
	if plannedFailoverPassDue(got) {
		t.Fatal("a pass is still due after the digest was cleared")
	}
}

// stampDecidedRequest records the request annotation the object carries
// on a terminal record that ends a live run; keeps the digest of a rewrite;
// records none for a legacy refusal or a run the terminal marker ended; and
// refuses a request-specific decision whose request changed under it.
func TestStampDecidedRequest(t *testing.T) {
	terminal := &v1beta1.PlannedFailoverStatus{RunID: "run-1", Phase: v1beta1.PlannedFailoverPhaseFailed,
		Result: &v1beta1.PlannedFailoverResult{Outcome: v1beta1.PlannedFailoverOutcomeRolledBack}}
	live := &v1beta1.PlannedFailoverStatus{RunID: "run-1", Phase: v1beta1.PlannedFailoverPhaseRollingBack}
	deferred := &v1beta1.PlannedFailoverStatus{RunID: "run-1", Phase: v1beta1.PlannedFailoverPhaseDeferred}
	legacy := &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseDeferred}
	marker := TerminalMarker{RunID: "run-1", Outcome: v1beta1.PlannedFailoverOutcomeRolledBack}.String()
	for _, tc := range []struct {
		name      string
		evaluated *string // the request the pass decided on; nil: none
		request   *string // the request on the object written against
		marker    bool
		cur       *v1beta1.PlannedFailoverStatus
		kept      string
		want      string
		wantOK    bool
	}{
		{name: "ends a live run with a request present", evaluated: new("pdx"), request: new("pdx"), cur: live,
			want: plannedRequestDigest("pdx"), wantOK: true},
		{name: "ends a live run: a request made after the pass's read counts too", request: new("iad"), cur: live,
			want: plannedRequestDigest("iad"), wantOK: true},
		{name: "ends a live run with no request", cur: live, kept: "stale", want: "", wantOK: true},
		{name: "a new run's first record", evaluated: new("pdx"), request: new("pdx"), cur: nil,
			want: plannedRequestDigest("pdx"), wantOK: true},
		{name: "replaces another run's terminal record", evaluated: new("pdx"), request: new("pdx"),
			cur:  &v1beta1.PlannedFailoverStatus{RunID: "run-0", Phase: v1beta1.PlannedFailoverPhaseSucceeded},
			want: plannedRequestDigest("pdx"), wantOK: true},
		{name: "a new run's rejection whose request was replaced", evaluated: new("nowhere"), request: new("pdx"), cur: nil},
		{name: "a new run's rejection whose request was removed", evaluated: new("nowhere"), cur: nil},
		{name: "a Deferred run's end decided on no request, and one arrived", request: new("pdx"), cur: deferred},
		{name: "a Deferred run's end on its own request", evaluated: new("pdx"), request: new("pdx"), cur: deferred,
			want: plannedRequestDigest("pdx"), wantOK: true},
		{name: "rewrites its own terminal record", request: new("pdx"), cur: terminal, kept: "", want: "", wantOK: true},
		{name: "rewrites its own terminal record keeping the digest", request: new("pdx"), cur: terminal, kept: "kept",
			want: "kept", wantOK: true},
		{name: "refuses a legacy block: its request runs as a new one", evaluated: new("pdx"), request: new("pdx"), cur: legacy,
			kept: "stale", want: "", wantOK: true},
		{name: "a run the terminal marker ended", evaluated: new("pdx"), request: new("pdx"), marker: true, cur: live,
			want: "", wantOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := func(req *string) *v1beta1.MysqlFailoverGroup {
				fg := &v1beta1.MysqlFailoverGroup{}
				fg.Annotations = map[string]string{}
				if req != nil {
					fg.Annotations[v1beta1.PlannedFailoverAnnotation] = *req
				}
				if tc.marker {
					fg.Annotations[v1beta1.PlannedFailoverTerminalAnnotation] = marker
				}
				fg.Status.PlannedFailover = tc.cur
				return fg
			}
			base, evaluated := obj(tc.request), obj(tc.evaluated)
			next := terminal.DeepCopy()
			next.DecidedRequestDigest = tc.kept
			ok := (&PlannedFailoverEngine{}).stampDecidedRequest(evaluated, base, next)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			if ok && next.DecidedRequestDigest != tc.want {
				t.Fatalf("digest = %q, want %q", next.DecidedRequestDigest, tc.want)
			}
		})
	}
}

// Accept → Admitting with the run's settings snapshotted, the annotation
// removed and a PlannedFailoverStarted Event.
func TestReconcilePlannedFailover_AcceptStampsAdmitting(t *testing.T) {
	fg := plannedFailoverFG("pdx:maxLagWait=30s")
	r, _ := pfReconciler(t, fg)
	if _, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	got := fetchFG(t, r, fgNN(fg))
	pf := got.Status.PlannedFailover
	if pf == nil || pf.Phase != v1beta1.PlannedFailoverPhaseAdmitting || pf.RunID == "" || pf.TargetSite != "pdx" ||
		pf.Settings.MaxLagWait.Duration != 30*time.Second ||
		pf.Settings.DrainTimeout.Duration != defaultPlannedFailoverDrainTimeout || pf.Admission == nil || pf.Admission.DeadlineTime == nil {
		t.Fatalf("admitting record = %+v", pf)
	}
	if _, ok := got.Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Error("annotation not removed after the Admitting write")
	}
	select {
	case ev := <-r.Recorder.(*record.FakeRecorder).Events:
		if !strings.Contains(ev, "PlannedFailoverStarted") || !strings.Contains(ev, "pdx") {
			t.Errorf("unexpected event: %s", ev)
		}
	case <-time.After(time.Second):
		t.Error("no event emitted")
	}
}

// The adapter drives a run to Succeeded through the injected facade; the
// engine is kept across passes.
func TestReconcilePlannedFailover_EndToEndWithInjectedFacade(t *testing.T) {
	fg := plannedFailoverFG("pdx")
	r, topo := pfReconciler(t, fg)
	nn := fgNN(fg)
	for pass := 0; pass < 20; pass++ {
		if _, err := r.reconcilePlannedFailover(context.Background(), fetchFG(t, r, nn)); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if plannedFailoverTerminal(fetchFG(t, r, nn).Status.PlannedFailover) {
			break
		}
	}
	pf := fetchFG(t, r, nn).Status.PlannedFailover
	if pf.Result == nil || pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeSucceeded {
		t.Fatalf("final = %+v", pf)
	}
	if topo.count("fence") != 1 || topo.count("promote") != 1 {
		t.Errorf("side effects = %v", topo.calls)
	}
}

func TestReconcilePlannedFailover_RejectUnknownSite(t *testing.T) {
	fg := plannedFailoverFG("nowhere")
	r, _ := pfReconciler(t, fg)
	if _, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	got := fetchFG(t, r, fgNN(fg))
	if pf := got.Status.PlannedFailover; pf == nil || pf.Result == nil || pf.Result.Outcome != v1beta1.PlannedFailoverOutcomeNotStarted ||
		pf.Result.Reason != v1beta1.PlannedFailoverReasonUnknownSite {
		t.Fatalf("block = %+v", pf)
	}
	if _, ok := got.Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Error("rejected annotation not removed")
	}
}

func TestReconcilePlannedFailover_CooldownRejectDefault(t *testing.T) {
	fg := plannedFailoverFG("pdx")
	last := metav1.NewTime(time.Now().Add(-time.Minute))
	fg.Status.SetLastFailover(&last, "iad", "")
	r, _ := pfReconciler(t, fg)
	if _, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	if pf := fetchFG(t, r, fgNN(fg)).Status.PlannedFailover; pf.Result == nil || pf.Result.Reason != v1beta1.PlannedFailoverReasonCooldownActive {
		t.Fatalf("block = %+v", pf)
	}
}

// A request that arrives while a run owns the sites is refused with a
// Warning and removed.
func TestReconcilePlannedFailover_StaleAnnotationDuringRunCleared(t *testing.T) {
	fg := plannedFailoverFG("iad")
	fg.Status.PlannedFailover = pfRunAt(v1beta1.PlannedFailoverPhaseWaitingForLag, time.Now())
	r, topo := pfReconciler(t, fg)
	topo.setHeld("run-1", false)
	topo.probe = func(PlannedRunRef) (LagProbe, error) {
		return LagProbe{SourceReachable: true, TargetReachable: true}, nil
	}
	if _, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	if _, ok := fetchFG(t, r, fgNN(fg)).Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Error("stale annotation kept during a run")
	}
	ev := <-r.Recorder.(*record.FakeRecorder).Events
	if !strings.Contains(ev, "PlannedFailoverRejected") {
		t.Errorf("event = %s", ev)
	}
}

// A Deferred request edited to the active site resolves as a no-op.
func TestReconcilePlannedFailover_DeferredAnnotationEditedToActiveIsSkipped(t *testing.T) {
	fg := plannedFailoverFG("iad")
	fg.Status.PlannedFailover = pfRunAt(v1beta1.PlannedFailoverPhaseDeferred, time.Now())
	r, _ := pfReconciler(t, fg)
	if _, err := r.reconcilePlannedFailover(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	got := fetchFG(t, r, fgNN(fg))
	if pf := got.Status.PlannedFailover; pf.Result == nil || pf.Result.Reason != v1beta1.PlannedFailoverReasonAlreadyActive {
		t.Fatalf("block = %+v", pf)
	}
	if _, ok := got.Annotations[v1beta1.PlannedFailoverAnnotation]; ok {
		t.Error("annotation kept")
	}
}

// Until the runner's facade is wired in, production sends nothing: the
// runner's claim stub waits on ManagerAbsent and the request stays in
// admission.
func TestReconcilePlannedFailover_PendingRunnerFacadeSendsNothing(t *testing.T) {
	fg := plannedFailoverFG("pdx")
	r, _ := newReconciler(fg)
	r.Runner = NewTopologyManagerRunner(r.Client, nil, nil, nil, testLogger())
	nn := fgNN(fg)
	for pass := 0; pass < 3; pass++ {
		if _, err := r.reconcilePlannedFailover(context.Background(), fetchFG(t, r, nn)); err != nil {
			t.Fatal(err)
		}
	}
	pf := fetchFG(t, r, nn).Status.PlannedFailover
	if pf.Phase != v1beta1.PlannedFailoverPhaseAdmitting || pf.Admission.WaitReason != v1beta1.PlannedFailoverWaitManagerAbsent {
		t.Fatalf("block = %+v", pf)
	}
}

// --- helpers --------------------------------------------------------------

func TestEffectiveDrainTimeout(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{}
	if got := effectiveDrainTimeout(fg); got != defaultPlannedFailoverDrainTimeout {
		t.Errorf("default: got %s, want %s", got, defaultPlannedFailoverDrainTimeout)
	}
	fg.Spec.PlannedFailover = &v1beta1.PlannedFailoverSpec{
		DrainTimeout: &metav1.Duration{Duration: 10 * time.Second},
	}
	if got := effectiveDrainTimeout(fg); got != 10*time.Second {
		t.Errorf("override: got %s, want 10s", got)
	}
}

func TestEffectiveOnCooldown(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{}
	if got := effectiveOnCooldown(fg); got != v1beta1.PlannedFailoverCooldownReject {
		t.Errorf("default: got %q, want Reject", got)
	}
	fg.Spec.PlannedFailover = &v1beta1.PlannedFailoverSpec{OnCooldown: v1beta1.PlannedFailoverCooldownDefer}
	if got := effectiveOnCooldown(fg); got != v1beta1.PlannedFailoverCooldownDefer {
		t.Errorf("Defer: got %q, want Defer", got)
	}
	// Malformed values, including the pre-v1beta1 lower-case spelling
	// (no longer read), fall back to Reject.
	for _, v := range []v1beta1.PlannedFailoverCooldownPolicy{"defer", "DEFER", "skip", "reject", "Reject", ""} {
		fg.Spec.PlannedFailover.OnCooldown = v
		if got := effectiveOnCooldown(fg); got != v1beta1.PlannedFailoverCooldownReject {
			t.Errorf("%q: got %q, want Reject fallback", v, got)
		}
	}
}

// onSyncTimeout reads only the CamelCase values, in the spec and in a
// run's frozen settings: anything but Fail, including the pre-v1beta1
// lower-case spelling, is the Proceed default.
func TestDragonflyOnSyncTimeoutExactValues(t *testing.T) {
	for _, tc := range []struct {
		in   v1beta1.DragonflySyncTimeoutPolicy
		want v1beta1.DragonflySyncTimeoutPolicy
	}{
		{"Fail", v1beta1.DragonflySyncTimeoutFail},
		{"fail", v1beta1.DragonflySyncTimeoutProceed},
		{"FAIL", v1beta1.DragonflySyncTimeoutProceed},
		{"Proceed", v1beta1.DragonflySyncTimeoutProceed},
		{"proceed", v1beta1.DragonflySyncTimeoutProceed},
		{"", v1beta1.DragonflySyncTimeoutProceed},
		{"bogus", v1beta1.DragonflySyncTimeoutProceed},
	} {
		if got := effectiveDragonflyOnSyncTimeout(plannedFailoverFGWithDragonfly(string(tc.in))); got != tc.want {
			t.Errorf("spec %q: got %q, want %q", tc.in, got, tc.want)
		}
		pf := &v1beta1.PlannedFailoverStatus{Settings: v1beta1.PlannedFailoverSettings{
			Dragonfly: &v1beta1.PlannedFailoverDragonflySettings{OnSyncTimeout: tc.in}}}
		if got := plannedSettings(pf).Dragonfly.OnSyncTimeout; got != tc.want {
			t.Errorf("settings %q: got %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestCooldownRetryAfter(t *testing.T) {
	fg := &v1beta1.MysqlFailoverGroup{}
	if !cooldownRetryAfter(fg, time.Now()).IsZero() {
		t.Error("no lastFailover: want zero time")
	}
	last := metav1.NewTime(time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC))
	fg.Status.SetLastFailover(&last, fg.Status.LastFailoverTarget(), fg.Status.PromotionGtidExecuted())
	fg.Spec.FailoverCooldown = &metav1.Duration{Duration: 10 * time.Minute}
	want := last.Time.Add(10 * time.Minute)
	if got := cooldownRetryAfter(fg, last.Time); !got.Equal(want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// The run's settings are snapshotted at acceptance and read back with the
// defaults filling a block that carries none.
func TestPlannedSettings(t *testing.T) {
	if s := plannedSettings(nil); s.DrainTimeout.Duration != defaultPlannedFailoverDrainTimeout || s.MaxLagWait.Duration != defaultPlannedFailoverMaxLagWait || s.Dragonfly != nil {
		t.Errorf("nil block: %+v", s)
	}
	fg := plannedFailoverFGWithDragonfly("Fail")
	s := plannedFailoverSettingsFor(fg, PlannedFailoverRequest{Site: "pdx", MaxLagWait: 7 * time.Second})
	if s.MaxLagWait.Duration != 7*time.Second || s.Dragonfly == nil || s.Dragonfly.OnSyncTimeout != v1beta1.DragonflySyncTimeoutFail ||
		s.Dragonfly.MaxSyncWait.Duration != 100*time.Millisecond {
		t.Errorf("snapshot: %+v %+v", s, s.Dragonfly)
	}
	if got := plannedSettings(&v1beta1.PlannedFailoverStatus{Settings: s}); got.MaxLagWait.Duration != 7*time.Second {
		t.Errorf("read back: %+v", got)
	}
	if s := plannedFailoverSettingsFor(plannedFailoverFG(""), PlannedFailoverRequest{Site: "pdx"}); s.Dragonfly != nil {
		t.Error("Dragonfly settings snapshotted for a group without Dragonfly")
	}
}
