package controller

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestPromotionWake_PlannedPromotionWakesRunImmediately(t *testing.T) {
	dc1 := &mockMySQL{readOnly: false}
	dc2 := &mockMySQL{readOnly: true}
	tm, _, _ := newTestTopologyManager(dc1, dc2)
	// Use a very long poll interval so only promotionWake can trigger the
	// post-promotion poll within the test timeout.
	tm.cfg.PollInterval = int64(10 * time.Minute)
	setRecoveredTopology(tm)

	snaps := make(chan TopologySnapshot, 8)
	tm.StatusCallback = func(snap TopologySnapshot) {
		select {
		case snaps <- snap:
		default:
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tm.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// Explicitly wait for the initial topology snapshot (dc1 active) so it
	// can never be confused with the post-promotion wake snapshot.
	select {
	case initSnap := <-snaps:
		if initSnap.ActiveSite != "dc1" {
			t.Fatalf("initial snap.ActiveSite = %q, want dc1", initSnap.ActiveSite)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial topology snapshot")
	}

	// Simulate planned failover fencing dc1 and promoting dc2.
	fence(dc1)
	dc2.mu.Lock()
	dc2.readOnly = false
	dc2.superReadOnly = false
	dc2.mu.Unlock()

	tm.recordPromotion(ctx, tm.clock.Now(), "dc2", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10", "dc1")

	select {
	case snap := <-snaps:
		if snap.ActiveSite != "dc2" {
			t.Fatalf("snap.ActiveSite = %q, want dc2", snap.ActiveSite)
		}
		states := make(map[string]state.SiteState, len(snap.Sites))
		for _, s := range snap.Sites {
			states[s.Name] = s.State
		}
		if states["dc2"] != state.StateWritable {
			t.Fatalf("dc2 state = %v, want Writable", states["dc2"])
		}
		if states["dc1"] != state.StateReadOnly {
			t.Fatalf("dc1 state = %v, want ReadOnly", states["dc1"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for immediate post-promotion StatusCallback via promotionWake")
	}
}

func TestPromotionWake_EmergencyPromotionSkipsUnreachableOldPrimary(t *testing.T) {
	dc1 := &mockMySQL{readOnly: true, err: context.DeadlineExceeded}
	dc2 := &mockMySQL{readOnly: false}
	tm, _, _ := newTestTopologyManager(dc1, dc2)

	// Put dc1 in StateUnreachable and dc2 in StateReadOnly as right after
	// an emergency failover promoted dc2 while dc1 is down.
	tm.mu.Lock()
	tm.sites[0].state = state.StateUnreachable
	tm.sites[1].state = state.StateReadOnly
	tm.mu.Unlock()

	var gotSnap TopologySnapshot
	var gotCount atomic.Int32
	tm.StatusCallback = func(snap TopologySnapshot) {
		gotSnap = snap
		gotCount.Add(1)
	}

	tm.recordPromotion(context.Background(), tm.clock.Now(), "dc2", "", "")
	dc1.mu.Lock()
	dc1.checkReadOnlyCalls = 0
	dc1.mu.Unlock()

	if !tm.pollOnPromotionWake(context.Background()) {
		t.Fatal("pollOnPromotionWake returned false, want true")
	}
	dc1.mu.Lock()
	probed := dc1.checkReadOnlyCalls
	dc1.mu.Unlock()
	if probed != 0 {
		t.Fatalf("unreachable old primary dc1 was probed %d time(s) during emergency promotion wake, want 0", probed)
	}
	if gotCount.Load() == 0 {
		t.Fatal("StatusCallback was not invoked by pollOnPromotionWake")
	}
	if gotSnap.ActiveSite != "dc2" {
		t.Fatalf("ActiveSite = %q, want dc2", gotSnap.ActiveSite)
	}
	for _, s := range gotSnap.Sites {
		if s.Name == "dc2" && s.State != state.StateWritable {
			t.Fatalf("dc2 state = %v, want Writable", s.State)
		}
	}

	// Second call is a no-op once promotionAwaitingPoll is consumed.
	if tm.pollOnPromotionWake(context.Background()) {
		t.Fatal("second pollOnPromotionWake returned true, want false")
	}
}

func TestPromotionWake_AlwaysProbesAwaitedTargetEvenInBackoffOrUnreachable(t *testing.T) {
	dc1 := &mockMySQL{readOnly: true}
	dc2 := &mockMySQL{readOnly: false}
	tm, _, _ := newTestTopologyManager(dc1, dc2)

	// Simulate dc2 previously Unreachable and in probe backoff when promoted.
	tm.mu.Lock()
	tm.sites[0].state = state.StateReadOnly
	tm.sites[1].state = state.StateUnreachable
	tm.sites[1].nextProbe = tm.clock.Now().Add(30 * time.Second)
	tm.mu.Unlock()

	tm.recordPromotion(context.Background(), tm.clock.Now(), "dc2", "", "dc1")
	if !tm.pollOnPromotionWake(context.Background()) {
		t.Fatal("pollOnPromotionWake returned false, want true")
	}

	tm.mu.RLock()
	dc2State := tm.sites[1].state
	awaiting := tm.promotionAwaitingPoll
	tm.mu.RUnlock()
	if dc2State != state.StateWritable {
		t.Fatalf("awaited target dc2 state = %v, want Writable (must not be skipped by backoff/skipUnreachable)", dc2State)
	}
	if awaiting != "" {
		t.Fatalf("promotionAwaitingPoll = %q, want cleared after live read", awaiting)
	}
}

func TestPromotionWake_PlannedPromotionSkipsUnrelatedUnreachableThirdSite(t *testing.T) {
	dc1 := &mockMySQL{readOnly: true}
	dc2 := &mockMySQL{readOnly: false}
	ro1 := &mockMySQL{readOnly: true, err: context.DeadlineExceeded}
	tm, _, _ := newTestTopologyManager(dc1, dc2)
	tm.sites = append(tm.sites, siteTracker{
		name:  "ro1",
		role:  state.SiteRoleReadOnly,
		mysql: ro1,
		state: state.StateUnreachable,
	})
	tm.mu.Lock()
	tm.sites[0].state = state.StateWritable
	tm.sites[1].state = state.StateReadOnly
	tm.mu.Unlock()

	tm.recordPromotion(context.Background(), tm.clock.Now(), "dc2", "", "dc1")
	ro1.mu.Lock()
	ro1.checkReadOnlyCalls = 0
	ro1.mu.Unlock()

	if !tm.pollOnPromotionWake(context.Background()) {
		t.Fatal("pollOnPromotionWake returned false, want true")
	}
	ro1.mu.Lock()
	roProbed := ro1.checkReadOnlyCalls
	ro1.mu.Unlock()
	if roProbed != 0 {
		t.Fatalf("unreachable third site ro1 was probed %d time(s) during planned promotion wake, want 0", roProbed)
	}
}

func TestPromotionWake_OlderLocalRecordStillWakes(t *testing.T) {
	dc1 := &mockMySQL{readOnly: true}
	dc2 := &mockMySQL{readOnly: false}
	tm, _, _ := newTestTopologyManager(dc1, dc2)

	// Seed a newer failover timestamp so recordPromotion hits !accepted.
	future := tm.clock.Now().Add(time.Hour)
	tm.recordPromotion(context.Background(), future, "dc1", "", "")
	// Drain the first wake.
	select {
	case <-tm.promotionWake:
	default:
	}

	// Out-of-order local record still updates authorityEpoch + promotionAwaitingPoll
	// and must signal promotionWake.
	tm.recordPromotion(context.Background(), tm.clock.Now(), "dc2", "", "dc1")
	select {
	case <-tm.promotionWake:
	default:
		t.Fatal("promotionWake was not signalled when recordPromotion returned early on !accepted")
	}
}

func TestPlannedActiveWaitRequeue(t *testing.T) {
	if got := plannedActiveWaitRequeue(-5 * time.Second); got != plannedRequeuePoll {
		t.Fatalf("negative elapsed (clock skew): got %v, want %v", got, plannedRequeuePoll)
	}
	if got := plannedActiveWaitRequeue(0); got != plannedRequeueFastPoll {
		t.Fatalf("elapsed=0: got %v, want %v", got, plannedRequeueFastPoll)
	}
	if got := plannedActiveWaitRequeue(plannedFastPollWindow - time.Millisecond); got != plannedRequeueFastPoll {
		t.Fatalf("elapsed just under window: got %v, want %v", got, plannedRequeueFastPoll)
	}
	if got := plannedActiveWaitRequeue(plannedFastPollWindow); got != plannedRequeuePoll {
		t.Fatalf("elapsed at window: got %v, want %v", got, plannedRequeuePoll)
	}
}

func TestPlannedFailover_FastPollDuringDrainAndLag(t *testing.T) {
	fg := contractGroup(nil, nil)
	fg.Name = "main"
	fg.Namespace = "default"
	h := newPFEngineHarness(t, fg)
	now := metav1.NewTime(h.clk.Now())
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"

	// Put the group in Draining with the run claim held.
	h.topo.heldRun = "run-fast-poll"
	cur := h.fg()
	cur.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{
		RunID:      "run-fast-poll",
		Revision:   2,
		SourceSite: "dc1",
		TargetSite: "dc2",
		Phase:      v1beta1.PlannedFailoverPhaseDraining,
		Fence: &v1beta1.PlannedFailoverFenceRecord{
			State:            v1beta1.PlannedFailoverFenceApplied,
			SourceServerUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
			GtidSet:          &gtid,
			IntentTime:       now,
			ApplyTime:        &now,
		},
		Drain: &v1beta1.PlannedFailoverDrainRecord{
			StartTime: now,
		},
	}
	if err := h.c.Status().Update(context.Background(), cur); err != nil {
		t.Fatalf("update status: %v", err)
	}
	h.topo.kill = func(PlannedRunRef) (int32, error) { return 2, nil }

	if d := h.step(); d != plannedRequeueFastPoll {
		t.Fatalf("draining fast-window requeue = %v, want %v", d, plannedRequeueFastPoll)
	}

	// Past the fast-poll window, draining backs off to plannedRequeuePoll.
	h.clk.Advance(plannedFastPollWindow)
	if d := h.step(); d != plannedRequeuePoll {
		t.Fatalf("draining post-window requeue = %v, want %v", d, plannedRequeuePoll)
	}

	// WaitingForLag also fast-polls inside the window and backs off after.
	lagStart := metav1.NewTime(h.clk.Now())
	cur = h.fg()
	cur.Status.PlannedFailover.Phase = v1beta1.PlannedFailoverPhaseWaitingForLag
	cur.Status.PlannedFailover.LagWait = &v1beta1.PlannedFailoverLagWaitRecord{StartTime: lagStart}
	if err := h.c.Status().Update(context.Background(), cur); err != nil {
		t.Fatalf("update status to WaitingForLag: %v", err)
	}
	h.topo.probe = func(PlannedRunRef) (LagProbe, error) {
		return LagProbe{SourceReachable: true, TargetReachable: true, CaughtUp: false}, nil
	}

	if d := h.step(); d != plannedRequeueFastPoll {
		t.Fatalf("lag fast-window requeue = %v, want %v", d, plannedRequeueFastPoll)
	}

	h.clk.Advance(plannedFastPollWindow)
	if d := h.step(); d != plannedRequeuePoll {
		t.Fatalf("lag post-window requeue = %v, want %v", d, plannedRequeuePoll)
	}

	// Missing LagWait record still terminates the fast-poll window via memo.
	cur = h.fg()
	cur.Status.PlannedFailover.RunID = "run-nil-lag"
	cur.Status.PlannedFailover.LagWait = nil
	h.topo.heldRun = "run-nil-lag"
	if err := h.c.Status().Update(context.Background(), cur); err != nil {
		t.Fatalf("update status to nil LagWait: %v", err)
	}
	if d := h.step(); d != plannedRequeueFastPoll {
		t.Fatalf("nil LagWait initial requeue = %v, want %v", d, plannedRequeueFastPoll)
	}
	h.clk.Advance(plannedFastPollWindow)
	if d := h.step(); d != plannedRequeuePoll {
		t.Fatalf("nil LagWait post-window requeue = %v, want %v", d, plannedRequeuePoll)
	}
}

func TestPlannedFailover_SubSecondStartPreservesBudgetUnderFastPoll(t *testing.T) {
	fg := contractGroup(nil, nil)
	fg.Name = "main"
	fg.Namespace = "default"
	h := newPFEngineHarness(t, fg)
	// Start at .670s so RFC3339 serialization would truncate 670ms.
	h.clk.Advance(670 * time.Millisecond)
	startPrecise := h.clk.Now()
	truncated := metav1.NewTime(startPrecise.Truncate(time.Second))
	gtid := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-5"

	h.topo.heldRun = "run-subsec"
	m := h.e.runMemo("run-subsec")
	m.lagStartPrecise = startPrecise

	cur := h.fg()
	cur.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{
		RunID:      "run-subsec",
		Revision:   2,
		SourceSite: "dc1",
		TargetSite: "dc2",
		Phase:      v1beta1.PlannedFailoverPhaseWaitingForLag,
		Settings: v1beta1.PlannedFailoverSettings{
			MaxLagWait:   metav1.Duration{Duration: time.Second},
			DrainTimeout: metav1.Duration{Duration: time.Second},
		},
		Fence: &v1beta1.PlannedFailoverFenceRecord{
			State:            v1beta1.PlannedFailoverFenceApplied,
			SourceServerUUID: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
			GtidSet:          &gtid,
			IntentTime:       truncated,
			ApplyTime:        &truncated,
		},
		LagWait: &v1beta1.PlannedFailoverLagWaitRecord{
			StartTime: truncated,
		},
	}
	if err := h.c.Status().Update(context.Background(), cur); err != nil {
		t.Fatalf("update status: %v", err)
	}
	h.topo.probe = func(PlannedRunRef) (LagProbe, error) {
		return LagProbe{SourceReachable: true, TargetReachable: true, CaughtUp: false}, nil
	}

	// Advance 350ms (1.020s past truncated second, only 350ms past true start):
	// must NOT hit LagTimeout early.
	h.clk.Advance(350 * time.Millisecond)
	if d := h.step(); d != plannedRequeueFastPoll {
		t.Fatalf("350ms after sub-second start: got requeue %v (phase=%s), want %v", d, h.fg().Status.PlannedFailover.Phase, plannedRequeueFastPoll)
	}
	if gotPhase := h.fg().Status.PlannedFailover.Phase; gotPhase != v1beta1.PlannedFailoverPhaseWaitingForLag {
		t.Fatalf("phase after 350ms = %s, want WaitingForLag (must not prematurely time out)", gotPhase)
	}
}
