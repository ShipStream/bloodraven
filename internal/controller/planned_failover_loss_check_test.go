package controller

import (
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/dragonfly"
)

// The waits after the fence (WaitingForLag, WaitingForDragonflySync and
// PromotingDragonfly) classify a lag probe the same way (K134): a probe
// error counts as an unreachable target, each loss window rolls back once
// it has run for plannedFailoverLossWindow, a reachable answer resets it,
// and a divergent target rolls back at once. The table pins the rollback
// and the second it happens at, per phase.
func TestPlannedLossCheckSharedAcrossPhases(t *testing.T) {
	notCaughtUp := LagProbe{SourceReachable: true, TargetReachable: true}
	window := int(plannedFailoverLossWindow / time.Second)
	cases := []struct {
		name  string
		probe func(pass int) (LagProbe, error)
		// windowed: the case needs passes on one block (PromotingDragonfly
		// takes over on its first pass, so it only runs the at-once cases).
		windowed bool
		want     v1beta1.PlannedFailoverReason
		wantAt   int // the pass (one per second) the rollback is written on
	}{
		{name: "source unreachable", windowed: true, want: v1beta1.PlannedFailoverReasonSourceLost, wantAt: window,
			probe: func(int) (LagProbe, error) { return LagProbe{TargetReachable: true}, nil }},
		{name: "target unreachable", windowed: true, want: v1beta1.PlannedFailoverReasonTargetLost, wantAt: window,
			probe: func(int) (LagProbe, error) { return LagProbe{SourceReachable: true}, nil }},
		{name: "probe error counts as an unreachable target", windowed: true, want: v1beta1.PlannedFailoverReasonTargetLost, wantAt: window,
			probe: func(int) (LagProbe, error) { return LagProbe{}, errors.New("probe failed") }},
		{name: "a reachable answer resets the window", windowed: true, want: v1beta1.PlannedFailoverReasonTargetLost, wantAt: 4 + window,
			probe: func(pass int) (LagProbe, error) {
				if pass == 3 {
					return notCaughtUp, nil
				}
				return LagProbe{SourceReachable: true}, nil
			}},
		{name: "source checked before target", windowed: true, want: v1beta1.PlannedFailoverReasonSourceLost, wantAt: window,
			probe: func(int) (LagProbe, error) { return LagProbe{}, nil }},
		{name: "divergent target", want: v1beta1.PlannedFailoverReasonDivergentTarget, wantAt: 0,
			probe: func(int) (LagProbe, error) {
				return LagProbe{SourceReachable: true, TargetReachable: true, Divergent: true}, nil
			}},
		{name: "divergence does not wait for an open source window", want: v1beta1.PlannedFailoverReasonDivergentTarget, wantAt: 0,
			probe: func(int) (LagProbe, error) { return LagProbe{TargetReachable: true, Divergent: true}, nil }},
	}
	phases := []v1beta1.PlannedFailoverPhase{
		v1beta1.PlannedFailoverPhaseWaitingForLag,
		v1beta1.PlannedFailoverPhaseWaitingForDragonflySync,
		v1beta1.PlannedFailoverPhasePromotingDragonfly,
	}
	for _, phase := range phases {
		for _, tc := range cases {
			if phase == v1beta1.PlannedFailoverPhasePromotingDragonfly && tc.windowed {
				continue
			}
			t.Run(string(phase)+"/"+tc.name, func(t *testing.T) {
				fg := plannedFailoverFGWithDragonfly("Proceed")
				pf := fg.Status.PlannedFailover
				pf.Settings.Dragonfly.MaxSyncWait = metav1.Duration{Duration: time.Hour}
				pf.Settings.MaxLagWait = metav1.Duration{Duration: time.Hour}
				offset := int64(500)
				pf.Dragonfly.SourceOffsetState = v1beta1.DragonflyOffsetCaptured
				pf.Dragonfly.SourceOffset = &offset
				switch phase {
				case v1beta1.PlannedFailoverPhaseWaitingForLag:
					pf.Phase = phase
					pf.LagWait.CatchUpTime = nil
					pf.Dragonfly = nil
				case v1beta1.PlannedFailoverPhasePromotingDragonfly:
					pf.Phase = phase
					pf.Dragonfly.Takeover = &v1beta1.DragonflyTakeoverRecord{State: v1beta1.DragonflyTakeoverIntended, IntentTime: metav1.Now()}
				}
				r, _, topo := pfDFReconciler(t, fg)
				pass := 0
				topo.probe = func(PlannedRunRef) (LagProbe, error) { return tc.probe(pass) }
				lagging := &fakeDragonflyConn{info: dragonfly.ReplicationInfo{Role: "slave", MasterLinkStatus: "up", SlaveReplOffset: 10}}
				installFakeDragonflyConn(t, r, map[string]DragonflyConnection{pfDFPdx: lagging,
					pfDFIad: &fakeDragonflyConn{info: dragonfly.ReplicationInfo{Role: "master", MasterReplOffset: 500}}})
				clk := r.plannedClock.(*clock.FakeClock)
				for ; pass <= tc.wantAt+2; pass++ {
					pfDFPass(t, r, fgNN(fg))
					got := fetchFG(t, r, fgNN(fg)).Status.PlannedFailover
					if got.Phase == v1beta1.PlannedFailoverPhaseRollingBack {
						if got.Rollback == nil || got.Rollback.Reason != tc.want || pass != tc.wantAt {
							t.Fatalf("rolled back %+v on pass %d, want %s on pass %d", got.Rollback, pass, tc.want, tc.wantAt)
						}
						return
					}
					if got.Phase != phase {
						t.Fatalf("pass %d left %s for %s without a rollback", pass, phase, got.Phase)
					}
					clk.Advance(time.Second)
				}
				t.Fatalf("no rollback by pass %d, want %s on pass %d", pass, tc.want, tc.wantAt)
			})
		}
	}
}
