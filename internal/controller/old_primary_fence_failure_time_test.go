package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// V10: status.fenceGate.unresolvedFenceFailures stores a failure's time
// rounded up to the minute. A failure restored from it was reported before
// this manager read status, so a later proof of the same pod (here its
// termination) lifts it within that minute, as it would have lifted the
// failure in the manager that saw it.
func TestFenceGate_RestoredFailureLiftedByTerminationWithinTheMinute(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	// Persisted at 12:01:00 for a failure reported at 12:00:10; this
	// manager starts at 12:00:20.
	clk.Advance(20 * time.Second) // 12:00:20
	tm.restoreFenceGateStatus(&v1beta1.FenceGateStatus{UnresolvedFenceFailures: []v1beta1.PodFenceFailure{
		{Site: "dc1", Pod: gatePod("dc1"), ReportedAt: metav1.NewTime(time.Date(2026, 12, 1, 12, 1, 0, 0, time.UTC))},
	}})
	clk.Advance(10 * time.Second) // 12:00:30
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: gatePod("dc1"), Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateAbsent}, Terminating: true})
	tm.fence.mu.Lock()
	failed, why := tm.failedLocked("dc1")
	tm.fence.mu.Unlock()
	if failed {
		t.Fatalf("the restored failure still blocks after the pod reported its termination 10s after the restore: %s", why)
	}
}

// V10: a manager that replaces another in the same process keeps the
// predecessor's precise failure time; the restored (rounded) entry of a pod
// the predecessor tracks does not move it into the future.
func TestManagerReplacement_InheritedFailureKeepsItsTime(t *testing.T) {
	prev, _, _, clk := newGateTopologyManager(t)
	clk.Advance(10 * time.Second) // 12:00:10
	podReport{site: "dc1", pod: gatePod("dc1"), state: sidecar.FenceStateFailed}.ask(prev)
	prev.fence.mu.Lock()
	precise := prev.fence.pods["dc1"][gatePod("dc1")].failedSeen
	prev.fence.mu.Unlock()

	next, _, _, _ := newGateTopologyManager(t)
	next.clock = clk
	next.restoreFenceGateStatus(&v1beta1.FenceGateStatus{UnresolvedFenceFailures: []v1beta1.PodFenceFailure{
		{Site: "dc1", Pod: gatePod("dc1"), ReportedAt: metav1.NewTime(roundUpToMinute(precise))},
	}})
	next.inheritFenceGate(prev)
	next.fence.mu.Lock()
	got := next.fence.pods["dc1"][gatePod("dc1")].failedSeen
	next.fence.mu.Unlock()
	if !got.Equal(precise) {
		t.Fatalf("inherited failure time %s, want the predecessor's %s", got, precise)
	}
}
