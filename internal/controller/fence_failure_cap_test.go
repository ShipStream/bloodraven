package controller

import (
	"fmt"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// V25: status.fenceGate.unresolvedFenceFailures holds at most 32 entries.
// The 33rd failure pushes the oldest out of the write; its absence from
// status is the cap's, not an administrator's removal, and the failure
// keeps blocking its site.
func TestFenceFailureStatus_CappedEntriesNotForgotten(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	podReport{site: "dc2", pod: "mysql-dc2-old", state: sidecar.FenceStateFailed}.ask(tm)
	for i := 0; i < 31; i++ {
		clk.Advance(time.Minute)
		podReport{site: "dc1", pod: fmt.Sprintf("mysql-dc1-%02d", i), state: sidecar.FenceStateFailed}.ask(tm)
	}
	// The write that persists all 32.
	st, _, capped := keepFenceGateStatus(nil, nil, tm.buildSnapshot(nil))
	if len(st.UnresolvedFenceFailures) != 32 || len(capped) != 0 {
		t.Fatalf("setup: %d stored, %d capped", len(st.UnresolvedFenceFailures), len(capped))
	}
	tm.noteFenceGateStatus(st, capped...)
	// A 33rd failure: the next write keeps the 32 most recent.
	clk.Advance(time.Minute)
	podReport{site: "dc1", pod: "mysql-dc1-31", state: sidecar.FenceStateFailed}.ask(tm)
	st2, forgotten, capped := keepFenceGateStatus(st, st, tm.buildSnapshot(nil))
	if len(capped) != 1 || capped[0].Pod != "mysql-dc2-old" {
		t.Fatalf("capped %+v, want the oldest failure", capped)
	}
	tm.forgetFenceFailures(forgotten)
	tm.noteFenceGateStatus(st2, capped...)
	tm.fence.mu.Lock()
	failed, _ := tm.failedLocked("dc2")
	tm.fence.mu.Unlock()
	if !failed {
		t.Fatal("the failure the 32-entry cap left out of status was forgotten as removed by an administrator")
	}
	// Later writes keep it out without forgetting it, and once there is
	// room again it is persisted again.
	st3, forgotten, capped := keepFenceGateStatus(st2, st2, tm.buildSnapshot(nil))
	if len(forgotten) != 0 {
		t.Fatalf("a later write forgot %+v", forgotten)
	}
	tm.noteFenceGateStatus(st3, capped...)
	clk.Advance(time.Minute)
	podReport{site: "dc1", pod: "mysql-dc1-31", state: sidecar.FenceStateFenced}.ask(tm) // lifts one dc1 failure
	st4, _, capped := keepFenceGateStatus(st3, st3, tm.buildSnapshot(nil))
	if len(capped) != 0 {
		t.Fatalf("still capped after a failure was lifted: %+v", capped)
	}
	found := false
	for _, f := range st4.UnresolvedFenceFailures {
		found = found || f.Pod == "mysql-dc2-old"
	}
	if !found {
		t.Fatal("the failure was not persisted again once the write had room for it")
	}
}
