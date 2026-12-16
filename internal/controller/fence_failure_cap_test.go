package controller

import (
	"context"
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

// Sol-10: a status write leaves the oldest of 33 fence failures out for the
// cap. Its commit is visible before the writer records the omission
// (noteFenceGateStatus): a removal check that ran in between would read
// the committed omission, confirm it on an uncached read, and forget the
// failure as removed by an administrator. The check waits for the write's
// bookkeeping.
func TestFenceFailureStatus_RemovalCheckWaitsForTheWritesBookkeeping(t *testing.T) {
	r, c, fg, _ := lifecycleRunner(t)
	tm, _, _, clk := newGateTopologyManager(t)
	podReport{site: "dc2", pod: "mysql-dc2-old", state: sidecar.FenceStateFailed}.ask(tm)
	for i := 0; i < 31; i++ {
		clk.Advance(time.Minute)
		podReport{site: "dc1", pod: fmt.Sprintf("mysql-dc1-%02d", i), state: sidecar.FenceStateFailed}.ask(tm)
	}
	st, _, capped := keepFenceGateStatus(nil, nil, tm.buildSnapshot(nil))
	tm.noteFenceGateStatus(st, capped...) // all 32 persisted
	clk.Advance(time.Minute)
	podReport{site: "dc1", pod: "mysql-dc1-31", state: sidecar.FenceStateFailed}.ask(tm)
	st2, _, capped := keepFenceGateStatus(st, st, tm.buildSnapshot(nil))
	if len(capped) != 1 || capped[0].Pod != "mysql-dc2-old" {
		t.Fatalf("setup: capped %+v, want the oldest failure", capped)
	}

	// The writer holds the bookkeeping lock from before its write until it
	// recorded the omission; its write has committed.
	tm.fenceStatusMu.Lock()
	live := getGroup(t, c, fg)
	live.Status.FenceGate = st2
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		r.syncFenceFailureRemovals(context.Background(), FailoverGroupNamespacedName(fg), getGroup(t, c, fg), tm)
		close(done)
	}()
	select {
	case <-done:
		t.Error("the removal check ran while a status write's bookkeeping was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	tm.noteFenceGateStatus(st2, capped...)
	tm.fenceStatusMu.Unlock()
	<-done
	tm.fence.mu.Lock()
	failed, _ := tm.failedLocked("dc2")
	tm.fence.mu.Unlock()
	if !failed {
		t.Fatal("the failure the cap left out was forgotten as removed by an administrator")
	}
}
