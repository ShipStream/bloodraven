package sidecar

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

// Sol-3: the tick learns this site's membership (t1) from the operator; the
// operator then withdraws it and lifts the fence, and the operator watch
// applies the withdrawal while the tick checks its peers; the tick then
// reads MySQL writable. The recheck after a lift does not run (the monitor
// knows no demotion any more), and the rearm must not restore the
// membership from the tick's own answer, which the watch's newer answer
// replaced: that would re-fence the operator's lift.
func TestEvaluate_WatchWithdrawalDuringTheTickIsNotUndoneByTheRearm(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	db := &netMysql{}
	op := &liftOperator{}
	var mu sync.Mutex
	var duringPeerCheck func()
	fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", op.handle},
		{"/peer/ping", func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			hook := duringPeerCheck
			duringPeerCheck = nil
			mu.Unlock()
			if hook != nil {
				hook()
			}
			return jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})(r)
		}},
		{"/peer/active-site", jsonResponse(http.StatusNoContent, nil)},
	}).WithPod(testPod)
	fm.SeedStartupGrace(clk.Now())
	fm.noteOperatorProtocol(0, FenceProtocol)
	r := &liftRig{fm: fm, clk: clk, db: db, op: op}
	r.demote(t, false) // fenced by the operator's SQL fence, proven for t1
	sets := db.sets

	op.script(
		// The tick's request: still t1.
		liftStep{answer: demoteIad("t1")},
		// The watch's request, sent during the tick's peer checks: the
		// operator has withdrawn t1 and lifted the fence.
		liftStep{answer: activePodIs("iad", testPod)},
	)
	mu.Lock()
	duringPeerCheck = func() {
		r.lift()
		fm.OperatorWatchCheck(context.Background())
	}
	mu.Unlock()
	r.tick()
	if db.superReadOnly || db.sets != sets {
		t.Fatalf("the operator's lift, whose withdrawal the watch applied during the tick, was re-fenced (super_read_only %v, %d fence writes)",
			db.superReadOnly, db.sets-sets)
	}
	if _, member := fm.topology.Snapshot().DemotionOf("iad"); member {
		t.Fatalf("the cache demotes this site again: %+v", fm.topology.Snapshot())
	}
	fm.WatchdogCheck(context.Background())
	if db.superReadOnly {
		t.Fatal("the watchdog re-fenced the operator's lift")
	}
	op.script(liftStep{answer: activePodIs("iad", testPod)})
	r.tick()
	if db.superReadOnly {
		t.Fatal("a later tick re-fenced the operator's lift")
	}
}

// Sol-3: a human lifts the fence of a site the operator still demotes. The
// recheck after the lift holds the watchdog back while it asks the
// operator; if the demotion stands and the fence write that follows does
// not land (it is stuck behind a lock), mysqld must still be fenced or
// killed within the published fence budget counted from the lift, not
// from the end of the hold.
func TestWatchdog_LiftRecheckHoldStaysWithinTheFenceBudget(t *testing.T) {
	r := newLiftRig(t)
	killer := &recordingKiller{n: 1}
	r.fm.WithKiller(killer)
	r.demote(t, true)
	r.lift()
	lift := r.clk.Now()
	// What evaluate does on the writable read under the proven demotion:
	// the recheck's hold starts, and MySQL is known writable.
	r.fm.mu.Lock()
	r.fm.liftCheck, r.fm.liftCheckGen = true, r.fm.demoteGen
	r.fm.liftSeenAt = lift
	r.fm.lastSeenWritable = true
	r.fm.mu.Unlock()
	// The recheck takes the whole request timeout.
	r.clk.Advance(2 * time.Second)
	r.fm.WatchdogCheck(context.Background())
	if killer.calls != 0 {
		t.Fatal("setup: the watchdog acted during the recheck's hold")
	}
	r.fm.mu.Lock()
	r.fm.liftCheck = false
	r.fm.mu.Unlock()
	// The demotion stands; evaluate's fence write is stuck (it holds the
	// write lock).
	r.fm.writeMu.Lock()
	defer r.fm.writeMu.Unlock()
	budget := FenceTiming{}.FenceBudget()
	for r.clk.Now().Sub(lift) < budget && killer.calls == 0 {
		r.clk.Advance(watchdogInterval)
		r.fm.WatchdogCheck(context.Background())
	}
	if killer.calls == 0 {
		t.Fatalf("mysqld neither fenced nor killed %s after the lift, past the fence budget %s", r.clk.Now().Sub(lift), budget)
	}
}
