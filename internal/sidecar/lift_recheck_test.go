package sidecar

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

// The operator withdraws this site's demotion before it lifts the fence of
// a demoted primary: the re-assert of a self-fenced primary, the release of
// an emergency failover's old primary, and the candidate it promotes. The
// sidecar may still hold the membership when MySQL turns writable (its
// tick asked the operator before the withdrawal; the watch did not apply
// withdrawals). It must not re-fence the operator's lift from that stale
// membership, while a human's lift of a site the operator still demotes,
// and any lift the operator cannot confirm, is fenced as before.

// liftStep is how the scripted operator answers one /active-site request.
type liftStep struct {
	// answer is the answer; nil means the operator is unreachable.
	answer *ActiveSiteAnswer
	// status replaces 200 when set (a 503 from an operator that is not
	// ready answers nothing).
	status int
	// arrive runs when the request arrives, before it is answered, with the
	// request's query: it may change MySQL (the operator withdrew and
	// lifted after serving this answer) or check what the sidecar does
	// while the request is in flight.
	arrive func(q url.Values)
}

// liftOperator answers /active-site requests from a script, one step per
// request; the last step repeats.
type liftOperator struct {
	mu      sync.Mutex
	steps   []liftStep
	next    int
	queries []url.Values
}

func (o *liftOperator) handle(r *http.Request) (*http.Response, error) {
	o.mu.Lock()
	i := min(o.next, len(o.steps)-1)
	o.next++
	step := o.steps[i]
	o.queries = append(o.queries, r.URL.Query())
	o.mu.Unlock()
	if step.arrive != nil {
		step.arrive(r.URL.Query())
	}
	if step.answer == nil {
		return nil, errors.New("operator unreachable")
	}
	status := http.StatusOK
	if step.status != 0 {
		status = step.status
	}
	return jsonResponse(status, *step.answer)(r)
}

// script replaces the steps, starting from the first.
func (o *liftOperator) script(steps ...liftStep) {
	o.mu.Lock()
	o.steps, o.next = steps, 0
	o.mu.Unlock()
}

// served is the number of requests the current script answered.
func (o *liftOperator) served() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.next
}

// liftRig is a topology-aware monitor for pod testPod at iad, with a
// scripted operator that speaks protocol 3 and a reachable peer.
type liftRig struct {
	fm  *FencingMonitor
	clk *clock.FakeClock
	db  *netMysql
	op  *liftOperator
}

func newLiftRig(t *testing.T) *liftRig {
	t.Helper()
	r := &liftRig{
		clk: clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)),
		db:  &netMysql{},
		op:  &liftOperator{},
	}
	r.fm = newTopologyFencingMonitor(r.db, r.clk, &TopologyCache{}, []routingRoute{
		{"/active-site", r.op.handle},
		{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})},
		{"/peer/active-site", jsonResponse(http.StatusNoContent, nil)},
	}).WithPod(testPod)
	r.fm.SeedStartupGrace(r.clk.Now())
	r.fm.noteOperatorProtocol(0, FenceProtocol)
	return r
}

func (r *liftRig) tick() {
	r.clk.Advance(5 * time.Second)
	r.fm.Check(context.Background())
}

// demote has the operator demote iad with token t1 until MySQL is fenced:
// selfFenced, by this sidecar's own fence (a writable primary), or by the
// operator's SQL fence, which the sidecar confirms (a read-only one).
func (r *liftRig) demote(t *testing.T, selfFenced bool) {
	t.Helper()
	if !selfFenced {
		r.db.readOnly, r.db.superReadOnly = true, true
	}
	r.op.script(liftStep{answer: demoteIad("t1")})
	r.tick()
	if !r.db.superReadOnly {
		t.Fatal("setup: the demoted site is not fenced")
	}
	if r.fm.IsFenced() != selfFenced {
		t.Fatalf("setup: self-fenced = %v, want %v", r.fm.IsFenced(), selfFenced)
	}
	if rep := r.fm.Report(); rep.Fence.State != FenceStateFenced || rep.DemoteToken != "t1" {
		t.Fatalf("setup: report %+v does not prove the fence for t1", rep)
	}
}

// lift makes MySQL writable, as the operator's or a human's SUPER write
// does.
func (r *liftRig) lift() { r.db.readOnly, r.db.superReadOnly = false, false }

// checkReportDoesNotProve fails when the report q carries proves the fence
// or echoes a demotion token: the sidecar has just read MySQL writable.
func checkReportDoesNotProve(t *testing.T, q url.Values) {
	t.Helper()
	rep, ok := ParseSidecarReport(q)
	if !ok {
		t.Errorf("the request carries no report: %v", q)
		return
	}
	if rep.Fence.State.Proves() || rep.DemoteToken != "" {
		t.Errorf("a request sent after MySQL read writable reports fence %q with token %q", rep.Fence.State, rep.DemoteToken)
	}
}

// V6: the tick asks the operator before it withdraws this site's demotion;
// the operator then withdraws it and lifts the fence before the tick reads
// MySQL. The sidecar asks the operator again before it acts on the stale
// membership, and keeps the operator's lift. Neither the tick nor the
// watchdog re-fences it, and while the second request is in flight the
// report proves no fence.
func TestEvaluate_OperatorLiftAfterWithdrawalNotRefenced(t *testing.T) {
	for _, selfFenced := range []bool{true, false} {
		name := "fenced by the operator"
		if selfFenced {
			name = "self-fenced"
		}
		t.Run(name, func(t *testing.T) {
			r := newLiftRig(t)
			r.demote(t, selfFenced)
			sets := r.db.sets

			r.op.script(
				// The tick's request, served before the withdrawal. The
				// operator then withdraws the demotion and lifts.
				liftStep{answer: demoteIad("t1"), arrive: func(url.Values) { r.lift() }},
				// The request sent after MySQL read writable.
				liftStep{answer: activePodIs("iad", testPod), arrive: func(q url.Values) {
					checkReportDoesNotProve(t, q)
					r.fm.WatchdogCheck(context.Background())
					if r.db.sets != sets {
						t.Error("the watchdog fenced while the operator was being asked again")
					}
				}},
			)
			r.tick()
			if r.db.superReadOnly || r.db.sets != sets {
				t.Fatalf("the operator's lift after its withdrawal was re-fenced (super_read_only %v, %d fence writes)", r.db.superReadOnly, r.db.sets-sets)
			}
			if r.op.served() != 2 {
				t.Fatalf("%d operator requests this tick, want 2 (the tick's and the one after the lift)", r.op.served())
			}
			if r.fm.IsFenced() {
				t.Error("the monitor still records a self-fence")
			}
			if _, member := r.fm.topology.Snapshot().DemotionOf("iad"); member {
				t.Errorf("the cache still demotes this site: %+v", r.fm.topology.Snapshot())
			}
			r.fm.WatchdogCheck(context.Background())
			if r.db.superReadOnly {
				t.Fatal("the watchdog re-fenced the operator's lift")
			}
			if rep := r.fm.Report(); rep.Fence.State != FenceStateWritable || rep.DemoteToken != "" {
				t.Errorf("report after the lift %+v", rep)
			}

			// The following ticks keep it writable.
			r.op.script(liftStep{answer: activePodIs("iad", testPod)})
			r.tick()
			r.tick()
			if r.db.superReadOnly {
				t.Fatal("a later tick re-fenced the operator's lift")
			}
		})
	}
}

// Control: a human lifts the fence of a site the operator still demotes.
// The second request finds the demotion standing, and the tick fences at
// once, without proving the fence while it asks.
func TestEvaluate_HumanLiftWhileDemotedStillFences(t *testing.T) {
	for _, selfFenced := range []bool{true, false} {
		r := newLiftRig(t)
		r.demote(t, selfFenced)
		sets := r.db.sets
		r.lift()
		r.op.script(
			liftStep{answer: demoteIad("t1")},
			liftStep{answer: demoteIad("t1"), arrive: func(q url.Values) { checkReportDoesNotProve(t, q) }},
		)
		r.tick()
		if !r.db.superReadOnly || r.db.sets == sets {
			t.Fatalf("selfFenced=%v: a human's lift of a demoted site was not fenced", selfFenced)
		}
		if !r.fm.IsFenced() {
			t.Errorf("selfFenced=%v: the fence is not recorded as this monitor's", selfFenced)
		}
		if rep := r.fm.Report(); rep.Fence.State != FenceStateFenced || rep.DemoteToken != "t1" {
			t.Errorf("selfFenced=%v: report %+v after the re-fence", selfFenced, rep)
		}
	}
}

// Control: when the operator cannot confirm a lift (it does not answer, or
// answers 503), the cached demotion stands and the tick fences.
func TestEvaluate_LiftWithOperatorUnreachableFences(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps func(r *liftRig) []liftStep
	}{
		{"the tick's answer demotes, then the operator is unreachable", func(r *liftRig) []liftStep {
			return []liftStep{{answer: demoteIad("t1"), arrive: func(url.Values) { r.lift() }}, {}}
		}},
		{"the operator is unreachable for the whole tick", func(r *liftRig) []liftStep {
			return []liftStep{{arrive: func(url.Values) { r.lift() }}}
		}},
		{"the operator answers 503 after the lift", func(r *liftRig) []liftStep {
			return []liftStep{
				{answer: demoteIad("t1"), arrive: func(url.Values) { r.lift() }},
				{answer: activePodIs("iad", testPod), status: http.StatusServiceUnavailable},
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLiftRig(t)
			r.demote(t, true)
			sets := r.db.sets
			r.op.script(tc.steps(r)...)
			r.tick()
			if !r.db.superReadOnly || r.db.sets == sets {
				t.Fatal("a lift the operator could not confirm was not fenced")
			}
		})
	}
}

// The answer to the request after the lift is the operator's current view,
// not a view from before the write that made MySQL writable: one naming
// another pod of this site, another site, or a new publication of this
// site's demotion fences at once.
func TestEvaluate_LiftRecheckFencesOnTheFreshView(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fresh *ActiveSiteAnswer
		token string
	}{
		{"another pod of this site", activePodIs("iad", otherIadPod), ""},
		{"another site", activeIs("pdx"), ""},
		{"a new publication of this site's demotion", demoteIad("t2"), "t2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLiftRig(t)
			r.demote(t, true)
			sets := r.db.sets
			r.op.script(
				liftStep{answer: demoteIad("t1"), arrive: func(url.Values) { r.lift() }},
				liftStep{answer: tc.fresh},
			)
			r.tick()
			if !r.db.superReadOnly || r.db.sets == sets {
				t.Fatalf("the lift stayed writable under the fresh view %+v", tc.fresh)
			}
			if got := r.fm.Report().DemoteToken; got != tc.token {
				t.Errorf("report echoes token %q, want %q", got, tc.token)
			}
		})
	}
}

// V6: the operator watch applies an answer that withdraws this site's own
// membership, when its request was sent after the monitor learned that
// membership, so the withdrawal reaches the sidecar within the watch's
// second rather than the tick's interval. It renews the lease from that
// answer as the tick would (a former member renewed nothing, and its stale
// lease would expire the moment the operator's lift is observed), and still
// writes nothing else the tick owns (reachability, the tick's answer).
func TestOperatorWatch_AppliesWithdrawalOfOwnMembership(t *testing.T) {
	rig := newPodRig(t)
	rig.db.readOnly, rig.db.superReadOnly = true, true // fenced by the operator
	rig.fm.noteOperatorProtocol(0, FenceProtocol)
	older := rig.fm.nextViewSeq() // a request sent before the demotion is learned
	rig.setOperator(demoteIad("t1"))
	rig.tick()
	if !rig.fm.operatorWatchWanted() {
		t.Fatal("setup: the watch does not run for a demoted site")
	}

	// An answer to a request sent before the membership was learned cannot
	// withdraw it.
	if rig.fm.applyOperatorAnswer(older, *activePodIs("iad", testPod), rig.clk.Now(), true) {
		t.Fatal("the watch applied a withdrawal whose request predates the membership")
	}
	if _, member := rig.fm.topology.Snapshot().DemotionOf("iad"); !member {
		t.Fatal("an older answer withdrew the membership")
	}

	rig.fm.mu.Lock()
	lastOK, reachable, since := rig.fm.lastBloodravenOK, rig.fm.operatorReachable, rig.fm.reachableSince
	rig.fm.mu.Unlock()
	answered, activeSite, demotes := rig.fm.operatorAnswered, rig.fm.operatorActiveSite, rig.fm.operatorDemotes
	// A member renews nothing: the lease is stale while it is one.
	for range 4 {
		rig.tick()
	}
	rig.fm.mu.Lock()
	if !rig.fm.lastBloodravenOK.Equal(lastOK) {
		t.Fatal("setup: a member's lease was renewed")
	}
	rig.fm.mu.Unlock()

	rig.setOperator(activePodIs("iad", testPod))
	rig.watch()
	snap := rig.fm.topology.Snapshot()
	if _, member := snap.DemotionOf("iad"); member {
		t.Fatalf("the watch did not apply the withdrawal of this site's membership: %+v", snap)
	}
	if snap.ActiveSite != "iad" || snap.ActivePod != testPod {
		t.Errorf("view after the withdrawal %+v, want the operator's answer", snap)
	}
	rig.fm.mu.Lock()
	known := rig.fm.demoteKnown
	renewed := rig.fm.lastBloodravenOK.Equal(rig.clk.Now())
	sameTick := rig.fm.operatorReachable == reachable && rig.fm.reachableSince.Equal(since)
	rig.fm.mu.Unlock()
	if known {
		t.Error("the monitor still records a demotion of this site")
	}
	if !renewed {
		t.Error("the withdrawal naming this pod did not renew the lease")
	}
	if rig.fm.fenceReason(rig.clk.Now()) != "" {
		t.Errorf("fence reason %q right after the withdrawal", rig.fm.fenceReason(rig.clk.Now()))
	}
	if !sameTick || rig.fm.operatorAnswered != answered || rig.fm.operatorActiveSite != activeSite || len(rig.fm.operatorDemotes) != len(demotes) {
		t.Error("the watch wrote reachability or the tick's answer")
	}
	if rig.fm.operatorWatchWanted() {
		t.Error("the watch still runs after the withdrawal")
	}

	// A withdrawal that names another pod of this site does not renew it.
	other := newPodRig(t)
	other.db.readOnly, other.db.superReadOnly = true, true
	other.setOperator(demoteIad("t1"))
	other.tick()
	other.fm.mu.Lock()
	before := other.fm.lastBloodravenOK
	other.fm.mu.Unlock()
	other.setOperator(activePodIs("iad", otherIadPod))
	other.watch()
	if _, member := other.fm.topology.Snapshot().DemotionOf("iad"); member {
		t.Fatal("the watch did not apply a withdrawal naming another pod")
	}
	other.fm.mu.Lock()
	after := other.fm.lastBloodravenOK
	other.fm.mu.Unlock()
	if !after.Equal(before) {
		t.Error("a withdrawal naming another pod renewed this pod's lease")
	}
	if got := other.fm.fenceReason(other.clk.Now()); got != fenceReasonActivePodMismatch {
		t.Errorf("fence reason %q, want %q", got, fenceReasonActivePodMismatch)
	}
}
