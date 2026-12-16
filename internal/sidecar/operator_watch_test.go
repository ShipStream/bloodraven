package sidecar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

const testPod = "orders-iad-7d9f-abcde"

// procTable is a killer that names its processes: kills end every listed
// mysqld, and a test starts new ones.
type procTable struct {
	mu    sync.Mutex
	procs []MySQLDProcess
	kills int
	// survive keeps the processes listed after a kill (a SIGKILL that has
	// not taken effect).
	survive bool
	err     error
}

func (p *procTable) set(procs ...MySQLDProcess) {
	p.mu.Lock()
	p.procs = procs
	p.mu.Unlock()
}

func (p *procTable) killCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.kills
}

func (p *procTable) MySQLDProcesses() ([]MySQLDProcess, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return nil, p.err
	}
	return append([]MySQLDProcess(nil), p.procs...), nil
}

func (p *procTable) MySQLDRunning() (bool, error) {
	procs, err := p.MySQLDProcesses()
	return len(procs) > 0, err
}

func (p *procTable) KillMySQLDProcesses() ([]MySQLDProcess, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.kills++
	killed := p.procs
	if !p.survive {
		p.procs = nil
	}
	return killed, nil
}

func (p *procTable) KillMySQLD() (int, error) {
	procs, err := p.KillMySQLDProcesses()
	return len(procs), err
}

func demoteIad(token string) *ActiveSiteAnswer {
	return &ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad", Token: token}}, Protocol: FenceProtocol, Accepted: true}
}

// watch advances the clock by a second and runs one round of the operator
// watch.
func (r *fenceRig) watch() {
	r.clk.Advance(time.Second)
	r.fm.OperatorWatchCheck(context.Background())
}

func (r *fenceRig) queries() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.operatorQueries)
}

// reports parses every /active-site request the operator received.
func (r *fenceRig) reports(t *testing.T) []SidecarReport {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []SidecarReport
	for _, q := range r.operatorQueries {
		if rep, ok := ParseSidecarReport(q); ok {
			out = append(out, rep)
		}
	}
	return out
}

func (r *fenceRig) lastReport(t *testing.T) SidecarReport {
	t.Helper()
	r.mu.Lock()
	q := r.operatorQueries[len(r.operatorQueries)-1]
	r.mu.Unlock()
	rep, ok := ParseSidecarReport(q)
	if !ok {
		t.Fatalf("the /active-site request carries no report: %v", q)
	}
	return rep
}

func TestSidecarReportProtocol3RoundTrip(t *testing.T) {
	in := SidecarReport{
		Site:        "iad",
		Protocol:    FenceProtocol,
		Pod:         testPod,
		DemoteToken: "op-1:1734150000000",
		Terminating: true,
		Fence:       FenceReport{State: FenceStateAbsent, AgeMs: 12},
		Peers: []PeerFenceReport{
			{Site: "pdx", Pod: "orders-pdx-1", Fence: FenceReport{State: FenceStateFenced, AgeMs: 300}},
			{Site: "dfw", Fence: FenceReport{State: FenceStateReadOnly, AgeMs: 5}}, // a protocol 2 peer
		},
	}
	q := ActiveSiteQuery("ns", "fg", &in)
	got, ok := ParseSidecarReport(q)
	if !ok || !reflect.DeepEqual(got, in) {
		t.Fatalf("round trip: got %+v (ok %v), want %+v", got, ok, in)
	}
	if want := []string{"pdx:fenced:300", "dfw:readOnly:5"}; !reflect.DeepEqual(q["peer"], want) {
		t.Errorf("peer values %q, want the three-part protocol 2 shape %q", q["peer"], want)
	}
	if want := []string{"pdx:orders-pdx-1"}; !reflect.DeepEqual(q["peerPod"], want) {
		t.Errorf("peerPod values %q, want %q", q["peerPod"], want)
	}

	// A protocol 2 operator (its parser, frozen as released) records the
	// protocol 3 report instead of rejecting it.
	v2, ok := parseSidecarReportV2(q)
	if !ok || v2.Site != "iad" || v2.Fence.State != FenceStateAbsent || len(v2.Peers) != 2 {
		t.Fatalf("the protocol 2 parser does not accept the protocol 3 encoding: %+v (ok %v)", v2, ok)
	}

	// The first protocol 3 encoding, a four-part peer value, still parses.
	four := ActiveSiteQuery("ns", "fg", &in)
	four.Del("peerPod")
	four["peer"] = []string{"pdx:fenced:300:orders-pdx-1", "dfw:readOnly:5"}
	if got, ok := ParseSidecarReport(four); !ok || !reflect.DeepEqual(got, in) {
		t.Fatalf("four-part peer: got %+v (ok %v)", got, ok)
	}

	// Two peers of one site get their pods in order.
	two := SidecarReport{Site: "iad", Protocol: FenceProtocol, Peers: []PeerFenceReport{
		{Site: "pdx", Pod: "a"}, {Site: "pdx", Pod: "b"}}}
	if got, ok := ParseSidecarReport(ActiveSiteQuery("ns", "fg", &two)); !ok || got.Peers[0].Pod != "a" || got.Peers[1].Pod != "b" {
		t.Fatalf("two peers of one site: %+v (ok %v)", got, ok)
	}

	// A protocol 2 sidecar's request has none of the new parameters.
	old := url.Values{"namespace": {"ns"}, "group": {"fg"}, "site": {"iad"}, "protocol": {"2"},
		"reachableForMs": {"0"}, "fence": {"fenced"}, "fenceAgeMs": {"10"}, "peer": {"pdx:readOnly:1"}}
	got, ok = ParseSidecarReport(old)
	if !ok || got.Pod != "" || got.DemoteToken != "" || got.Terminating || got.Peers[0].Pod != "" {
		t.Fatalf("protocol 2 report: %+v (ok %v)", got, ok)
	}

	for name, mutate := range map[string]func(url.Values){
		"terminating": func(q url.Values) { q.Set("terminating", "yes") },
		"peerPod":     func(q url.Values) { q.Set("peerPod", "pdx") },
		"peerPod pod": func(q url.Values) { q.Set("peerPod", "pdx:") },
	} {
		bad := ActiveSiteQuery("ns", "fg", &in)
		mutate(bad)
		if _, ok := ParseSidecarReport(bad); ok {
			t.Errorf("a malformed %s value parsed", name)
		}
	}
}

// parseSidecarReportV2 is ParseSidecarReport as protocol 2 released it
// (origin/main before #389), frozen: the operator a protocol 3 sidecar may
// report to during a rolling upgrade.
func parseSidecarReportV2(q url.Values) (SidecarReport, bool) {
	site := q.Get("site")
	if site == "" {
		return SidecarReport{}, false
	}
	r := SidecarReport{Site: site}
	var err error
	if r.Protocol, err = strconv.Atoi(q.Get("protocol")); err != nil || r.Protocol < 0 {
		return SidecarReport{}, false
	}
	const maxReportMs = math.MaxInt64 / int64(time.Millisecond)
	if r.ReachableForMs, err = strconv.ParseInt(q.Get("reachableForMs"), 10, 64); err != nil || r.ReachableForMs < 0 {
		return SidecarReport{}, false
	}
	if r.ReachableForMs > maxReportMs {
		r.ReachableForMs = maxReportMs
	}
	r.Fence.State = FenceState(q.Get("fence"))
	if !validFenceState(r.Fence.State) {
		return SidecarReport{}, false
	}
	if r.Fence.AgeMs, err = strconv.ParseInt(q.Get("fenceAgeMs"), 10, 64); err != nil || r.Fence.AgeMs < 0 {
		return SidecarReport{}, false
	}
	if r.Fence.AgeMs > maxReportMs {
		r.Fence.AgeMs = maxReportMs
	}
	for _, raw := range q["peer"] {
		parts := strings.Split(raw, ":")
		if len(parts) != 3 || parts[0] == "" {
			return SidecarReport{}, false
		}
		p := PeerFenceReport{Site: parts[0], Fence: FenceReport{State: FenceState(parts[1])}}
		if !validFenceState(p.Fence.State) {
			return SidecarReport{}, false
		}
		if p.Fence.AgeMs, err = strconv.ParseInt(parts[2], 10, 64); err != nil || p.Fence.AgeMs < 0 {
			return SidecarReport{}, false
		}
		if p.Fence.AgeMs > maxReportMs {
			p.Fence.AgeMs = maxReportMs
		}
		r.Peers = append(r.Peers, p)
	}
	return r, true
}

// The monitor reports its pod, and its peers' pods, from protocol 3 on.
func TestReportCarriesPods(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", Pod: "orders-pdx-1", OperatorReachable: true,
		Fence: FenceReport{State: FenceStateReadOnly}})
	rig.tick()
	rig.tick()
	r := rig.lastReport(t)
	if r.Pod != testPod || len(r.Peers) != 1 || r.Peers[0].Pod != "orders-pdx-1" {
		t.Fatalf("report %+v: want pod %q and peer pod orders-pdx-1", r, testPod)
	}
	if ping := rig.fm.PeerPing(); ping.Pod != testPod {
		t.Errorf("PeerPing pod %q, want %q", ping.Pod, testPod)
	}

	// A peer that falls back to protocol 0 loses its pod.
	rig.setPeer(&PeerPing{})
	rig.tick()
	rig.tick()
	if r := rig.lastReport(t); len(r.Peers) != 0 {
		t.Errorf("a legacy peer still reported: %+v", r.Peers)
	}
}

// The operator watch runs only while the operator may need it: the latest
// MySQL probe failed, this site is demoted, or the sidecar terminates. A
// healthy writable primary does not run it.
func TestOperatorWatchRunsOnlyWhenNeeded(t *testing.T) {
	protocol := func(p int) func(r *fenceRig) { return func(r *fenceRig) { r.fm.noteOperatorProtocol(0, p) } }
	failedProbe := func(r *fenceRig) {
		r.fm.observeMySQL(false)
		r.fm.noteProbeFailed(context.DeadlineExceeded)
	}
	cases := []struct {
		name  string
		setup func(r *fenceRig)
		want  bool
	}{
		{"read-only replica", func(r *fenceRig) { r.fm.observeMySQL(true) }, false},
		// Review 5 item 6: an operator before protocol 3 (or one not heard
		// yet) gets no extra requests, whatever the sidecar needs.
		{"probe failed, protocol 2 operator", func(r *fenceRig) { failedProbe(r); protocol(FenceProtocolLease)(r) }, false},
		{"probe failed, no operator answer yet", func(r *fenceRig) { failedProbe(r); protocol(0)(r) }, false},
		{"nothing observed yet", func(*fenceRig) {}, false},
		{"healthy writable primary", func(r *fenceRig) { r.fm.observeMySQL(false) }, false},
		{"writable primary whose probe failed", func(r *fenceRig) {
			r.fm.observeMySQL(false)
			r.fm.noteProbeFailed(context.DeadlineExceeded)
		}, true},
		{"probe failed", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.noteProbeFailed(errors.New("refused"))
		}, true},
		{"demoted", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, ObservedAt: r.clk.Now()})
		}, true},
		{"another site demoted", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "pdx", Token: "t1"}}, ObservedAt: r.clk.Now()})
		}, false},
		{"terminating", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.WithKiller(&procTable{procs: []MySQLDProcess{{PID: 9}}})
			r.fm.BeginTermination()
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			rig.setOperator(activeIs("pdx"))
			rig.fm.noteOperatorProtocol(0, FenceProtocol) // a protocol 3 operator answered
			tc.setup(rig)
			before := rig.queries()
			rig.watch()
			if got := rig.queries() > before; got != tc.want {
				t.Fatalf("watch asked the operator: %v, want %v", got, tc.want)
			}
		})
	}

	// Without an operator lease (no site identity) there is nothing to ask.
	clk := clock.NewFakeClock(time.Now())
	fm := newTestFencingMonitor(&netMysql{}, clk)
	fm.observeMySQL(false)
	fm.OperatorWatchCheck(context.Background()) // must not panic or ask: no transport route
}

// The watch shares nothing with the tick but the cache and the report: it
// never writes the tick's record of the operator's answer, the operator's
// reachability or the lease, and of its answers applies only a demotion of
// this site. (A withdrawal of this site's own membership is the one other
// answer it applies, renewing the lease as the tick would:
// TestOperatorWatch_AppliesWithdrawalOfOwnMembership.)
func TestOperatorWatchLeavesTheTickAlone(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()                                       // writable primary; the operator answered
	rig.fm.noteProbeFailed(context.DeadlineExceeded) // the watch runs
	rig.fm.operatorAnswered, rig.fm.operatorActiveSite, rig.fm.operatorDemotes = true, "sentinel", []Demotion{{Site: "sentinel"}}
	rig.fm.mu.Lock()
	lastOK, reachable, since := rig.fm.lastBloodravenOK, rig.fm.operatorReachable, rig.fm.reachableSince
	rig.fm.mu.Unlock()
	view := rig.fm.topology.Snapshot()

	check := func(step string) {
		t.Helper()
		if rig.fm.operatorAnswered != true || rig.fm.operatorActiveSite != "sentinel" || !isDemotion(rig.fm.operatorDemotes, "sentinel", "") {
			t.Fatalf("%s: the watch wrote the tick's answer fields", step)
		}
		rig.fm.mu.Lock()
		defer rig.fm.mu.Unlock()
		if !rig.fm.lastBloodravenOK.Equal(lastOK) || rig.fm.operatorReachable != reachable || !rig.fm.reachableSince.Equal(since) {
			t.Fatalf("%s: the watch wrote reachability or the lease", step)
		}
	}

	// An answer naming another site active is the tick's to apply.
	rig.setOperator(activeIs("pdx"))
	rig.watch()
	check("other active site")
	if got := rig.fm.topology.Snapshot(); !reflect.DeepEqual(got, view) {
		t.Fatalf("the watch applied a view that does not demote this site: %+v", got)
	}
	// A failed request is not the tick's failed request.
	rig.setOperator(nil)
	rig.watch()
	check("unreachable")

	// A demotion of this site is applied at once, with its token.
	rig.setOperator(demoteIad("t1"))
	rig.watch()
	check("demotion")
	if got := rig.fm.topology.Snapshot(); !isDemotion(got.Demotes, "iad", "t1") {
		t.Fatalf("the watch did not apply the demotion: %+v", got)
	}
	// The same publication again is not re-applied (its time stays).
	at := rig.fm.topology.Snapshot().ObservedAt
	rig.watch()
	if got := rig.fm.topology.Snapshot().ObservedAt; !got.Equal(at) {
		t.Errorf("the same demotion was re-applied")
	}
	// A new publication is.
	rig.setOperator(demoteIad("t2"))
	rig.watch()
	if _, got := demotedSite(t, rig.fm.topology.Snapshot().Demotes); got != "t2" {
		t.Errorf("token %q after a new publication, want t2", got)
	}
}

// gatedOperator answers the first /active-site request only when released,
// with the answer current when it was received.
type gatedOperator struct {
	mu       sync.Mutex
	answer   ActiveSiteAnswer
	gate     chan struct{}
	received chan struct{}
	first    bool
}

func (g *gatedOperator) handle(r *http.Request) (*http.Response, error) {
	g.mu.Lock()
	a := g.answer
	first := !g.first
	g.first = true
	g.mu.Unlock()
	if first {
		close(g.received)
		<-g.gate
	}
	return jsonResponse(http.StatusOK, a)(r)
}

func (g *gatedOperator) set(a ActiveSiteAnswer) {
	g.mu.Lock()
	g.answer = a
	g.mu.Unlock()
}

// The tick's request is sent before the operator publishes the demotion and
// answered after the watch applied it. The tick's older answer must not
// erase the newer demotion, and must not count as this tick's operator
// answer: with the safety net armed it would clear the fence of a demoted
// site.
func TestAnOlderTickAnswerCannotEraseANewerDemotion(t *testing.T) {
	for _, safetyNet := range []bool{false, true} {
		t.Run(fmt.Sprintf("safetyNet=%v", safetyNet), func(t *testing.T) {
			clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
			db := &netMysql{}
			op := &gatedOperator{answer: *activeIs("iad"), gate: make(chan struct{}), received: make(chan struct{})}
			fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, []routingRoute{
				{"/active-site", op.handle},
				{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})},
			})
			fm.SeedStartupGrace(clk.Now())
			if safetyNet {
				// The startup fence held but the operator's word that this
				// site is active did not arrive: super_read_only stays until
				// it does.
				db.readOnly, db.superReadOnly = true, true
				fm.WithSafetyNet(db).ArmSafetyNet()
			} else {
				fm.observeMySQL(false)
			}
			fm.noteProbeFailed(context.DeadlineExceeded) // the watch runs
			fm.noteOperatorProtocol(0, FenceProtocol)

			done := make(chan struct{})
			go func() {
				defer close(done)
				fm.Check(context.Background())
			}()
			<-op.received // the tick's request is in flight, answered "iad active"

			op.set(*demoteIad("t1"))
			fm.OperatorWatchCheck(context.Background())
			if got := fm.topology.Snapshot(); len(got.Demotes) != 1 || got.Demotes[0].Site != "iad" {
				t.Fatalf("the watch did not apply the demotion: %+v", got)
			}
			close(op.gate)
			<-done

			got := fm.topology.Snapshot()
			if !isDemotion(got.Demotes, "iad", "t1") {
				t.Fatalf("the tick's older answer erased the newer demotion: %+v", got)
			}
			if fm.operatorAnswered {
				t.Error("the stale answer counted as this tick's operator answer")
			}
			if !db.superReadOnly || db.clears != 0 {
				t.Errorf("super_read_only %v after %d clears: the demoted site must stay fenced", db.superReadOnly, db.clears)
			}
		})
	}
}

// Request order approximates the order the operator served them in: the
// watch's request may be served after the demotion was published and a later
// tick request before it. An answer without the demotion clears it only if
// its request was sent after the demotion was learned.
func TestADemotionLessAnswerSentBeforeLearningCannotClearIt(t *testing.T) {
	rig := newFenceRig(t)
	watchSeq := rig.fm.nextViewSeq()
	tickSeq := rig.fm.nextViewSeq()
	if !rig.fm.applyOperatorAnswer(watchSeq, *demoteIad("t1"), rig.clk.Now(), true) {
		t.Fatal("the watch's demotion was not applied")
	}
	if rig.fm.applyOperatorAnswer(tickSeq, *activeIs("iad"), rig.clk.Now(), false) {
		t.Fatal("an answer to a request sent before the demotion was learned cleared it")
	}
	if got := rig.fm.topology.Snapshot(); !isDemotion(got.Demotes, "iad", "t1") {
		t.Fatalf("view %+v, want the demotion t1", got)
	}
	// A newer publication is not blocked.
	if !rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), *demoteIad("t2"), rig.clk.Now(), false) {
		t.Fatal("a new publication was not applied")
	}
	// A withdrawal the operator served after the monitor knew is applied.
	if !rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), *activeIs("iad"), rig.clk.Now(), false) {
		t.Fatal("a withdrawal sent after the demotion was learned was not applied")
	}
	if got := rig.fm.topology.Snapshot(); len(got.Demotes) != 0 {
		t.Fatalf("view %+v after the withdrawal", got)
	}
}

// The same holds for another site's demotion this sidecar relays (review
// F2-4): an answer to a tick request sent before the watch's demotion was
// learned must not clear it, or the demoted site's sidecar would count this
// peer as attesting an operator outage again.
func TestAnOlderAnswerCannotClearAnotherSitesDemotion(t *testing.T) {
	pdx := ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx", Token: "t9"}}, Protocol: FenceProtocol, Accepted: true}
	for _, tc := range []struct {
		name  string
		stale ActiveSiteAnswer
	}{
		{"demotion-less", ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocol, Accepted: true}},
		{"demoting another site", ActiveSiteAnswer{Demotes: []Demotion{{Site: "dfw", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			watchSeq := rig.fm.nextViewSeq()
			tickSeq := rig.fm.nextViewSeq()
			if !rig.fm.applyOperatorAnswer(watchSeq, pdx, rig.clk.Now(), true) {
				t.Fatal("the watch's demotion of pdx was not applied")
			}
			if rig.fm.applyOperatorAnswer(tickSeq, tc.stale, rig.clk.Now(), false) {
				t.Fatal("an answer to a request sent before the demotion was learned replaced it")
			}
			if ping := rig.fm.PeerPing(); ping.View == nil || !isDemotion(ping.View.Demotes, "pdx", "t9") {
				t.Fatalf("PeerPing view %+v: the demotion of pdx is no longer relayed", ping.View)
			}
			// A new publication, and an answer sent after the demotion was
			// learned, are applied.
			if !rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx", Token: "t10"}}, Protocol: FenceProtocol, Accepted: true}, rig.clk.Now(), false) {
				t.Fatal("a new publication of pdx was not applied")
			}
			if !rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), tc.stale, rig.clk.Now(), false) {
				t.Fatal("an answer sent after the demotion was learned was not applied")
			}
		})
	}
}

// The overlap end to end: the tick's request is in flight, answered without
// a demotion; the watch learns the demotion of pdx; the tick's late answer
// neither clears it nor counts as the tick's operator answer, and PeerPing
// keeps relaying it.
func TestTickInFlightKeepsAnotherSitesDemotionRelayed(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	db := &netMysql{readOnly: true}
	op := &gatedOperator{answer: *activeIs("iad"), gate: make(chan struct{}), received: make(chan struct{})}
	fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", op.handle},
		{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: false})},
	})
	fm.SeedStartupGrace(clk.Now())
	fm.noteProbeFailed(context.DeadlineExceeded) // the watch runs
	fm.noteOperatorProtocol(0, FenceProtocol)

	done := make(chan struct{})
	go func() {
		defer close(done)
		fm.Check(context.Background())
	}()
	<-op.received
	op.set(ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx", Token: "t9"}}, Protocol: FenceProtocol, Accepted: true})
	fm.OperatorWatchCheck(context.Background())
	close(op.gate)
	<-done

	if fm.operatorAnswered {
		t.Error("the stale answer counted as this tick's operator answer")
	}
	if ping := fm.PeerPing(); ping.View == nil || !isDemotion(ping.View.Demotes, "pdx", "t9") {
		t.Fatalf("PeerPing view %+v: the tick's stale answer cleared the relayed demotion of pdx", ping.View)
	}
}

// The safety net re-checks, under the write lock, that no demotion of this
// site arrived since the tick's answer before it clears super_read_only.
func TestSafetyNetDoesNotClearAfterADemotionArrived(t *testing.T) {
	rig := newFenceRig(t)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.fm.WithSafetyNet(rig.db).ArmSafetyNet()
	// The tick's answer named this site active; the watch then applied a
	// demotion.
	rig.fm.operatorAnswered, rig.fm.operatorActiveSite, rig.fm.operatorDemotes = true, "iad", nil
	rig.fm.operatorAccepted = true
	rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), *demoteIad("t1"), rig.clk.Now(), true)
	rig.fm.resolveSafetyNet(context.Background(), true)
	if rig.db.clears != 0 || !rig.db.superReadOnly {
		t.Fatal("the safety net cleared super_read_only on a site a demotion just reached")
	}
	if !rig.fm.SafetyNetPending() {
		t.Error("the safety net was disarmed without a decision")
	}
}

// A peer must hold and relay a demotion of another site that its watch
// received: the operator counts the demotion as served to it, and a peer
// that does not relay it would go on attesting an operator outage to the
// old primary.
func TestOperatorWatchRelaysADemotionOfAnotherSite(t *testing.T) {
	rig := newFenceRig(t) // this sidecar is iad, a peer of the demoted pdx
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: false})
	rig.setOperator(nil)
	rig.tick() // its tick cannot reach the operator
	rig.fm.noteProbeFailed(errors.New("refused"))
	rig.fm.noteOperatorProtocol(0, FenceProtocol) // its startup request was answered

	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx", Token: "t9"}}, Protocol: FenceProtocol, Accepted: true})
	rig.watch()
	ping := rig.fm.PeerPing()
	if ping.View == nil || !isDemotion(ping.View.Demotes, "pdx", "t9") {
		t.Fatalf("PeerPing view %+v: the demotion of pdx is not relayed", ping.View)
	}
	if ping.OperatorReachable {
		t.Error("the watch changed what the tick reports of the operator's reachability")
	}
	// The same publication again is not re-applied.
	at := rig.fm.topology.Snapshot().ObservedAt
	rig.watch()
	if !rig.fm.topology.Snapshot().ObservedAt.Equal(at) {
		t.Error("the same demotion of another site was re-applied")
	}
}

// rearm keeps a demotion of this site that carries a token, whoever applied
// it, and drops other views as before.
func TestRearmKeepsATokenedDemotion(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	rig.clk.Advance(time.Second)
	rig.fm.rearm(0)
	got := rig.fm.topology.Snapshot()
	if !isDemotion(got.Demotes, "iad", "t1") || !got.ObservedAt.Equal(rig.clk.Now()) {
		t.Fatalf("rearm dropped a tokened demotion: %+v", got)
	}

	rig.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocolLease, ObservedAt: rig.clk.Now()})
	rig.fm.operatorAnswered = false
	rig.fm.rearm(0)
	if got := rig.fm.topology.Snapshot(); len(got.Demotes) != 0 || got.ActiveSite != "" {
		t.Fatalf("rearm kept a protocol 2 demotion from an earlier tick: %+v", got)
	}
}

// A report echoes the demotion's token only for a fence confirmed at or
// after the sidecar learned that demotion.
func TestReportTokenOnlyAfterLearningTheDemotion(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.setOperator(activeIs("pdx"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.fm.noteFenceState(FenceStateFenced, rig.fm.proofStart()) // fenced long before any demotion
	rig.tick()

	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, Accepted: true})
	rig.clk.Advance(time.Second)
	rig.fm.checkActiveSite(context.Background()) // learn it
	if got := rig.fm.Report().DemoteToken; got != "" {
		t.Fatalf("token %q for a fence confirmed before the demotion was learned", got)
	}
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background()) // re-confirms super_read_only
	if got := rig.fm.Report(); got.DemoteToken != "t1" || got.Fence.State != FenceStateFenced {
		t.Fatalf("report %+v after re-confirming the fence: want token t1", got)
	}
	rig.db.down = true // a second check would fail; there must be none
	rig.fm.WatchdogCheck(context.Background())
	if got := rig.fm.Report().DemoteToken; got != "t1" {
		t.Fatalf("token lost after a watchdog round: %q", got)
	}
	rig.db.down = false

	// A new publication needs a new confirmation.
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad", Token: "t2"}}, Protocol: FenceProtocol, Accepted: true})
	rig.clk.Advance(time.Second)
	rig.fm.checkActiveSite(context.Background())
	if got := rig.fm.Report().DemoteToken; got != "" {
		t.Fatalf("token %q echoed for a new publication before re-confirming", got)
	}
	rig.tick() // the tick re-confirms too (confirmFenceForReport)
	if got := rig.fm.Report().DemoteToken; got != "t2" {
		t.Fatalf("token %q after the tick re-confirmed, want t2", got)
	}

	// A withdrawn demotion has no token; a protocol 2 demotion never has one.
	rig.setOperator(activeIs("pdx"))
	rig.tick()
	if got := rig.fm.Report().DemoteToken; got != "" {
		t.Fatalf("token %q after the demotion was withdrawn", got)
	}
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocolLease})
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if got := rig.fm.Report().DemoteToken; got != "" {
		t.Fatalf("token %q from a protocol 2 demotion", got)
	}
}

// A fence the sidecar writes after learning the demotion answers it at
// once, and the watch carries the report within its next round.
func TestDemotionFenceIsReportedWithItsToken(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithPod(testPod)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()                                    // writable primary
	rig.fm.noteProbeFailed(errors.New("refused")) // the watch runs

	rig.setOperator(demoteIad("t1"))
	rig.watch() // the watch learns the demotion
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly {
		t.Fatal("the watchdog did not fence on the demotion")
	}
	rig.watch()
	r := rig.lastReport(t)
	if r.DemoteToken != "t1" || r.Fence.State != FenceStateFenced || r.Pod != testPod {
		t.Fatalf("report %+v: want the fence with token t1 from %s", r, testPod)
	}
}

// fenceCounter is a thread-safe Fencer for tests that run the watchdog on
// its own goroutine.
type fenceCounter struct {
	mu            sync.Mutex
	readOnly      bool
	superReadOnly bool
	sets          chan struct{}
}

func (m *fenceCounter) IsReadOnly(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.readOnly, nil
}

func (m *fenceCounter) IsSuperReadOnly(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.superReadOnly, nil
}

func (m *fenceCounter) SetSuperReadOnly(context.Context) error {
	m.mu.Lock()
	m.readOnly, m.superReadOnly = true, true
	m.mu.Unlock()
	m.sets <- struct{}{}
	return nil
}

func (m *fenceCounter) KillConnections(context.Context) (int, error) { return 0, nil }

// Learning a demotion runs the watchdog at once, not on its next second.
func TestWatchdogWakesOnALearnedDemotion(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	db := &fenceCounter{sets: make(chan struct{}, 4)}
	var mu sync.Mutex
	answer := *activeIs("iad")
	fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			return jsonResponse(http.StatusOK, answer)(r)
		}},
	})
	fm.SeedStartupGrace(clk.Now())
	fm.observeMySQL(false)
	fm.noteProbeFailed(errors.New("refused")) // the watch runs
	fm.noteOperatorProtocol(0, FenceProtocol)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go fm.RunWatchdog(ctx) // the fake clock never ticks it

	mu.Lock()
	answer = *demoteIad("t1")
	mu.Unlock()
	fm.OperatorWatchCheck(ctx)
	select {
	case <-db.sets:
	case <-time.After(5 * time.Second):
		t.Fatal("the watchdog did not run when the demotion was learned")
	}
}

// Kill at once only under a demotion, when the latest probe ran out of
// time and none answered since. Otherwise the watchdog writes the fence
// first and kills only if it does not land, unless the write was refused:
// a mysqld with no listener (booting or stopping) is not killed
// (TestWatchdogSparesABootingMySQLDThatRefusesTheFence).
func TestWatchdogKillsAtOnceOnlyAHungDemotedMySQL(t *testing.T) {
	timeout := fmt.Errorf("query read_only: %w", context.DeadlineExceeded)
	refused := fmt.Errorf("query read_only: dial tcp 127.0.0.1:3306: %w", syscall.ECONNREFUSED)
	cases := []struct {
		name      string
		probeErr  error
		answered  bool // a probe answered after the failed one
		demoted   bool
		wantSets  int // fence writes before the kill
		wantKills int
	}{
		{"timed out and demoted", timeout, false, true, 0, 1},
		{"refused and demoted", refused, false, true, 1, 0},
		{"timed out, then answered", timeout, true, true, 1, 0},
		{"timed out, lease expiry", timeout, false, false, 1, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			killer := &recordingKiller{n: 1}
			rig.fm.WithKiller(killer)
			rig.setOperator(activeIs("iad"))
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			rig.tick() // writable primary

			rig.db.down, rig.db.downErr = true, tc.probeErr
			rig.setOperator(nil)
			rig.tick() // the probe fails
			if tc.answered {
				// mysqld answers again (writable): the fence write lands.
				rig.db.down = false
				rig.tick()
			}
			if tc.demoted {
				rig.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
			} else {
				rig.clk.Advance(30 * time.Second) // past the lease, no attestation
			}
			sets := rig.db.sets
			rig.fm.WatchdogCheck(context.Background())
			if got := rig.db.sets - sets; got != tc.wantSets {
				t.Errorf("fence writes: %d, want %d", got, tc.wantSets)
			}
			if killer.calls != tc.wantKills {
				t.Errorf("kills: %d, want %d", killer.calls, tc.wantKills)
			}
		})
	}
}

// A mysqld the container started after the kill booted read_only=ON: under
// the same demotion it is not killed again, but while it runs the report
// says unknown, not killed. One with the killed process's identity is a
// survivor: no proof, and it is killed again.
func TestKilledMySQLDThatRestartsIsNotKilledAgain(t *testing.T) {
	for _, tc := range []struct {
		name      string
		restarted MySQLDProcess
		wantState FenceState
		wantKills int
	}{
		// The kernel reused the pid; the start time tells them apart.
		{"restarted with a reused pid", MySQLDProcess{PID: 100, StartTime: 9000}, FenceStateKilled, 1},
		// The killed process is still listed: no proof, killed again.
		{"killed process survives", MySQLDProcess{PID: 100, StartTime: 5000}, FenceStateUnknown, 2},
		// Its start time cannot be read: the same pid counts as the same
		// process, not a restart.
		{"same pid, start time unknown", MySQLDProcess{PID: 100}, FenceStateUnknown, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 5000}}}
			rig.fm.WithKiller(procs).WithSafetyNet(rig.db)
			rig.setOperator(activeIs("iad"))
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			rig.tick() // writable primary

			rig.db.down = true
			rig.setOperator(demoteIad("t1"))
			rig.tick()
			rig.fm.WatchdogCheck(context.Background())
			if procs.killCount() != 1 || rig.fm.Report().Fence.State != FenceStateKilled {
				t.Fatalf("no kill: kills %d, report %+v", procs.killCount(), rig.fm.Report())
			}

			// The container restarts mysqld; it refuses connections while it boots.
			rig.db.downErr = fmt.Errorf("dial: %w", syscall.ECONNREFUSED)
			procs.set(tc.restarted)
			for range 3 {
				rig.tick()
				rig.fm.WatchdogCheck(context.Background())
				rig.watch()
				rig.fm.WatchdogCheck(context.Background())
			}
			if got := procs.killCount(); got != tc.wantKills {
				t.Errorf("kills: %d, want %d", got, tc.wantKills)
			}
			if tc.wantState != FenceStateKilled {
				return
			}
			// Review 5 item 3: a mysqld runs, so the kill is no evidence
			// any more; it is only not killed again.
			sets := rig.db.sets
			for range 3 {
				rig.tick()
				rig.fm.WatchdogCheck(context.Background())
				if r := rig.fm.Report(); r.Fence.State.Proves() || r.DemoteToken != "" {
					t.Fatalf("report %+v proves while a restarted mysqld runs", r)
				}
			}
			if rig.db.sets != sets {
				t.Errorf("the watchdog wrote to the restarted mysqld that does not answer (%d writes)", rig.db.sets-sets)
			}
			// It exits again: the kill's evidence stands, dated from that scan.
			procs.set()
			rig.tick()
			if r := rig.fm.Report(); r.Fence.State != FenceStateKilled || r.DemoteToken != "t1" {
				t.Fatalf("report %+v once no mysqld runs: want killed with t1", r)
			}
			// Restarted again, it answers read-only: the safety net fences it.
			procs.set(MySQLDProcess{PID: 100, StartTime: 9500})
			rig.tick()
			rig.db.down, rig.db.readOnly, rig.db.superReadOnly = false, true, false
			rig.tick()
			if r := rig.fm.Report(); r.Fence.State != FenceStateFenced || r.DemoteToken != "t1" || !rig.db.superReadOnly {
				t.Fatalf("report %+v after the restarted mysqld answered: want fenced with t1", r)
			}
			if got := procs.killCount(); got != 1 {
				t.Errorf("kills: %d, want 1", got)
			}
		})
	}
}

func TestSameProcessWithUnknownStartTime(t *testing.T) {
	killed := []MySQLDProcess{{PID: 7, StartTime: 100}, {PID: 8}}
	for _, tc := range []struct {
		p    MySQLDProcess
		same bool
	}{
		{MySQLDProcess{PID: 7, StartTime: 100}, true},
		{MySQLDProcess{PID: 7, StartTime: 200}, false},
		{MySQLDProcess{PID: 7}, true},
		{MySQLDProcess{PID: 8, StartTime: 300}, true},
		{MySQLDProcess{PID: 9, StartTime: 100}, false},
	} {
		if got := !noneKilled([]MySQLDProcess{tc.p}, killed); got != tc.same {
			t.Errorf("%+v counted as a killed process: %v, want %v", tc.p, got, tc.same)
		}
	}
}

// A fence from before the demotion is re-read once the demotion is learned.
// If the operator promoted this site since (super_read_only=OFF) or mysqld
// hung, the stale fence must not keep the watchdog disarmed.
func TestStaleFenceIsReconfirmedOnDemotion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hung      bool
		wantSets  int
		wantKills int
		wantState FenceState
	}{
		{"promoted and writable", false, 1, 0, FenceStateFenced},
		{"promoted, then hung", true, 0, 1, FenceStateKilled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			killer := &recordingKiller{n: 1}
			rig.fm.WithKiller(killer)
			rig.db.readOnly, rig.db.superReadOnly = true, true
			rig.fm.noteFenceState(FenceStateFenced, rig.fm.proofStart()) // self-fenced earlier

			// The operator promoted this site; no tick has seen it yet.
			rig.db.readOnly, rig.db.superReadOnly = false, false
			if tc.hung {
				rig.db.down, rig.db.downErr = true, fmt.Errorf("query: %w", context.DeadlineExceeded)
			}
			rig.clk.Advance(time.Second)
			rig.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
			rig.clk.Advance(time.Second)
			rig.fm.WatchdogCheck(context.Background())
			if rig.db.sets != tc.wantSets || killer.calls != tc.wantKills {
				t.Fatalf("fence writes %d, kills %d; want %d, %d", rig.db.sets, killer.calls, tc.wantSets, tc.wantKills)
			}
			r := rig.fm.Report()
			if r.Fence.State != tc.wantState || r.DemoteToken != "t1" {
				t.Fatalf("report %+v: want %s with token t1", r, tc.wantState)
			}
		})
	}
}

// A kill confirmed again by a /proc scan wakes the watch, so the proof
// reaches the operator at once.
func TestRecheckGoneWakesTheWatch(t *testing.T) {
	rig := newFenceRig(t)
	procs := &procTable{procs: []MySQLDProcess{{PID: 1, StartTime: 1}}}
	rig.fm.WithKiller(procs)
	rig.fm.observeMySQL(false)
	rig.fm.topology.SetView(TopologySnapshot{Demotes: []Demotion{{Site: "iad", Token: "t1"}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	rig.db.down = true
	rig.fm.WatchdogCheck(context.Background()) // killed
	select {
	case <-rig.fm.watchWake:
	default:
	}
	rig.clk.Advance(time.Second)
	rig.fm.recheckGone()
	select {
	case <-rig.fm.watchWake:
	default:
		t.Fatal("a re-confirmed kill did not wake the operator watch")
	}
}

// The exception for a mysqld that started after a kill holds only under the
// publication the kill was made for (review 4, item 2). Under a new
// publication a running mysqld may have been made writable since (the
// operator reasserted the site in between), so killed no longer stands and
// a fresh fence is required.
func TestKillExceptionHoldsOnlyUnderItsPublication(t *testing.T) {
	for _, tc := range []struct {
		name  string
		lease bool // the kill was for a lease expiry, before any demotion
	}{
		{"kill under an earlier publication", false},
		{"kill under a lease expiry", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newFenceRig(t)
			procs := &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 5000}}}
			rig.fm.WithKiller(procs)
			rig.setOperator(activeIs("iad"))
			rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
			rig.tick() // writable primary

			// mysqld hangs (accepts, answers nothing): a refused connection
			// is not killed (TestWatchdogSparesABootingMySQLDThatRefusesTheFence).
			rig.db.down, rig.db.downErr = true, errMysqlDown
			if tc.lease {
				rig.setOperator(nil)
				rig.tick()
				rig.clk.Advance(30 * time.Second) // past the lease
			} else {
				rig.setOperator(demoteIad("t1"))
				rig.tick()
			}
			rig.fm.WatchdogCheck(context.Background())
			if procs.killCount() != 1 {
				t.Fatalf("kills %d, want 1", procs.killCount())
			}
			// The container restarts mysqld; under the same publication it
			// is not killed again.
			procs.set(MySQLDProcess{PID: 100, StartTime: 9000})
			rig.tick()
			rig.fm.WatchdogCheck(context.Background())
			if procs.killCount() != 1 {
				t.Fatalf("killed again under the same publication (%d)", procs.killCount())
			}

			// A new publication: the running mysqld must be fenced afresh.
			rig.setOperator(demoteIad("t2"))
			rig.clk.Advance(time.Second)
			rig.fm.checkActiveSite(context.Background())
			rig.fm.recheckGone()
			if r := rig.fm.Report(); r.Fence.State.Proves() || r.DemoteToken != "" {
				t.Fatalf("report %+v: the kill under an earlier publication proves the new one while a mysqld runs", r)
			}
			rig.fm.WatchdogCheck(context.Background())
			if procs.killCount() != 2 {
				t.Fatalf("kills %d: the restarted mysqld was not fenced afresh under the new publication", procs.killCount())
			}
			if r := rig.fm.Report(); r.Fence.State != FenceStateKilled || r.DemoteToken != "t2" {
				t.Fatalf("report %+v: want the fresh kill with token t2", r)
			}
		})
	}
}

// hookMysql runs onSet inside SetSuperReadOnly, before it returns: the
// write's answer is delayed while the operator withdraws the demotion and
// publishes a new one.
type hookMysql struct {
	*netMysql
	onSet  func()
	onRead func()
}

func (m *hookMysql) IsSuperReadOnly(ctx context.Context) (bool, error) {
	if m.onRead != nil {
		m.onRead()
	}
	return m.netMysql.IsSuperReadOnly(ctx)
}

func (m *hookMysql) SetSuperReadOnly(ctx context.Context) error {
	if m.onSet != nil {
		m.onSet()
	}
	return m.netMysql.SetSuperReadOnly(ctx)
}

// hookKiller runs onKill inside the kill.
type hookKiller struct {
	*procTable
	onKill func()
	onScan func()
}

func (k *hookKiller) MySQLDRunning() (bool, error) {
	if k.onScan != nil {
		k.onScan()
	}
	return k.procTable.MySQLDRunning()
}

func (k *hookKiller) KillMySQLDProcesses() ([]MySQLDProcess, error) {
	if k.onKill != nil {
		k.onKill()
	}
	return k.procTable.KillMySQLDProcesses()
}

// A proving operation started under one publication and completing after a
// newer one was learned does not answer the newer token (review 4, item 3):
// the state holds, the token waits for a re-confirmation under the current
// publication, which the watchdog makes at once.
func TestAProofOvertakenByANewPublicationIsReconfirmed(t *testing.T) {
	republish := func(fm *FencingMonitor, clk *clock.FakeClock) {
		// D1 withdrawn (the operator restored writes), then D2 published,
		// both learned while the operation runs.
		fm.applyOperatorAnswer(fm.nextViewSeq(), *activeIs("iad"), clk.Now(), false)
		fm.applyOperatorAnswer(fm.nextViewSeq(), *demoteIad("t2"), clk.Now(), false)
	}
	t.Run("watchdog fence write", func(t *testing.T) {
		clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
		db := &hookMysql{netMysql: &netMysql{}}
		fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, nil)
		fm.SeedStartupGrace(clk.Now())
		fm.observeMySQL(false)
		fm.applyOperatorAnswer(fm.nextViewSeq(), *demoteIad("t1"), clk.Now(), false)
		db.onSet = func() { db.onSet = nil; republish(fm, clk) }

		fm.WatchdogCheck(context.Background())
		if !db.superReadOnly {
			t.Fatal("the watchdog did not fence")
		}
		if r := fm.Report(); r.Fence.State != FenceStateFenced || r.DemoteToken != "" {
			t.Fatalf("report %+v: a write begun under t1 answers t2", r)
		}
		select {
		case <-fm.wdWake:
		default:
			t.Fatal("the watchdog was not woken to re-confirm")
		}
		fm.WatchdogCheck(context.Background()) // re-confirms super_read_only
		if r := fm.Report(); r.DemoteToken != "t2" {
			t.Fatalf("report %+v after the re-confirmation: want token t2", r)
		}
	})
	t.Run("kill", func(t *testing.T) {
		rig := newFenceRig(t)
		killer := &hookKiller{procTable: &procTable{procs: []MySQLDProcess{{PID: 1, StartTime: 1}}}}
		rig.fm.WithKiller(killer)
		rig.fm.observeMySQL(false)
		rig.db.down = true
		rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), *demoteIad("t1"), rig.clk.Now(), false)
		killer.onKill = func() { killer.onKill = nil; republish(rig.fm, rig.clk) }

		rig.fm.WatchdogCheck(context.Background()) // the write fails; it kills
		if r := rig.fm.Report(); r.Fence.State != FenceStateKilled || r.DemoteToken != "" {
			t.Fatalf("report %+v: a kill begun under t1 answers t2", r)
		}
		rig.fm.WatchdogCheck(context.Background()) // re-confirms by a /proc scan
		if r := rig.fm.Report(); r.Fence.State != FenceStateKilled || r.DemoteToken != "t2" {
			t.Fatalf("report %+v after the re-confirmation: want killed with t2", r)
		}
		if killer.killCount() != 1 {
			t.Fatalf("kills %d, want 1 (nothing runs any more)", killer.killCount())
		}
	})
}

// The operator watch sends its extra requests only to an operator whose
// latest answer spoke protocol 3 (review 5, item 6): a protocol 2 operator
// counts any request as served, which starts its shorter deadline.
func TestOperatorWatchFollowsTheOperatorsProtocol(t *testing.T) {
	rig := newFenceRig(t)
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocolLease})
	rig.tick()
	rig.fm.noteProbeFailed(errors.New("refused"))
	asked := func() bool {
		before := rig.queries()
		rig.watch()
		return rig.queries() > before
	}
	if asked() {
		t.Fatal("the watch asked a protocol 2 operator")
	}
	rig.setOperator(activeIs("iad")) // the operator is upgraded
	rig.tick()
	rig.fm.noteProbeFailed(errors.New("refused"))
	if !asked() {
		t.Fatal("the watch did not ask a protocol 3 operator")
	}
	// The watch's own answer says protocol 2 (a rollback): it stops.
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Protocol: FenceProtocolLease})
	asked()
	if asked() {
		t.Fatal("the watch kept asking after a protocol 2 answer")
	}
}

// The startup request's answer tells the monitor the operator's protocol
// before its first tick.
func TestStartupAnswerSeedsTheOperatorProtocol(t *testing.T) {
	op := fakeOperatorAnswer(ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocol, Accepted: true})
	defer op.Close()
	cfg := safetyNetConfig(op.Listener.Addr().String(), "iad")
	srv := NewServer(&mockMysqlQuerier{connectable: true}, ":0", testLogger())
	clk := clock.NewFakeClock(time.Now())
	fm := newTopologyFencingMonitor(&netMysql{}, clk, &TopologyCache{}, nil)
	srv.SetFencing(fm)
	srv.RunSafetyNet(context.Background(), cfg)
	fm.mu.Lock()
	defer fm.mu.Unlock()
	if fm.operatorProtocol != FenceProtocol {
		t.Fatalf("operator protocol %d after the startup answer, want %d", fm.operatorProtocol, FenceProtocol)
	}
}

func fakeOperatorAnswer(a ActiveSiteAnswer) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(a)
	}))
}

// A proving operation's state is dated from the operation's start, not its
// completion (review 5, item 4): an operation that straddles a publication
// must not pass the operator's timestamp rule either.
func TestProofsAreDatedFromTheOperationStart(t *testing.T) {
	const took = 2 * time.Second
	ageAtLeast := func(t *testing.T, fm *FencingMonitor, state FenceState) {
		t.Helper()
		r := fm.Report()
		if r.Fence.State != state || r.Fence.AgeMs < took.Milliseconds() {
			t.Fatalf("report %+v: want %s dated from the operation's start (age >= %s)", r.Fence, state, took)
		}
	}
	t.Run("watchdog fence write", func(t *testing.T) {
		clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
		db := &hookMysql{netMysql: &netMysql{}}
		fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, nil)
		fm.SeedStartupGrace(clk.Now())
		fm.observeMySQL(false)
		fm.applyOperatorAnswer(fm.nextViewSeq(), *demoteIad("t1"), clk.Now(), false)
		db.onSet = func() { clk.Advance(took) }
		fm.WatchdogCheck(context.Background())
		ageAtLeast(t, fm, FenceStateFenced)
	})
	t.Run("reconfirm read", func(t *testing.T) {
		clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
		db := &hookMysql{netMysql: &netMysql{readOnly: true, superReadOnly: true}}
		fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, nil)
		fm.SeedStartupGrace(clk.Now())
		fm.noteFenceState(FenceStateFenced, fm.proofStart())
		fm.applyOperatorAnswer(fm.nextViewSeq(), *demoteIad("t1"), clk.Now(), false)
		db.onRead = func() { clk.Advance(took) }
		fm.WatchdogCheck(context.Background())
		ageAtLeast(t, fm, FenceStateFenced)
		if fm.Report().DemoteToken != "t1" {
			t.Fatal("the re-confirmation did not answer t1")
		}
	})
	t.Run("kill", func(t *testing.T) {
		rig := newFenceRig(t)
		killer := &hookKiller{procTable: &procTable{procs: []MySQLDProcess{{PID: 1, StartTime: 1}}}}
		rig.fm.WithKiller(killer)
		rig.fm.observeMySQL(false)
		rig.db.down = true
		rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), *demoteIad("t1"), rig.clk.Now(), false)
		killer.onKill = func() { rig.clk.Advance(took) }
		rig.fm.WatchdogCheck(context.Background())
		ageAtLeast(t, rig.fm, FenceStateKilled)
	})
	t.Run("termination scan", func(t *testing.T) {
		rig := newFenceRig(t)
		killer := &hookKiller{procTable: &procTable{}}
		rig.fm.WithKiller(killer)
		rig.fm.BeginTermination()
		killer.onScan = func() { rig.clk.Advance(took) }
		rig.fm.terminationStep()
		killer.onScan = nil
		r := rig.fm.Report()
		if !r.Terminating || r.Fence.State != FenceStateAbsent || r.Fence.AgeMs < took.Milliseconds() {
			t.Fatalf("report %+v: want absent dated from the scan's start", r)
		}
	})
}

// A probe that began before a fence failure was recorded must not backdate
// that failure (review 6, item 1): the operator ignores a failure it reads
// as older than its publication. Only a proving observation is dated from
// the probe's start.
func TestAProbeDoesNotBackdateAFailedFence(t *testing.T) {
	rig := newFenceRig(t)
	probeStart := rig.clk.Now()
	rig.clk.Advance(3 * time.Second)
	rig.fm.noteFenceState(FenceStateFailed, proofStamp{}) // the watchdog, meanwhile
	rig.clk.Advance(time.Second)
	rig.fm.observeMySQLAt(false, probeStart) // the probe answers writable
	if r := rig.fm.Report().Fence; r.State != FenceStateFailed || r.AgeMs != 1000 {
		t.Fatalf("fence %+v: want failed, dated at the failure (1s ago)", r)
	}

	// A writable answer (no proof) is dated when it answered.
	rig = newFenceRig(t)
	probeStart = rig.clk.Now()
	rig.clk.Advance(2 * time.Second)
	rig.fm.observeMySQLAt(false, probeStart)
	if r := rig.fm.Report().Fence; r.State != FenceStateWritable || r.AgeMs != 0 {
		t.Fatalf("fence %+v: want writable dated at the answer", r)
	}

	// A read-only answer that keeps a fence (a proof) is dated from the
	// probe's start.
	rig.fm.noteFenceState(FenceStateFenced, rig.fm.proofStart())
	probeStart = rig.clk.Now()
	rig.clk.Advance(2 * time.Second)
	rig.fm.observeMySQLAt(true, probeStart)
	if r := rig.fm.Report().Fence; r.State != FenceStateFenced || r.AgeMs != 2000 {
		t.Fatalf("fence %+v: want fenced dated from the probe's start", r)
	}
}

// The protocol that gates the operator watch follows request order (review
// 6, item 2): a delayed answer to an earlier request, from before the
// operator was rolled back to protocol 2, cannot re-enable the watch.
func TestADelayedProtocol3AnswerDoesNotReenableTheWatch(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	op := &gatedOperator{answer: *activeIs("pdx"), gate: make(chan struct{}), received: make(chan struct{})}
	var mu sync.Mutex
	watchRequests := 0
	fm := newTopologyFencingMonitor(&netMysql{readOnly: true}, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			watchRequests++
			mu.Unlock()
			return op.handle(r)
		}},
		{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})},
	})
	fm.SeedStartupGrace(clk.Now())
	fm.noteOperatorProtocol(0, FenceProtocol)
	fm.noteProbeFailed(errors.New("refused"))

	done := make(chan struct{})
	go func() {
		defer close(done)
		fm.checkActiveSite(context.Background()) // the tick: answered protocol 3, late
	}()
	<-op.received
	op.set(ActiveSiteAnswer{ActiveSite: "pdx", Protocol: FenceProtocolLease}) // rolled back
	fm.OperatorWatchCheck(context.Background())
	close(op.gate)
	<-done

	fm.mu.Lock()
	p := fm.operatorProtocol
	fm.mu.Unlock()
	if p != FenceProtocolLease {
		t.Fatalf("operator protocol %d: the delayed protocol 3 answer overwrote the newer protocol 2 one", p)
	}
	mu.Lock()
	before := watchRequests
	mu.Unlock()
	fm.OperatorWatchCheck(context.Background())
	mu.Lock()
	after := watchRequests
	mu.Unlock()
	if after != before {
		t.Fatal("the watch asked a protocol 2 operator")
	}
}

// hookLister runs onList after a /proc scan listed its processes and before
// the result reaches the monitor: a kill lands while the scan is in flight.
type hookLister struct {
	*procTable
	onList func()
}

func (h *hookLister) MySQLDProcesses() ([]MySQLDProcess, error) {
	procs, err := h.procTable.MySQLDProcesses()
	if f := h.onList; f != nil {
		h.onList = nil
		f()
	}
	return procs, err
}

func (h *hookLister) MySQLDRunning() (bool, error) {
	procs, err := h.MySQLDProcesses()
	return len(procs) > 0, err
}

// A scan that judged a restarted mysqld against the kill under D1 must not
// commit its result after the watchdog killed that mysqld under D2 (review
// 6, item 3): it would clear D2's proof and suppress kills under D2.
func TestAStaleScanDoesNotOverwriteANewerKill(t *testing.T) {
	rig := newFenceRig(t)
	procs := &hookLister{procTable: &procTable{procs: []MySQLDProcess{{PID: 100, StartTime: 5000}}}}
	rig.fm.WithKiller(procs)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable primary
	// mysqld hangs (accepts, answers nothing): a refused connection is not
	// killed (TestWatchdogSparesABootingMySQLDThatRefusesTheFence).
	rig.db.down, rig.db.downErr = true, errMysqlDown
	rig.setOperator(demoteIad("t1"))
	rig.tick()
	rig.fm.WatchdogCheck(context.Background()) // kill under D1
	procs.set(MySQLDProcess{PID: 100, StartTime: 9000})
	rig.tick() // a restarted mysqld: not killed again, report unknown

	procs.onList = func() {
		// While the scan is in flight: D2 is learned and the watchdog kills
		// the restarted mysqld under it.
		rig.fm.applyOperatorAnswer(rig.fm.nextViewSeq(), *demoteIad("t2"), rig.clk.Now(), false)
		rig.fm.WatchdogCheck(context.Background())
	}
	rig.fm.recheckGone()
	if procs.killCount() != 2 {
		t.Fatalf("kills %d, want the kill under D2", procs.killCount())
	}
	r := rig.fm.Report()
	if r.Fence.State != FenceStateKilled || r.DemoteToken != "t2" {
		t.Fatalf("report %+v: the stale scan overwrote the kill under D2", r)
	}
	rig.fm.mu.Lock()
	suppressed := rig.fm.restartedAfterKill
	rig.fm.mu.Unlock()
	if suppressed {
		t.Fatal("the stale scan suppressed kills under D2")
	}
}
