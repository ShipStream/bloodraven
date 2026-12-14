package sidecar

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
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
	return &ActiveSiteAnswer{Demote: "iad", DemoteToken: token, Protocol: FenceProtocol}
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
	if q["peer"][1] != "dfw:readOnly:5" {
		t.Errorf("a peer without a pod is not encoded as protocol 2: %q", q["peer"][1])
	}

	// A protocol 2 sidecar's request has none of the new parameters.
	old := url.Values{"namespace": {"ns"}, "group": {"fg"}, "site": {"iad"}, "protocol": {"2"},
		"reachableForMs": {"0"}, "fence": {"fenced"}, "fenceAgeMs": {"10"}, "peer": {"pdx:readOnly:1"}}
	got, ok = ParseSidecarReport(old)
	if !ok || got.Pod != "" || got.DemoteToken != "" || got.Terminating || got.Peers[0].Pod != "" {
		t.Fatalf("protocol 2 report: %+v (ok %v)", got, ok)
	}

	bad := ActiveSiteQuery("ns", "fg", &in)
	bad.Set("terminating", "yes")
	if _, ok := ParseSidecarReport(bad); ok {
		t.Error("a malformed terminating value parsed")
	}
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

// The operator watch runs only while the operator may need it: MySQL was
// last seen writable, its latest probe failed, this site is demoted, or the
// sidecar terminates.
func TestOperatorWatchRunsOnlyWhenNeeded(t *testing.T) {
	cases := []struct {
		name  string
		setup func(r *fenceRig)
		want  bool
	}{
		{"read-only replica", func(r *fenceRig) { r.fm.observeMySQL(true) }, false},
		{"nothing observed yet", func(*fenceRig) {}, false},
		{"writable primary", func(r *fenceRig) { r.fm.observeMySQL(false) }, true},
		{"probe failed", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.noteProbeFailed(errors.New("refused"))
		}, true},
		{"demoted", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.topology.SetView(TopologySnapshot{Demote: "iad", DemoteToken: "t1", ObservedAt: r.clk.Now()})
		}, true},
		{"another site demoted", func(r *fenceRig) {
			r.fm.observeMySQL(true)
			r.fm.topology.SetView(TopologySnapshot{Demote: "pdx", DemoteToken: "t1", ObservedAt: r.clk.Now()})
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
// this site.
func TestOperatorWatchLeavesTheTickAlone(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable primary; the operator answered
	rig.fm.operatorAnswered, rig.fm.operatorActiveSite, rig.fm.operatorDemote = true, "sentinel", "sentinel"
	rig.fm.mu.Lock()
	lastOK, reachable, since := rig.fm.lastBloodravenOK, rig.fm.operatorReachable, rig.fm.reachableSince
	rig.fm.mu.Unlock()
	view := rig.fm.topology.Snapshot()

	check := func(step string) {
		t.Helper()
		if rig.fm.operatorAnswered != true || rig.fm.operatorActiveSite != "sentinel" || rig.fm.operatorDemote != "sentinel" {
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
	if got := rig.fm.topology.Snapshot(); got.Demote != "iad" || got.DemoteToken != "t1" {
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
	if got := rig.fm.topology.Snapshot().DemoteToken; got != "t2" {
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
// erase the newer demotion.
func TestAnOlderTickAnswerCannotEraseANewerDemotion(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	db := &netMysql{}
	op := &gatedOperator{answer: *activeIs("iad"), gate: make(chan struct{}), received: make(chan struct{})}
	fm := newTopologyFencingMonitor(db, clk, &TopologyCache{}, []routingRoute{
		{"/active-site", op.handle},
		{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})},
	})
	fm.SeedStartupGrace(clk.Now())
	fm.observeMySQL(false)

	done := make(chan struct{})
	go func() {
		defer close(done)
		fm.Check(context.Background())
	}()
	<-op.received // the tick's request is in flight, answered "iad active"

	op.set(*demoteIad("t1"))
	fm.OperatorWatchCheck(context.Background())
	if got := fm.topology.Snapshot(); got.Demote != "iad" {
		t.Fatalf("the watch did not apply the demotion: %+v", got)
	}
	close(op.gate)
	<-done

	got := fm.topology.Snapshot()
	if got.Demote != "iad" || got.DemoteToken != "t1" {
		t.Fatalf("the tick's older answer erased the newer demotion: %+v", got)
	}
	if !db.superReadOnly {
		t.Error("the tick did not fence on the demotion the watch learned")
	}

	// The ordering is by request, whatever the cache holds: an answer to a
	// later request replaces it.
	if fm.applyOperatorAnswer(1, *activeIs("iad"), clk.Now(), false) {
		t.Error("an answer to the first request was applied after a later one")
	}
	if !fm.applyOperatorAnswer(fm.nextViewSeq(), *activeIs("iad"), clk.Now(), false) {
		t.Error("an answer to a later request was not applied")
	}
}

// rearm keeps a demotion of this site that carries a token, whoever applied
// it, and drops other views as before.
func TestRearmKeepsATokenedDemotion(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Demote: "iad", DemoteToken: "t1", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	rig.clk.Advance(time.Second)
	rig.fm.rearm()
	got := rig.fm.topology.Snapshot()
	if got.Demote != "iad" || got.DemoteToken != "t1" || !got.ObservedAt.Equal(rig.clk.Now()) {
		t.Fatalf("rearm dropped a tokened demotion: %+v", got)
	}

	rig.fm.topology.SetView(TopologySnapshot{Demote: "iad", Protocol: FenceProtocolLease, ObservedAt: rig.clk.Now()})
	rig.fm.operatorAnswered = false
	rig.fm.rearm()
	if got := rig.fm.topology.Snapshot(); got.Demote != "" || got.ActiveSite != "" {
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
	rig.fm.noteFenceState(FenceStateFenced) // fenced long before any demotion
	rig.tick()

	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demote: "iad", DemoteToken: "t1", Protocol: FenceProtocol})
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
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demote: "iad", DemoteToken: "t2", Protocol: FenceProtocol})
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
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demote: "iad", Protocol: FenceProtocolLease})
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
	rig.tick() // writable primary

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
// first and kills only if it does not land.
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
		{"refused and demoted", refused, false, true, 1, 1},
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
				rig.fm.topology.SetView(TopologySnapshot{Demote: "iad", DemoteToken: "t1", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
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
// the same demotion it is not killed again, and the report keeps the kill.
// One with the killed process's identity is a survivor and is not proof.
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
			if tc.wantState == FenceStateKilled {
				r := rig.fm.Report()
				if r.Fence.State != FenceStateKilled || r.DemoteToken != "t1" {
					t.Errorf("report %+v: want killed with token t1", r)
				}
			}
		})
	}
}
