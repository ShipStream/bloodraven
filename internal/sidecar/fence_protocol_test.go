package sidecar

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
)

func TestSidecarReportRoundTrip(t *testing.T) {
	in := SidecarReport{
		Site:           "iad",
		Protocol:       FenceProtocol,
		ReachableForMs: 12345,
		Fence:          FenceReport{State: FenceStateWritable, AgeMs: 7},
		Peers:          []PeerFenceReport{{Site: "pdx", Fence: FenceReport{State: FenceStateFenced, AgeMs: 300}}},
	}
	got, ok := ParseSidecarReport(ActiveSiteQuery("ns", "fg", &in))
	if !ok {
		t.Fatal("a well-formed report did not parse")
	}
	if !reflect.DeepEqual(got, in) {
		t.Fatalf("round trip: got %+v, want %+v", got, in)
	}

	if _, ok := ParseSidecarReport(ActiveSiteQuery("ns", "fg", nil)); ok {
		t.Error("a request without a site (a sidecar before protocol 2) parsed as a report")
	}
	for name, mutate := range map[string]func(url.Values){
		"unknown state":    func(q url.Values) { q.Set("fence", "maybe") },
		"negative age":     func(q url.Values) { q.Set("fenceAgeMs", "-1") },
		"bad reachability": func(q url.Values) { q.Set("reachableForMs", "x") },
		"bad peer":         func(q url.Values) { q.Set("peer", "pdx:fenced") },
		"bad peer state":   func(q url.Values) { q.Set("peer", "pdx:nope:1") },
	} {
		q := ActiveSiteQuery("ns", "fg", &in)
		mutate(q)
		if _, ok := ParseSidecarReport(q); ok {
			t.Errorf("%s: a malformed report parsed", name)
		}
	}
}

// fenceRig is a topology-aware monitor whose operator and peer answers a
// test sets per tick.
type fenceRig struct {
	mu sync.Mutex
	// operator is the /active-site answer; nil means unreachable.
	operator *ActiveSiteAnswer
	// peer is the /peer/ping answer; nil means unreachable.
	peer *PeerPing
	// operatorQueries are the /active-site query strings received.
	operatorQueries []url.Values

	fm  *FencingMonitor
	clk *clock.FakeClock
	db  *netMysql
}

func newFenceRig(t *testing.T) *fenceRig {
	t.Helper()
	rig := &fenceRig{
		clk: clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)),
		db:  &netMysql{},
	}
	active := func(r *http.Request) (*http.Response, error) {
		rig.mu.Lock()
		defer rig.mu.Unlock()
		rig.operatorQueries = append(rig.operatorQueries, r.URL.Query())
		if rig.operator == nil {
			return nil, errors.New("operator unreachable")
		}
		return jsonResponse(http.StatusOK, *rig.operator)(r)
	}
	ping := func(r *http.Request) (*http.Response, error) {
		rig.mu.Lock()
		defer rig.mu.Unlock()
		if rig.peer == nil {
			return nil, errors.New("peer unreachable")
		}
		return jsonResponse(http.StatusOK, *rig.peer)(r)
	}
	rig.fm = newTopologyFencingMonitor(rig.db, rig.clk, &TopologyCache{}, []routingRoute{
		{"/active-site", active},
		{"/peer/ping", ping},
		{"/peer/active-site", jsonResponse(http.StatusNoContent, nil)},
	})
	rig.fm.SeedStartupGrace(rig.clk.Now())
	return rig
}

func (r *fenceRig) setOperator(a *ActiveSiteAnswer) {
	r.mu.Lock()
	r.operator = a
	r.mu.Unlock()
}

func (r *fenceRig) setPeer(p *PeerPing) {
	r.mu.Lock()
	r.peer = p
	r.mu.Unlock()
}

// tick advances the clock by one check interval and runs one check.
func (r *fenceRig) tick() {
	r.clk.Advance(5 * time.Second)
	r.fm.Check(context.Background())
}

func activeIs(site string) *ActiveSiteAnswer {
	return &ActiveSiteAnswer{ActiveSite: site, Protocol: FenceProtocol, Accepted: true}
}

func peerView(activeSite, demote string, ageMs int64) *TopologySnapshot {
	return &TopologySnapshot{ActiveSite: activeSite, Demotes: demotionSet(demote, ""), Protocol: FenceProtocol, ObservedAt: time.Unix(0, 0), AgeMs: &ageMs}
}

// demotionSet is the demotion set of one site with token, or none when
// site is empty.
func demotionSet(site, token string) []Demotion {
	if site == "" {
		return nil
	}
	return []Demotion{{Site: site, Token: token}}
}

// isDemotion reports whether demotes is exactly the one member site with
// token.
func isDemotion(demotes []Demotion, site, token string) bool {
	return slices.Equal(demotes, []Demotion{{Site: site, Token: token}})
}

// demotedSite is the only member of a demotion set of at most one member,
// with its token.
func demotedSite(t testing.TB, demotes []Demotion) (site, token string) {
	t.Helper()
	switch len(demotes) {
	case 0:
		return "", ""
	case 1:
		return demotes[0].Site, demotes[0].Token
	}
	t.Fatalf("demotion set %+v has more than one member", demotes)
	return "", ""
}

// Issue #316: the primary loses the operator but keeps its peer, and the
// peer still reaches the operator. A reachable peer used to keep the lease
// quiet forever; the operator, which can reach the peer, may be promoting
// it. The primary must fence once its operator lease runs out.
func TestFencingOperatorLeaseIgnoresAReachablePeer(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	if rig.db.superReadOnly {
		t.Fatal("fenced while the operator answers")
	}

	rig.setOperator(nil)
	for range 3 { // 15s of the 20s lease
		rig.tick()
	}
	if rig.db.superReadOnly {
		t.Fatal("fenced inside the lease")
	}
	rig.tick() // 20s: not past it yet
	rig.tick() // 25s
	if !rig.db.superReadOnly {
		t.Fatal("the primary stayed writable past its operator lease because a peer that reaches the operator answered")
	}
	if !rig.fm.IsFenced() {
		t.Error("the fence is not recorded as this monitor's")
	}
}

// An operator outage is not a partition: every peer reports that it cannot
// reach the operator either, nothing can be promoted, and the primary keeps
// serving.
func TestFencingOperatorOutageAttestedByEveryPeerKeepsThePrimary(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()

	rig.setOperator(nil)
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: false})
	for range 20 {
		rig.tick()
		rig.fm.WatchdogCheck(context.Background())
	}
	if rig.db.superReadOnly {
		t.Fatal("fenced during an operator outage every peer attests")
	}

	// One missed peer answer does not end the attestation at once.
	rig.setPeer(nil)
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if rig.db.superReadOnly {
		t.Fatal("one missed peer answer fenced the primary during an operator outage")
	}

	// A peer that predates protocol 2 says nothing about the operator.
	legacy := newFenceRig(t)
	legacy.setOperator(nil)
	legacy.mu.Lock()
	legacy.peer = nil
	legacy.mu.Unlock()
	legacy.fm.peers[testPeerAddr].attestedAt = time.Time{}
	for range 5 {
		legacy.tick()
	}
	if !legacy.db.superReadOnly {
		t.Fatal("an unattested operator outage left the primary writable past its lease")
	}
}

// The demotion reaches the old primary through its peer: the operator
// fails over away from it and names no active site while it does.
func TestFencingRelayedDemotionFencesAtOnce(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()

	rig.setOperator(nil)
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true, View: peerView("", "iad", 100)})
	rig.tick()
	if !rig.db.superReadOnly {
		t.Fatal("the relayed demotion did not fence the old primary")
	}
	if got := rig.fm.Report().Fence.State; got != FenceStateFenced {
		t.Errorf("report: fence state %q, want %q", got, FenceStateFenced)
	}
}

// A direct answer that demotes this site fences it in the same tick.
func TestFencingDirectDemotionFences(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocol, Accepted: true})
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	if !rig.db.superReadOnly {
		t.Fatal("a direct demotion did not fence")
	}
}

// The peer relays the operator's word that this site is active: that
// renews the lease of a primary that only lost its own path to the
// operator, which the operator still reaches.
func TestFencingRelayedActiveViewRenewsTheLease(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(nil)
	for range 10 {
		rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true, View: peerView("iad", "", 500)})
		rig.tick()
	}
	if rig.db.superReadOnly {
		t.Fatal("fenced although the peer relays fresh operator answers naming this site active")
	}

	// A view from a peer that predates protocol 2 says nothing by not
	// demoting: no renewal.
	old := newFenceRig(t)
	old.setOperator(nil)
	for range 10 {
		v := peerView("iad", "", 500)
		v.Protocol = 0
		old.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true, View: v})
		old.tick()
	}
	if !old.db.superReadOnly {
		t.Fatal("a view without the protocol renewed the operator lease")
	}
}

// The safety net never clears super_read_only on a site the operator is
// demoting, though the answer still names it active.
func TestSafetyNet_StaysFencedWhileDemoted(t *testing.T) {
	rig := newFenceRig(t)
	rig.db.readOnly, rig.db.superReadOnly = true, true
	rig.fm.WithSafetyNet(rig.db).ArmSafetyNet()
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "iad", Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocol, Accepted: true})
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	if rig.db.clears != 0 || !rig.db.superReadOnly {
		t.Fatal("the safety net cleared super_read_only on a site the operator is demoting")
	}
}

type recordingKiller struct {
	n     int
	err   error
	calls int
}

func (k *recordingKiller) KillMySQLD() (int, error) {
	k.calls++
	return k.n, k.err
}

// Issue #318: mysqld hangs while it is the writable primary, and the
// operator fails over away from it. A SQL fence cannot land, and the
// statements clients queued would run the moment it resumes. The watchdog
// kills it, once, and the report proves it to the operator.
func TestWatchdogKillsAHungWritableMySQLThatMustFence(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer).WithSafetyNet(rig.db)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable, observed

	rig.db.down = true // hung: every call times out
	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocol, Accepted: true})
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if killer.calls != 1 {
		t.Fatalf("killer called %d times, want 1", killer.calls)
	}
	if got := rig.fm.Report().Fence.State; got != FenceStateKilled {
		t.Errorf("report: fence state %q, want %q", got, FenceStateKilled)
	}
	if !rig.fm.SafetyNetPending() {
		t.Error("the safety net is not armed for the restarted mysqld")
	}

	// Still down (restarting): no second kill.
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if killer.calls != 1 {
		t.Fatalf("a mysqld already killed was killed again (%d calls)", killer.calls)
	}
	if got := rig.fm.Report().Fence.State; got != FenceStateKilled {
		t.Errorf("report while still down: %q, want %q", got, FenceStateKilled)
	}

	// It restarts read-only; the safety net adds super_read_only.
	rig.db.down = false
	rig.db.readOnly = true
	rig.tick()
	if !rig.db.superReadOnly {
		t.Error("the restarted mysqld was not super-fenced")
	}
	if got := rig.fm.Report().Fence.State; got != FenceStateFenced {
		t.Errorf("report after restart: %q, want %q", got, FenceStateFenced)
	}
}

// A mysqld that was read-only when it hung is not killed: it cannot take
// writes when it resumes.
func TestWatchdogLeavesAHungReadOnlyMySQL(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.db.readOnly = true
	rig.setOperator(activeIs("pdx"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()

	rig.db.down = true
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if killer.calls != 0 {
		t.Fatal("a read-only mysqld was killed")
	}
}

// The watchdog does not wait for the monitor's next tick: once the lease
// has run out it fences within its own bound.
func TestWatchdogFencesOnLeaseExpiryBetweenTicks(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	rig.setOperator(nil)
	rig.tick() // last check: lease not out yet

	rig.clk.Advance(20 * time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly {
		t.Fatal("the watchdog did not fence after the lease ran out")
	}
}

// Without a killer, a required fence that does not land is reported as
// failed, which holds the operator's failover back.
func TestWatchdogReportsAFailedFenceWithoutAKiller(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	rig.db.down = true
	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocol, Accepted: true})
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if got := rig.fm.Report().Fence.State; got != FenceStateFailed {
		t.Fatalf("report: %q, want %q", got, FenceStateFailed)
	}
}

// The monitor reports its own fence and the latest one each peer reported,
// and how long its operator requests have all been answered.
func TestFencingReportsToTheOperator(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true,
		Fence: FenceReport{State: FenceStateReadOnly, AgeMs: 1000}})
	rig.tick()
	rig.tick()

	q := rig.operatorQueries[len(rig.operatorQueries)-1]
	r, ok := ParseSidecarReport(q)
	if !ok {
		t.Fatalf("the /active-site request carries no report: %v", q)
	}
	if r.Site != "iad" || r.Protocol != FenceProtocol {
		t.Errorf("report identity: %+v", r)
	}
	if r.Fence.State != FenceStateWritable {
		t.Errorf("own fence state %q, want %q", r.Fence.State, FenceStateWritable)
	}
	if len(r.Peers) != 1 || r.Peers[0].Site != "pdx" || r.Peers[0].Fence.State != FenceStateReadOnly {
		t.Errorf("peer reports: %+v", r.Peers)
	}
	if r.ReachableForMs < 10_000 {
		t.Errorf("reachableForMs %d, want at least the two ticks since start", r.ReachableForMs)
	}

	// A failed request ends the run; the next request reports 0.
	rig.setOperator(nil)
	rig.tick()
	rig.setOperator(activeIs("iad"))
	rig.tick()
	r, _ = ParseSidecarReport(rig.operatorQueries[len(rig.operatorQueries)-1])
	if r.ReachableForMs != 0 {
		t.Errorf("reachableForMs %d after a failed request, want 0", r.ReachableForMs)
	}
	if ping := rig.fm.PeerPing(); !ping.OperatorReachable {
		t.Error("PeerPing says the operator is unreachable after an answered request")
	}
}

func TestPeerPingRelaysADemotionWithoutAnActiveSite(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "pdx"}}, Protocol: FenceProtocol, Accepted: true})
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	ping := rig.fm.PeerPing()
	if ping.View == nil || !isDemotion(ping.View.Demotes, "pdx", "") || ping.View.AgeMs == nil {
		t.Fatalf("PeerPing view %+v: the demotion is not relayed with its age", ping.View)
	}
	body, _ := json.Marshal(ping)
	var back PeerPing
	if err := json.Unmarshal(body, &back); err != nil || back.Protocol != FenceProtocol {
		t.Fatalf("PeerPing does not round-trip: %v", err)
	}
}

func TestProcKillerSignalsOnlyMySQLD(t *testing.T) {
	root := t.TempDir()
	write := func(pid int, comm string) {
		dir := filepath.Join(root, strconv.Itoa(pid))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(comm+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(10, "mysqld")
	write(11, "bash")
	write(12, "mysqld_safe")
	write(13, "mysqld")
	write(os.Getpid(), "mysqld") // never itself
	if err := os.WriteFile(filepath.Join(root, "uptime"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var signalled []int
	k := &ProcKiller{Proc: root, signal: func(pid int) error {
		signalled = append(signalled, pid)
		if pid == 13 {
			return errProcessGone
		}
		return nil
	}}
	n, err := k.KillMySQLD()
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || !reflect.DeepEqual(signalled, []int{10, 13}) {
		t.Fatalf("killed %d, signalled %v; want 1 kill of pid 10 (13 had exited)", n, signalled)
	}

	k.signal = func(int) error { return errors.New("operation not permitted") }
	if n, err := k.KillMySQLD(); err == nil || n != 0 {
		t.Fatalf("a refused kill reported %d kills and error %v", n, err)
	}
}

func TestProcKillerRefusesAbsentWithoutSharedPIDNamespace(t *testing.T) {
	root := t.TempDir()
	// Only self PID exists — simulates an unshared PID namespace.
	dir := filepath.Join(root, strconv.Itoa(os.Getpid()))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "comm"), []byte("sidecar\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	k := &ProcKiller{Proc: root}
	if n, err := k.KillMySQLD(); err == nil || n != 0 {
		t.Fatalf("isolated /proc returned (%d, %v), want error instead of false absent", n, err)
	}
}

func TestWatchdogDisarmsAfterSuccessfulFence(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.observeMySQL(false)
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "other-site", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})

	rig.fm.WatchdogCheck(context.Background())
	rig.fm.mu.Lock()
	state := rig.fm.fenceState
	armed := rig.fm.lastSeenWritable || rig.fm.killArmed
	rig.fm.mu.Unlock()
	if state != FenceStateFenced {
		t.Fatalf("state = %s, want fenced", state)
	}
	if armed {
		t.Fatal("watchdog remained armed after noteFenceState(FenceStateFenced)")
	}
}

func TestWatchdogDemotionOverridesStaleReadOnlySample(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.fm.observeMySQL(true)
	rig.db.down = true
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: rig.fm.mySite, Demotes: []Demotion{{Site: rig.fm.mySite}}, Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})

	rig.fm.WatchdogCheck(context.Background())
	if killer.calls != 1 {
		t.Fatalf("killer calls = %d, want 1 when demoted after stale read-only sample", killer.calls)
	}
}

func TestRearmPreservesSameTickDemotion(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.operatorAnswered = true
	rig.fm.operatorDemotes = []Demotion{{Site: rig.fm.mySite}}
	rig.fm.rearm(0)
	if got, _ := demotedSite(t, rig.fm.topology.Snapshot().Demotes); got != rig.fm.mySite {
		t.Fatalf("rearm() cleared same-tick demotion: got %q, want %q", got, rig.fm.mySite)
	}
}

func TestArmSafetyNetBootingDoesNotArmKill(t *testing.T) {
	rig := newFenceRig(t)
	rig.fm.WithSafetyNet(rig.db).ArmSafetyNetBooting()
	rig.fm.mu.Lock()
	pending, killArmed := rig.fm.safetyNetPending, rig.fm.killArmed
	rig.fm.mu.Unlock()
	if !pending || killArmed {
		t.Fatalf("ArmSafetyNetBooting: pending=%v killArmed=%v, want true/false", pending, killArmed)
	}
}

func TestParseSidecarReportClampsOverflowAges(t *testing.T) {
	q := ActiveSiteQuery("ns", "grp", &SidecarReport{
		Site:           "dc1",
		Protocol:       FenceProtocol,
		ReachableForMs: 9223372036854775807,
		Fence:          FenceReport{State: FenceStateFenced, AgeMs: 9223372036854775807},
	})
	rep, ok := ParseSidecarReport(q)
	if !ok {
		t.Fatal("ParseSidecarReport rejected valid large int64 ms")
	}
	if time.Duration(rep.Fence.AgeMs)*time.Millisecond < 0 {
		t.Fatalf("clamped AgeMs still overflows time.Duration: %d", rep.Fence.AgeMs)
	}
}
