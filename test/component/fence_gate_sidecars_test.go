package component

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Fence protocol 3 end to end (review O7): real sidecar FencingMonitors,
// with pod names and a process table standing in for /proc, talk over HTTP
// to the operator's /active-site handler, whose answers come from the real
// TopologyManager. The sidecars are driven step by step (Check,
// OperatorWatchCheck, WatchdogCheck, BeginTermination) on the operator's
// fake clock.

// fakeMySQLD is one pod's MySQL as its sidecar sees it (sidecar.Fencer).
type fakeMySQLD struct {
	mu            sync.Mutex
	readOnly      bool
	superReadOnly bool
	// down: the server is not running (connection refused). hung: it does
	// not answer (every probe and write runs out of time).
	down bool
	hung bool
}

var errRefused = errors.New("dial tcp 127.0.0.1:3306: connect: connection refused")

func (m *fakeMySQLD) state() error {
	switch {
	case m.hung:
		return fmt.Errorf("query: %w", context.DeadlineExceeded)
	case m.down:
		return errRefused
	}
	return nil
}

func (m *fakeMySQLD) IsReadOnly(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.state(); err != nil {
		return false, err
	}
	return m.readOnly, nil
}

func (m *fakeMySQLD) IsSuperReadOnly(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.state(); err != nil {
		return false, err
	}
	return m.superReadOnly, nil
}

func (m *fakeMySQLD) SetSuperReadOnly(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.state(); err != nil {
		return err
	}
	m.readOnly, m.superReadOnly = true, true
	return nil
}

func (m *fakeMySQLD) KillConnections(context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return 0, m.state()
}

// fakeProcs is the pod's process table (sidecar.MySQLDKiller,
// MySQLDProcessChecker and MySQLDProcessLister).
type fakeProcs struct {
	mu      sync.Mutex
	running []sidecar.MySQLDProcess
	kills   int
	// onKill runs when mysqld is killed (the server goes down).
	onKill func()
}

func (p *fakeProcs) exit() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.running = nil
}

func (p *fakeProcs) killCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.kills
}

func (p *fakeProcs) MySQLDProcesses() ([]sidecar.MySQLDProcess, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]sidecar.MySQLDProcess(nil), p.running...), nil
}

func (p *fakeProcs) KillMySQLDProcesses() ([]sidecar.MySQLDProcess, error) {
	p.mu.Lock()
	killed := p.running
	p.running = nil
	if len(killed) > 0 {
		p.kills++
	}
	onKill := p.onKill
	p.mu.Unlock()
	if len(killed) > 0 && onKill != nil {
		onKill()
	}
	return killed, nil
}

func (p *fakeProcs) KillMySQLD() (int, error) {
	killed, err := p.KillMySQLDProcesses()
	return len(killed), err
}

func (p *fakeProcs) MySQLDRunning() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.running) > 0, nil
}

// podSidecar is one pod: its MySQL, its processes and its sidecar.
type podSidecar struct {
	pod   string
	db    *fakeMySQLD
	procs *fakeProcs
	fm    *sidecar.FencingMonitor
}

func (p *podSidecar) terminated() bool {
	select {
	case <-p.fm.TerminationDone():
		return true
	default:
		return false
	}
}

// sidecarGate is the operator harness with its /active-site handler served
// over HTTP and one sidecar per site.
type sidecarGate struct {
	*testHarness
	srv  *httptest.Server
	dc1  *podSidecar
	dc2  *podSidecar
	acks map[string]int
	mu   sync.Mutex
}

func newSidecarGate(t *testing.T) *sidecarGate {
	t.Helper()
	g := &sidecarGate{testHarness: newFenceGateHarness(t), acks: make(map[string]int)}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("/active-site", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var report *sidecar.SidecarReport
		if rep, ok := sidecar.ParseSidecarReport(q); ok {
			report = &rep
		}
		answer := g.tm.SidecarActiveSite(report)
		answer.Namespace, answer.Group = q.Get("namespace"), q.Get("group")
		if answer.AckTerminated != "" {
			g.mu.Lock()
			g.acks[answer.AckTerminated]++
			g.mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	})
	g.srv = httptest.NewServer(mux)
	t.Cleanup(g.srv.Close)
	g.dc1 = g.newPod(t, "dc1", "mysql-lion-dc1-a", false)
	g.dc2 = g.newPod(t, "dc2", "mysql-lion-dc2-a", true)
	// The sidecars learn the topology and run long enough answered that
	// none of them can have attested the operator down in a publication's
	// window (the operator's pod census is complete).
	for i := 0; i < 3; i++ {
		g.checkAll()
		g.tick()
	}
	return g
}

func (g *sidecarGate) newPod(t *testing.T, site, pod string, readOnly bool) *podSidecar {
	t.Helper()
	p := g.newPodProcess(t, site, pod, readOnly)
	p.fm.SetRunningSinceForSim(g.clock.Now().Add(-time.Hour))
	return p
}

// newPodProcess is a pod whose sidecar process starts now.
func (g *sidecarGate) newPodProcess(t *testing.T, site, pod string, readOnly bool) *podSidecar {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})).With("site", site)
	p := &podSidecar{
		pod:   pod,
		db:    &fakeMySQLD{readOnly: readOnly},
		procs: &fakeProcs{running: []sidecar.MySQLDProcess{{PID: 100, StartTime: 7}}},
	}
	p.procs.onKill = func() {
		p.db.mu.Lock()
		p.db.down, p.db.hung = true, false
		p.db.mu.Unlock()
	}
	addr := strings.TrimPrefix(g.srv.URL, "http://")
	p.fm = sidecar.NewFencingMonitorFull(p.db, addr, nil, gateTiming.CheckInterval, gateTiming.LeaseTimeout,
		logger, g.clock, &http.Client{Timeout: 2 * time.Second}).
		WithTopology(site, "default", "lion", &sidecar.TopologyCache{}).
		WithPod(pod).
		WithKiller(p.procs)
	p.fm.SeedStartupGrace(g.clock.Now())
	return p
}

// checkAll runs one monitor tick and one watchdog check of every sidecar.
func (g *sidecarGate) checkAll() {
	ctx := context.Background()
	for _, p := range []*podSidecar{g.dc1, g.dc2} {
		p.fm.Check(ctx)
		p.fm.WatchdogCheck(ctx)
	}
}

// watchAll runs one operator watch round and one watchdog check of every
// sidecar (the 1s loops).
func (g *sidecarGate) watchAll() {
	ctx := context.Background()
	for _, p := range []*podSidecar{g.dc1, g.dc2} {
		p.fm.OperatorWatchCheck(ctx)
		p.fm.WatchdogCheck(ctx)
	}
}

// (1) The old primary's pod is deleted: mysqld exits on SIGTERM, the
// sidecar reports it gone during its termination, the operator
// acknowledges, and the failover follows detection.
func TestFenceGateSidecars_DeletedPodFailsOverAtDetection(t *testing.T) {
	g := newSidecarGate(t)
	g.dc1.fm.BeginTermination()
	g.dc1.procs.exit()
	g.dc1.db.mu.Lock()
	g.dc1.db.down = true
	g.dc1.db.mu.Unlock()
	g.dc1MySQL.setError(errDown)
	for i := 0; i < 5 && !g.dc1.terminated(); i++ {
		g.watchAll()
		g.clock.Advance(time.Second)
	}
	if !g.dc1.terminated() {
		t.Fatal("dc1's sidecar did not end its termination")
	}
	g.mu.Lock()
	acked := g.acks[g.dc1.pod]
	g.mu.Unlock()
	if acked == 0 {
		t.Fatal("the operator never acknowledged dc1's termination")
	}
	start := g.clock.Now()
	for i := 0; i < 5 && !g.dc2Granted(); i++ {
		g.tick()
		g.watchAll()
	}
	if !g.dc2Granted() {
		t.Fatal("dc2 not promoted within the failure threshold")
	}
	if took := g.clock.Now().Sub(start); took > 4*2*time.Second {
		t.Errorf("the failover took %s after the termination, more than detection", took)
	}
}

// (2) The old primary's mysqld hangs: the operator's probe fails and it
// publishes the demotion, the sidecar's operator watch learns it with its
// token, the watchdog kills the mysqld whose probe ran out of time without
// a fence write, the sidecar reports it killed with the token, and that
// report wakes the failover.
func TestFenceGateSidecars_HungMySQLDKilledAndWokenPromotion(t *testing.T) {
	g := newSidecarGate(t)
	g.dc1.db.mu.Lock()
	g.dc1.db.hung = true
	g.dc1.db.mu.Unlock()
	g.dc1MySQL.setError(errDown)
	// The sidecar's own probe times out.
	g.checkAll()
	for i := 0; i < 5 && g.demoted().Demote == ""; i++ {
		g.tick()
	}
	if g.demoted().Demote != "dc1" {
		t.Fatal("no demotion of dc1 published")
	}
	if g.dc2Granted() {
		t.Fatal("dc2 promoted before dc1's fence was proven")
	}
	ctx := context.Background()
	woke := false
	for i := 0; i < 6 && !woke; i++ {
		g.dc1.fm.OperatorWatchCheck(ctx)
		g.dc1.fm.WatchdogCheck(ctx)
		g.dc1.fm.OperatorWatchCheck(ctx)
		woke = g.tm.ServeFenceWakeForSim(ctx)
		if !woke {
			g.clock.Advance(time.Second)
		}
	}
	if g.dc1.procs.killCount() != 1 {
		t.Fatalf("dc1's mysqld killed %d times, want once", g.dc1.procs.killCount())
	}
	if !woke {
		t.Fatal("the sidecar's report of the kill did not wake the failover")
	}
	if !g.dc2Granted() {
		t.Fatal("dc2 not promoted by the woken decision")
	}
}

// (3) Only the sidecar container restarts (a liveness failure) on a
// healthy primary: SIGTERM reaches the sidecar while mysqld keeps running
// and answering. Nothing is killed, nothing proves dc1's fence, and the
// operator keeps dc1 as the primary.
func TestFenceGateSidecars_SidecarOnlyRestartKillsNothing(t *testing.T) {
	g := newSidecarGate(t)
	g.dc1.fm.BeginTermination()
	for i := 0; i < 25 && !g.dc1.terminated(); i++ {
		g.watchAll()
		if r := g.dc1.fm.Report(); r.Terminating && (r.Fence.State == sidecar.FenceStateAbsent || r.Fence.State == sidecar.FenceStateKilled) {
			t.Fatalf("report %+v claims mysqld stopped while it runs", r)
		}
		g.clock.Advance(time.Second)
		if i%2 == 1 {
			g.tick()
		}
		if i%5 == 4 {
			g.checkAll()
		}
	}
	if n := g.dc1.procs.killCount(); n != 0 {
		t.Fatalf("a healthy primary's mysqld was killed %d times on a sidecar-only restart", n)
	}
	g.mu.Lock()
	acked := g.acks[g.dc1.pod]
	g.mu.Unlock()
	if acked != 0 {
		t.Fatal("the operator acknowledged a termination of a pod whose mysqld runs")
	}
	g.dc1.db.mu.Lock()
	fenced := g.dc1.db.readOnly
	g.dc1.db.mu.Unlock()
	if fenced {
		t.Fatal("dc1's MySQL was fenced on a sidecar-only restart")
	}
	if got := g.tm.Status().ActiveSite; got != "dc1" {
		t.Fatalf("active site %q, want dc1", got)
	}
	if g.dc2Granted() {
		t.Fatal("dc2 promoted")
	}
}

// Review round 3: the peer site's pod was replaced shortly before the old
// primary's pod is deleted (a rollout, or the cascade after an earlier
// failover). The replaced peer pod reported its termination, and the new
// one's requests have all been answered since its process started, so
// neither may have told the old primary that the operator is down: the
// failover still takes the pod proof at detection, not the lease.
func TestFenceGateSidecars_PeerPodRestartedJustBefore(t *testing.T) {
	g := newSidecarGate(t)
	// dc2's pod is deleted: its mysqld (read-only) exits, its sidecar
	// reports that once and ends.
	old := g.dc2
	old.fm.BeginTermination()
	old.procs.exit()
	old.db.mu.Lock()
	old.db.down = true
	old.db.mu.Unlock()
	for i := 0; i < 5 && !old.terminated(); i++ {
		old.fm.OperatorWatchCheck(context.Background())
		g.clock.Advance(time.Second)
	}
	if !old.terminated() {
		t.Fatal("the replaced dc2 pod's sidecar did not end its termination")
	}
	// Its replacement starts and runs for 10s before dc1's pod goes.
	g.dc2 = g.newPodProcess(t, "dc2", "mysql-lion-dc2-b", true)
	for i := 0; i < 2; i++ {
		g.checkAll()
		g.clock.Advance(5 * time.Second)
	}
	if r := g.dc2.fm.Report(); !r.ReachableSinceStart {
		t.Fatalf("the new dc2 sidecar's report %+v is not reachable since its start", r)
	}

	g.dc1.fm.BeginTermination()
	g.dc1.procs.exit()
	g.dc1.db.mu.Lock()
	g.dc1.db.down = true
	g.dc1.db.mu.Unlock()
	g.dc1MySQL.setError(errDown)
	for i := 0; i < 5 && !g.dc1.terminated(); i++ {
		g.watchAll()
		g.clock.Advance(time.Second)
	}
	start := g.clock.Now()
	for i := 0; i < 5 && !g.dc2Granted(); i++ {
		g.tick()
		g.watchAll()
	}
	if !g.dc2Granted() {
		t.Fatal("dc2 not promoted within the failure threshold: the gate waited for the lease")
	}
	if took := g.clock.Now().Sub(start); took > 4*2*time.Second {
		t.Errorf("the failover took %s after the termination, more than detection", took)
	}
}
