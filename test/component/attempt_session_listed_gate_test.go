package component

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// gatedAttemptProcess is attemptProcessCooldown for three sites with the
// emergency failover's fence gate on (warm: its coverage started an hour
// ago).
func gatedAttemptProcess(t *testing.T, name string, clk *clock.FakeClock, store *attemptMemStore, rec controller.FailoverStateRecorder,
	cooldown time.Duration, sites ...mysql.Checker) *controller.TopologyManager {
	t.Helper()
	return gatedAttemptProcessTiming(t, name, clk, store, rec, cooldown, gateTiming, true, sites...)
}

// gatedAttemptProcessTiming is gatedAttemptProcess with the sidecars'
// timing, and a cold gate (its coverage starts now, as a new process's
// does) unless warm.
func gatedAttemptProcessTiming(t *testing.T, name string, clk *clock.FakeClock, store *attemptMemStore, rec controller.FailoverStateRecorder,
	cooldown time.Duration, timing sidecar.FenceTiming, warm bool, sites ...mysql.Checker) *controller.TopologyManager {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: attemptLogLevel})).With("process", name)
	siteCfg := append(defaultTwoSiteConfig(), controller.SiteTopologyConfig{
		Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3", Role: state.SiteRolePrimaryCandidate,
		TaintSelector: taintSelector("dc3"), Host: "mysql-lion-dc3.default.svc.cluster.local",
	})
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             siteCfg,
		PollInterval:      int64(time.Second),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		FailoverCooldown:  int64(cooldown),
		SidecarFence:      timing,
	}
	tm := controller.NewTopologyManagerWithClock(cfg, sites, controller.NewFailoverControllerWithClock(logger, clk),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	if warm {
		tm.SetFenceGateCoverageForTest(clk.Now().Add(-time.Hour))
	}
	tm.SetFailoverStateRecorder(rec)
	tm.SetAttemptStore(store, name)
	if err := tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatalf("%s: restore the attempt markers: %v", name, err)
	}
	return tm
}

// replicaSidecarAsks is one /active-site request of a running replica's
// sidecar: its server read-only and fenced, in the operator's contact for
// an hour.
func replicaSidecarAsks(tm *controller.TopologyManager, site, pod string) sidecar.ActiveSiteAnswer {
	return tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site:           site,
		Protocol:       sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(),
		Fence:          sidecar.FenceReport{State: sidecar.FenceStateFenced},
		Pod:            pod,
	})
}

// candidateSidecarDB is the candidate's MySQL as its sidecar sees it
// (sidecar.Fencer and sidecar.PromotionSessionEnder): its flags, and the
// promotion sessions its end KILLs. A session whose evaluated clear
// stalls stays listed after the KILL (attemptMySQL.installing), so the end
// fails and the sidecar kills mysqld.
type candidateSidecarDB struct {
	m    *attemptMySQL
	ends int
}

func (d *candidateSidecarDB) IsReadOnly(context.Context) (bool, error) { return d.m.isReadOnly(), nil }
func (d *candidateSidecarDB) IsSuperReadOnly(context.Context) (bool, error) {
	return d.m.isSuperReadOnly(), nil
}

func (d *candidateSidecarDB) FenceSuperReadOnly(ctx context.Context, mode mysql.FenceMode) (mysql.FenceOutcome, error) {
	return mysql.RunFence(ctx, sidecarFenceSession{
		readOnly:      d.IsReadOnly,
		superReadOnly: d.IsSuperReadOnly,
		raise:         d.raise,
	}, mode)
}

// raise sets super_read_only on the local server: the sidecar reaches it
// whether or not the operator does.
func (d *candidateSidecarDB) raise(context.Context) error {
	d.m.mockMySQL.mu.Lock()
	d.m.mockMySQL.readOnly, d.m.mockMySQL.superReadOnly = true, true
	d.m.mockMySQL.mu.Unlock()
	return nil
}

func (d *candidateSidecarDB) KillConnections(context.Context) (int, error) { return 0, nil }

func (d *candidateSidecarDB) EndPromotionSessions(context.Context) (mysql.PromotionSessionsEnded, error) {
	d.m.mu.Lock()
	defer d.m.mu.Unlock()
	d.ends++
	var ids []uint64
	stuck := false
	for id := range d.m.installing {
		if d.m.listed[id] {
			ids = append(ids, id)
			d.m.installing[id] = true
			stuck = true
		}
	}
	if stuck {
		return mysql.PromotionSessionsEnded{IDs: ids}, mysql.ErrPromotionSessionsListed
	}
	return mysql.PromotionSessionsEnded{IDs: ids}, nil
}

// operatorTransport answers the sidecar's /active-site requests from a
// manager in process (nil: the operator is unreachable).
type operatorTransport struct {
	mu sync.Mutex
	tm *controller.TopologyManager
}

func (o *operatorTransport) set(tm *controller.TopologyManager) {
	o.mu.Lock()
	o.tm = tm
	o.mu.Unlock()
}

func (o *operatorTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	o.mu.Lock()
	tm := o.tm
	o.mu.Unlock()
	if tm == nil || r.URL.Path != "/active-site" {
		return nil, errors.New("connection refused")
	}
	var report *sidecar.SidecarReport
	if rep, ok := sidecar.ParseSidecarReport(r.URL.Query()); ok {
		report = &rep
	}
	answer := tm.SidecarActiveSite(report)
	body, err := json.Marshal(answer)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
}

// [fix round 5, codex F1] Three sites, a 120s sidecar lease and a 30s
// failover cooldown. Leader A promotes dc2 (X), whose read_only clear the
// server evaluates in time and stalls on; X's sidecar has just heard an
// accepted answer naming no active site, and has no fence reason. A dies
// and X is cut off from every operator at that moment. Leader B, a new
// process, restores the marker, cannot reach X, and fails over to dc3
// (Y), demoting X; its gate proves X by X's lease, counted from the
// demotion, with Y's sidecar as witness. At 100s the stalled clear
// installs, before X's lease has run out. Before the fix X's sidecar,
// seeing its server turn writable, rearmed and ran a new lease from that
// read, so X stayed writable well past the moment B granted Y writes.
// Now the rearm runs the lease from the last operator answer, so X's
// sidecar fences at that answer's lease, before the gate's bound.
func TestEmergencyAttempt_LateInstallOutlivesNoLease(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	const (
		lease    = 120 * time.Second
		interval = 5 * time.Second
		cooldown = 30 * time.Second
	)
	timing := sidecar.NewFenceTiming(lease, interval, 2)
	pods := map[string]string{"dc1": "mysql-lion-dc1-a", "dc2": "mysql-lion-dc2-a", "dc3": "mysql-lion-dc3-a"}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: pods["dc1"]}, attemptUUIDdc1)
	x := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: pods["dc2"]}, attemptUUIDdc2)
	// Y lags while A picks: A promotes X.
	y := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-9", hostname: pods["dc3"]},
		"33333333-3333-3333-3333-333333333333")
	for _, m := range []*attemptMySQL{dc1, x, y} {
		m.now = clk.Now
	}
	ctx := context.Background()

	a := gatedAttemptProcessTiming(t, "leader-a", clk, store, rec, cooldown, timing, true, dc1, x, y)
	op := &operatorTransport{}
	op.set(a)
	db := &candidateSidecarDB{m: x}
	procs := &fakeProcs{running: []sidecar.MySQLDProcess{{PID: 100, StartTime: 7}}}
	procs.onKill = x.restart
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: attemptLogLevel})).With("site", "dc2")
	fm := sidecar.NewFencingMonitorFull(db, "operator:9443", nil, timing.CheckInterval, timing.LeaseTimeout,
		logger, clk, &http.Client{Transport: op}).
		WithTopology("dc2", "default", "lion", &sidecar.TopologyCache{}).
		WithPod(pods["dc2"]).
		WithKiller(procs)
	fm.SeedStartupGrace(clk.Now())
	for i := 0; i < 3; i++ {
		replicaSidecarAsks(a, "dc3", pods["dc3"])
		fm.Check(ctx)
		fm.WatchdogCheck(ctx)
		a.Poll(ctx)
		clk.Advance(time.Second)
	}
	if got := a.Status().ActiveSite; got != "dc1" {
		t.Fatalf("setup: active site %q, want dc1", got)
	}
	x.mu.Lock()
	x.holdRO, x.evaluate = true, true
	x.mu.Unlock()
	dc1.setError(errDown)

	// A fails over to X. X's sidecar asks A before each poll, so the last
	// answer it hears is the one served just before the poll that stalls.
	var mu sync.Mutex
	stop := false
	lastAnswer := clk.Now()
	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		for i := 0; i < 400; i++ {
			mu.Lock()
			s := stop
			mu.Unlock()
			if s {
				return
			}
			replicaSidecarAsks(a, "dc3", pods["dc3"])
			fm.Check(ctx)
			fm.WatchdogCheck(ctx)
			mu.Lock()
			lastAnswer = clk.Now()
			mu.Unlock()
			a.Poll(ctx)
			clk.Advance(time.Second)
		}
	}()
	var heldID uint64
	select {
	case heldID = <-x.held:
	case <-aDone:
		t.Fatal("setup: A never promoted dc2")
	}
	// A dies, and X is cut off from every operator.
	mu.Lock()
	stop = true
	heardAt := lastAnswer
	mu.Unlock()
	op.set(nil)
	x.setError(errDown)
	t.Cleanup(func() {
		select {
		case <-x.release:
		default:
			close(x.release)
		}
		<-aDone
	})
	if !x.isReadOnly() || x.isSuperReadOnly() {
		t.Fatal("setup: dc2 is not at read_only=1, super_read_only=0 with its read_only clear held")
	}
	if fm.IsFenced() {
		t.Fatal("setup: dc2's sidecar already fenced before contact was lost")
	}
	// Y's applier catches up.
	y.mockMySQL.mu.Lock()
	y.mockMySQL.gtidExecuted = "uuid1:1-10"
	y.mockMySQL.mu.Unlock()

	b := gatedAttemptProcessTiming(t, "leader-b", clk, store, rec, cooldown, timing, false, dc1, x, y)
	installAt := heardAt.Add(100 * time.Second)
	installed := false
	demotedX := false
	for i := 0; i < 400 && y.isReadOnly(); i++ {
		if !installed && !clk.Now().Before(installAt) {
			// The stalled statement installs the value it evaluated, and
			// its session ends.
			x.mu.Lock()
			delete(x.installing, heldID)
			delete(x.listed, heldID)
			if x.roApplied == nil {
				x.roApplied = map[uint64]bool{}
			}
			x.roApplied[heldID] = true
			x.mu.Unlock()
			x.mockMySQL.mu.Lock()
			x.mockMySQL.readOnly = false
			x.mockMySQL.mu.Unlock()
			installed = true
		}
		fm.Check(ctx)
		fm.WatchdogCheck(ctx)
		replicaSidecarAsks(b, "dc3", pods["dc3"])
		b.Poll(ctx)
		if ans, _ := b.AnswerActiveSite(nil); !demotedX {
			_, demotedX = ans.DemotionOf("dc2")
		}
		if !x.isReadOnly() && !y.isReadOnly() {
			t.Fatalf("at %s after dc2's last operator answer, dc2 (the stalled clear installed at %s) and dc3 (granted by B) are both writable",
				clk.Now().Sub(heardAt), installAt.Sub(heardAt))
		}
		clk.Advance(time.Second)
	}
	if !installed {
		t.Fatal("setup: B granted dc3 before the stalled clear installed on dc2")
	}
	if !demotedX {
		t.Fatal("setup: B never demoted dc2")
	}
	if y.isReadOnly() {
		t.Fatal("B never granted dc3 writes")
	}
	if !x.isReadOnly() {
		t.Fatal("dc2 is writable beside dc3")
	}
}
