package sidecar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/clock"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// The sidecar's fences and a running InnoDB master key rotation: SET
// GLOBAL super_read_only = ON waits for the global read lock behind the
// rotation and stalls the replica's applier behind it. A read-only server
// that rotates is therefore not sent the fence (it takes no writes), and a
// writable one is sent it with a 2s lock wait, after which the watchdog
// kills mysqld. The fence is never dropped: it is raised once the rotation
// ends.

// errLockWait is the server's answer to a fence write that waited
// lock_wait_timeout behind a rotation.
var errLockWait = &mysqldriver.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"}

// rotationLogs routes fm's logs to a buffer.
func rotationLogs(fm *FencingMonitor) *syncBuffer {
	buf := &syncBuffer{}
	fm.logger = slog.New(slog.NewTextHandler(buf, nil))
	return buf
}

const (
	logFenceDeferred = "SELF-FENCING: deferred behind a master key rotation on a read-only server"
	logNetDeferred   = "safety net: master key rotation running; super_read_only deferred"
	logWatchdogSet   = "SELF-FENCING: watchdog setting super_read_only=ON"
)

// The watchdog's required fence on a server it last saw writable, which
// now reads read_only=ON and rotates, sends nothing and kills nothing: the
// server takes no writes. Nothing is dropped: once the rotation has ended
// and the server is writable again, the fence rules fence it.
func TestWatchdogDefersTheFenceBehindARotationOnAReadOnlyServer(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable, observed

	rig.db.readOnly = true
	rig.db.rotations = []uint64{42}
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if rig.db.sets != 0 || rig.db.superReadOnly {
		t.Fatalf("sets=%d superReadOnly=%v: a fence write was sent to a read-only server behind a rotation", rig.db.sets, rig.db.superReadOnly)
	}
	if killer.calls != 0 {
		t.Fatalf("mysqld killed %d times; a read-only server that rotates takes no writes", killer.calls)
	}
	if rig.fm.IsFenced() {
		t.Fatal("a deferred fence was reported as a self-fence")
	}
	if got := rig.fm.Report().Fence.State; got == FenceStateFenced {
		t.Fatalf("report: fence state %q while deferred", got)
	}
	if !rig.fm.RotationInFlight() {
		t.Error("RotationInFlight is false while the fence is deferred behind a rotation")
	}

	rig.db.rotations = nil
	rig.db.readOnly = false
	rig.setOperator(activeIs("pdx"))
	rig.tick()
	if !rig.db.superReadOnly || !rig.fm.IsFenced() {
		t.Fatalf("superReadOnly=%v fenced=%v: the server, writable after the rotation, was not fenced", rig.db.superReadOnly, rig.fm.IsFenced())
	}
	if rig.fm.RotationInFlight() {
		t.Error("RotationInFlight stayed true after the fence landed")
	}
	if killer.calls != 0 {
		t.Errorf("mysqld killed %d times", killer.calls)
	}
}

// A writable server that rotates is always sent the fence. The write gives
// up at the server's lock wait, the server is still writable, so the
// watchdog kills mysqld: a rotation never keeps a writable server
// unfenced past the fence budget.
func TestWatchdogKillsAWritableServerWhoseFenceTimesOutBehindARotation(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable, observed

	rig.db.rotations = []uint64{42}
	rig.db.setErr = errLockWait
	rig.setOperator(&ActiveSiteAnswer{Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocol})
	rig.tick()
	rig.fm.WatchdogCheck(context.Background())
	if rig.db.sets == 0 {
		t.Fatal("no fence write was sent to a writable server")
	}
	if killer.calls != 1 {
		t.Fatalf("killer called %d times, want 1: the fence timed out behind the rotation on a writable server", killer.calls)
	}
	if got := rig.fm.Report().Fence.State; got != FenceStateKilled {
		t.Errorf("report: fence state %q, want %q", got, FenceStateKilled)
	}
}

// A server read-only when the fence deferred and writable at the next
// check (someone lowered read_only meanwhile) takes the required write at
// once, rotation or not: a deferral never outlives the read-only state it
// rests on.
func TestWatchdogFencesAServerThatTurnsWritableDuringADeferral(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick() // writable, observed

	rig.db.readOnly = true
	rig.db.rotations = []uint64{42}
	rig.fm.topology.SetView(TopologySnapshot{ActiveSite: "pdx", Protocol: FenceProtocol, ObservedAt: rig.clk.Now()})
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if rig.db.sets != 0 {
		t.Fatalf("sets=%d before the server turned writable", rig.db.sets)
	}

	// read_only lowered while the rotation still runs: the fence rules
	// write at once, the write gives up behind the rotation, and mysqld is
	// killed.
	rig.db.readOnly = false
	rig.db.setErr = errLockWait
	rig.setOperator(activeIs("pdx"))
	rig.tick()
	if rig.db.sets != 1 {
		t.Fatalf("sets=%d: the writable server was not sent the fence", rig.db.sets)
	}
	if killer.calls != 1 {
		t.Fatalf("killer called %d times, want 1", killer.calls)
	}
}

// A demotion of this site does not turn a deferral into a kill: the server
// is read-only and the fence is owed until the rotation ends.
func TestWatchdogDefersUnderADemotionOfAReadOnlyRotatingServer(t *testing.T) {
	rig := newFenceRig(t)
	killer := &recordingKiller{n: 1}
	rig.fm.WithKiller(killer)
	logs := rotationLogs(rig.fm)
	rig.db.readOnly = true
	rig.db.rotations = []uint64{42}
	rig.setOperator(&ActiveSiteAnswer{ActiveSite: "pdx", Demotes: []Demotion{{Site: "iad"}}, Protocol: FenceProtocol})
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	for range 5 {
		rig.clk.Advance(time.Second)
		rig.fm.WatchdogCheck(context.Background())
	}
	if rig.db.sets != 0 || killer.calls != 0 {
		t.Fatalf("sets=%d kills=%d under a demotion of a read-only rotating server", rig.db.sets, killer.calls)
	}
	if got := logs.count(logFenceDeferred); got != 1 {
		t.Errorf("deferral logged %d times over 5 watchdog checks, want once per rotation", got)
	}
	if got := logs.count(logWatchdogSet); got > 1 {
		t.Errorf("the watchdog's attempt was logged %d times while it deferred, want at most once", got)
	}
	if got := rig.fm.RotationHold(); got != rotationHoldDemoted {
		t.Errorf("RotationHold = %q, want %q", got, rotationHoldDemoted)
	}
	rig.db.rotations = nil
	rig.clk.Advance(time.Second)
	rig.fm.WatchdogCheck(context.Background())
	if !rig.db.superReadOnly {
		t.Fatal("the fence was not raised after the rotation")
	}
}

// When the fence's PROCESSLIST read fails the required fence is sent
// anyway: an unknown rotation is never a reason to leave a server
// unfenced.
func TestRequiredFenceIsSentWhenTheRotationProbeFails(t *testing.T) {
	m := &netMysql{readOnly: true}
	probeErr := &mysqldriver.MySQLError{Number: 1227, Message: "Access denied; you need (at least one of) the PROCESS privilege(s)"}
	out, err := fenceVia(context.Background(), internalmysql.FenceRequired,
		func(context.Context) (internalmysql.FenceState, error) { return internalmysql.FenceState{}, probeErr },
		m.rawSet, m.IsSuperReadOnly)
	if err != nil || !out.Fenced() || m.sets != 1 {
		t.Fatalf("required fence with a failed probe: %+v, %v (sets=%d); want it sent and raised", out, err, m.sets)
	}
	m = &netMysql{readOnly: true}
	out, _ = fenceVia(context.Background(), internalmysql.FencePrecautionary,
		func(context.Context) (internalmysql.FenceState, error) { return internalmysql.FenceState{}, probeErr },
		m.rawSet, m.IsSuperReadOnly)
	if out.Kind != internalmysql.FenceProbeFailed || m.sets != 0 {
		t.Fatalf("precautionary fence with a failed probe: %+v (sets=%d); want nothing sent, retried", out, m.sets)
	}
}

// The deferred safety net does not send its fence to a read-only server
// that rotates, stays armed, logs the deferral once, and raises the fence
// on the first tick after the rotation.
func TestSafetyNetDefersBehindARotationThenRaises(t *testing.T) {
	m := &netMysql{readOnly: true, rotations: []uint64{42}}
	fm, clk := newSafetyNetMonitor(m, nil)
	logs := rotationLogs(fm)
	fm.ArmSafetyNet()

	for range 3 {
		fm.Check(context.Background())
		clk.Advance(5 * time.Second)
	}
	if m.sets != 0 {
		t.Fatalf("sets=%d: the safety net wrote behind a rotation", m.sets)
	}
	if !fm.SafetyNetPending() {
		t.Fatal("the deferral settled the safety net; the fence would never be raised")
	}
	if got := logs.count(logNetDeferred); got != 1 {
		t.Errorf("safety-net deferral logged %d times, want once", got)
	}
	if fm.IsFenced() {
		t.Error("a deferred safety net was reported as a self-fence")
	}

	m.rotations = nil
	fm.Check(context.Background())
	if m.sets != 1 || !m.superReadOnly || fm.SafetyNetPending() {
		t.Fatalf("sets=%d superReadOnly=%v pending=%v after the rotation", m.sets, m.superReadOnly, fm.SafetyNetPending())
	}
}

// The safety net confirmed active while deferred settles without a write.
func TestSafetyNetDeferralSettlesWhenTheOperatorConfirmsTheSite(t *testing.T) {
	m := &netMysql{readOnly: true, rotations: []uint64{42}}
	fm, _ := newSafetyNetMonitor(m, site("iad"))
	fm.ArmSafetyNetDeferred(internalmysql.FenceOutcome{Kind: internalmysql.FenceDeferredRotation, RotationSessions: []uint64{42}})
	fm.Check(context.Background())
	if m.sets != 0 || fm.SafetyNetPending() {
		t.Fatalf("sets=%d pending=%v; the confirmed active site was fenced or left pending", m.sets, fm.SafetyNetPending())
	}
}

// ArmSafetyNetDeferred arms the net without a kill: the server it was
// handed reads read_only=ON.
func TestArmSafetyNetDeferredArmsNoKill(t *testing.T) {
	m := &netMysql{readOnly: true, rotations: []uint64{42}}
	fm, _ := newSafetyNetMonitor(m, nil)
	logs := rotationLogs(fm)
	fm.ArmSafetyNetDeferred(internalmysql.FenceOutcome{Kind: internalmysql.FenceDeferredRotation, RotationSessions: []uint64{42}})
	fm.mu.Lock()
	pending, killArmed := fm.safetyNetPending, fm.killArmed
	fm.mu.Unlock()
	if !pending || killArmed {
		t.Fatalf("pending=%v killArmed=%v, want armed without a kill", pending, killArmed)
	}
	if !fm.RotationInFlight() {
		t.Error("RotationInFlight is false after a startup deferral")
	}
	fm.Check(context.Background())
	if got := logs.count(logNetDeferred); got != 0 {
		t.Errorf("the monitor logged the deferral the startup net already logged (%d times)", got)
	}
}

// Without the startup grace the lease is due at once: a writable server
// whose startup fence did not land is fenced by the lease rule on the
// first check with the operator unreachable, not a lease later.
func TestWithheldStartupGraceFencesAWritableServerAtOnce(t *testing.T) {
	for _, withheld := range []bool{false, true} {
		t.Run(map[bool]string{false: "grace", true: "withheld"}[withheld], func(t *testing.T) {
			m := &netMysql{}
			clk := clock.NewFakeClock(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
			down := func(*http.Request) (*http.Response, error) { return nil, errors.New("unreachable") }
			fm := newTopologyFencingMonitor(m, clk, &TopologyCache{}, []routingRoute{
				{"/active-site", down}, {"/peer/ping", down}, {"/peer/active-site", down},
			})
			if withheld {
				fm.WithholdStartupGrace()
			}
			fm.SeedStartupGrace(clk.Now())
			clk.Advance(time.Second)
			fm.Check(context.Background())
			if withheld != m.superReadOnly {
				t.Fatalf("withheld=%v: superReadOnly=%v one second after start", withheld, m.superReadOnly)
			}
		})
	}
}

// The startup safety net withholds the grace whenever its fence did not
// land on a server it cannot show read-only: one read writable, or one it
// could not read for any reason but a refused connection (a booting
// mysqld boots read_only=ON). A failed rotation listing does not hide
// the flags that were read.
func TestRunSafetyNetWithholdsGraceOnlyForAnUnfencedWritableServer(t *testing.T) {
	refused := fmt.Errorf("dial tcp 127.0.0.1:3306: %w", syscall.ECONNREFUSED)
	listing := errors.New("list running master key rotations: Error 3699: Timeout exceeded in regular expression match")
	cases := []struct {
		name         string
		mock         *rotatingQuerier
		wantWithheld bool
		wantDeferred bool
	}{
		{"writable, fence landed", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{}}, false, false},
		{"writable, fence failed", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{setReadOnlyErr: errMysqlDown}}, true, false},
		{"writable, rotating, fence timed out", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{setReadOnlyErr: errLockWait}, rotations: []uint64{42}}, true, false},
		{"writable, rotations unknown, fence failed", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{setReadOnlyErr: errLockWait}, listErr: listing}, true, false},
		{"read-only, rotating", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{readOnly: true}, rotations: []uint64{42}}, false, true},
		{"read-only, rotations unknown", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{readOnly: true}, listErr: listing}, false, false},
		{"mysqld hung", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{readOnlyErr: errMysqlDown, setReadOnlyErr: errMysqlDown}}, true, false},
		{"mysqld booting", &rotatingQuerier{mockMysqlQuerier: &mockMysqlQuerier{readOnlyErr: refused, setReadOnlyErr: refused}}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			op := fakeOperator("site1", http.StatusOK)
			defer op.Close()
			srv := NewServer(tc.mock, ":0", testLogger())
			srv.RunSafetyNet(context.Background(), safetyNetConfig(op.Listener.Addr().String(), "site2"))
			if got := srv.StartupGraceWithheld(); got != tc.wantWithheld {
				t.Errorf("StartupGraceWithheld = %v, want %v", got, tc.wantWithheld)
			}
			if got, _ := srv.SafetyNetDeferred(); got != tc.wantDeferred {
				t.Errorf("SafetyNetDeferred = %v, want %v", got, tc.wantDeferred)
			}
			// A read-only server whose fence did not land and was not
			// deferred is handed off without a kill (F8).
			if got, want := srv.SafetyNetReadOnly(), tc.mock.readOnly && !tc.wantDeferred; got != want {
				t.Errorf("SafetyNetReadOnly = %v, want %v", got, want)
			}
			if tc.wantDeferred && tc.mock.setReadOnlyCalled {
				t.Error("the startup fence was sent to a read-only server behind a rotation")
			}
			if tc.mock.listErr != nil && tc.mock.readOnly && tc.mock.setReadOnlyCalled {
				t.Error("the startup fence was sent to a read-only server whose rotations it could not list")
			}
			if tc.mock.listErr != nil && !tc.mock.readOnly && !tc.mock.setReadOnlyCalled {
				t.Error("no startup fence was sent to a writable server whose rotations could not be listed")
			}
		})
	}
	t.Run("identity not configured", func(t *testing.T) {
		srv := NewServer(&mockMysqlQuerier{}, ":0", testLogger())
		srv.RunSafetyNet(context.Background(), &Config{})
		if srv.StartupGraceWithheld() {
			t.Error("the grace was withheld although the safety net did not run")
		}
	})
}

// /status reports a rotation in flight: one the keyring agent runs, or one
// a fence deferred behind.
func TestStatusReportsARotationInFlight(t *testing.T) {
	m := &netMysql{readOnly: true, rotations: []uint64{42}}
	fm, _ := newSafetyNetMonitor(m, nil)
	srv := NewServer(&mockMysqlQuerier{}, ":0", testLogger())
	srv.SetFencing(fm)
	status := func() StatusInfo {
		t.Helper()
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/status", nil))
		body := w.Body.String()
		if !strings.Contains(body, `"rotation_in_flight"`) {
			t.Fatalf("/status carries no rotation_in_flight: %s", body)
		}
		var st StatusInfo
		if err := json.Unmarshal([]byte(body), &st); err != nil {
			t.Fatal(err)
		}
		return st
	}
	if status().RotationInFlight {
		t.Fatal("rotation_in_flight before any rotation")
	}
	fm.BeginRotation()
	if !status().RotationInFlight {
		t.Fatal("rotation_in_flight false while the keyring agent rotates")
	}
	fm.EndRotation()
	if status().RotationInFlight {
		t.Fatal("rotation_in_flight still true after the agent's rotation ended")
	}
	fm.ArmSafetyNet()
	fm.Check(context.Background())
	if !status().RotationInFlight {
		t.Fatal("rotation_in_flight false while the safety net defers behind a rotation")
	}
}

// RotationHold names why a rotation must not start: an armed safety net, a
// fence rule, a self-fence. Nothing holds it on the confirmed active site.
func TestRotationHold(t *testing.T) {
	rig := newFenceRig(t)
	rig.setOperator(activeIs("iad"))
	rig.setPeer(&PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})
	rig.tick()
	if got := rig.fm.RotationHold(); got != "" {
		t.Fatalf("RotationHold on the confirmed active site = %q, want none", got)
	}
	rig.setOperator(activeIs("pdx"))
	rig.tick()
	if got := rig.fm.RotationHold(); got != rotationHoldSelfFenced {
		t.Fatalf("RotationHold after rule #1 fenced = %q, want %q", got, rotationHoldSelfFenced)
	}

	m := &netMysql{readOnly: true, superReadOnly: true}
	fm, _ := newSafetyNetMonitor(m, nil)
	fm.ArmSafetyNet()
	if got := fm.RotationHold(); got != rotationHoldSafetyNet {
		t.Fatalf("RotationHold with the safety net armed = %q, want %q", got, rotationHoldSafetyNet)
	}
}

// fakeFenceState is a FenceStateView with a fixed hold.
type fakeFenceState struct {
	hold         string
	begun, ended int
}

func (f *fakeFenceState) RotationHold() string { return f.hold }
func (f *fakeFenceState) BeginRotation()       { f.begun++ }
func (f *fakeFenceState) EndRotation()         { f.ended++ }

// The keyring agent's bootstrap rotation waits while the monitor holds
// rotations, logs the hold once, and runs once the hold lifts, bracketed
// for the monitor. The wait is not an attempt: no backoff follows it.
func TestKeyringAgent_BootstrapWaitsWhileAFenceIsOwed(t *testing.T) {
	f := primaryFixture(t, []byte("{\"version\":\"1.0\",\"elements\":[]}\n"))
	view := &fakeFenceState{hold: fenceReasonOperatorLost}
	f.agent.WithFenceState(view)
	logs := captureAgentLogs(f)

	f.agent.tick(context.Background())
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 0 {
		t.Fatalf("rotate calls = %d while a fence is owed, want 0", got)
	}
	if got := logs.count("keyring: master key rotation held while a fence is owed"); got != 1 {
		t.Errorf("hold logged %d times, want once", got)
	}
	if view.begun != 0 {
		t.Errorf("BeginRotation called %d times for a held rotation", view.begun)
	}

	view.hold = ""
	f.agent.tick(context.Background())
	if got := f.mysql.rotateCalls.Load(); got != 1 {
		t.Fatalf("rotate calls = %d once the hold lifted, want 1 (a held bootstrap is no attempt and owes no backoff)", got)
	}
	if view.begun != 1 || view.ended != 1 {
		t.Errorf("BeginRotation/EndRotation = %d/%d, want 1/1", view.begun, view.ended)
	}
}

// rotatingQuerier is mockMysqlQuerier with rotations its fence probe
// lists and a write that times out behind them.
type rotatingQuerier struct {
	*mockMysqlQuerier
	rotations []uint64
	// listErr fails the rotation listing after the flags were read.
	listErr error
}

func (m *rotatingQuerier) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	sro := func(context.Context) (bool, error) { return m.superReadOnly, nil }
	read := func(ctx context.Context) (internalmysql.FenceState, error) {
		ro, err := m.IsReadOnly(ctx)
		if err != nil {
			return internalmysql.FenceState{}, err
		}
		if m.listErr != nil {
			return internalmysql.FenceState{ReadOnly: ro, SuperReadOnly: m.superReadOnly, RotationsErr: m.listErr}, nil
		}
		return internalmysql.FenceState{ReadOnly: ro, SuperReadOnly: m.superReadOnly, Rotations: m.rotations}, nil
	}
	return fenceVia(ctx, mode, read, m.rawSet, sro)
}
