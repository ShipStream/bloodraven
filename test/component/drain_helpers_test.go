package component

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/dst"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// Helpers of the post-fence drain tests (app_session_drain_test.go): mock
// checkers whose server has a session list (testutil.FakeAppSessions), for
// the recovery drain and the planned failover's Draining phase.

// drainSessionFor wraps a pinned mock session so its cohort drain runs on
// app. The pass first checks the pinned connection, so it fails while the
// server is down or once it is not the server pinned.
func drainSessionFor(inner mysql.Session, app *testutil.FakeAppSessions) mysql.Session {
	return testutil.DrainSession{Session: inner, Sessions: app, Check: func(ctx context.Context) error {
		_, err := inner.CheckReadOnly(ctx)
		return err
	}}
}

// drainMySQL is a mockMySQL with a session list: its pinned sessions drain
// it, and the kill-everything pass and the count run on it too.
type drainMySQL struct {
	*mockMySQL
	app *testutil.FakeAppSessions
}

func (d drainMySQL) PinSession(ctx context.Context) (mysql.Session, error) {
	inner, err := d.mockMySQL.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return drainSessionFor(inner, d.app), nil
}

func (d drainMySQL) KillAppConnections(ctx context.Context) (int, error) {
	if _, err := d.mockMySQL.KillAppConnections(ctx); err != nil {
		return 0, err
	}
	return d.app.KillAppConnections(ctx)
}

func (d drainMySQL) CountAppConnections(ctx context.Context) (int, error) {
	return d.app.CountAppConnections(ctx)
}

// drainUUIDMySQL is drainMySQL over the planned harness's mockWithUUID,
// which keeps the pooled ReadGTIDSnapshot the grant probe asserts for.
type drainUUIDMySQL struct {
	mockWithUUID
	app *testutil.FakeAppSessions
}

func (d drainUUIDMySQL) PinSession(ctx context.Context) (mysql.Session, error) {
	inner, err := d.mockMySQL.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return drainSessionFor(inner, d.app), nil
}

func (d drainUUIDMySQL) KillAppConnections(ctx context.Context) (int, error) {
	if _, err := d.mockMySQL.KillAppConnections(ctx); err != nil {
		return 0, err
	}
	return d.app.KillAppConnections(ctx)
}

func (d drainUUIDMySQL) CountAppConnections(ctx context.Context) (int, error) {
	return d.app.CountAppConnections(ctx)
}

// drainHarness is the recovery harness (newRecoveryHarness) over drain
// checkers, with the operator's log captured.
type drainHarness struct {
	*testHarness
	logs  *syncBuffer
	since int
}

const drainPollInterval = 2 * time.Second

// newDrainRecoveryHarness builds a two-site manager with recovery enabled
// (replication credentials) and spec.connectionDrainTimeout drainTimeout.
// dc1 has the session list app; dc2 is a plain mock.
func newDrainRecoveryHarness(t *testing.T, dc1 *mockMySQL, app *testutil.FakeAppSessions, dc2 *mockMySQL, drainTimeout time.Duration) *drainHarness {
	t.Helper()
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	h := newTestHarnessWithMySQL(t, dc1, dc2)
	h.tm.Stop()
	h.logger = logger
	cfg := controller.TopologyConfig{
		Name:                   "lion",
		Sites:                  defaultTwoSiteConfig(),
		PollInterval:           int64(drainPollInterval),
		FailureThreshold:       3,
		RecoveryThreshold:      2,
		FailoverCooldown:       0,
		ConnectionDrainTimeout: int64(drainTimeout),
	}
	h.hub = platform.NewHub(logger)
	h.tm = controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{drainMySQL{dc1, app}, dc2},
		controller.NewFailoverController(logger), nil, nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "replpass"},
		h.tainter, h.hub, h.dns, logger, h.clock)
	return &drainHarness{testHarness: h, logs: logs}
}

// failOverFromDC1 establishes dc1 as the primary, loses it and promotes
// dc2, as the recovery tests do; no time passes on the clock.
func (h *drainHarness) failOverFromDC1(t *testing.T) {
	t.Helper()
	h.pollN(2)
	h.dc1MySQL.setError(errDown)
	h.pollN(3)
	if h.dc2MySQL.isReadOnly() {
		t.Fatal("setup: dc2 was not promoted")
	}
	h.pollN(2)
}

// returnDC1ReadOnly brings dc1 back fenced with the cluster's history and
// marks the log.
func (h *drainHarness) returnDC1ReadOnly(gtid string) {
	h.mark()
	h.dc1MySQL.setError(nil)
	h.dc1MySQL.setReadOnly(true)
	h.dc1MySQL.mu.Lock()
	h.dc1MySQL.gtidExecuted = gtid
	h.dc1MySQL.mu.Unlock()
}

// mark starts the log window pollUntil and logLines read: lines logged
// before it (the setup's own recovery of dc2, say) are not looked at.
func (h *drainHarness) mark() { h.since = len(h.logs.String()) }

// pollUntil advances the clock one poll interval and polls, at most max
// times, until a line of dc1 holding msg is logged after the mark. It
// returns the number of polls (max+1 when no such line appeared).
func (h *drainHarness) pollUntil(msg string, max int) int {
	for i := 1; i <= max; i++ {
		h.clock.Advance(drainPollInterval)
		h.pollN(1)
		if len(h.logLines(msg)) > 0 {
			return i
		}
	}
	return max + 1
}

// logLines returns the lines about dc1 logged after the mark that contain
// msg.
func (h *drainHarness) logLines(msg string) []string {
	var out []string
	for _, l := range strings.Split(h.logs.String()[h.since:], "\n") {
		if strings.Contains(l, msg) && strings.Contains(l, "=dc1") {
			out = append(out, l)
		}
	}
	return out
}

// useSourceSessions rebuilds the planned harness's process with the
// source (dc1) on a session list, as newProcess does: a new registry,
// facade, engine and manager.
func (h *pfHarness) useSourceSessions(app *testutil.FakeAppSessions) {
	if h.reg != nil {
		h.reg.cancel()
	}
	h.reg = newPFRegistry(h.nn)
	h.facade = controller.NewPlannedFailoverTopology(h.reg)
	h.eng = controller.NewPlannedFailoverEngine(h.store, h.facade, h.sink, h.clk, controller.SimHooks{})
	h.eng.SetRunIDSourceForSim(func() string { h.runSeq++; return fmt.Sprintf("drain-run-%d", h.runSeq) })
	checkers := []mysql.Checker{drainUUIDMySQL{withServerUUID(h.src, h.src.serverUUID), app}, withServerUUID(h.tgt, h.tgt.serverUUID)}
	tm := controller.NewTopologyManagerWithClock(h.cfg, checkers, h.fc, h.uc, nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"},
		newMockTainter(), platform.NewHub(h.logger), h.dns, h.logger, h.clk)
	tm.SetSleepForTest(func(time.Duration) {})
	obj := h.store.Object()
	rec := controller.NewAnnotationFailoverStateRecorderWithClock(dst.NewPlannedStoreClient(h.store, func() bool { return h.stateDenied }), nil, h.nn, h.clk)
	tm.RestoreFailoverStateForSim(obj, rec)
	tm.RestorePlannedFailoverStateForSim(obj)
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		if h.tm != tm {
			return
		}
		tm.MarkStatusWriteResult(h.store.MergeSnapshot(snap))
	}
	controller.WireRegisteredManager(tm, h.wiring(h.reg.slot))
	h.reg.mu.Lock()
	h.reg.current = tm
	h.reg.retiring = nil
	h.reg.mu.Unlock()
	h.tm = tm
	for range 3 {
		h.tick()
	}
}
