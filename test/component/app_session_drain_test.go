package component

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// The post-fence drains evict the sessions that were connected when the
// drain began and wait only for those (#392). Clients that reconnect to the
// fenced server, and the operator's and the sidecar's own pools, used to
// keep every kill pass non-empty, so old-primary recovery always ran its
// whole connectionDrainTimeout and a planned failover's write pause its
// whole drainTimeout.

const (
	drainRecoveredMsg = "no GTID divergence, auto-recovering"
	drainCompleteMsg  = "post-fence application connection drain complete"
	drainEvictedMsg   = "post-fence application connections evicted"
	drainRetryMsg     = "post-fence application connection drain retry failed"
	drainTimedOutMsg  = "post-fence application connection drain timed out"
	drainClusterGTID  = "uuid1:1-10"
)

// drainSessions is the old primary's server as #392 found it: one
// application session from before the fence whose client reconnects as
// soon as it is killed, the operator's own pool churning its connection
// every poll, and the sidecar's pool.
func drainSessions() (app *testutil.FakeAppSessions, preFence, operator, sidecar uint64) {
	app = testutil.NewFakeAppSessions("aaaaaaaa-0000-0000-0000-000000000001", "mysql-lion-dc1-0")
	preFence = app.AddReconnectingClient("app", "", false)
	operator = app.AddReconnectingClient("operator", mysql.ProgramNameOperator, true)
	sidecar = app.AddReconnectingClient("operator", mysql.ProgramNameSidecar, false)
	app.ConnectThread("system user", "Connect")
	app.ConnectThread("repl", "Binlog Dump GTID")
	app.SetReconnectAtOnce(true)
	return app, preFence, operator, sidecar
}

func newDrainRecovery(t *testing.T, app *testutil.FakeAppSessions) *drainHarness {
	t.Helper()
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: drainClusterGTID}
	dc2 := &mockMySQL{readOnly: true, gtidExecuted: drainClusterGTID}
	h := newDrainRecoveryHarness(t, dc1, app, dc2, 30*time.Second)
	h.failOverFromDC1(t)
	h.returnDC1ReadOnly(drainClusterGTID)
	return h
}

func TestRecoveryDrain_ReconnectingClientsDoNotHoldTheDrain(t *testing.T) {
	app, preFence, _, sidecar := drainSessions()
	h := newDrainRecovery(t, app)
	passesBefore := app.Passes()

	polls := h.pollUntil(drainRecoveredMsg, 20)
	if polls > 3 {
		t.Fatalf("old-primary recovery took %d polls (%s) to log %q, want at most 3; the drain waited for sessions newer than the fence:\n%s",
			polls, time.Duration(polls)*drainPollInterval, drainRecoveredMsg, strings.Join(h.logLines("post-fence"), "\n"))
	}
	if got := app.Killed(); !slices.Equal(got, []uint64{preFence}) {
		t.Fatalf("killed sessions %v, want only the pre-fence application session %d", got, preFence)
	}
	if lines := h.logLines(drainTimedOutMsg); len(lines) > 0 {
		t.Fatalf("the drain timed out: %v", lines)
	}
	complete := h.logLines(drainCompleteMsg)
	if len(complete) != 1 || !strings.Contains(complete[0], "reason="+mysql.DrainCohortGone) {
		t.Fatalf("drain complete lines = %v, want one with reason=%s", complete, mysql.DrainCohortGone)
	}
	evicted := h.logLines(drainEvictedMsg)
	if len(evicted) != 1 || !strings.Contains(evicted[0], "count=1") || !strings.Contains(evicted[0], "remaining=1") {
		t.Fatalf("evicted lines = %v, want one with count=1 remaining=1", evicted)
	}
	// The operator's pool churns its session every pass; Killed above
	// shows none of them was killed. The sidecar's keeps its one.
	if !app.Connected(sidecar) {
		t.Errorf("the sidecar's session %d was killed", sidecar)
	}
	if n := app.Passes() - passesBefore; n != 2 {
		t.Errorf("%d drain passes, want 2 (kill, then the cohort is gone)", n)
	}
	h.dc1MySQL.mu.Lock()
	replConfigured := h.dc1MySQL.replicationSourceSet && h.dc1MySQL.replicaStarted
	h.dc1MySQL.mu.Unlock()
	if !replConfigured {
		t.Error("dc1 was not configured as a replica after the drain")
	}
}

func TestRecoveryDrain_IdentityErrorDoesNotComplete(t *testing.T) {
	app, preFence, _, _ := drainSessions()
	h := newDrainRecovery(t, app)
	if polls := h.pollUntil(drainEvictedMsg, 1); polls != 1 {
		t.Fatalf("the first drain pass did not evict the pre-fence session:\n%s", h.logs.String())
	}
	// The pre-fence session ends, but the drain cannot read the server's
	// identity, so it cannot know the sessions it lists are the cohort's.
	app.End(preFence)
	app.SetIdentityErr(errors.New("read tcp 10.0.0.1:3306: i/o timeout"))
	for range 4 {
		h.clock.Advance(drainPollInterval)
		h.pollN(1)
	}
	if lines := h.logLines(drainCompleteMsg); len(lines) > 0 {
		t.Fatalf("the drain completed on passes that could not read the server's identity: %v", lines)
	}
	if lines := h.logLines(drainRecoveredMsg); len(lines) > 0 {
		t.Fatalf("recovery went on past a drain that never completed: %v", lines)
	}
	if lines := h.logLines(drainRetryMsg); len(lines) < 4 {
		t.Fatalf("retry failed lines = %d, want one per failed pass", len(lines))
	}
	app.SetIdentityErr(nil)
	if polls := h.pollUntil(drainRecoveredMsg, 2); polls > 2 {
		t.Fatalf("recovery did not resume once the identity read worked:\n%s", strings.Join(h.logLines("post-fence"), "\n"))
	}
	if lines := h.logLines(drainCompleteMsg); len(lines) != 1 || !strings.Contains(lines[0], "reason="+mysql.DrainCohortGone) {
		t.Fatalf("drain complete lines = %v, want reason=%s", lines, mysql.DrainCohortGone)
	}
}

func TestRecoveryDrain_ServerRestartCompletes(t *testing.T) {
	app, preFence, _, _ := drainSessions()
	h := newDrainRecovery(t, app)
	app.Hold(preFence) // its rollback does not end
	if polls := h.pollUntil(drainEvictedMsg, 1); polls != 1 {
		t.Fatalf("the first drain pass did not evict the pre-fence session:\n%s", h.logs.String())
	}
	h.clock.Advance(drainPollInterval)
	h.pollN(1)
	if lines := h.logLines(drainCompleteMsg); len(lines) > 0 {
		t.Fatalf("the drain completed while a killed cohort session was still connected: %v", lines)
	}
	// mysqld restarts: every session of the old process has ended, and the
	// new process hands out ids from the bottom again.
	app.Restart()
	if polls := h.pollUntil(drainRecoveredMsg, 2); polls > 2 {
		t.Fatalf("recovery did not continue after the server restarted:\n%s", strings.Join(h.logLines("post-fence"), "\n"))
	}
	lines := h.logLines(drainCompleteMsg)
	if len(lines) != 1 || !strings.Contains(lines[0], "reason="+mysql.DrainServerRestarted) {
		t.Fatalf("drain complete lines = %v, want reason=%s", lines, mysql.DrainServerRestarted)
	}
}

func TestRecoveryDrain_KilledSessionPendsUntilGone(t *testing.T) {
	app, preFence, _, _ := drainSessions()
	h := newDrainRecovery(t, app)
	app.Hold(preFence)
	for range 5 {
		h.clock.Advance(drainPollInterval)
		h.pollN(1)
	}
	if lines := h.logLines(drainCompleteMsg); len(lines) > 0 {
		t.Fatalf("the drain completed while a killed cohort session was still connected: %v", lines)
	}
	if got := app.Killed(); !slices.Equal(got, []uint64{preFence}) {
		t.Fatalf("killed %v, want the pre-fence session killed exactly once", got)
	}
	if lines := h.logLines(drainEvictedMsg); len(lines) != 1 {
		t.Fatalf("evicted lines = %v, want one (passes that kill nothing log nothing)", lines)
	}
	app.End(preFence)
	if polls := h.pollUntil(drainRecoveredMsg, 2); polls > 2 {
		t.Fatalf("recovery did not continue once the killed session ended:\n%s", strings.Join(h.logLines("post-fence"), "\n"))
	}
	if lines := h.logLines(drainTimedOutMsg); len(lines) > 0 {
		t.Fatalf("the drain timed out: %v", lines)
	}
}

func TestPlannedDrain_ReconnectsDoNotCountAsRemaining(t *testing.T) {
	h := newPFHarness(t, pfOpts{})
	app, preFence, _, _ := drainSessions()
	h.useSourceSessions(app)
	h.request("dc2")
	pf := h.runUntil(40, func(pf *v1beta1.PlannedFailoverStatus) bool {
		return pf.Drain != nil && pf.Drain.CompletionTime != nil
	})
	d := pf.Drain
	if d.RemainingConnections == nil || *d.RemainingConnections != 0 {
		t.Fatalf("drain record = %+v (message %q), want 0 remaining connections", d, pf.Message)
	}
	budget := pf.Settings.DrainTimeout.Duration
	if took := d.CompletionTime.Sub(d.StartTime.Time); took >= budget {
		t.Fatalf("the drain took %s, its whole %s budget (message %q)", took, budget, pf.Message)
	}
	if !strings.Contains(pf.Message, "drained cleanly") {
		t.Fatalf("message %q, want a clean drain", pf.Message)
	}
	if got := app.Killed(); !slices.Equal(got, []uint64{preFence}) {
		t.Fatalf("killed %v, want only the pre-fence application session %d", got, preFence)
	}
}
