package component

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// The OwnTransactionsLost Warning is the operator's record that a site lost
// transactions, and OwnTransactionsLostResolved closes it. Both are emitted
// for a report that no stored status ever showed (#351).

const (
	ownLossWarning  = "Warning OwnTransactionsLost dc1 lacks 10 transactions it issued itself that dc2 holds"
	ownLossResolved = "Normal OwnTransactionsLostResolved dc1 is no longer reported as lacking transactions it issued itself: it was recloned"
)

// persistedOwnLoss reports whether a /status write carries dc1's report.
func persistedOwnLoss(fg *v1beta1.MysqlFailoverGroup) bool {
	for _, s := range fg.Status.Sites {
		if s.Name == "dc1" && s.LostGtid != "" {
			return true
		}
	}
	return false
}

// assertOwnLossAnnounced checks that evs holds the report's Warning and its
// resolution once each, in that order.
func assertOwnLossAnnounced(t *testing.T, evs string) {
	t.Helper()
	if n := strings.Count(evs, "Warning OwnTransactionsLost "); n != 1 || !strings.Contains(evs, ownLossWarning) {
		t.Errorf("%d OwnTransactionsLost Warnings, want one saying %q; events:\n%s", n, ownLossWarning, evs)
	}
	if n := strings.Count(evs, "Normal OwnTransactionsLostResolved "); n != 1 || !strings.Contains(evs, ownLossResolved) {
		t.Errorf("%d OwnTransactionsLostResolved Events, want one saying %q; events:\n%s", n, ownLossResolved, evs)
	}
	if w, r := strings.Index(evs, ownLossWarning), strings.Index(evs, ownLossResolved); w >= 0 && r >= 0 && r < w {
		t.Errorf("the report was resolved before it was announced; events:\n%s", evs)
	}
}

// The race of the flaky TestOwnTransactionsLost_ReturningOldPrimaryIsRecloned,
// made deterministic: the reclone the report starts runs on the bootstrap
// goroutine and ends, clearing the report, before the poll that made the
// report builds the snapshot for its status write. No written status ever
// shows the report; the Events still say it was lost and recloned.
func TestOwnTransactionsLost_EventsWhenTheCloneEndsBeforeTheSnapshot(t *testing.T) {
	var persisted atomic.Bool
	f := newOwnLossFixtureWith(t, func(fg *v1beta1.MysqlFailoverGroup) error {
		if persistedOwnLoss(fg) {
			persisted.Store(true)
		}
		return nil
	})
	f.failoverAndReturn()
	replicationBeforeClone := false
	f.armClone(&replicationBeforeClone)
	f.tm.SetBeforeStatusSnapshotForSim(f.waitBootstrap)
	f.drainEvents()

	f.poll(8)

	f.dc1.mu.Lock()
	cloned, uuid := f.dc1.cloneInstanceCalled, f.dc1.serverUUID
	f.dc1.mu.Unlock()
	if !cloned || uuid != ownLossUUIDclone {
		t.Fatalf("dc1 was not recloned (clone %v, server_uuid %s); logs:\n%s", cloned, uuid, f.logs.String())
	}
	logs := f.logs.String()
	for _, want := range []string{
		`msg="own transactions lost" site=dc1 lostTransactions=10 lostGtid=` + ownLossLost,
		`msg="own transactions lost cleared: the site was recloned" site=dc1`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log does not contain %q", want)
		}
	}
	if persisted.Load() {
		t.Fatal("a status write carried the report: the clone did not end before the snapshot, so this test no longer pins the race")
	}
	assertOwnLossAnnounced(t, f.drainEvents())
}

// gateClone makes dc1's armed clone wait until the returned function is
// called, so a test can run polls while the clone has not ended.
func (f *ownLossFixture) gateClone() (release func()) {
	gate := make(chan struct{})
	f.dc1.mu.Lock()
	inner := f.dc1.onClone
	f.dc1.onClone = func() {
		<-gate
		inner()
	}
	f.dc1.mu.Unlock()
	return func() { close(gate) }
}

// pollUntil polls, without waiting for a clone, until cond holds.
func (f *ownLossFixture) pollUntil(what string, cond func() bool) {
	f.t.Helper()
	for i := 0; i < 20 && !cond(); i++ {
		f.clk.Advance(time.Second)
		f.tm.Poll(context.Background())
	}
	if !cond() {
		f.t.Fatalf("%s did not happen; logs:\n%s", what, f.logs.String())
	}
}

// finishReclone lets the gated clone end and polls the report away.
func (f *ownLossFixture) finishReclone(release func()) {
	f.t.Helper()
	release()
	f.waitBootstrap()
	f.poll(6)
	f.dc1.mu.Lock()
	uuid := f.dc1.serverUUID
	f.dc1.mu.Unlock()
	if uuid != ownLossUUIDclone {
		f.t.Fatalf("dc1 was not recloned (server_uuid %s); logs:\n%s", uuid, f.logs.String())
	}
	if got := f.statusSite("dc1"); got.LostGtid != "" || got.RecoveryState != "" {
		f.t.Fatalf("persisted dc1 status = %+v, want no report", got)
	}
}

// Every status write that would show the report fails (the API server is
// unavailable, say) while the clone runs, and the clone ends before a
// write succeeds: the status goes from no report to no report. The Events
// go out with the first write that succeeds.
func TestOwnTransactionsLost_EventsWhenTheWriteThatShowsTheReportFails(t *testing.T) {
	var refused atomic.Int32
	f := newOwnLossFixtureWith(t, func(fg *v1beta1.MysqlFailoverGroup) error {
		if persistedOwnLoss(fg) {
			refused.Add(1)
			return errors.New("etcdserver: request timed out")
		}
		return nil
	})
	f.failoverAndReturn()
	replicationBeforeClone := false
	f.armClone(&replicationBeforeClone)
	release := f.gateClone()
	f.drainEvents()

	f.pollUntil("a refused status write that shows the report", func() bool { return refused.Load() > 0 })
	if evs := f.drainEvents(); strings.Contains(evs, "OwnTransactionsLost") {
		t.Fatalf("events before any write succeeded = %q, want none", evs)
	}
	f.finishReclone(release)
	assertOwnLossAnnounced(t, f.drainEvents())
}

// The status write that shows the report commits, but its client sees a
// timeout: the status stores the report and no Event went out. The report
// is still announced (the stored status is not taken for an announcement),
// then resolved.
func TestOwnTransactionsLost_EventsWhenTheWriteThatShowsTheReportTimesOut(t *testing.T) {
	var timedOut atomic.Int32
	var f *ownLossFixture
	f = newOwnLossFixtureWith(t, func(fg *v1beta1.MysqlFailoverGroup) error {
		if persistedOwnLoss(fg) && timedOut.Load() == 0 {
			timedOut.Add(1)
			if err := f.c.Status().Update(context.Background(), fg); err != nil {
				return err
			}
			return errors.New("context deadline exceeded")
		}
		return nil
	})
	f.failoverAndReturn()
	replicationBeforeClone := false
	f.armClone(&replicationBeforeClone)
	release := f.gateClone()
	f.drainEvents()

	f.pollUntil("a status write that commits the report and times out", func() bool { return timedOut.Load() > 0 })
	f.finishReclone(release)
	assertOwnLossAnnounced(t, f.drainEvents())
}

// After an operator restart the report is restored from status and is not
// announced again (the process that stored it did); its end is announced
// by the new process.
func TestOwnTransactionsLost_EventsAcrossAnOperatorRestart(t *testing.T) {
	f := newOwnLossFixture(t)
	f.failoverAndReturn()
	f.dc1.mu.Lock()
	f.dc1.cloneInstanceErr = errors.New("clone instance: Error 3862 (HY000): Clone Donor Error")
	f.dc1.mu.Unlock()
	f.poll(8)
	persisted := f.statusSite("dc1")
	if persisted.LostGtid != ownLossLost {
		t.Fatalf("persisted dc1 status = %+v, want the lost set", persisted)
	}
	if evs := f.drainEvents(); strings.Count(evs, "Warning OwnTransactionsLost ") != 1 {
		t.Fatalf("events before the restart = %q, want one OwnTransactionsLost Warning", evs)
	}

	// A new operator process on the same group: a new runner and manager,
	// the report restored from status as the runner does at start.
	logger := slog.New(slog.NewTextHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	tm := f.newManager(logger, mockWithUUID{f.dc1}, mockWithUUID{f.dc2})
	tm.SetOwnTransactionsLostFrom("dc1", persisted.LostGtid, *persisted.LostTransactionCount, persisted.LostComparedTo)
	tm.SetLastFailoverTarget("dc2")
	f.wire(logger, tm)
	f.dc1.mu.Lock()
	f.dc1.cloneInstanceErr = nil
	f.dc1.mu.Unlock()
	replicationBeforeClone := false
	f.armClone(&replicationBeforeClone)

	f.poll(8)

	if got := f.statusSite("dc1"); got.LostGtid != "" {
		t.Fatalf("persisted dc1 status after the reclone = %+v, want no report; logs:\n%s", got, f.logs.String())
	}
	evs := f.drainEvents()
	if strings.Contains(evs, "Warning OwnTransactionsLost ") {
		t.Errorf("the restored report was announced again; events:\n%s", evs)
	}
	if n := strings.Count(evs, "Normal OwnTransactionsLostResolved "); n != 1 || !strings.Contains(evs, ownLossResolved) {
		t.Errorf("%d OwnTransactionsLostResolved Events after the restart, want one saying %q; events:\n%s", n, ownLossResolved, evs)
	}
}
