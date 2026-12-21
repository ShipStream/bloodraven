package controller

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// Sol-6: an emergency promotion refused after it stopped the candidate's
// replication restarts it, so the next attempt's catch-up can wait for an
// old primary's fenced set instead of waiting in vain. One refused after
// RESET REPLICA ALL leaves the channel to old-primary recovery, which
// compares the sets before it points the candidate at anything.

// Refused after STOP REPLICA: the pinned server lacks the fenced set the
// catch-up proved. Its replication runs again.
func TestEmergencyPromote_RefusalAfterStopRestartsReplication(t *testing.T) {
	old := catchUpOldPrimary(false)
	pooled := catchUpCandidate(catchUpFenced)
	replacement := catchUpCandidate(catchUpBehind)
	replacement.Mutate(func(s *testutil.FakeReplicaState) { s.Hostname = "mysql-dc2-b" })
	opts := catchUpOpts()
	opts.CatchUp = 2 * time.Second

	if _, err := runCatchUp(t, old.Checker(), pinElsewhere{Checker: pooled.Checker(), pinned: replacement}, opts); err == nil {
		t.Fatal("setup: the promotion was not refused")
	}
	st := replacement.State()
	if !st.ReadOnly || !st.SuperReadOnly {
		t.Fatal("setup: the refused candidate was made writable")
	}
	if !st.Configured || !st.IORunning || !st.SQLRunning {
		t.Fatalf("the refused promotion left the candidate's replication stopped (configured=%v io=%v sql=%v)", st.Configured, st.IORunning, st.SQLRunning)
	}
}

// resetHookChecker runs onReset when a pinned session sends RESET REPLICA
// ALL.
type resetHookChecker struct {
	mysql.Checker
	onReset func()
}

func (c resetHookChecker) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := c.Checker.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return resetHookSession{Session: s, onReset: c.onReset}, nil
}

type resetHookSession struct {
	mysql.Session
	onReset func()
}

func (s resetHookSession) ResetReplicaAll(ctx context.Context) error {
	err := s.Session.ResetReplicaAll(ctx)
	s.onReset()
	return err
}

// Refused after RESET REPLICA ALL: the fence gate's last check, right
// before the clears, finds the old primary's fence failed. The channel is
// gone, and is not re-created blindly: the old primary may have come back
// without transactions the candidate holds (a DST finding, planned seed
// 185), and only old-primary recovery compares the sets first. The
// candidate stays read-only and unconfigured.
func TestEmergencyPromote_RefusalAfterResetLeavesTheChannelToRecovery(t *testing.T) {
	cand := catchUpCandidate(catchUpFenced)
	var failed atomic.Bool
	checker := resetHookChecker{Checker: cand.Checker(), onReset: func() { failed.Store(true) }}
	opts := FailoverOptions{
		OldPrimarySite: "dc1",
		OldPrimaries:   []OldPrimary{{Site: "dc1", Checker: nil}},
		OldPrimaryFenceGate: func(string) fenceProof {
			if failed.Load() {
				return fenceProof{blocked: true, reason: "its sidecar reports that it could neither set super_read_only nor kill mysqld"}
			}
			return fenceProof{proven: true}
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := NewFailoverController(testutil.TestLogger()).ExecuteWithOptions(ctx, checker, nil, "dc2", opts)
	var unproven *OldPrimaryFenceUnprovenError
	if !errors.As(err, &unproven) {
		t.Fatalf("error = %v, want the gate's refusal", err)
	}
	st := cand.State()
	if !st.ReadOnly || !st.SuperReadOnly {
		t.Fatal("setup: the refused candidate was made writable")
	}
	if st.Configured || st.IORunning || st.SQLRunning {
		t.Fatalf("the refused promotion pointed the candidate at a source without comparing their sets (configured=%v source=%q io=%v sql=%v)",
			st.Configured, st.SourceHost, st.IORunning, st.SQLRunning)
	}
	for _, stmt := range cand.Statements() {
		if strings.HasPrefix(stmt, "CHANGE REPLICATION SOURCE") || stmt == "START REPLICA" {
			t.Fatalf("the refused promotion sent %q after RESET REPLICA ALL", stmt)
		}
	}
}
