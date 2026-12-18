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

// V13 and V14: the emergency promotion runs on one pinned connection and
// re-proves, on it, what the earlier steps proved through the pool: the
// server it makes writable contains every fenced set the catch-up reached,
// and the fence gate still holds immediately before the clears.

// pinElsewhere is a candidate whose pooled reads reach one server and whose
// pinned sessions reach another (a replacement pod behind the same
// address after the catch-up).
type pinElsewhere struct {
	mysql.Checker
	pinned *testutil.FakeReplica
}

func (p pinElsewhere) PinSession(ctx context.Context) (mysql.Session, error) {
	return p.pinned.Checker().PinSession(ctx)
}

// PinPromotionSession pins the promotion's own session on the replacement
// too, as production's tagged connector reaches whatever pod answers.
func (p pinElsewhere) PinPromotionSession(ctx context.Context) (mysql.Session, error) {
	return p.pinned.Checker().(mysql.PromotionSessionPinner).PinPromotionSession(ctx)
}

func TestEmergencyPromote_PinnedCandidateWithoutTheFencedSetIsNotPromoted(t *testing.T) {
	old := catchUpOldPrimary(false)
	pooled := catchUpCandidate(catchUpFenced)
	replacement := catchUpCandidate(catchUpBehind)
	replacement.Mutate(func(s *testutil.FakeReplicaState) { s.Hostname = "mysql-dc2-b" })
	opts := catchUpOpts()
	opts.CatchUp = 2 * time.Second

	gtid, err := runCatchUp(t, old.Checker(), pinElsewhere{Checker: pooled.Checker(), pinned: replacement}, opts)
	if err == nil {
		t.Fatalf("promoted %q: the pinned server lacks 10 transactions of the fenced set the catch-up proved through the pool", gtid)
	}
	var unconfirmed *PromotionUnconfirmedError
	if errors.As(err, &unconfirmed) {
		t.Fatalf("error %v is a PromotionUnconfirmedError: the clears were sent", err)
	}
	if st := replacement.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatalf("the server lacking the fenced set was made writable: read_only=%v super_read_only=%v", st.ReadOnly, st.SuperReadOnly)
	}
	if !strings.Contains(err.Error(), "fenced") {
		t.Errorf("error %q does not say the candidate lacks the fenced set", err)
	}
}

// V14: a fence failure the gate learns while the promotion runs (here
// during STOP REPLICA, which can block long after a drain timeout) stops
// it before the clears: the candidate stays read-only.
func TestEmergencyPromote_FenceFailureDuringPromotionStopsTheClears(t *testing.T) {
	cand := catchUpCandidate(catchUpFenced)
	var failed atomic.Bool
	cand.OnPoll(func(int, *testutil.FakeReplicaState) {})
	stopHook := stopHookChecker{Checker: cand.Checker(), onStop: func() { failed.Store(true) }}
	opts := FailoverOptions{
		OldPrimarySite: "dc1",
		OldPrimaries:   []OldPrimary{{Site: "dc1", Checker: nil}},
		OldPrimaryFenceGate: func(string) fenceProof {
			if failed.Load() {
				return fenceProof{blocked: true, reason: "its sidecar on mysql-dc1-a reports that it could neither set super_read_only nor kill mysqld"}
			}
			return fenceProof{proven: true}
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := NewFailoverController(testutil.TestLogger()).ExecuteWithOptions(ctx, stopHook, nil, "dc2", opts)
	var unproven *OldPrimaryFenceUnprovenError
	if !errors.As(err, &unproven) || !unproven.Blocked {
		t.Fatalf("error = %v, want a blocked OldPrimaryFenceUnprovenError", err)
	}
	if st := cand.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatalf("the candidate was made writable past a fence failure reported during the promotion: read_only=%v super_read_only=%v", st.ReadOnly, st.SuperReadOnly)
	}
}

// stopHookChecker runs onStop when a pinned session sends STOP REPLICA.
type stopHookChecker struct {
	mysql.Checker
	onStop func()
}

func (c stopHookChecker) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := c.Checker.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return stopHookSession{Session: s, onStop: c.onStop}, nil
}

type stopHookSession struct {
	mysql.Session
	onStop func()
}

func (s stopHookSession) StopReplica(ctx context.Context) error {
	err := s.Session.StopReplica(ctx)
	s.onStop()
	return err
}
