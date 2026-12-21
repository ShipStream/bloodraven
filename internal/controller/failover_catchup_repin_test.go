package controller

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// errRepinTestConnGone is what a broken pinned connection answers.
var errRepinTestConnGone = errors.New("invalid connection")

// repinBreakingSession wraps a pinned session that breaks at a chosen
// point: once broken, every later call fails, as a Session whose connection
// the sidecar's eviction killed, or whose read timed out and closed it. The
// server itself stays reachable on new connections.
type repinBreakingSession struct {
	mysql.Session
	broken     *atomic.Bool
	afterFence bool
	// afterRead breaks the session after its first GTID read instead.
	afterRead bool
}

func (s repinBreakingSession) fail() error {
	if s.broken.Load() {
		return errRepinTestConnGone
	}
	return nil
}

func (s repinBreakingSession) SetSuperReadOnly(ctx context.Context, on bool) error {
	if err := s.fail(); err != nil {
		return err
	}
	err := s.Session.SetSuperReadOnly(ctx, on)
	if s.afterFence && on {
		s.broken.Store(true)
	}
	return err
}

func (s repinBreakingSession) KillAppSessions(ctx context.Context) (int, error) {
	if err := s.fail(); err != nil {
		return 0, err
	}
	n, err := s.Session.KillAppSessions(ctx)
	s.broken.Store(true)
	return n, err
}

func (s repinBreakingSession) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if err := s.fail(); err != nil {
		return mysql.IdentityProbe{}, err
	}
	return s.Session.ProbeIdentity(ctx)
}

func (s repinBreakingSession) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	if err := s.fail(); err != nil {
		return mysql.GTIDSnapshot{}, err
	}
	return s.Session.ReadGTIDSnapshot(ctx)
}

func (s repinBreakingSession) GetGtidExecuted(ctx context.Context) (string, error) {
	if err := s.fail(); err != nil {
		return "", err
	}
	raw, err := s.Session.GetGtidExecuted(ctx)
	if s.afterRead {
		s.broken.Store(true)
	}
	return raw, err
}

func (s repinBreakingSession) CheckReadOnly(ctx context.Context) (bool, error) {
	if err := s.fail(); err != nil {
		return false, err
	}
	return s.Session.CheckReadOnly(ctx)
}

func (s repinBreakingSession) CheckSuperReadOnly(ctx context.Context) (bool, error) {
	if err := s.fail(); err != nil {
		return false, err
	}
	return s.Session.CheckSuperReadOnly(ctx)
}

// repinChecker hands out pinned sessions of a sequence of servers: the
// first pin reaches servers[0] and breaks (after the kill, or right after
// the fence write when afterFence); every later pin reaches the next server
// of the list (the last one repeats). Pins 1..breaking-1 break after their
// first GTID read; later ones do not break.
type repinChecker struct {
	mysql.Checker
	servers    []*testutil.FakeReplica
	afterFence bool
	breaking   int
	mu         sync.Mutex
	pins       int
}

func (c *repinChecker) PinSession(ctx context.Context) (mysql.Session, error) {
	c.mu.Lock()
	i := c.pins
	c.pins++
	c.mu.Unlock()
	server := c.servers[min(i, len(c.servers)-1)]
	s, err := server.Checker().PinSession(ctx)
	if err != nil {
		return nil, err
	}
	if i == 0 {
		return repinBreakingSession{Session: s, broken: new(atomic.Bool), afterFence: c.afterFence}, nil
	}
	if i < c.breaking {
		return repinBreakingSession{Session: s, broken: new(atomic.Bool), afterRead: true}, nil
	}
	return s, nil
}

func (c *repinChecker) pinCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pins
}

func newRepinChecker(afterFence bool, servers ...*testutil.FakeReplica) *repinChecker {
	return &repinChecker{Checker: servers[0].Checker(), servers: servers, afterFence: afterFence, breaking: 1}
}

// repinOldPrimary is a writable old primary holding catchUpFenced on pod.
func repinOldPrimary(pod string) *testutil.FakeReplica {
	return testutil.NewFakeReplica(testutil.FakeReplicaState{
		ExecutedGtidSet: catchUpFenced, ServerUUID: catchUpTestUUID, Hostname: pod,
	})
}

func runCatchUpLogged(t *testing.T, oldPrimary, candidate mysql.Checker, opts FailoverOptions) (string, error, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	logs := &syncBuffer{}
	fc := NewFailoverController(slog.New(slog.NewTextHandler(logs, nil)))
	gtid, err := fc.ExecuteWithOptions(ctx, candidate, oldPrimary, "dc2", opts)
	return gtid, err, logs.String()
}

// TestEmergencyCatchUp_PinnedConnectionBreakReconnects (V2): the old
// primary answers the fence and stays reachable; only the pinned
// connection breaks after the kill. The catch-up re-pins, proves the new
// connection reaches the same fenced server, and keeps waiting for the
// candidate: a candidate that stays behind is refused (never promoted
// without the old primary's 10 transactions), and one that catches up is
// promoted with the whole set.
func TestEmergencyCatchUp_PinnedConnectionBreakReconnects(t *testing.T) {
	t.Run("behind candidate refused", func(t *testing.T) {
		old := repinOldPrimary("mysql-dc1-a")
		cand := catchUpCandidate(catchUpBehind)
		checker := newRepinChecker(false, old)
		opts := catchUpOpts()
		opts.CatchUp = 300 * time.Millisecond

		gtid, err, logs := runCatchUpLogged(t, checker, cand.Checker(), opts)
		if err == nil {
			t.Fatalf("promoted %q without the fenced old primary's transactions; logs:\n%s", gtid, logs)
		}
		requireRefusal(t, err, OldPrimaryUnfenced)
		assertCandidateUntouched(t, cand)
		if strings.Contains(logs, "old primary stopped answering during catch-up") {
			t.Fatalf("a broken pinned connection counted as the old primary lost:\n%s", logs)
		}
		if checker.pinCount() < 2 {
			t.Fatalf("pins = %d, want a re-pin after the connection broke", checker.pinCount())
		}
	})
	t.Run("caught-up candidate promoted with the whole set", func(t *testing.T) {
		old := repinOldPrimary("mysql-dc1-a")
		cand := catchUpCandidate(catchUpBehind)
		cand.OnPoll(func(poll int, s *testutil.FakeReplicaState) {
			if poll >= 3 {
				s.RetrievedGtidSet, s.ExecutedGtidSet = catchUpFenced, catchUpFenced
			}
		})
		opts := catchUpOpts()
		opts.CatchUp = 5 * time.Second

		gtid, err, logs := runCatchUpLogged(t, newRepinChecker(false, old), cand.Checker(), opts)
		if err != nil {
			t.Fatalf("Execute: %v\n%s", err, logs)
		}
		if gtid != catchUpFenced {
			t.Fatalf("promotion GTID = %q, want %q", gtid, catchUpFenced)
		}
		if st := old.State(); !st.SuperReadOnly {
			t.Fatal("old primary not fenced at promotion")
		}
	})
}

// TestFenceOldPrimary_ReadBackConnectionBreakRepins (V2): the fence write
// lands, then the pinned connection breaks before the read-back. The fence
// re-pins, reads the same server back super_read_only=1, and counts the
// member fenced: the catch-up then refuses the behind candidate instead of
// promoting it as if the old primary had not answered.
func TestFenceOldPrimary_ReadBackConnectionBreakRepins(t *testing.T) {
	old := repinOldPrimary("mysql-dc1-a")
	cand := catchUpCandidate(catchUpBehind)
	checker := newRepinChecker(true, old)
	opts := catchUpOpts()
	opts.CatchUp = 300 * time.Millisecond

	gtid, err, logs := runCatchUpLogged(t, checker, cand.Checker(), opts)
	if err == nil {
		t.Fatalf("promoted %q: the broken read-back counted the reachable old primary as not fenced; logs:\n%s", gtid, logs)
	}
	requireRefusal(t, err, OldPrimaryUnfenced)
	assertCandidateUntouched(t, cand)
	if !strings.Contains(logs, `msg="fenced old primary with super_read_only=ON"`) {
		t.Fatalf("the re-pinned read-back did not record the fence:\n%s", logs)
	}
}

// TestEmergencyCatchUp_RepinReachesAnotherServerIsLost (V2): the pinned
// connection breaks and the re-pin reaches another pod behind the old
// primary's address. The fenced server is gone from that address: the
// catch-up counts the member lost at once, logs which, and the promotion
// goes ahead (the fence gate still decides whether the old pod is fenced).
func TestEmergencyCatchUp_RepinReachesAnotherServerIsLost(t *testing.T) {
	old := repinOldPrimary("mysql-dc1-a")
	replacement := testutil.NewFakeReplica(testutil.FakeReplicaState{
		ExecutedGtidSet: catchUpBehind, ServerUUID: "8a94f357-aab4-11df-86ab-c80aa9429563", Hostname: "mysql-dc1-b",
		ReadOnly: true, SuperReadOnly: true,
	})
	cand := catchUpCandidate(catchUpBehind)
	opts := catchUpOpts()
	opts.CatchUp = 5 * time.Second

	gtid, err, logs := runCatchUpLogged(t, newRepinChecker(false, old, replacement), cand.Checker(), opts)
	if err != nil {
		t.Fatalf("Execute: %v\n%s", err, logs)
	}
	if gtid != catchUpBehind {
		t.Fatalf("promotion GTID = %q, want %q", gtid, catchUpBehind)
	}
	line := logLine(t, logs, "emergency failover: old primary stopped answering during catch-up; promoting without it")
	if !strings.Contains(line, "another server") {
		t.Fatalf("the lost line does not say the address reaches another server: %s", line)
	}
	if st := replacement.State(); !st.SuperReadOnly {
		t.Fatal("the replacement was unfenced")
	}
}

// TestEmergencyCatchUp_RepinFindsTheSetGrownRefuses (V2): the re-pinned
// connection reaches the same server, but its GTID set grew past the
// fenced set: it took writes after its fence, so it is not fenced, and the
// failover is refused rather than promoting past it.
func TestEmergencyCatchUp_RepinFindsTheSetGrownRefuses(t *testing.T) {
	old := repinOldPrimary("mysql-dc1-a")
	cand := catchUpCandidate(catchUpBehind)
	checker := newRepinChecker(false, old)
	// The first re-pinned connection breaks after it read the fenced set;
	// the server then takes writes, and the next re-pin finds them.
	checker.breaking = 2
	cand.OnPoll(func(poll int, s *testutil.FakeReplicaState) {
		if poll == 1 {
			old.Mutate(func(o *testutil.FakeReplicaState) { o.ExecutedGtidSet = catchUpTestUUID + ":1-105" })
		}
	})
	opts := catchUpOpts()
	opts.CatchUp = 2 * time.Second

	_, err, logs := runCatchUpLogged(t, checker, cand.Checker(), opts)
	refusal := (*CandidateNotCaughtUpError)(nil)
	if !errors.As(err, &refusal) {
		t.Fatalf("error = %v, want a refusal; logs:\n%s", err, logs)
	}
	if !strings.Contains(refusal.Reason, "not fenced") {
		t.Fatalf("refusal reason = %q, want the grown set named as not fenced", refusal.Reason)
	}
	assertCandidateUntouched(t, cand)
}
