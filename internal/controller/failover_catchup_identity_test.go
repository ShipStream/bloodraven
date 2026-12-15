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

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// Sol-4: the catch-up's re-pin proves a new connection reaches the fenced
// server (pod, server_uuid, super_read_only=1, its set). That proof is the
// iteration's read of the old primary; and a pod whose server_uuid cannot
// be compared with the fenced server's is not taken as it.

// snapshotBreakingSession breaks right after its first GTID snapshot read:
// a re-pin's proof succeeds, and the next statement finds the connection
// gone (the sidecar's eviction, say).
type snapshotBreakingSession struct {
	mysql.Session
	broken *atomic.Bool
}

func (s snapshotBreakingSession) fail() error {
	if s.broken.Load() {
		return errRepinTestConnGone
	}
	return nil
}

func (s snapshotBreakingSession) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	if err := s.fail(); err != nil {
		return mysql.GTIDSnapshot{}, err
	}
	snap, err := s.Session.ReadGTIDSnapshot(ctx)
	s.broken.Store(true)
	return snap, err
}

func (s snapshotBreakingSession) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	if err := s.fail(); err != nil {
		return mysql.IdentityProbe{}, err
	}
	return s.Session.ProbeIdentity(ctx)
}

func (s snapshotBreakingSession) GetGtidExecuted(ctx context.Context) (string, error) {
	if err := s.fail(); err != nil {
		return "", err
	}
	return s.Session.GetGtidExecuted(ctx)
}

func (s snapshotBreakingSession) CheckReadOnly(ctx context.Context) (bool, error) {
	if err := s.fail(); err != nil {
		return false, err
	}
	return s.Session.CheckReadOnly(ctx)
}

func (s snapshotBreakingSession) CheckSuperReadOnly(ctx context.Context) (bool, error) {
	if err := s.fail(); err != nil {
		return false, err
	}
	return s.Session.CheckSuperReadOnly(ctx)
}

// everyRepinBreaksChecker: the first pin breaks after the kill (as
// repinChecker's); every later pin breaks right after its proof's
// snapshot read.
type everyRepinBreaksChecker struct {
	mysql.Checker
	server *testutil.FakeReplica
	mu     sync.Mutex
	pins   int
}

func (c *everyRepinBreaksChecker) PinSession(ctx context.Context) (mysql.Session, error) {
	c.mu.Lock()
	i := c.pins
	c.pins++
	c.mu.Unlock()
	s, err := c.server.Checker().PinSession(ctx)
	if err != nil {
		return nil, err
	}
	if i == 0 {
		return repinBreakingSession{Session: s, broken: new(atomic.Bool)}, nil
	}
	return snapshotBreakingSession{Session: s, broken: new(atomic.Bool)}, nil
}

// Every re-pin proves the fenced server, then the connection breaks
// again. The proofs are reads of a reachable, fenced server: the loss
// window must not run out on them, or the catch-up promotes the behind
// candidate without the old primary's transactions.
func TestEmergencyCatchUp_RepinProofIsTheIterationsRead(t *testing.T) {
	old := repinOldPrimary("mysql-dc1-a")
	cand := catchUpCandidate(catchUpBehind)
	opts := catchUpOpts()
	opts.CatchUp = time.Second
	checker := &everyRepinBreaksChecker{Checker: old.Checker(), server: old}

	_, err, logs := runCatchUpLogged(t, checker, cand.Checker(), opts)
	var refusal *CandidateNotCaughtUpError
	if !errors.As(err, &refusal) {
		t.Fatalf("error = %v, want a refusal of the behind candidate; logs:\n%s", err, logs)
	}
	if strings.Contains(logs, "promoting without it") {
		t.Fatalf("the old primary was counted lost while every re-pin proved it reachable and fenced:\n%s", logs)
	}
	assertCandidateUntouched(t, cand)
}

// uuidFailingSession fails every server_uuid read, as a server whose
// snapshot read keeps timing out.
type uuidFailingSession struct{ mysql.Session }

func (s uuidFailingSession) ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error) {
	return mysql.GTIDSnapshot{}, errors.New("read gtid snapshot: i/o timeout")
}

// uuidLostChecker: the first pin (the fence's) cannot read the server_uuid
// and breaks after the kill; later pins read it.
type uuidLostChecker struct {
	mysql.Checker
	server *testutil.FakeReplica
	mu     sync.Mutex
	pins   int
}

func (c *uuidLostChecker) PinSession(ctx context.Context) (mysql.Session, error) {
	c.mu.Lock()
	i := c.pins
	c.pins++
	c.mu.Unlock()
	s, err := c.server.Checker().PinSession(ctx)
	if err != nil {
		return nil, err
	}
	if i == 0 {
		return repinBreakingSession{Session: uuidFailingSession{s}, broken: new(atomic.Bool)}, nil
	}
	return s, nil
}

// The fence never read the server's server_uuid; a re-pin reads the same
// pod name and a server_uuid. The pod name alone does not prove it is the
// fenced server (a replacement on a truncated hostname shares it): the
// re-pin is not accepted as the fenced server, and a server that answers
// is not counted lost either (that would promote the behind candidate
// without the old primary's transactions). The catch-up refuses at its
// budget, and the release, which cannot prove the server either, leaves it
// fenced.
//
// The wait runs on a fake clock that each of the catch-up's polls advances
// by a fifth of its budget: the catch-up re-pins on every poll after the
// first and refuses after five, whatever the machine's load. On the real
// clock a re-pin the wait's real-time backstop cut short could be the last
// read, and the refusal then named that deadline (a flake under load).
// The backstop is the budget in real time: a minute, which the five polls
// never come near.
func TestEmergencyCatchUp_RepinWithoutTheFencedUUIDIsNotTheFencedServer(t *testing.T) {
	old := repinOldPrimary("mysql-dc1-a")
	cand := catchUpCandidate(catchUpBehind)
	opts := catchUpOpts()
	opts.CatchUp = time.Minute
	checker := &uuidLostChecker{Checker: old.Checker(), server: old}

	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	logs := &syncBuffer{}
	fc := NewFailoverControllerWithClock(slog.New(slog.NewTextHandler(logs, nil)), clk)
	var polls atomic.Int32
	fc.catchUpSleep = func(context.Context, time.Duration) error {
		polls.Add(1)
		clk.Advance(opts.CatchUp / 5)
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*opts.CatchUp)
	defer cancel()
	_, err := fc.ExecuteWithOptions(ctx, cand.Checker(), checker, "dc2", opts)
	var refusal *CandidateNotCaughtUpError
	if !errors.As(err, &refusal) {
		t.Fatalf("error = %v, want a refusal; logs:\n%s", err, logs.String())
	}
	if !strings.Contains(refusal.Reason, "cannot be compared") {
		t.Fatalf("refusal reason %q, want the uncomparable identity", refusal.Reason)
	}
	if strings.Contains(logs.String(), "promoting without it") {
		t.Fatalf("a server that answers was counted lost:\n%s", logs.String())
	}
	if st := old.State(); !st.SuperReadOnly {
		t.Fatal("the old primary was unfenced although nothing proved the server is the one fenced")
	}
	assertCandidateUntouched(t, cand)
	if n := polls.Load(); n < 2 {
		t.Fatalf("the catch-up polled %d times, want the re-pins of several polls", n)
	}
	checker.mu.Lock()
	pins := checker.pins
	checker.mu.Unlock()
	if pins < 2 {
		t.Fatalf("%d pins: the catch-up never re-pinned the old primary", pins)
	}
}

// sameServer and serverMatch: one side without a server_uuid is unknown,
// both without (sessions that cannot read it) the same pod, both with it
// compared.
func TestServerMatch_MissingUUIDIsUnknown(t *testing.T) {
	id := func(host, uuid string) sessionIdentity {
		return sessionIdentity{identified: true, probe: mysql.IdentityProbe{Hostname: host}, serverUUID: uuid}
	}
	for _, c := range []struct {
		a, b          sessionIdentity
		same, unknown bool
	}{
		{id("p", "u1"), id("p", "u1"), true, false},
		{id("p", "u1"), id("p", "u2"), false, false},
		{id("p", ""), id("p", "u1"), false, true},
		{id("p", "u1"), id("p", ""), false, true},
		{id("p", ""), id("p", ""), true, false},
		{id("p", "u1"), id("q", "u1"), false, false},
		{sessionIdentity{}, sessionIdentity{}, true, false},
	} {
		same, unknown := serverMatch(c.a, c.b)
		if same != c.same || unknown != c.unknown {
			t.Errorf("serverMatch(%+v, %+v) = %v, %v; want %v, %v", c.a, c.b, same, unknown, c.same, c.unknown)
		}
	}
}

// The promotion's own confirmation read, on its pinned session, of a
// candidate that reports its pod and server_uuid (as every real server
// does) confirms the promotion: the server_uuid read after RESET on that
// session is the server's. A comparison that took the confirmation's
// missing server_uuid read for an unknown server left every real emergency
// promotion unconfirmed.
func TestEmergencyPromote_IdentifiedCandidateIsConfirmed(t *testing.T) {
	cand := catchUpCandidate(catchUpFenced)
	cand.Mutate(func(s *testutil.FakeReplicaState) {
		s.Hostname = "mysql-dc2-a"
		s.ServerUUID = "8a94f357-aab4-11df-86ab-c80aa9429563"
	})
	gtid, err := runCatchUp(t, nil, cand.Checker(), FailoverOptions{OldPrimarySite: "dc1"})
	if err != nil {
		t.Fatalf("promotion of an identified candidate: %v", err)
	}
	if gtid == "" {
		t.Fatal("no promotion GTID recorded")
	}
	if st := cand.State(); st.ReadOnly {
		t.Fatal("the candidate is not writable")
	}
}
