package controller

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// The emergency promotion's attempt marker hooks (plans/final.md §2.3), at
// the level of the promotion itself: what is awaited where, what a refusal
// leaves behind, and that nothing runs between the final gate, the
// leadership check and the clears.

// fatLog is an ordered record of what a promotion did.
type fatLog struct {
	mu     sync.Mutex
	events []string
}

func (l *fatLog) add(e string) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *fatLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

func (l *fatLog) index(e string) int {
	for i, got := range l.all() {
		if got == e {
			return i
		}
	}
	return -1
}

func (l *fatLog) lastIndex(e string) int {
	all := l.all()
	for i := len(all) - 1; i >= 0; i-- {
		if all[i] == e {
			return i
		}
	}
	return -1
}

// fatChecker pins sessions that log their statements and identify
// themselves as connection fatConnID.
type fatChecker struct {
	mysql.Checker
	log      *fatLog
	clearErr error
}

const fatConnID = 4242

func (c fatChecker) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := c.Checker.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return &fatSession{Session: s, log: c.log, clearErr: c.clearErr}, nil
}

type fatSession struct {
	mysql.Session
	log       *fatLog
	clearErr  error
	discarded bool
}

func (s *fatSession) StopReplica(ctx context.Context) error {
	s.log.add("stop")
	return s.Session.StopReplica(ctx)
}

func (s *fatSession) ResetReplicaAll(ctx context.Context) error {
	s.log.add("reset")
	return s.Session.ResetReplicaAll(ctx)
}

func (s *fatSession) SetSuperReadOnly(ctx context.Context, on bool) error {
	if !on {
		s.log.add("clear-sro")
		if s.clearErr != nil {
			return s.clearErr
		}
	}
	return s.Session.SetSuperReadOnly(ctx, on)
}

func (s *fatSession) SetReadOnly(ctx context.Context, on bool) error {
	if !on {
		s.log.add("clear-ro")
	}
	return s.Session.SetReadOnly(ctx, on)
}

func (s *fatSession) DiscardOnClose() {
	s.discarded = true
	s.log.add("discard")
}

func (s *fatSession) ReadSessionIdentity(context.Context) (mysql.SessionIdentity, error) {
	return mysql.SessionIdentity{ServerUUID: "8a94f357-aab4-11df-86ab-c80aa9429563", Hostname: "mysql-dc2-a",
		BootTime: 1_700_000_000, ConnectionID: fatConnID}, nil
}

// fatDone is a marker write that has landed (err nil) or failed.
func fatDone(err error) *attemptWrite {
	w := &attemptWrite{start: time.Now(), done: make(chan struct{}), err: err}
	close(w.done)
	return w
}

// fatHooks returns hooks that log every call; intent and prepare return
// what the given funcs return.
func fatHooks(log *fatLog, intent func() *attemptWrite, prepare func(attemptPrepared) *attemptWrite, valid bool) *attemptHooks {
	return &attemptHooks{
		intent: func() *attemptWrite {
			log.add("intent")
			return intent()
		},
		prepare: func(p attemptPrepared) *attemptWrite {
			log.add("prepare")
			return prepare(p)
		},
		leadershipValid: func(time.Time) leadershipProof {
			log.add("leadership")
			return leadershipProof{ok: valid, heldSince: time.Unix(1, 0)}
		},
		clearsSent: func(time.Time) { log.add("clearsSent") },
	}
}

func fatOptions(log *fatLog) FailoverOptions {
	return FailoverOptions{
		OldPrimarySite: "dc1",
		OldPrimaries:   []OldPrimary{{Site: "dc1", Checker: nil, Gone: true}},
		OldPrimaryFenceGate: func(string) fenceProof {
			log.add("gate")
			return fenceProof{proven: true}
		},
	}
}

func fatRun(t *testing.T, cand mysql.Checker, opts FailoverOptions, hooks *attemptHooks) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return NewFailoverController(testutil.TestLogger()).executeEmergency(ctx, cand, nil, "dc2", opts, hooks)
}

// Nothing runs between the final gate, the leadership check and the first
// clear: no I/O can widen the window a gate verdict and a leadership
// check are valid for (acceptance criterion 1).
func TestEmergencyAttempt_NothingBetweenGateLeadershipAndClears(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	var prepared attemptPrepared
	hooks := fatHooks(log, func() *attemptWrite { return fatDone(nil) },
		func(p attemptPrepared) *attemptWrite { prepared = p; return fatDone(nil) }, true)
	gtid, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), hooks)
	if err != nil {
		t.Fatalf("promotion: %v", err)
	}
	if gtid != catchUpFenced {
		t.Errorf("promotion GTID %q, want %q", gtid, catchUpFenced)
	}
	events := log.all()
	gate := log.lastIndex("gate")
	if gate < 0 || gate+3 >= len(events) {
		t.Fatalf("events %v: no final gate followed by the clears", events)
	}
	if got, want := strings.Join(events[gate:gate+4], ","), "gate,leadership,clearsSent,clear-sro"; got != want {
		t.Fatalf("after the final gate: %s, want %s (all: %v)", got, want, events)
	}
	if log.index("intent") > log.index("stop") || log.index("discard") > log.index("stop") {
		t.Errorf("the intent marker and the session discard must precede STOP REPLICA: %v", events)
	}
	if log.index("prepare") < log.index("reset") || log.index("prepare") > gate {
		t.Errorf("the prepared marker is written after RESET REPLICA ALL and before the final gate: %v", events)
	}
	if prepared.connID != fatConnID || prepared.watermark != catchUpFenced || !prepared.watermarkKnown || prepared.bootTime == 0 {
		t.Errorf("prepared marker %+v lacks the session id, boot time or watermark", prepared)
	}
}

// Phase 1 is awaited before STOP REPLICA: refused, the candidate keeps its
// channel and is sent nothing.
func TestEmergencyAttempt_IntentRefusalLeavesTheCandidateUntouched(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	hooks := fatHooks(log, func() *attemptWrite { return fatDone(errors.New("annotation: forbidden; configMap: forbidden")) },
		func(attemptPrepared) *attemptWrite { return fatDone(nil) }, true)
	_, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), hooks)
	var notDurable *AttemptMarkerNotDurableError
	if !errors.As(err, &notDurable) || notDurable.Phase != AttemptPhaseIntent {
		t.Fatalf("error %v, want an intent AttemptMarkerNotDurableError", err)
	}
	assertCandidateUntouched(t, cand)
	if log.index("stop") >= 0 || log.index("clearsSent") >= 0 {
		t.Fatalf("the refused promotion went on: %v", log.all())
	}
}

// Phase 2 refused: a ReplicaReset refusal; no clear is sent.
func TestEmergencyAttempt_PreparedRefusalSendsNoClear(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	hooks := fatHooks(log, func() *attemptWrite { return fatDone(nil) },
		func(attemptPrepared) *attemptWrite { return fatDone(errors.New("annotation: conflict")) }, true)
	_, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), hooks)
	var notDurable *AttemptMarkerNotDurableError
	if !errors.As(err, &notDurable) || notDurable.Phase != AttemptPhasePrepared {
		t.Fatalf("error %v, want a prepared AttemptMarkerNotDurableError", err)
	}
	if log.index("reset") < 0 || log.index("clearsSent") >= 0 || log.index("clear-sro") >= 0 {
		t.Fatalf("want RESET and no clear: %v", log.all())
	}
	if st := cand.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatalf("the candidate was made writable: read_only=%v super_read_only=%v", st.ReadOnly, st.SuperReadOnly)
	}
}

// A marker write that does not answer is given up at attemptWriteBound,
// measured from the write's start.
func TestEmergencyAttempt_WriteBound(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	hooks := fatHooks(log, func() *attemptWrite {
		return &attemptWrite{start: time.Now(), done: make(chan struct{})}
	}, func(attemptPrepared) *attemptWrite { return fatDone(nil) }, true)
	start := time.Now()
	_, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), hooks)
	elapsed := time.Since(start)
	var notDurable *AttemptMarkerNotDurableError
	if !errors.As(err, &notDurable) || notDurable.Phase != AttemptPhaseIntent {
		t.Fatalf("error %v, want an intent AttemptMarkerNotDurableError", err)
	}
	if elapsed < attemptWriteBound || elapsed > attemptWriteBound+3*time.Second {
		t.Errorf("gave up after %s, want about %s", elapsed, attemptWriteBound)
	}
	assertCandidateUntouched(t, cand)
}

// The two marker writes are hidden behind the drain and the rotation
// (acceptance criterion 12): the intent write here lands only once the
// drain has polled the candidate, and the prepared write only once the
// rotation has started. Awaited before either, each would wait out its
// bound and refuse the promotion.
func TestEmergencyAttempt_WritesOverlapTheDrainAndTheRotation(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	intent := &attemptWrite{start: time.Now(), done: make(chan struct{})}
	prepared := &attemptWrite{start: time.Now(), done: make(chan struct{})}
	var intentOnce, preparedOnce sync.Once
	cand.OnPoll(func(int, *testutil.FakeReplicaState) {
		intentOnce.Do(func() { log.add("intent-landed"); close(intent.done) })
	})
	cand.OnFlush(func(context.Context) error {
		preparedOnce.Do(func() { log.add("prepared-landed"); close(prepared.done) })
		return nil
	})
	hooks := fatHooks(log, func() *attemptWrite { intent.start = time.Now(); return intent },
		func(attemptPrepared) *attemptWrite { prepared.start = time.Now(); return prepared }, true)
	start := time.Now()
	if _, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), hooks); err != nil {
		t.Fatalf("promotion: %v (events %v)", err, log.all())
	}
	if elapsed := time.Since(start); elapsed >= attemptWriteBound {
		t.Errorf("promotion took %s: a marker write was waited for on its own", elapsed)
	}
	if log.index("intent-landed") > log.index("stop") || log.index("prepared-landed") > log.index("clearsSent") {
		t.Fatalf("order %v", log.all())
	}
}

// The leadership check refuses the clears; nothing is sent.
func TestEmergencyAttempt_LeadershipUnprovenSendsNoClear(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	hooks := fatHooks(log, func() *attemptWrite { return fatDone(nil) },
		func(attemptPrepared) *attemptWrite { return fatDone(nil) }, false)
	_, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), hooks)
	var unproven *LeadershipUnprovenError
	if !errors.As(err, &unproven) || !unproven.HeldSince.Equal(time.Unix(1, 0)) {
		t.Fatalf("error %v, want LeadershipUnprovenError", err)
	}
	if log.index("clearsSent") >= 0 || log.index("clear-sro") >= 0 {
		t.Fatalf("a clear was sent: %v", log.all())
	}
	if st := cand.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatal("the candidate was made writable")
	}
}

// A clear that errors may have applied: with an attempt it is an
// ambiguous unconfirmed promotion the resolution decides, never a plain
// failure.
func TestEmergencyAttempt_ClearErrorIsAmbiguous(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	hooks := fatHooks(log, func() *attemptWrite { return fatDone(nil) },
		func(attemptPrepared) *attemptWrite { return fatDone(nil) }, true)
	gtid, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log, clearErr: errors.New("connection reset")}, fatOptions(log), hooks)
	var unconfirmed *PromotionUnconfirmedError
	if !errors.As(err, &unconfirmed) || !unconfirmed.Ambiguous || unconfirmed.ClearsAcknowledged {
		t.Fatalf("error %v, want an ambiguous PromotionUnconfirmedError", err)
	}
	if gtid != catchUpFenced {
		t.Errorf("promotion GTID %q, want the watermark %q", gtid, catchUpFenced)
	}
}

// Without hooks (no store wired) the promotion runs as before.
func TestEmergencyAttempt_NoHooksRunsAsBefore(t *testing.T) {
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	if _, err := fatRun(t, fatChecker{Checker: cand.Checker(), log: log}, fatOptions(log), nil); err != nil {
		t.Fatalf("promotion: %v", err)
	}
	if st := cand.State(); st.ReadOnly {
		t.Fatal("the candidate is not writable")
	}
}

// await: a nil write is a reused durable marker; a write that landed
// counts even past its bound.
func TestEmergencyAttempt_Await(t *testing.T) {
	ctx := context.Background()
	var w *attemptWrite
	if err := w.await(ctx, NewFailoverController(testutil.TestLogger()).clk(), time.Millisecond); err != nil {
		t.Fatalf("nil write: %v", err)
	}
	late := &attemptWrite{start: time.Now().Add(-time.Hour), done: make(chan struct{})}
	close(late.done)
	if err := late.await(ctx, NewFailoverController(testutil.TestLogger()).clk(), time.Millisecond); err != nil {
		t.Fatalf("a landed write past its bound: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	open := &attemptWrite{start: time.Now(), done: make(chan struct{})}
	if err := open.await(cancelled, NewFailoverController(testutil.TestLogger()).clk(), time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait: %v", err)
	}
}
