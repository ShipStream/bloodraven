package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// Fix round 2 of the emergency promotion attempt marker: the clears'
// deadline comes from the leadership check's own clock sample (verify F3,
// integration F1), and a guarded clear's acknowledgement is no proof that
// it changed the flag (verify F4, integration F4).

// fat2Server is the candidate's clock as the guarded fat session reads it.
const fat2Server = int64(1_900_000_000_000_000)

// fat2Checker pins guarded fat sessions.
type fat2Checker struct {
	fatChecker
	s *fat2State
}

// fat2State is what the guarded sessions of one candidate share.
type fat2State struct {
	mu sync.Mutex
	// deadlines are the server deadlines the guarded clears carried.
	deadlines []int64
	// confirmErr fails every identity probe after a clear was sent.
	confirmErr error
	cleared    bool
}

func (c fat2Checker) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := c.fatChecker.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return &fat2Session{fatSession: s.(*fatSession), st: c.s}, nil
}

// fat2Session is a fatSession that clears through mysql.GuardedClearer and
// reads the candidate's clock with its identity.
type fat2Session struct {
	*fatSession
	st *fat2State
}

var _ mysql.GuardedClearer = (*fat2Session)(nil)

func (s *fat2Session) ReadSessionIdentity(ctx context.Context) (mysql.SessionIdentity, error) {
	id, err := s.fatSession.ReadSessionIdentity(ctx)
	id.ServerTimeMicros = fat2Server
	return id, err
}

func (s *fat2Session) ClearSuperReadOnlyBefore(ctx context.Context, d int64) error {
	s.st.mu.Lock()
	s.st.deadlines = append(s.st.deadlines, d)
	s.st.cleared = true
	s.st.mu.Unlock()
	return s.SetSuperReadOnly(ctx, false)
}

func (s *fat2Session) ClearReadOnlyBefore(ctx context.Context, d int64) error {
	s.st.mu.Lock()
	s.st.deadlines = append(s.st.deadlines, d)
	s.st.mu.Unlock()
	return s.SetReadOnly(ctx, false)
}

func (s *fat2Session) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	s.st.mu.Lock()
	fail := s.st.cleared && s.st.confirmErr != nil
	err := s.st.confirmErr
	s.st.mu.Unlock()
	if fail {
		return mysql.IdentityProbe{}, err
	}
	return s.fatSession.ProbeIdentity(ctx)
}

// fat2Run runs an emergency promotion on the fake clock clk with hooks
// whose leadership check, once it has taken its clock sample, lets pause
// pass on clk: a process that stalls right after the check.
func fat2Run(t *testing.T, clk *clock.FakeClock, st *fat2State, pause time.Duration) (*fatLog, error) {
	t.Helper()
	log := &fatLog{}
	cand := catchUpCandidate(catchUpFenced)
	hooks := fatHooks(log, func() *attemptWrite { return fatDone(nil) }, func(attemptPrepared) *attemptWrite { return fatDone(nil) }, true)
	hooks.leadershipValid = func(time.Time) leadershipProof {
		log.add("leadership")
		p := leadershipProof{ok: true, heldSince: clk.Now(), deadline: clk.Now().Add(attemptClearBudget)}
		clk.Advance(pause)
		return p
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := NewFailoverController(testutil.TestLogger())
	f.clock = clk
	_, err := f.executeEmergency(ctx, fat2Checker{fatChecker: fatChecker{Checker: cand.Checker(), log: log}, s: st}, nil, "dc2", fatOptions(log), hooks)
	return log, err
}

// A process that stalls right after its leadership check carries the
// deadline the check proved to the server, not a window measured from
// when it resumed.
func TestEmergencyAttemptFix2_ClearDeadlineIsTheLeadershipCheckOwn(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(1_900_000_000, 0))
	st := &fat2State{}
	_, err := fat2Run(t, clk, st, 1500*time.Millisecond)
	if err != nil {
		t.Fatalf("promotion: %v", err)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if len(st.deadlines) != 2 {
		t.Fatalf("guarded clears sent: %v, want 2", st.deadlines)
	}
	// The snapshot was read at the check's clock sample (the fake clock
	// moved only inside the check), so the server deadline is the server
	// time at the snapshot plus attemptClearBudget, not plus the pause too.
	want := fat2Server + attemptClearBudget.Microseconds()
	for _, d := range st.deadlines {
		if d != want {
			t.Fatalf("server deadline %d, want %d (the leadership check's deadline; %+dµs off)", d, want, d-want)
		}
	}
}

// A process that resumes after the deadline its leadership check proved
// sends no clear at all.
func TestEmergencyAttemptFix2_NoClearAfterTheProvenDeadline(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(1_900_000_000, 0))
	st := &fat2State{}
	log, err := fat2Run(t, clk, st, attemptClearBudget)
	var unproven *LeadershipUnprovenError
	if !errors.As(err, &unproven) {
		t.Fatalf("err %v, want LeadershipUnprovenError", err)
	}
	if log.index("clearsSent") >= 0 || log.index("clear-sro") >= 0 || log.index("clear-ro") >= 0 {
		t.Fatalf("a clear was sent past the proven deadline: %v", log.all())
	}
}

// Both guarded clears acknowledged and the confirmation lost: an expired
// guard answers OK too, so the promotion is ambiguous, not acknowledged,
// and the marker's resolution decides.
func TestEmergencyAttemptFix2_GuardedClearsAcknowledgedAreAmbiguous(t *testing.T) {
	clk := clock.NewFakeClock(time.Unix(1_900_000_000, 0))
	st := &fat2State{confirmErr: errors.New("read tcp: connection reset by peer")}
	_, err := fat2Run(t, clk, st, 0)
	var unconfirmed *PromotionUnconfirmedError
	if !errors.As(err, &unconfirmed) {
		t.Fatalf("err %v, want PromotionUnconfirmedError", err)
	}
	if unconfirmed.ClearsAcknowledged || !unconfirmed.Ambiguous {
		t.Fatalf("guarded clears with a lost confirmation: ClearsAcknowledged=%v Ambiguous=%v, want false/true",
			unconfirmed.ClearsAcknowledged, unconfirmed.Ambiguous)
	}
}

// verify F6 / integration F6: with the markers unreadable, the poll-driven
// split-brain retry fences nobody on consecutive unchanged polls, whatever
// the failover record names; once the store reads again, the resolution
// records the marker's candidate as the authority.
func TestEmergencyAttemptFix2_SplitBrainRetryHeldByUnreadMarkers(t *testing.T) {
	f := newEatFixture(t)
	ctx := context.Background()
	a := f.prepared()
	a.PriorSequence = 1
	if err := f.store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
		t.Fatal(err)
	}
	f.store.mu.Lock()
	f.store.readErr[AttemptStoreAnnotation] = errors.New("etcdserver: request timed out")
	f.store.mu.Unlock()
	if err := f.tm.RestoreAttempts(ctx); err == nil {
		t.Fatal("setup: the restore read the markers")
	}
	// Both sites writable; the record names dc1, the unreadable marker dc2.
	f.dc1.mu.Lock()
	f.dc1.readOnly, f.dc1.superReadOnly = false, false
	f.dc1.mu.Unlock()
	f.dc2.mu.Lock()
	f.dc2.readOnly, f.dc2.superReadOnly = false, false
	f.dc2.gtidExecuted = eatWatermark + ",8a94f357-aab4-11df-86ab-c80aa9429563:1-3"
	f.dc2.mu.Unlock()
	f.tm.mu.Lock()
	f.tm.lastFailover, f.tm.lastFailoverTarget, f.tm.lastFailoverSequence = f.at.Add(-time.Hour), "dc1", 1
	for i := range f.tm.sites {
		f.tm.sites[i].state = state.StateWritable
	}
	f.tm.mu.Unlock()
	for poll := 1; poll <= 2; poll++ {
		f.tm.fenceReturningOldPrimary(ctx, state.CrossSiteAction{SplitBrain: true})
		for _, m := range []*eatMySQL{f.dc1, f.dc2} {
			m.mu.Lock()
			calls := m.superReadOnlyCalls
			m.mu.Unlock()
			if calls != 0 {
				t.Fatalf("poll %d: the split-brain retry fenced %s with the markers unreadable", poll, m.hostname)
			}
		}
	}
	f.store.mu.Lock()
	clear(f.store.readErr)
	f.store.mu.Unlock()
	if !f.tm.resolveEmergencyAttempts(ctx) {
		t.Fatal("the resolution did not record the readable marker's landed attempt")
	}
	if _, target, _ := f.record(); target != "dc2" {
		t.Fatalf("authority %q after the resolution, want dc2 (the marker's candidate)", target)
	}
}

// verify F2 / integration F2: an older attempt that landed is not recorded
// while a newer attempt made against the same record is unresolved, in
// this process and in the next one; once the newer one is proven not
// landed, the older one is recorded.
func TestEmergencyAttemptFix2_OlderLandedWaitsForNewerUnresolved(t *testing.T) {
	f := newEatFixture(t)
	ctx := context.Background()
	older := f.prepared() // X: dc2, took writes
	newer := f.prepared() // Y: dc1, unreachable
	newer.ID, newer.AttemptAt = "attempt-2", older.AttemptAt.Add(5*time.Second)
	newer.Candidate = AttemptCandidate{Site: "dc1", Hostname: "mysql-dc1-a", ServerUUID: eatOtherUUID, BootTime: eatBoot, ConnID: 77}
	newer.Members = []string{"dc2"}
	for _, a := range []EmergencyAttempt{older, newer} {
		if err := f.store.WriteAttempt(ctx, AttemptStoreAnnotation, a); err != nil {
			t.Fatal(err)
		}
	}
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted = eatWatermark + ",8a94f357-aab4-11df-86ab-c80aa9429563:1-3"
	f.dc2.mu.Unlock()
	f.dc1.pinErr = errors.New("connection refused")

	check := func(tm *TopologyManager, when string) {
		t.Helper()
		if tm.resolveEmergencyAttempts(ctx) {
			t.Fatalf("%s: the older attempt was recorded behind the newer unresolved one", when)
		}
		tm.mu.RLock()
		target, seq := tm.lastFailoverTarget, tm.lastFailoverSequence
		tm.mu.RUnlock()
		if target != "" || seq != 0 {
			t.Fatalf("%s: failover record %q #%d, want none", when, target, seq)
		}
		ids := map[string]bool{}
		for _, a := range tm.possibleWriterAttempts() {
			ids[a.ID] = true
		}
		if !ids["attempt-1"] || !ids["attempt-2"] {
			t.Fatalf("%s: possible writers %v, want both attempts", when, ids)
		}
	}
	if err := f.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	for poll := 1; poll <= 2; poll++ {
		check(f.tm, fmt.Sprintf("poll %d", poll))
	}
	// The next process restores both and decides the same.
	f2 := newEatFixture(t)
	f2.store, f2.dc1, f2.dc2 = f.store, f.dc1, f.dc2
	f2.tm = NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{f.dc1, f.dc2}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), f.clk)
	f2.tm.failoverCooldown = 0
	f2.tm.SetAttemptStore(f.store, "leader-c")
	if err := f2.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	check(f2.tm, "after a restart")

	// The newer candidate comes back read-only at its watermark: not
	// landed, and then the older attempt is recorded.
	f.dc1.mu.Lock()
	f.dc1.pinErr = nil
	f.dc1.identity = mysql.SessionIdentity{ServerUUID: eatOtherUUID, BootTime: eatBoot, ConnectionID: 5}
	f.dc1.mu.Unlock()
	if !f2.tm.resolveEmergencyAttempts(ctx) {
		t.Fatal("the older landed attempt was not recorded once the newer one resolved not landed")
	}
	f2.tm.mu.RLock()
	target := f2.tm.lastFailoverTarget
	f2.tm.mu.RUnlock()
	if target != "dc2" {
		t.Fatalf("the record names %q, want dc2", target)
	}
}

// integration F3: an attempt proven not landed is retired in a store
// before it releases anything; a marker whose removal failed is then never
// resolved again from GTIDs, so replication into the candidate after the
// release cannot turn it into a promotion in the next process. With no
// store accepting the retired marker, nothing is released.
func TestEmergencyAttemptFix2_RetiredBeforeRelease(t *testing.T) {
	ctx := context.Background()
	f := newEatFixture(t)
	f.restore(t, f.prepared())
	f.store.mu.Lock()
	f.store.delErr[AttemptStoreAnnotation] = errors.New("forbidden")
	f.store.delErr[AttemptStoreConfigMap] = errors.New("forbidden")
	f.store.mu.Unlock()
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	as, _ := f.store.ReadAttempts(ctx, AttemptStoreAnnotation)
	if len(as) != 1 || as[0].Phase != AttemptPhaseRetired || as[0].Outcome != AttemptNotLanded {
		t.Fatalf("stored markers %+v, want one retired notLanded marker", as)
	}
	// Recovery replicates into dc2 past the watermark, and a new process
	// restores the marker it could not remove.
	f.dc2.mu.Lock()
	f.dc2.gtidExecuted = eatWatermark + ",8a94f357-aab4-11df-86ab-c80aa9429563:1-30"
	f.dc2.mu.Unlock()
	tm2 := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{f.dc1, f.dc2}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), f.clk)
	tm2.SetAttemptStore(f.store, "leader-c")
	if err := tm2.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	if h := tm2.attemptHold(); h != "" {
		t.Fatalf("a retired marker holds the group: %q", h)
	}
	if tm2.resolveEmergencyAttempts(ctx) {
		t.Fatal("a retired marker was recorded as a promotion")
	}
	tm2.mu.RLock()
	target := tm2.lastFailoverTarget
	tm2.mu.RUnlock()
	if target != "" {
		t.Fatalf("failover record names %q after a retired marker", target)
	}

	// No store accepts the retired marker: the attempt stays held.
	g := newEatFixture(t)
	g.restore(t, g.prepared())
	g.store.mu.Lock()
	g.store.deny[AttemptStoreAnnotation] = errors.New("forbidden")
	g.store.deny[AttemptStoreConfigMap] = errors.New("forbidden")
	g.store.mu.Unlock()
	if got := g.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q with both stores denied, want unresolved", got)
	}
	if h := g.tm.attemptHold(); h == "" {
		t.Fatal("the attempt released its holds before its end was durable")
	}
	g.store.mu.Lock()
	clear(g.store.deny)
	g.store.mu.Unlock()
	if got := g.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q once a store accepts the retired marker, want %q", got, AttemptNotLanded)
	}
	if h := g.tm.attemptHold(); h != "" {
		t.Fatalf("hold %q after the retired marker was recorded", h)
	}
}
