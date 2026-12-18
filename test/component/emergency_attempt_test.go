package component

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The emergency promotion attempt marker across operator processes
// (plans/final.md §2.5): a promotion whose answer is lost is recorded, or
// proven not to have landed, by the next leader, and a statement the dead
// leader's session still holds can never land after the successor decided.

// attemptMemStore is an in-memory controller.AttemptStore whose writes
// complete inline, shared by the processes of a test like the API server.
type attemptMemStore struct {
	mu      sync.Mutex
	markers map[controller.AttemptStoreKind][]controller.EmergencyAttempt
	deny    map[controller.AttemptStoreKind]error
}

func newAttemptMemStore() *attemptMemStore {
	return &attemptMemStore{markers: map[controller.AttemptStoreKind][]controller.EmergencyAttempt{},
		deny: map[controller.AttemptStoreKind]error{}}
}

func (s *attemptMemStore) SynchronousAttemptWrites() bool { return true }

func (s *attemptMemStore) WriteAttempt(_ context.Context, kind controller.AttemptStoreKind, a controller.EmergencyAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.deny[kind]; err != nil {
		return err
	}
	other := controller.AttemptStoreConfigMap
	if kind == other {
		other = controller.AttemptStoreAnnotation
	}
	beside := func() ([]controller.EmergencyAttempt, error) { return s.markers[other], nil }
	next, err := controller.ApplyAttemptWrite(s.markers[kind], a, beside)
	if err != nil {
		return err
	}
	s.markers[kind] = next
	return nil
}

func (s *attemptMemStore) ReadAttempts(_ context.Context, kind controller.AttemptStoreKind) ([]controller.EmergencyAttempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]controller.EmergencyAttempt(nil), s.markers[kind]...), nil
}

func (s *attemptMemStore) DeleteAttempt(_ context.Context, kind controller.AttemptStoreKind, a controller.EmergencyAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markers[kind], _ = controller.ApplyAttemptDelete(s.markers[kind], a)
	return nil
}

func (s *attemptMemStore) all() []controller.EmergencyAttempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []controller.EmergencyAttempt
	for _, as := range s.markers {
		out = append(out, as...)
	}
	return out
}

// attemptMySQL is a server whose sessions have connection ids it lists,
// can end with KILL, and can hold the next SET super_read_only=OFF
// unexecuted (a statement delayed on its socket), or apply the next
// SET read_only=OFF and lose its answer.
type attemptMySQL struct {
	*mockMySQL
	uuid string
	boot int64

	mu        sync.Mutex
	next      uint64
	listed    map[uint64]bool
	killed    map[uint64]chan struct{}
	holdClear bool
	// holdRO holds the next read_only clear instead (the super_read_only
	// clear before it applies).
	holdRO  bool
	held    chan uint64 // the id of a session whose clear is held
	release chan struct{}
	loseAns bool
	applied map[uint64]bool // sessions whose clear applied
	// now is the server's clock (nil: the wall clock): a guarded clear
	// (mysql.GuardedClearer) run at or past its deadline changes nothing,
	// and expired counts those.
	now     func() time.Time
	expired int
	// evaluate makes the next held clear one the server evaluated before
	// it stalled (on LOCK_global_system_variables, verify F1): its guard is
	// decided when it is sent, a KILL leaves it listed and it installs its
	// value on release, past the deadline too. installing holds the ids of
	// such sessions until they end, true once one was killed.
	evaluate   bool
	installing map[uint64]bool
	// untagged makes the server list the promotion's sessions without
	// their program_name (performance_schema off), and tagErr fails the
	// read of it (mysql.PromotionTagVerifier).
	untagged mysql.PromotionUndiscoverableReason
	tagErr   error
	// rebooted: restart ran (its sidecar killed mysqld); a statement the
	// server held then ends unapplied.
	rebooted bool
	// roApplied holds the sessions whose read_only clear applied.
	roApplied map[uint64]bool
}

// readOnlyClearedBy reports whether session id's read_only clear applied.
func (m *attemptMySQL) readOnlyClearedBy(id uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.roApplied[id]
}

// restart models a mysqld restart, as the sidecar's kill of mysqld makes
// one: every session ends, a statement the server held (evaluated or not)
// is dropped unapplied, and the server boots read-only under the same
// server_uuid.
func (m *attemptMySQL) restart() {
	m.mu.Lock()
	m.boot += 3600
	m.rebooted = true
	for id := range m.listed {
		delete(m.listed, id)
	}
	for _, ch := range m.killed {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	m.installing = map[uint64]bool{}
	select {
	case <-m.release:
	default:
		close(m.release)
	}
	m.mu.Unlock()
	m.mockMySQL.mu.Lock()
	m.mockMySQL.readOnly, m.mockMySQL.superReadOnly = true, true
	m.mockMySQL.mu.Unlock()
}

func (m *attemptMySQL) serverMicros() int64 {
	if m.now != nil {
		return m.now().UnixMicro()
	}
	return time.Now().UnixMicro()
}

func (m *attemptMySQL) expiredClears() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.expired
}

func newAttemptMySQL(m *mockMySQL, uuid string) *attemptMySQL {
	return &attemptMySQL{mockMySQL: m, uuid: uuid, boot: 1_700_000_000, next: 100, listed: map[uint64]bool{},
		killed: map[uint64]chan struct{}{}, held: make(chan uint64, 1), release: make(chan struct{}), applied: map[uint64]bool{}}
}

func (m *attemptMySQL) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := m.mockMySQL.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.next++
	id := m.next
	m.listed[id] = true
	m.killed[id] = make(chan struct{})
	m.mu.Unlock()
	return &attemptSession{mockSession: s.(*mockSession), parent: m, id: id}, nil
}

func (m *attemptMySQL) appliedBy(id uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applied[id]
}

type attemptSession struct {
	*mockSession
	parent *attemptMySQL
	id     uint64
}

func (s *attemptSession) ReadSessionIdentity(context.Context) (mysql.SessionIdentity, error) {
	if s.closed {
		return mysql.SessionIdentity{}, errMockSessionClosed
	}
	s.parent.mockMySQL.mu.Lock()
	host := s.parent.mockMySQL.hostname
	s.parent.mockMySQL.mu.Unlock()
	s.parent.mu.Lock()
	boot := s.parent.boot
	s.parent.mu.Unlock()
	return mysql.SessionIdentity{ServerUUID: s.parent.uuid, Hostname: host, BootTime: boot, ConnectionID: s.id,
		ServerTimeMicros: s.parent.serverMicros()}, nil
}

func (s *attemptSession) ConnectionListed(_ context.Context, id uint64) (bool, error) {
	s.parent.mu.Lock()
	defer s.parent.mu.Unlock()
	return s.parent.listed[id], nil
}

func (s *attemptSession) KillConnection(_ context.Context, id uint64) error {
	s.parent.mu.Lock()
	defer s.parent.mu.Unlock()
	if _, ok := s.parent.installing[id]; ok {
		// MySQL installs the value it evaluated before the session ends:
		// it stays listed until then.
		s.parent.installing[id] = true
		return nil
	}
	if s.parent.listed[id] {
		delete(s.parent.listed, id)
		close(s.parent.killed[id])
	}
	return nil
}

// hold blocks a clear the server holds (holdClear for super_read_only,
// holdRO for read_only) until the session is killed (an error: the
// statement never ran) or released.
func (s *attemptSession) hold(ro bool) error {
	p := s.parent
	p.mu.Lock()
	hold := p.holdClear
	if ro {
		hold = p.holdRO
	}
	if hold {
		if ro {
			p.holdRO = false
		} else {
			p.holdClear = false
		}
	}
	killed := p.killed[s.id]
	p.mu.Unlock()
	if !hold {
		return nil
	}
	p.held <- s.id
	select {
	case <-killed:
		// ERROR 2013: the statement never ran.
		return errors.New("Lost connection to MySQL server during query")
	case <-p.release:
		return nil
	}
}

func (s *attemptSession) applySuperReadOnlyClear(ctx context.Context) error {
	err := s.mockSession.SetSuperReadOnly(ctx, false)
	if err == nil {
		s.parent.mu.Lock()
		s.parent.applied[s.id] = true
		s.parent.mu.Unlock()
	}
	return err
}

func (s *attemptSession) applyReadOnlyClear(ctx context.Context) error {
	err := s.mockSession.SetReadOnly(ctx, false)
	if err == nil {
		s.parent.mu.Lock()
		s.parent.applied[s.id] = true
		if s.parent.roApplied == nil {
			s.parent.roApplied = map[uint64]bool{}
		}
		s.parent.roApplied[s.id] = true
		lose := s.parent.loseAns
		s.parent.loseAns = false
		s.parent.mu.Unlock()
		if lose {
			return errors.New("invalid connection")
		}
	}
	return err
}

func (s *attemptSession) SetSuperReadOnly(ctx context.Context, on bool) error {
	if on {
		return s.mockSession.SetSuperReadOnly(ctx, on)
	}
	if err := s.hold(false); err != nil {
		return err
	}
	return s.applySuperReadOnlyClear(ctx)
}

func (s *attemptSession) SetReadOnly(ctx context.Context, on bool) error {
	if on {
		return s.mockSession.SetReadOnly(ctx, on)
	}
	if err := s.hold(true); err != nil {
		return err
	}
	return s.applyReadOnlyClear(ctx)
}

var (
	_ mysql.GuardedClearer       = (*attemptSession)(nil)
	_ mysql.PromotionTagVerifier = (*attemptSession)(nil)
)

// VerifyPromotionTag answers whether the server lists the session by the
// promotion's program_name: it does unless untagged (or tagErr) is set.
func (s *attemptSession) VerifyPromotionTag(context.Context) (mysql.PromotionDiscoverability, error) {
	if s.closed {
		return mysql.PromotionDiscoverability{}, errMockSessionClosed
	}
	s.parent.mu.Lock()
	defer s.parent.mu.Unlock()
	switch {
	case s.parent.tagErr != nil:
		return mysql.PromotionDiscoverability{}, s.parent.tagErr
	case s.parent.untagged != "":
		return mysql.PromotionDiscoverability{Reason: s.parent.untagged}, nil
	}
	return mysql.PromotionDiscoverability{Discoverable: true, ProgramName: mysql.ProgramNamePromotion}, nil
}

func (m *attemptMySQL) setUntagged(r mysql.PromotionUndiscoverableReason, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.untagged, m.tagErr = r, err
}

// guarded runs a clear the server may hold, then decides it on its own
// clock when it runs: at or past the deadline it changes nothing.
func (s *attemptSession) guarded(ro bool, deadline int64, apply func() error) error {
	if done, err := s.evaluated(ro, deadline, apply); done {
		return err
	}
	if err := s.hold(ro); err != nil {
		return err
	}
	if s.parent.serverMicros() >= deadline {
		s.parent.mu.Lock()
		s.parent.expired++
		s.parent.mu.Unlock()
		return nil
	}
	return apply()
}

// evaluated runs a guarded clear the server evaluates before it stalls
// (evaluate): the guard is decided now, the statement waits for release
// whatever a KILL does, then installs what it evaluated. It reports false
// when the clear is no such statement.
func (s *attemptSession) evaluated(ro bool, deadline int64, apply func() error) (bool, error) {
	p := s.parent
	p.mu.Lock()
	hold := p.holdClear
	if ro {
		hold = p.holdRO
	}
	if !hold || !p.evaluate {
		p.mu.Unlock()
		return false, nil
	}
	p.evaluate = false
	if ro {
		p.holdRO = false
	} else {
		p.holdClear = false
	}
	install := p.serverMicros() < deadline
	if p.installing == nil {
		p.installing = map[uint64]bool{}
	}
	p.installing[s.id] = false // true once killed
	p.mu.Unlock()
	p.held <- s.id
	<-p.release
	p.mu.Lock()
	rebooted := p.rebooted
	p.mu.Unlock()
	if rebooted {
		// The server restarted under the stalled statement.
		return true, errors.New("Lost connection to MySQL server during query")
	}
	var err error
	if install {
		err = apply()
	} else {
		p.mu.Lock()
		p.expired++
		p.mu.Unlock()
	}
	p.mu.Lock()
	if p.installing[s.id] {
		// The KILL that came meanwhile ends the session now.
		delete(p.listed, s.id)
		err = errors.New("Lost connection to MySQL server during query")
	}
	delete(p.installing, s.id)
	p.mu.Unlock()
	return true, err
}

func (s *attemptSession) ClearSuperReadOnlyBefore(ctx context.Context, deadline int64) error {
	return s.guarded(false, deadline, func() error { return s.applySuperReadOnlyClear(ctx) })
}

func (s *attemptSession) ClearReadOnlyBefore(ctx context.Context, deadline int64) error {
	return s.guarded(true, deadline, func() error { return s.applyReadOnlyClear(ctx) })
}

func (s *attemptSession) Close() error {
	s.parent.mu.Lock()
	delete(s.parent.listed, s.id)
	s.parent.mu.Unlock()
	return s.mockSession.Close()
}

// attemptLogLevel is the processes' log level (lower it to debug a test).
var attemptLogLevel = slog.LevelWarn

// attemptProcess is one operator process of a test: a manager wired to
// the shared store and failover record.
func attemptProcess(t *testing.T, name string, clk *clock.FakeClock, store *attemptMemStore, rec controller.FailoverStateRecorder,
	sites ...mysql.Checker) *controller.TopologyManager {
	t.Helper()
	return attemptProcessCooldown(t, name, clk, store, rec, 5*time.Minute, sites...)
}

// attemptProcessCooldown is attemptProcess with the anti-flap cooldown.
func attemptProcessCooldown(t *testing.T, name string, clk *clock.FakeClock, store *attemptMemStore, rec controller.FailoverStateRecorder,
	cooldown time.Duration, sites ...mysql.Checker) *controller.TopologyManager {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: attemptLogLevel}))
	siteCfg := defaultTwoSiteConfig()
	if len(sites) == 3 {
		siteCfg = append(siteCfg, controller.SiteTopologyConfig{
			Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3", Role: state.SiteRolePrimaryCandidate,
			TaintSelector: taintSelector("dc3"), Host: "mysql-lion-dc3.default.svc.cluster.local",
		})
	}
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             siteCfg,
		PollInterval:      int64(50 * time.Millisecond),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		FailoverCooldown:  int64(cooldown),
	}
	tm := controller.NewTopologyManagerWithClock(cfg, sites, controller.NewFailoverController(logger),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	tm.SetFailoverStateRecorder(rec)
	tm.SetAttemptStore(store, name)
	if err := tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatalf("%s: restore the attempt markers: %v", name, err)
	}
	return tm
}

// attemptRecords collects the failover records written.
type attemptRecords struct {
	mu   sync.Mutex
	recs []controller.FailoverRecord
}

func (r *attemptRecords) RecordFailoverState(_ context.Context, rec controller.FailoverRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, rec)
	return nil
}

func (r *attemptRecords) last() controller.FailoverRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.recs) == 0 {
		return controller.FailoverRecord{}
	}
	return r.recs[len(r.recs)-1]
}

const (
	attemptUUIDdc1 = "11111111-1111-1111-1111-111111111111"
	attemptUUIDdc2 = "22222222-2222-2222-2222-222222222222"
)

// Leader A's promotion of dc2 lands, but the answer to its last clear is
// lost: A records nothing and keeps the marker. A dies. Its successor B
// restores the marker, finds dc2 writable, and records the failover at the
// attempt's time: the old primary, back read-only, is never lifted beside
// dc2, and no second promotion follows.
func TestEmergencyAttempt_SuccessorRecordsALostPromotion(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	ctx := context.Background()

	a := attemptProcess(t, "leader-a", clk, store, rec, dc1, dc2)
	a.Poll(ctx)
	a.Poll(ctx)
	dc2.mu.Lock()
	dc2.loseAns = true
	dc2.mu.Unlock()
	dc1.setError(errDown)
	for i := 0; i < 10 && dc2.isReadOnly(); i++ {
		a.Poll(ctx)
	}
	if dc2.isReadOnly() {
		t.Fatal("setup: dc2 was not promoted")
	}
	if got := rec.last(); got.LastFailoverTarget == "dc2" {
		t.Fatal("setup: A recorded the promotion; the answer was not lost")
	}
	markers := store.all()
	if len(markers) != 1 || markers[0].Phase != controller.AttemptPhasePrepared {
		t.Fatalf("A left markers %+v, want one prepared marker", markers)
	}

	// A dies; dc1 comes back fenced. B starts from the durable state.
	dc1.respawn(true)
	b := attemptProcess(t, "leader-b", clk, store, rec, dc1, dc2)
	for i := 0; i < 6; i++ {
		b.Poll(ctx)
		clk.Advance(50 * time.Millisecond)
	}
	got := rec.last()
	if got.LastFailoverTarget != "dc2" || !got.LastFailover.Equal(markers[0].AttemptAt.UTC().Truncate(time.Second)) {
		t.Fatalf("record %+v, want dc2 at the attempt's time %s", got, markers[0].AttemptAt)
	}
	if !dc1.isReadOnly() {
		t.Fatal("the old primary was lifted beside the promoted dc2")
	}
	if dc2.isReadOnly() {
		t.Fatal("dc2 lost its writes")
	}
	if left := store.all(); len(left) != 0 {
		t.Fatalf("markers %+v left after the record", left)
	}
}

// [D2-a5] Leader A sends SET GLOBAL super_read_only=OFF on its pinned
// session and the statement is held on its way (a delayed socket). A dies.
// Successor B restores the prepared marker, finds the session still listed
// on the same boot, ends it with KILL, and only then reads the candidate:
// read-only at the watermark, the attempt did not land. The held
// statement can never apply after that decision.
func TestCrossLeaderDelayedClearAfterSuccessorResolution(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	dc1.now, dc2.now = clk.Now, clk.Now
	ctx := context.Background()

	a := attemptProcess(t, "leader-a", clk, store, rec, dc1, dc2)
	a.Poll(ctx)
	a.Poll(ctx)
	dc2.mu.Lock()
	dc2.holdClear = true
	dc2.mu.Unlock()
	dc1.setError(errDown)

	var stopA sync.WaitGroup
	stopA.Add(1)
	var aStopped sync.Mutex
	aDone := false
	go func() {
		defer stopA.Done()
		for i := 0; i < 20; i++ {
			aStopped.Lock()
			done := aDone
			aStopped.Unlock()
			if done {
				return
			}
			a.Poll(ctx)
		}
	}()
	var heldID uint64
	select {
	case heldID = <-dc2.held:
	case <-time.After(10 * time.Second):
		t.Fatal("setup: A never sent its clear")
	}
	aStopped.Lock()
	aDone = true // A's process is gone: it polls no more
	aStopped.Unlock()
	markers := store.all()
	if len(markers) != 1 || markers[0].Phase != controller.AttemptPhasePrepared || markers[0].Candidate.ConnID != heldID {
		t.Fatalf("markers %+v, want a prepared marker naming session %d", markers, heldID)
	}

	b := attemptProcess(t, "leader-b", clk, store, rec, dc1, dc2)
	polled := make(chan struct{})
	go func() {
		b.Poll(ctx)
		close(polled)
	}()
	select {
	case <-polled:
	case <-time.After(10 * time.Second):
		// The resolution waits on the (stopped) fake clock for a session
		// that stays listed: B did not end it.
		t.Fatal("B's first poll did not return: A's session was not ended")
	}
	dc2.mu.Lock()
	stillListed := dc2.listed[heldID]
	dc2.mu.Unlock()
	if stillListed {
		t.Fatal("B's resolution left A's session listed")
	}
	// Whatever B did, the server now runs a statement it still holds: on
	// the same clock reading, inside the clears' window, so only B's KILL
	// keeps it from applying.
	close(dc2.release)
	stopped := make(chan struct{})
	go func() {
		stopA.Wait()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("A's poll did not return after its held statement was released")
	}
	if dc2.appliedBy(heldID) {
		t.Fatal("A's delayed clear applied after B's resolution: B did not end its session")
	}
	for _, m := range store.all() {
		if m.ID == markers[0].ID {
			t.Fatalf("B kept the marker of an attempt it proved did not land: %+v", m)
		}
	}
	// B decides again, with dc1 still down: it promotes dc2 itself, on
	// its own session, and records it. A's statement is gone for good.
	for i := 0; i < 10 && dc2.isReadOnly(); i++ {
		b.Poll(ctx)
		clk.Advance(time.Second)
	}
	if dc2.appliedBy(heldID) {
		t.Fatal("A's delayed clear applied")
	}
	if dc2.isReadOnly() || rec.last().LastFailoverTarget != "dc2" {
		t.Fatalf("B did not promote dc2 after the attempt resolved not landed (record %+v)", rec.last())
	}
}

// [verify F1] As TestCrossLeaderDelayedClearAfterSuccessorResolution, but
// the server evaluated A's guarded clear inside its window before the
// statement stalled (it waits for LOCK_global_system_variables): B's KILL
// does not stop it, and the session stays listed. B must not decide the
// attempt did not land: it keeps it unresolved (no promotion of its own,
// no marker removed) until the statement installs its value, past the
// deadline, and then records the failover the attempt made.
func TestCrossLeaderEvaluatedClearOutlivesTheKill(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	dc1.now, dc2.now = clk.Now, clk.Now
	ctx := context.Background()

	a := attemptProcess(t, "leader-a", clk, store, rec, dc1, dc2)
	a.Poll(ctx)
	a.Poll(ctx)
	dc2.mu.Lock()
	dc2.holdRO, dc2.evaluate = true, true
	dc2.mu.Unlock()
	dc1.setError(errDown)
	heldID := func() uint64 {
		_, id, wait := pollUntilHeld(t, a, dc2)
		t.Cleanup(func() {
			select {
			case <-dc2.release:
			default:
				close(dc2.release)
			}
			wait()
		})
		return id
	}()
	if !dc2.isReadOnly() || dc2.isSuperReadOnly() {
		t.Fatal("setup: dc2 is not at read_only=1, super_read_only=0 with its read_only clear held")
	}
	markers := store.all()
	if len(markers) != 1 || markers[0].Candidate.ConnID != heldID {
		t.Fatalf("markers %+v, want a prepared marker naming session %d", markers, heldID)
	}

	b := attemptProcess(t, "leader-b", clk, store, rec, dc1, dc2)
	// The kill's wait passes on B's clock: the session stays listed.
	b.SetKillWaitSleepForSim(func(_ context.Context, d time.Duration) error {
		clk.Advance(d)
		return nil
	})
	for i := 0; i < 5; i++ {
		b.Poll(ctx)
		clk.Advance(time.Second)
	}
	dc2.mu.Lock()
	stillListed := dc2.listed[heldID]
	dc2.mu.Unlock()
	if !stillListed {
		t.Fatal("setup: the evaluated statement's session left the process list before it installed")
	}
	if !dc2.isReadOnly() {
		t.Fatal("dc2 became writable while the attempt was unresolved and its clear still held")
	}
	if left := store.all(); len(left) != 1 || left[0].ID != markers[0].ID {
		t.Fatalf("B removed or replaced the unresolved attempt's marker: %+v", left)
	}
	if rec.last().LastFailoverTarget != "" {
		t.Fatalf("B recorded a failover while the attempt was unresolved: %+v", rec.last())
	}

	// The lock frees: the statement installs what it evaluated, past the
	// clears' deadline, and its session ends.
	close(dc2.release)
	for i := 0; i < 20 && (store.all() != nil && len(store.all()) != 0); i++ {
		b.Poll(ctx)
		clk.Advance(time.Second)
	}
	if !dc2.appliedBy(heldID) || dc2.isReadOnly() {
		t.Fatal("A's evaluated clear did not install")
	}
	if dc2.expiredClears() != 0 {
		t.Fatal("the evaluated clear was decided on release, not when the server evaluated it")
	}
	if got := rec.last(); got.LastFailoverTarget != "dc2" {
		t.Fatalf("the failover record is %+v, want the attempt's promotion of dc2", got)
	}
	if left := store.all(); len(left) != 0 {
		t.Fatalf("markers %+v left after the record", left)
	}
}

// [fix round 4] As TestCrossLeaderEvaluatedClearOutlivesTheKill, but the
// lock the evaluated statement waits for never frees. Once A's session
// has stayed listed after B's KILL past the sidecars' fence budget, B
// demotes dc2 (every /active-site answer lists it in demotes), so dc2's
// sidecar ends the promotion sessions or kills mysqld. The restart drops
// the statement; B's next resolution reads a new boot, finds dc2 read-only
// at the watermark, ends the demotion and the attempt, and promotes dc2 on
// a session of its own.
func TestCrossLeaderStuckEvaluatedClearDemotesTheCandidate(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	dc1.now, dc2.now = clk.Now, clk.Now
	ctx := context.Background()

	a := attemptProcess(t, "leader-a", clk, store, rec, dc1, dc2)
	a.Poll(ctx)
	a.Poll(ctx)
	dc2.mu.Lock()
	dc2.holdRO, dc2.evaluate = true, true
	dc2.mu.Unlock()
	dc1.setError(errDown)
	_, heldID, waitA := pollUntilHeld(t, a, dc2)
	t.Cleanup(func() {
		dc2.mu.Lock()
		select {
		case <-dc2.release:
		default:
			close(dc2.release)
		}
		dc2.mu.Unlock()
		waitA()
	})
	markers := store.all()
	if len(markers) != 1 || markers[0].Candidate.ConnID != heldID {
		t.Fatalf("markers %+v, want a prepared marker naming session %d", markers, heldID)
	}

	b := attemptProcess(t, "leader-b", clk, store, rec, dc1, dc2)
	b.SetKillWaitSleepForSim(func(_ context.Context, d time.Duration) error {
		clk.Advance(d)
		return nil
	})
	demotesDC2 := func() bool {
		ans, _ := b.AnswerActiveSite(nil)
		_, member := ans.DemotionOf("dc2")
		return member
	}
	// The first resolution KILLs the session and finds it still listed:
	// within the bound nothing more happens.
	b.Poll(ctx)
	if demotesDC2() {
		t.Fatal("B demoted dc2 on the first resolution that found its session listed, before the bound")
	}
	bound := sidecar.NewFenceTiming(0, 0, 1).FenceBudget()
	for i := 0; i < 5 && !demotesDC2(); i++ {
		clk.Advance(time.Second)
		b.Poll(ctx)
	}
	if !demotesDC2() {
		t.Fatalf("B did not demote dc2 although A's session stayed listed after KILL past %s", bound)
	}
	if !dc2.isReadOnly() || rec.last().LastFailoverTarget != "" {
		t.Fatalf("the demotion changed more than the answers: dc2 read_only=%v, record %+v", dc2.isReadOnly(), rec.last())
	}
	if left := store.all(); len(left) != 1 || left[0].ID != markers[0].ID {
		t.Fatalf("B removed or replaced the unresolved attempt's marker: %+v", left)
	}

	// dc2's sidecar cannot end the session either and kills mysqld: the
	// restart drops the statement unapplied.
	dc2.restart()
	for i := 0; i < 10 && dc2.isReadOnly(); i++ {
		clk.Advance(time.Second)
		b.Poll(ctx)
	}
	if dc2.readOnlyClearedBy(heldID) {
		t.Fatal("A's evaluated read_only clear applied after the restart")
	}
	if demotesDC2() {
		t.Fatal("dc2 is still demoted after its attempt resolved")
	}
	if dc2.isReadOnly() || rec.last().LastFailoverTarget != "dc2" {
		t.Fatalf("B did not promote dc2 after the restart resolved the attempt (record %+v)", rec.last())
	}
	for _, m := range store.all() {
		if m.ID == markers[0].ID {
			t.Fatalf("B kept the marker of an attempt it proved did not land: %+v", m)
		}
	}
}

// [D2-a3] A lost clear left dc2 at read_only=1, super_read_only=0, and
// its marker is gone (discarded by hand). The re-assert of the recorded
// target dc1 does not lift it while dc2 reads super_read_only=0: dc2 is
// fenced first, and dc1 is lifted only past a peer proven read-only.
func TestReassertRefusesPartiallyClearedPeer(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	// Unidentified servers: the re-assert's pod gate (another pod of dc1
	// unheard) is not what this test is about.
	dc1m := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10"}
	dc2m := &mockMySQL{readOnly: true, superReadOnly: false, gtidExecuted: "uuid1:1-10"}
	var mu sync.Mutex
	liftedPastUnfenced := false
	lifts := 0
	dc1 := &liftSpyMySQL{mockMySQL: dc1m, onLift: func() {
		mu.Lock()
		defer mu.Unlock()
		lifts++
		if !dc2m.isSuperReadOnly() {
			liftedPastUnfenced = true
		}
	}}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             defaultTwoSiteConfig(),
		PollInterval:      int64(50 * time.Millisecond),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
	}
	tm := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2m}, controller.NewFailoverController(logger),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	tm.SetLastFailover(clk.Now().Add(-time.Hour))
	tm.SetLastFailoverTarget("dc1")
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		tm.Poll(ctx)
		clk.Advance(time.Second)
	}
	mu.Lock()
	defer mu.Unlock()
	if liftedPastUnfenced {
		t.Fatal("dc1 was lifted while dc2 read super_read_only=0")
	}
	if !dc2m.isSuperReadOnly() {
		t.Fatal("the partially cleared peer was not fenced")
	}
	if lifts == 0 || dc1m.isReadOnly() {
		t.Fatal("dc1 was never lifted once dc2 was fenced")
	}
}

// liftSpyMySQL runs onLift before a pinned session clears read_only.
type liftSpyMySQL struct {
	*mockMySQL
	onLift func()
}

func (m *liftSpyMySQL) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := m.mockMySQL.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return &liftSpySession{mockSession: s.(*mockSession), onLift: m.onLift}, nil
}

type liftSpySession struct {
	*mockSession
	onLift func()
}

func (s *liftSpySession) SetReadOnly(ctx context.Context, on bool) error {
	if !on {
		s.onLift()
	}
	return s.mockSession.SetReadOnly(ctx, on)
}

func (s *liftSpySession) SetSuperReadOnly(ctx context.Context, on bool) error {
	if !on {
		s.onLift()
	}
	return s.mockSession.SetSuperReadOnly(ctx, on)
}

// A marker neither store accepts holds the promotion: the candidate is
// sent nothing, and the promotion runs on the poll after a store accepts
// the write again.
func TestEmergencyAttempt_StoresDownHoldThePromotion(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	store.deny[controller.AttemptStoreAnnotation] = errors.New("forbidden")
	store.deny[controller.AttemptStoreConfigMap] = errors.New("forbidden")
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	ctx := context.Background()
	tm := attemptProcess(t, "leader-a", clk, store, rec, dc1, dc2)
	tm.Poll(ctx)
	tm.Poll(ctx)
	dc1.setError(errDown)
	for i := 0; i < 8; i++ {
		tm.Poll(ctx)
	}
	if !dc2.isReadOnly() || dc2.mockMySQL.stoppedReplica {
		t.Fatal("the candidate was touched without a durable marker")
	}
	store.mu.Lock()
	delete(store.deny, controller.AttemptStoreConfigMap)
	store.mu.Unlock()
	for i := 0; i < 3 && dc2.isReadOnly(); i++ {
		tm.Poll(ctx)
	}
	if dc2.isReadOnly() {
		t.Fatal("the promotion did not run once the ConfigMap store accepted the marker")
	}
	if got := rec.last(); got.LastFailoverTarget != "dc2" {
		t.Fatalf("record %+v, want dc2", got)
	}
}

// [fix round 4] A candidate whose server would list the promotion's
// session without its program_name (performance_schema off) is never
// promoted: the sidecar's end of the promotion sessions could miss that
// session, so the operator holds the promotion before it changes anything,
// with the candidate still replicating and no marker left behind, and
// retries it every poll. A read of the tag that fails holds it the same
// way. Once the server keeps the tag, the next poll promotes.
func TestEmergencyAttempt_UndiscoverableSessionHoldsThePromotion(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	dc2.setUntagged(mysql.PromotionUndiscoverablePerformanceSchemaOff, nil)
	ctx := context.Background()
	tm := attemptProcess(t, "leader-a", clk, store, rec, dc1, dc2)
	var mu sync.Mutex
	var reasons []controller.CrossSiteRetryReason
	tm.SetCrossSiteRetryObserverForSim(func(r controller.CrossSiteRetryReason) {
		mu.Lock()
		reasons = append(reasons, r)
		mu.Unlock()
	})
	held := func() int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, r := range reasons {
			if r == controller.CrossSiteRetryPromotionSession {
				n++
			}
		}
		return n
	}
	untouched := func(when string) {
		t.Helper()
		if !dc2.isReadOnly() || dc2.mockMySQL.stoppedReplica {
			t.Fatalf("%s: the candidate was touched (read_only=%v, replica stopped=%v)", when, dc2.isReadOnly(), dc2.mockMySQL.stoppedReplica)
		}
		if got := store.all(); len(got) != 0 {
			t.Fatalf("%s: markers left behind: %+v", when, got)
		}
		if got := rec.last(); got.LastFailoverTarget != "" {
			t.Fatalf("%s: a failover was recorded: %+v", when, got)
		}
	}
	tm.Poll(ctx)
	tm.Poll(ctx)
	dc1.setError(errDown)
	for i := 0; i < 8; i++ {
		tm.Poll(ctx)
	}
	untouched("performance_schema off")
	n := held()
	if n < 2 {
		t.Fatalf("the hold armed the promotion-session retry %d times, want every poll after the detection", n)
	}
	// A read of the tag that fails holds it too.
	dc2.setUntagged("", errors.New("invalid connection"))
	for i := 0; i < 3; i++ {
		tm.Poll(ctx)
	}
	untouched("tag read failing")
	if held() <= n {
		t.Fatal("a failed read of the tag did not hold the promotion")
	}
	// The server keeps the tag again: the next poll promotes.
	dc2.setUntagged("", nil)
	for i := 0; i < 3 && dc2.isReadOnly(); i++ {
		tm.Poll(ctx)
	}
	if dc2.isReadOnly() {
		t.Fatal("the promotion did not run once the server kept the promotion's tag")
	}
	if got := rec.last(); got.LastFailoverTarget != "dc2" {
		t.Fatalf("record %+v, want dc2", got)
	}
}

// [fix round 6, codex F4] Three sites: dc1 fails for good, and dc2 and
// dc3 hold the same transactions. dc2 ranks first, but its server would
// not list the promotion's session by its tag (a spec.mysqlConf override
// of performance_schema). Its promotion is refused, definitely, and the
// next selection passes it over for dc3, which holds everything dc2 holds:
// dc3 is promoted and dc2 is never touched. A dc3 that lacks a transaction
// dc2 holds is never chosen instead (the group stays without a writer
// rather than lose it), and neither is one while dc2's refusal is only a
// failed read of its tag.
func TestEmergencyAttempt_UndiscoverableCandidateYieldsToAnEquallyCurrentOne(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dc3GTID  string
		reason   mysql.PromotionUndiscoverableReason
		tagErr   error
		promoted bool
	}{
		{"equal sets", "uuid1:1-10", mysql.PromotionUndiscoverablePerformanceSchemaOff, nil, true},
		{"dc3 lacks a transaction of dc2", "uuid1:1-9", mysql.PromotionUndiscoverablePerformanceSchemaOff, nil, false},
		{"dc2's tag read fails", "uuid1:1-10", "", errors.New("invalid connection"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
			store := newAttemptMemStore()
			rec := &attemptRecords{}
			dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
			dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
			dc3 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: tc.dc3GTID, hostname: "mysql-dc3-a"},
				"33333333-3333-3333-3333-333333333333")
			for _, m := range []*attemptMySQL{dc1, dc2, dc3} {
				m.now = clk.Now
			}
			dc2.setUntagged(tc.reason, tc.tagErr)
			ctx := context.Background()
			tm := attemptProcessCooldown(t, "leader-a", clk, store, rec, 0, dc1, dc2, dc3)
			tm.Poll(ctx)
			tm.Poll(ctx)
			dc1.setError(errDown)
			for i := 0; i < 12 && dc3.isReadOnly(); i++ {
				tm.Poll(ctx)
				clk.Advance(250 * time.Millisecond)
			}
			if !dc2.isReadOnly() || dc2.mockMySQL.stoppedReplica {
				t.Fatalf("dc2 was touched (read_only=%v, replica stopped=%v)", dc2.isReadOnly(), dc2.mockMySQL.stoppedReplica)
			}
			if !tc.promoted {
				if !dc3.isReadOnly() {
					t.Fatal("dc3 was promoted over dc2")
				}
				if got := rec.last(); got.LastFailoverTarget != "" {
					t.Fatalf("a failover was recorded: %+v", got)
				}
				return
			}
			if dc3.isReadOnly() {
				t.Fatal("dc3, as current as the refused dc2, was never promoted")
			}
			if got := rec.last(); got.LastFailoverTarget != "dc3" {
				t.Fatalf("record %+v, want dc3", got)
			}
		})
	}
}

// pollUntilHeld polls p in a goroutine (its promotion blocks in a held
// clear) until a server of servers reports the held clear. It returns the
// server, the held session and a stop function that ends the polling and
// waits for the goroutine, bounded.
func pollUntilHeld(t *testing.T, p *controller.TopologyManager, servers ...*attemptMySQL) (*attemptMySQL, uint64, func()) {
	t.Helper()
	ctx := context.Background()
	var mu sync.Mutex
	done := false
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for i := 0; i < 20; i++ {
			mu.Lock()
			d := done
			mu.Unlock()
			if d {
				return
			}
			p.Poll(ctx)
		}
	}()
	cases := make(chan struct {
		m  *attemptMySQL
		id uint64
	}, len(servers))
	for _, m := range servers {
		go func() {
			select {
			case id := <-m.held:
				cases <- struct {
					m  *attemptMySQL
					id uint64
				}{m, id}
			case <-finished:
			}
		}()
	}
	var got struct {
		m  *attemptMySQL
		id uint64
	}
	select {
	case got = <-cases:
	case <-time.After(10 * time.Second):
		t.Fatal("setup: no clear was held")
	}
	mu.Lock()
	done = true // the process is gone: it polls no more
	mu.Unlock()
	return got.m, got.id, func() {
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			t.Fatal("the dead process's poll did not return after its held statement was released")
		}
	}
}

// [F4] Leader A's promotion of one replica (X) has its read_only clear held
// on the way. A dies and X becomes unreachable, so its successor B can end
// nothing on X. With the old primary dc1 still down, B fails over to the
// other replica (Y): it waits until A's clears' window has closed, and
// A's statement, once X runs it, leaves read_only as it is. One writer.
func TestEmergencyAttempt_ThreeSiteDelayedClearOutlivesNoSecondPromotion(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	store := newAttemptMemStore()
	rec := &attemptRecords{}
	dc1 := newAttemptMySQL(&mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc1-a"}, attemptUUIDdc1)
	dc2 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc2-a"}, attemptUUIDdc2)
	dc3 := newAttemptMySQL(&mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10", hostname: "mysql-dc3-a"},
		"33333333-3333-3333-3333-333333333333")
	for _, m := range []*attemptMySQL{dc1, dc2, dc3} {
		m.now = clk.Now
	}
	ctx := context.Background()
	a := attemptProcessCooldown(t, "leader-a", clk, store, rec, 0, dc1, dc2, dc3)
	a.Poll(ctx)
	a.Poll(ctx)
	for _, m := range []*attemptMySQL{dc2, dc3} {
		m.mu.Lock()
		m.holdRO = true
		m.mu.Unlock()
	}
	dc1.setError(errDown)
	x, heldID, waitA := pollUntilHeld(t, a, dc2, dc3)
	y := dc3
	if x == dc3 {
		y = dc2
	}
	for _, m := range []*attemptMySQL{dc2, dc3} {
		m.mu.Lock()
		m.holdRO = false
		m.mu.Unlock()
	}
	if x.isSuperReadOnly() || !x.isReadOnly() {
		t.Fatal("setup: the candidate is not at read_only=1, super_read_only=0 with its read_only clear held")
	}
	x.setError(errDown)

	b := attemptProcessCooldown(t, "leader-b", clk, store, rec, 0, dc1, dc2, dc3)
	restoredAt := clk.Now()
	var promotedAt time.Time
	for i := 0; i < 60 && promotedAt.IsZero(); i++ {
		b.Poll(ctx)
		if !y.isReadOnly() {
			promotedAt = clk.Now()
		}
		clk.Advance(250 * time.Millisecond)
	}
	if promotedAt.IsZero() {
		t.Fatal("B never failed over to the other replica")
	}
	if window := restoredAt.Add(2 * time.Second); promotedAt.Before(window) {
		t.Fatalf("the other replica was promoted at %s, inside A's clears' window (until %s)", promotedAt, window)
	}
	// X comes back and runs A's statement.
	x.setError(nil)
	close(x.release)
	waitA()
	if !x.isReadOnly() {
		t.Fatalf("A's read_only clear (session %d) applied after the other replica's promotion: two writers", heldID)
	}
	if x.expiredClears() != 1 {
		t.Fatalf("expired guarded clears %d, want A's one", x.expiredClears())
	}
	if y.isReadOnly() {
		t.Fatal("the promoted replica lost its writes")
	}
}

// The re-assert's fence of a peer that reads read_only=1,
// super_read_only=0 is the operator's bounded fence (mysql.RunFence): a
// peer that runs a master key rotation is not written to (the SET would
// queue behind the rotation and stall its applier), and the lift waits
// for the rotation's end, when the peer is fenced and dc1 lifted.
func TestReassertDefersAPeerThatRotates(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	dc1m := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: "uuid1:1-10"}
	dc2m := &mockMySQL{readOnly: true, superReadOnly: false, gtidExecuted: "uuid1:1-10", rotations: []uint64{7001}}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             defaultTwoSiteConfig(),
		PollInterval:      int64(50 * time.Millisecond),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
	}
	tm := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1m, dc2m}, controller.NewFailoverController(logger),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	tm.SetLastFailover(clk.Now().Add(-time.Hour))
	tm.SetLastFailoverTarget("dc1")
	ctx := context.Background()
	for i := 0; i < 6; i++ {
		tm.Poll(ctx)
		clk.Advance(time.Second)
	}
	dc2m.mu.Lock()
	behind := dc2m.fenceBehindRotation
	dc2m.mu.Unlock()
	if behind != 0 {
		t.Fatalf("%d fence writes were sent to the read-only peer while it rotated", behind)
	}
	if !dc1m.isReadOnly() {
		t.Fatal("dc1 was lifted beside a peer at super_read_only=0")
	}
	dc2m.mu.Lock()
	dc2m.rotations = nil
	dc2m.mu.Unlock()
	for i := 0; i < 6 && dc1m.isReadOnly(); i++ {
		tm.Poll(ctx)
		clk.Advance(time.Second)
	}
	if !dc2m.isSuperReadOnly() || dc1m.isReadOnly() {
		t.Fatalf("after the rotation: peer super_read_only=%v, dc1 read_only=%v; want the peer fenced and dc1 lifted",
			dc2m.isSuperReadOnly(), dc1m.isReadOnly())
	}
}
