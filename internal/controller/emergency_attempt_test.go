package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/leaderlease"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// The resolution of emergency promotion attempts, branch by branch, and
// what an unresolved attempt changes about the manager's other decisions.

const (
	eatUUID      = "8a94f357-aab4-11df-86ab-c80aa9429563"
	eatOtherUUID = "11111111-2222-3333-4444-555555555555"
	eatWatermark = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"
	eatBoot      = int64(1_700_000_000)
	eatConnID    = uint64(77)
	eatGroupUID  = "uid-lion"
)

// eatStore is an in-memory AttemptStore whose writes complete inline.
type eatStore struct {
	mu      sync.Mutex
	markers map[AttemptStoreKind][]EmergencyAttempt
	deny    map[AttemptStoreKind]error
	readErr map[AttemptStoreKind]error
	delErr  map[AttemptStoreKind]error
	// lost applies a write to the store and then fails it: its answer
	// was lost, so the writer does not know it landed.
	lost map[AttemptStoreKind]error
	// afterDelete runs after each successful delete, with the store
	// unlocked.
	afterDelete func(kind AttemptStoreKind)
}

func newEatStore() *eatStore {
	return &eatStore{markers: map[AttemptStoreKind][]EmergencyAttempt{}, deny: map[AttemptStoreKind]error{}, readErr: map[AttemptStoreKind]error{}, delErr: map[AttemptStoreKind]error{}}
}

func (s *eatStore) SynchronousAttemptWrites() bool { return true }

func (s *eatStore) WriteAttempt(_ context.Context, kind AttemptStoreKind, a EmergencyAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.deny[kind]; err != nil {
		return err
	}
	beside := func() ([]EmergencyAttempt, error) { return s.markers[otherAttemptStore(kind)], nil }
	next, err := ApplyAttemptWrite(s.markers[kind], a, beside)
	if err != nil {
		return err
	}
	s.markers[kind] = next
	return s.lost[kind]
}

func (s *eatStore) ReadAttempts(_ context.Context, kind AttemptStoreKind) ([]EmergencyAttempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.readErr[kind]; err != nil {
		return nil, err
	}
	return append([]EmergencyAttempt(nil), s.markers[kind]...), nil
}

func (s *eatStore) DeleteAttempt(_ context.Context, kind AttemptStoreKind, a EmergencyAttempt) error {
	s.mu.Lock()
	if err := s.delErr[kind]; err != nil {
		s.mu.Unlock()
		return err
	}
	s.markers[kind], _ = ApplyAttemptDelete(s.markers[kind], a)
	after := s.afterDelete
	s.mu.Unlock()
	if after != nil {
		after(kind)
	}
	return nil
}

func (s *eatStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, as := range s.markers {
		n += len(as)
	}
	return n
}

// eatMySQL is a mock that identifies its sessions and lists, kills and
// keeps connections.
type eatMySQL struct {
	*mockMySQL
	mu       sync.Mutex
	identity mysql.SessionIdentity
	pinErr   error
	listed   map[uint64]bool
	stuck    bool // a killed connection stays listed
	// listErrAfterKill, when set, fails every listing of a connection
	// after its KILL (a partition that cuts the resolution's session).
	listErrAfterKill error
	killed           []uint64
	afterKill        func()
	// onClone runs after CLONE INSTANCE was issued into this server.
	onClone func()
	// onDonorList runs after clone_valid_donor_list was set, which
	// BootstrapReplica does after it lowered super_read_only and before
	// CLONE INSTANCE.
	onDonorList func()
}

func (m *eatMySQL) SetCloneDonorList(ctx context.Context, donor string) error {
	err := m.mockMySQL.SetCloneDonorList(ctx, donor)
	m.mu.Lock()
	hook := m.onDonorList
	m.mu.Unlock()
	if hook != nil {
		hook()
	}
	return err
}

// CloneInstance refuses, as MySQL does, while super_read_only is ON.
func (m *eatMySQL) CloneInstance(ctx context.Context, user, host, password string, useSSL bool, timeoutSec int) error {
	m.mockMySQL.mu.Lock()
	sro := m.mockMySQL.superReadOnly
	m.mockMySQL.mu.Unlock()
	if sro {
		return errors.New("Error 1290 (HY000): The MySQL server is running with the --super-read-only option so it cannot execute this statement")
	}
	err := m.mockMySQL.CloneInstance(ctx, user, host, password, useSSL, timeoutSec)
	m.mu.Lock()
	hook := m.onClone
	m.mu.Unlock()
	if hook != nil {
		hook()
	}
	return err
}

func (m *eatMySQL) PinSession(context.Context) (mysql.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pinErr != nil {
		return nil, m.pinErr
	}
	return mysql.CheckerSession(m), nil
}

func (m *eatMySQL) ReadSessionIdentity(context.Context) (mysql.SessionIdentity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.identity, nil
}

// ReadGTIDSnapshot answers @@server_uuid from the session identity, as a
// real server does on one session.
func (m *eatMySQL) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	m.mockMySQL.mu.Lock()
	gtid, err := m.mockMySQL.gtidExecuted, m.mockMySQL.err
	m.mockMySQL.mu.Unlock()
	if err != nil {
		return mysql.GTIDSnapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return mysql.GTIDSnapshot{ServerUUID: m.identity.ServerUUID, GtidExecuted: gtid, ConnectionID: m.identity.ConnectionID, BootTime: m.identity.BootTime}, nil
}

func (m *eatMySQL) ConnectionListed(_ context.Context, id uint64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErrAfterKill != nil && slices.Contains(m.killed, id) {
		return false, m.listErrAfterKill
	}
	return m.listed[id], nil
}

func (m *eatMySQL) KillConnection(_ context.Context, id uint64) error {
	m.mu.Lock()
	m.killed = append(m.killed, id)
	if !m.stuck {
		delete(m.listed, id)
	}
	after := m.afterKill
	m.mu.Unlock()
	if after != nil {
		after()
	}
	return nil
}

func (m *eatMySQL) killedIDs() []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]uint64(nil), m.killed...)
}

// eatFixture is a two-site manager with an attempt store, an Event
// recorder and a fake clock; dc2 is the candidate the markers name.
type eatFixture struct {
	tm       *TopologyManager
	store    *eatStore
	rec      *record.FakeRecorder
	clk      *clock.FakeClock
	dc1, dc2 *eatMySQL
	at       time.Time
}

func newEatFixture(t *testing.T) *eatFixture {
	t.Helper()
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	dc1 := &eatMySQL{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: eatWatermark, hostname: "mysql-dc1-a"},
		identity: mysql.SessionIdentity{ServerUUID: eatOtherUUID, BootTime: eatBoot, ConnectionID: 5}}
	dc2 := &eatMySQL{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: eatWatermark, hostname: "mysql-dc2-a"},
		identity: mysql.SessionIdentity{ServerUUID: eatUUID, BootTime: eatBoot, ConnectionID: 9}, listed: map[uint64]bool{}}
	tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{dc1, dc2}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	tm.failoverCooldown = 0
	store := newEatStore()
	rec := record.NewFakeRecorder(50)
	tm.SetAttemptStore(store, "leader-b")
	tm.SetAttemptEvents(rec, &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "default", UID: eatGroupUID}})
	return &eatFixture{tm: tm, store: store, rec: rec, clk: clk, dc1: dc1, dc2: dc2, at: clk.Now().Add(-10 * time.Second)}
}

// prepared is a prepared marker of a promotion of dc2 past dc1.
func (f *eatFixture) prepared() EmergencyAttempt {
	return EmergencyAttempt{V: emergencyAttemptVersion, ID: "attempt-1", Phase: AttemptPhasePrepared, GroupUID: eatGroupUID,
		Candidate: AttemptCandidate{Site: "dc2", Hostname: "mysql-dc2-a", ServerUUID: eatUUID, BootTime: eatBoot, ConnID: eatConnID},
		AttemptAt: f.at, Members: []string{"dc1"}, Watermark: eatWatermark, WatermarkKnown: true, LeaderIdentity: "leader-a"}
}

// restore stores a in the annotation store and restores the manager.
func (f *eatFixture) restore(t *testing.T, a EmergencyAttempt) {
	t.Helper()
	if err := f.store.WriteAttempt(context.Background(), AttemptStoreAnnotation, a); err != nil {
		t.Fatal(err)
	}
	if err := f.tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatalf("restore: %v", err)
	}
}

func (f *eatFixture) resolve(t *testing.T) AttemptOutcome {
	t.Helper()
	ts := f.tm.trackedAttempts()
	if len(ts) != 1 {
		t.Fatalf("%d tracked attempts, want 1", len(ts))
	}
	return f.tm.resolveEmergencyAttempt(context.Background(), ts[0])
}

func (f *eatFixture) events() []string {
	var out []string
	for {
		select {
		case e := <-f.rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func eatHasEvent(events []string, reason string) bool {
	for _, e := range events {
		if strings.Contains(e, " "+reason+" ") {
			return true
		}
	}
	return false
}

func (f *eatFixture) record() (time.Time, string, string) {
	f.tm.mu.RLock()
	defer f.tm.mu.RUnlock()
	return f.tm.lastFailover, f.tm.lastFailoverTarget, f.tm.promotionGtidExecuted
}

func TestEmergencyAttemptResolve_IntentIsNotSent(t *testing.T) {
	f := newEatFixture(t)
	a := f.prepared()
	a.Phase = AttemptPhaseIntent
	f.restore(t, a)
	if len(f.tm.possibleWriterAttempts()) != 0 {
		t.Fatal("an intent marker made its candidate a possible writer")
	}
	if got := f.resolve(t); got != AttemptNotSent {
		t.Fatalf("outcome %q, want %q", got, AttemptNotSent)
	}
	if f.store.count() != 0 || len(f.tm.trackedAttempts()) != 0 {
		t.Fatal("the intent marker was kept")
	}
}

func TestEmergencyAttemptResolve_StaleWhenTheRecordHoldsIt(t *testing.T) {
	f := newEatFixture(t)
	a := f.prepared()
	f.tm.mu.Lock()
	f.tm.lastFailover, f.tm.lastFailoverTarget, f.tm.lastFailoverSequence = a.AttemptAt, "dc2", 1
	f.tm.promotionGtidExecuted = eatWatermark
	f.tm.mu.Unlock()
	// Restored from a durable copy that holds the attempt's watermark too
	// (one without it keeps the marker).
	f.tm.noteRestoredFailoverRecord(FailoverRecord{LastFailover: a.AttemptAt, LastFailoverTarget: "dc2", PromotionGtidExecuted: eatWatermark, Sequence: 1})
	f.restore(t, a)
	if got := f.resolve(t); got != AttemptStale {
		t.Fatalf("outcome %q, want %q", got, AttemptStale)
	}
	if f.store.count() != 0 {
		t.Fatal("the stale marker was kept")
	}
}

func TestEmergencyAttemptResolve_StaleWhenALaterFailoverIsRecorded(t *testing.T) {
	f := newEatFixture(t)
	a := f.prepared()
	f.tm.mu.Lock()
	f.tm.lastFailover, f.tm.lastFailoverTarget, f.tm.lastFailoverSequence = f.clk.Now(), "dc1", 3
	f.tm.mu.Unlock()
	f.restore(t, a)
	if got := f.resolve(t); got != AttemptStale {
		t.Fatalf("outcome %q, want %q", got, AttemptStale)
	}
}

func TestEmergencyAttemptResolve_AnotherIncarnationIsStale(t *testing.T) {
	f := newEatFixture(t)
	a := f.prepared()
	a.GroupUID = "uid-before"
	f.restore(t, a)
	if got := f.resolve(t); got != AttemptStale {
		t.Fatalf("outcome %q, want %q", got, AttemptStale)
	}
}

// Unreachable: unresolved. Until it resolves the candidate is a suspect,
// the newest authority and the cooldown's start, and the re-assert lifts
// no other site.
func TestEmergencyAttemptResolve_UnreachableCandidateStaysAPossibleWriter(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.pinErr = errors.New("connection refused")
	f.tm.mu.Lock()
	f.tm.lastFailoverTarget = "dc1"
	f.tm.sites[0].state, f.tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
	f.tm.promotionGtidExecuted = eatWatermark
	f.tm.mu.Unlock()
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved", got)
	}
	if f.store.count() != 1 {
		t.Fatal("the unresolved marker was removed")
	}
	if got := f.tm.possibleOldPrimaries("dc1"); len(got) == 0 || !eatContains(got, "dc2") {
		t.Errorf("suspect set of a failover to dc1 = %v, want dc2 in it", got)
	}
	if site, at := f.tm.unresolvedAttemptAuthority(); site != "dc2" || !at.Equal(f.at) {
		t.Errorf("authority %q at %s, want dc2 at %s", site, at, f.at)
	}
	if start := f.tm.attemptCooldownStart(time.Time{}); !start.Equal(f.at) {
		t.Errorf("cooldown counts from %s, want the attempt's %s", start, f.at)
	}
	if f.tm.checkPrimaryReassert(context.Background()) {
		t.Fatal("the re-assert lifted dc1 while an attempt to dc2 is unresolved")
	}
	if ro, _ := f.dc1.CheckReadOnly(context.Background()); !ro {
		t.Fatal("dc1 was made writable")
	}
	if !eatHasEvent(f.events(), v1beta1.EventFailoverAttemptUnresolved) {
		t.Error("no FailoverAttemptUnresolved Event")
	}
	if v := promtestutil.ToFloat64(metrics.FailoverAttemptUnresolved.WithLabelValues("", "lion")); v != 1 {
		t.Errorf("bloodraven_failover_attempt_unresolved = %v, want 1", v)
	}
	// The Warning is rate-limited.
	f.resolve(t)
	if eatHasEvent(f.events(), v1beta1.EventFailoverAttemptUnresolved) {
		t.Error("a second FailoverAttemptUnresolved Event within the interval")
	}
}

func TestEmergencyAttemptResolve_ACloneSupersedesIt(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.identity.ServerUUID = eatOtherUUID
	f.dc2.mockMySQL.readOnly = false // whatever it does now is not the attempt's
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != AttemptSuperseded {
		t.Fatalf("outcome %q, want %q", got, AttemptSuperseded)
	}
	if _, target, _ := f.record(); target != "" {
		t.Fatalf("a superseded attempt was recorded (target %q)", target)
	}
}

// Writable: landed. Recorded at the attempt's time, counted once, and the
// commit is idempotent.
func TestEmergencyAttemptResolve_WritableCandidateLanded(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.mockMySQL.readOnly, f.dc2.mockMySQL.superReadOnly = false, false
	f.restore(t, f.prepared())
	before := promtestutil.ToFloat64(metrics.FailoversTotal.WithLabelValues("dc2"))
	calls := 0
	f.tm.EmergencyFailoverCallback = func(context.Context, string, string) { calls++ }
	if got := f.resolve(t); got != AttemptLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptLanded)
	}
	at, target, gtid := f.record()
	if target != "dc2" || !at.Equal(f.at) || gtid != eatWatermark {
		t.Fatalf("record (%s, %q, %q), want (%s, dc2, %q)", at, target, gtid, f.at, eatWatermark)
	}
	if after := promtestutil.ToFloat64(metrics.FailoversTotal.WithLabelValues("dc2")); after != before+1 {
		t.Fatalf("FailoversTotal moved by %v, want 1", after-before)
	}
	if calls != 1 {
		t.Fatalf("callback ran %d times, want 1", calls)
	}
	// A second commit of the same attempt (an heir's, a crash replay) is
	// the same event: not counted again.
	run := &emergencyAttemptRun{t: &trackedAttempt{a: f.prepared()}}
	if f.tm.commitEmergencyPromotion(context.Background(), run, "dc2", eatWatermark, false, fenceProof{}) {
		t.Error("a second commit of the same attempt reported a first commit")
	}
	if after := promtestutil.ToFloat64(metrics.FailoversTotal.WithLabelValues("dc2")); after != before+1 {
		t.Fatalf("FailoversTotal moved by %v after a repeated commit, want 1", after-before)
	}
	if !eatHasEvent(f.events(), v1beta1.EventFailoverAttemptResolved) {
		t.Error("no FailoverAttemptResolved Event")
	}
}

// A landed attempt whose marker removal failed after its record became
// durable is removed by the next resolution of the same process, so it
// does not hold one of the store's slots until the next process starts.
func TestEmergencyAttemptResolve_RecordedMarkerRemovalIsRetried(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.mockMySQL.readOnly, f.dc2.mockMySQL.superReadOnly = false, false
	f.restore(t, f.prepared())
	f.store.mu.Lock()
	f.store.delErr[AttemptStoreAnnotation] = errors.New("conflict")
	f.store.mu.Unlock()
	if got := f.resolve(t); got != AttemptLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptLanded)
	}
	if f.store.count() != 1 || len(f.tm.trackedAttempts()) != 1 {
		t.Fatalf("store holds %d markers, %d tracked; want the failed removal kept for a retry", f.store.count(), len(f.tm.trackedAttempts()))
	}
	f.store.mu.Lock()
	delete(f.store.delErr, AttemptStoreAnnotation)
	f.store.mu.Unlock()
	if got := f.resolve(t); got != attemptKept {
		t.Fatalf("outcome %q, want %q", got, attemptKept)
	}
	if f.store.count() != 0 || len(f.tm.trackedAttempts()) != 0 {
		t.Fatalf("store holds %d markers, %d tracked after the retry; want none", f.store.count(), len(f.tm.trackedAttempts()))
	}
	if _, target, _ := f.record(); target != "dc2" {
		t.Fatalf("record target %q, want dc2", target)
	}
}

// Read-only with exactly the watermark: not landed. The marker goes, and
// the decision is retried.
func TestEmergencyAttemptResolve_ReadOnlyAtTheWatermarkNotLanded(t *testing.T) {
	f := newEatFixture(t)
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	if f.store.count() != 0 || len(f.tm.trackedAttempts()) != 0 {
		t.Fatal("the marker was kept")
	}
	f.tm.mu.RLock()
	reason := f.tm.crossSiteRetryReason
	f.tm.mu.RUnlock()
	if reason != CrossSiteRetryFailoverFailed {
		t.Errorf("retry reason %q, want %q", reason, CrossSiteRetryFailoverFailed)
	}
	if _, target, _ := f.record(); target != "" {
		t.Fatalf("a failed attempt was recorded (target %q)", target)
	}
}

// A partial clear (super_read_only lost, read_only kept) is fenced again
// before the attempt counts as not landed.
func TestEmergencyAttemptResolve_PartialClearIsFencedAgain(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.mockMySQL.superReadOnly = false
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	if sro, _ := f.dc2.CheckSuperReadOnly(context.Background()); !sro {
		t.Fatal("super_read_only was not raised again")
	}
}

func TestEmergencyAttemptResolve_TransactionsPastTheWatermarkLanded(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.mockMySQL.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10," + eatUUID + ":1-3"
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != AttemptLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptLanded)
	}
}

func TestEmergencyAttemptResolve_DivergedStaysUnresolved(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.mockMySQL.gtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-9"
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved", got)
	}
	if !eatHasEvent(f.events(), v1beta1.EventFailoverAttemptDiverged) {
		t.Error("no FailoverAttemptDiverged Event")
	}
	// Every later poll finds it diverged again: the Event (and the ERROR
	// line) are not repeated on each of them.
	for i := 0; i < 3; i++ {
		if got := f.resolve(t); got != attemptUnresolved {
			t.Fatalf("outcome %q, want unresolved", got)
		}
	}
	if eatHasEvent(f.events(), v1beta1.EventFailoverAttemptDiverged) {
		t.Error("FailoverAttemptDiverged repeated on every poll")
	}
}

func TestEmergencyAttemptResolve_UnknownWatermarkLandedWithoutOne(t *testing.T) {
	f := newEatFixture(t)
	a := f.prepared()
	a.Watermark, a.WatermarkKnown = "", false
	f.restore(t, a)
	if got := f.resolve(t); got != AttemptLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptLanded)
	}
	if _, target, gtid := f.record(); target != "dc2" || gtid != "" {
		t.Fatalf("record target %q watermark %q, want dc2 and none", target, gtid)
	}
}

// The attempt's session, still listed on the same boot, is ended before
// the flags are read.
func TestEmergencyAttemptResolve_ZombieSessionIsKilled(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.listed[eatConnID] = true
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	if got := f.dc2.killedIDs(); len(got) != 1 || got[0] != eatConnID {
		t.Fatalf("killed %v, want [%d]", got, eatConnID)
	}
}

// A session KILL does not remove from the list keeps the attempt
// unresolved: its statement may still apply.
func TestEmergencyAttemptResolve_SessionThatOutlivesTheKillIsUnresolved(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.listed[eatConnID], f.dc2.stuck = true, true
	f.restore(t, f.prepared())
	done := make(chan AttemptOutcome)
	go func() { done <- f.resolve(t) }()
	for {
		select {
		case got := <-done:
			if got != attemptUnresolved {
				t.Fatalf("outcome %q, want unresolved", got)
			}
			return
		case <-time.After(time.Millisecond):
			f.clk.Advance(100 * time.Millisecond)
		}
	}
}

// After a restart the connection id names another session: no KILL.
func TestEmergencyAttemptResolve_AnotherBootKillsNothing(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.identity.BootTime = eatBoot + 3600
	f.dc2.listed[eatConnID] = true // reused by the restarted server
	f.restore(t, f.prepared())
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	if got := f.dc2.killedIDs(); len(got) != 0 {
		t.Fatalf("killed %v on another boot", got)
	}
}

// Restore merges both stores by id at the later phase, and fails when a
// store cannot be read.
func TestEmergencyAttemptRestore(t *testing.T) {
	f := newEatFixture(t)
	intent := f.prepared()
	intent.Phase = AttemptPhaseIntent
	ctx := context.Background()
	if err := f.store.WriteAttempt(ctx, AttemptStoreAnnotation, intent); err != nil {
		t.Fatal(err)
	}
	if err := f.store.WriteAttempt(ctx, AttemptStoreConfigMap, f.prepared()); err != nil {
		t.Fatal(err)
	}
	if err := f.tm.RestoreAttempts(ctx); err != nil {
		t.Fatal(err)
	}
	as := f.tm.possibleWriterAttempts()
	if len(as) != 1 || as[0].Phase != AttemptPhasePrepared {
		t.Fatalf("restored %+v, want the prepared marker", as)
	}

	g := newEatFixture(t)
	g.store.readErr[AttemptStoreConfigMap] = errors.New("forbidden")
	if err := g.tm.RestoreAttempts(ctx); err == nil {
		t.Fatal("a store that cannot be read did not fail the restore")
	}
	h := newEatFixture(t)
	h.store.readErr[AttemptStoreAnnotation] = errFailoverGroupReplaced
	if err := h.tm.RestoreAttempts(ctx); err != nil {
		t.Fatalf("another incarnation's store failed the restore: %v", err)
	}
}

// The leadership check: the clears must end before the lease's renew
// deadline of the last holder write.
func TestEmergencyAttemptLeadershipValid(t *testing.T) {
	f := newEatFixture(t)
	if p := f.tm.leadershipValid(f.clk.Now()); !p.ok || !p.deadline.Equal(f.clk.Now().Add(attemptClearBudget)) {
		t.Fatalf("without leader election the check must pass with a deadline attemptClearBudget from now: %+v", p)
	}
	now := f.clk.Now()
	for _, tc := range []struct {
		held time.Time
		want bool
	}{
		{now, true},
		{now.Add(attemptClearBudget + time.Second - leaderlease.RenewDeadline), true},
		{now.Add(attemptClearBudget - leaderlease.RenewDeadline), false},
		{now.Add(-time.Minute), false},
		{time.Time{}, false},
	} {
		held := tc.held
		f.tm.SetLeadershipHeldSince(func() time.Time { return held })
		if p := f.tm.leadershipValid(now); p.ok != tc.want || !p.heldSince.Equal(held) || !p.deadline.Equal(now.Add(attemptClearBudget)) {
			t.Errorf("held since %s: valid %v (%s, deadline %s), want %v", held, p.ok, p.heldSince, p.deadline, tc.want)
		}
	}
}

// A single writable site the operator neither recorded nor attempted is
// signalled, and nothing is recorded.
func TestEmergencyAttemptUnrecordedAdoption(t *testing.T) {
	f := newEatFixture(t)
	f.tm.mu.Lock()
	f.tm.lastFailoverTarget, f.tm.lastActiveSite = "dc1", "dc1"
	unrecorded := f.tm.adoptionUnrecordedLocked("dc2")
	recorded := f.tm.adoptionUnrecordedLocked("dc1")
	f.tm.mu.Unlock()
	if !unrecorded || recorded {
		t.Fatalf("adoption of dc2 unrecorded=%v, of dc1 unrecorded=%v; want true, false", unrecorded, recorded)
	}
	a := f.prepared()
	f.restore(t, a)
	f.tm.mu.Lock()
	attempted := f.tm.adoptionUnrecordedLocked("dc2")
	f.tm.mu.Unlock()
	if attempted {
		t.Fatal("the candidate of an attempt was taken for an unrecorded adoption")
	}
	before := promtestutil.ToFloat64(metrics.FailoverAdoptedUnrecordedTotal.WithLabelValues("", "lion"))
	f.tm.noteUnrecordedAdoption("dc2", "dc1")
	if after := promtestutil.ToFloat64(metrics.FailoverAdoptedUnrecordedTotal.WithLabelValues("", "lion")); after != before+1 {
		t.Error("bloodraven_failover_adopted_unrecorded_total not incremented")
	}
	if !eatHasEvent(f.events(), v1beta1.EventFailoverAdoptedUnrecorded) {
		t.Error("no FailoverAdoptedUnrecorded Event")
	}
}

// An heir takes the same tracked objects: a write of its predecessor that
// lands later is seen by the heir.
func TestEmergencyAttemptInheritance(t *testing.T) {
	prev := newEatFixture(t)
	next := newEatFixture(t)
	prev.restore(t, prev.prepared())
	pt := prev.tm.trackedAttempts()[0]
	next.tm.inheritAttempts(prev.tm)
	nt := next.tm.trackedAttempts()
	if len(nt) != 1 || nt[0] != pt {
		t.Fatal("the heir does not hold the predecessor's tracked attempt")
	}
	if len(prev.tm.trackedAttempts()) != 0 {
		t.Fatal("the predecessor kept the attempt")
	}
	// A restore after the inheritance keeps the inherited object.
	if err := next.store.WriteAttempt(context.Background(), AttemptStoreAnnotation, prev.prepared()); err != nil {
		t.Fatal(err)
	}
	if err := next.tm.RestoreAttempts(context.Background()); err != nil {
		t.Fatal(err)
	}
	if nt := next.tm.trackedAttempts(); len(nt) != 1 || nt[0] != pt {
		t.Fatal("the restore replaced the inherited attempt")
	}
}

// A marker that is not durable holds the promotion and arms the retry for
// the next poll with no backoff; the marker is kept for reuse.
func TestEmergencyAttemptNotDurableArmsTheRetry(t *testing.T) {
	f := newEatFixture(t)
	f.store.deny[AttemptStoreAnnotation] = errors.New("forbidden")
	f.store.deny[AttemptStoreConfigMap] = errors.New("forbidden")
	hooks, run := f.tm.newEmergencyAttempt(context.Background(), "dc2", "", []string{"dc1"}, &fenceProof{}, new(bool))
	w := hooks.intent()
	err := w.await(context.Background(), f.clk, attemptWriteBound)
	if err == nil || !strings.Contains(err.Error(), "annotation: forbidden") || !strings.Contains(err.Error(), "configMap: forbidden") {
		t.Fatalf("await: %v, want both stores' errors", err)
	}
	e := &AttemptMarkerNotDurableError{Phase: AttemptPhaseIntent, Err: err}
	f.tm.settleAttemptAfterRefusal(context.Background(), run, e)
	f.tm.refuseAttemptNotDurable(run, e)
	f.tm.mu.RLock()
	reason, notBefore := f.tm.crossSiteRetryReason, f.tm.crossSiteRetryNotBefore
	f.tm.mu.RUnlock()
	if reason != CrossSiteRetryAttemptStore || notBefore.After(f.clk.Now()) {
		t.Fatalf("retry %q not before %s, want %q now", reason, notBefore, CrossSiteRetryAttemptStore)
	}
	if !eatHasEvent(f.events(), v1beta1.EventFailoverAttemptStoreUnavailable) {
		t.Error("no FailoverAttemptStoreUnavailable Event")
	}
	// The store accepts writes again: the next attempt of the same
	// decision reuses the tracked marker.
	delete(f.store.deny, AttemptStoreConfigMap)
	hooks2, run2 := f.tm.newEmergencyAttempt(context.Background(), "dc2", "", []string{"dc1"}, &fenceProof{}, new(bool))
	if run2.t != run.t {
		t.Fatal("the next attempt of the same decision did not reuse the marker")
	}
	if err := hooks2.intent().await(context.Background(), f.clk, attemptWriteBound); err != nil {
		t.Fatalf("second write: %v", err)
	}
	if !run2.t.durableAt(AttemptPhaseIntent) {
		t.Fatal("the ConfigMap write was not noted durable")
	}
	// A durable marker is reused without another write.
	if hooks3, _ := f.tm.newEmergencyAttempt(context.Background(), "dc2", "", []string{"dc1"}, &fenceProof{}, new(bool)); hooks3.intent() != nil {
		t.Fatal("a durable intent marker was written again")
	}
}

// The re-assert proves a peer read-only only with super_read_only=1, and
// fences a peer at read_only=1 alone: the lift follows one poll later.
func TestPrimaryReassert_PeerWithoutSuperReadOnlyWaitsOnePoll(t *testing.T) {
	site0 := &mockMySQL{readOnly: true, gtidExecuted: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10"}
	site1 := &mockMySQL{readOnly: true, gtidExecuted: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-8"}
	tm, _, _ := newTestTopologyManager(site0, site1)
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateReadOnly
	tm.lastFailoverTarget = "dc1"
	tm.promotionGtidExecuted = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-9"
	tm.mu.Unlock()
	if tm.checkPrimaryReassert(context.Background()) {
		t.Fatal("lifted past a peer at read_only=1, super_read_only=0")
	}
	if ro, _ := site0.CheckReadOnly(context.Background()); !ro {
		t.Fatal("dc1 was made writable")
	}
	if sro, _ := site1.CheckSuperReadOnly(context.Background()); !sro {
		t.Fatal("the peer was not fenced")
	}
	tm.mu.Lock()
	tm.lastReassert = time.Time{}
	tm.mu.Unlock()
	if !tm.checkPrimaryReassert(context.Background()) {
		t.Fatal("the next poll did not lift dc1")
	}
	if ro, _ := site0.CheckReadOnly(context.Background()); ro {
		t.Fatal("dc1 is still read-only")
	}
}

func eatContains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}
