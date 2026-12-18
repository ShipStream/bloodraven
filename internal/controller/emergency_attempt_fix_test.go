package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The fix round of the attempt marker (wrap-up item 2): one test per
// review finding, named after it.

// F2: an attempt whose phase-2 write started is bound to its session and
// is never reused by the next promotion, nor is one that ended or is
// being removed.
func TestEmergencyAttemptFix_NoReuseAfterPrepareOrEnd(t *testing.T) {
	base := func() *trackedAttempt {
		return &trackedAttempt{a: EmergencyAttempt{Candidate: AttemptCandidate{Site: "dc2"}}, local: true}
	}
	if !base().reusableFor("dc2", 0, AttemptPriorEvent{}) {
		t.Fatal("control: an intent-only attempt of this process is not reusable")
	}
	for name, mod := range map[string]func(*trackedAttempt){
		"preparing": func(t *trackedAttempt) { t.preparing = true },
		"ended":     func(t *trackedAttempt) { t.ended = true },
		"deleting":  func(t *trackedAttempt) { t.deleting = true },
		"sent":      func(t *trackedAttempt) { t.clearsSent = true },
		"committed": func(t *trackedAttempt) { t.committed = true },
	} {
		tr := base()
		mod(tr)
		if tr.reusableFor("dc2", 0, AttemptPriorEvent{}) {
			t.Errorf("%s: the attempt was reusable", name)
		}
	}

	// Through the hooks: the prepare of the first promotion starts, it is
	// refused, and the next promotion of the same decision gets a new id.
	f := newEatFixture(t)
	ctx := context.Background()
	hooks, run := f.tm.newEmergencyAttempt(ctx, "dc2", "", []string{"dc1"}, nil, nil)
	if err := hooks.intent().await(ctx, f.clk, attemptWriteBound); err != nil {
		t.Fatal(err)
	}
	if err := hooks.prepare(attemptPrepared{connID: 7, serverUUID: eatUUID, bootTime: eatBoot}).await(ctx, f.clk, attemptWriteBound); err != nil {
		t.Fatal(err)
	}
	_, run2 := f.tm.newEmergencyAttempt(ctx, "dc2", "", []string{"dc1"}, nil, nil)
	if run2.id() == run.id() {
		t.Fatalf("attempt %s was reused after its prepared write named session 7", run.id())
	}
}

// F6: a watermark above the marker's limit goes to the watermark store
// with the attempt's fields, and the marker keeps a reference that reads
// it back; the watermark is not stored empty.
func TestEmergencyAttemptFix_OversizedWatermarkByReference(t *testing.T) {
	f := newEatFixture(t)
	_, store, _ := astStore(t, "test-uid-123")
	f.tm.SetAttemptStore(store, "leader-b")
	f.tm.SetAttemptEvents(f.rec, &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "default", UID: "test-uid-123"}})
	var b strings.Builder
	for i := 0; b.Len() <= maxPromotionGtidAnnotationBytes; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, "%08x-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-%d", i, i+1)
	}
	big := b.String()
	ctx := context.Background()
	hooks, _ := f.tm.newEmergencyAttempt(ctx, "dc2", "", []string{"dc1"}, nil, nil)
	if err := hooks.intent().await(ctx, f.clk, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := hooks.prepare(attemptPrepared{connID: 7, serverUUID: eatUUID, bootTime: eatBoot, watermark: big, watermarkKnown: true}).
		await(ctx, f.clk, time.Minute); err != nil {
		t.Fatal(err)
	}
	as, err := store.ReadAttempts(ctx, AttemptStoreAnnotation)
	if err != nil || len(as) != 1 {
		t.Fatalf("markers %+v, %v", as, err)
	}
	a := as[0]
	if !a.WatermarkKnown || a.WatermarkRef == "" || a.Watermark != "" {
		t.Fatalf("marker watermark known=%v ref=%q inline=%d bytes; want known, by reference", a.WatermarkKnown, a.WatermarkRef, len(a.Watermark))
	}
	got, known, err := f.tm.attemptWatermark(ctx, a)
	if err != nil || !known || got != big {
		t.Fatalf("the watermark read back known=%v err=%v, %d bytes of %d", known, err, len(got), len(big))
	}
}

// F7: an attempt proven not landed stops holding anything at once, even
// when neither store accepts the removal of its marker.
func TestEmergencyAttemptFix_NotLandedEndsBeforeTheRemoval(t *testing.T) {
	f := newEatFixture(t)
	f.restore(t, f.prepared())
	f.store.mu.Lock()
	f.store.delErr[AttemptStoreAnnotation] = errors.New("forbidden")
	f.store.delErr[AttemptStoreConfigMap] = errors.New("forbidden")
	f.store.mu.Unlock()
	if got := f.resolve(t); got != AttemptNotLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptNotLanded)
	}
	if f.store.count() != 1 {
		t.Fatal("setup: the marker was removed")
	}
	if as := f.tm.possibleWriterAttempts(); len(as) != 0 {
		t.Fatalf("possible writers %+v after NotLanded", as)
	}
	if h := f.tm.attemptHold(); h != "" {
		t.Fatalf("hold %q after NotLanded", h)
	}
	// The removal is retried once the stores accept it.
	f.store.mu.Lock()
	clear(f.store.delErr)
	f.store.mu.Unlock()
	f.tm.resolveEmergencyAttempts(context.Background())
	if f.store.count() != 0 {
		t.Fatal("the removal was not retried")
	}
}

// F9, F10: an unresolved attempt holds the planned failover's claim, the
// ordered update's claim, bootstrap and every follower mutation.
func TestEmergencyAttemptFix_UnresolvedHoldsAdmissions(t *testing.T) {
	f := newEatFixture(t)
	f.dc2.pinErr = errors.New("connection refused")
	f.restore(t, f.prepared())
	f.tm.mu.Lock()
	f.tm.ready = true
	d, _, decided := f.tm.plannedClaimRefusalLocked(PlannedClaimRequest{RunID: "r1", Target: "dc2"})
	ordered := f.tm.orderedUpdateClaimRefusedLocked(f.tm.authorityEpoch, f.tm.activeSiteLocked())
	boot := f.tm.bootstrapClaimRefusedLocked()
	follower := f.tm.followerMutationSuppressedLocked()
	f.tm.mu.Unlock()
	if !decided || d.Kind != ClaimWait || d.WaitReason != v1beta1.PlannedFailoverWaitPromotionInFlight || !strings.Contains(d.Message, "unresolved") {
		t.Errorf("planned claim %+v (decided %v), want a PromotionInFlight wait naming the attempt", d, decided)
	}
	if !ordered {
		t.Error("the ordered update could claim beside an unresolved attempt")
	}
	if boot == "" {
		t.Error("bootstrap could start beside an unresolved attempt")
	}
	if !follower {
		t.Error("follower mutations ran beside an unresolved attempt")
	}
}

// opus F5: a store that cannot be read does not fail the start: every
// marker is unknown, which holds what an unresolved attempt holds and
// blocks the re-assert, and the next poll's resolution reads them again.
func TestEmergencyAttemptFix_UnreadableMarkersHoldUntilRead(t *testing.T) {
	f := newEatFixture(t)
	if err := f.store.WriteAttempt(context.Background(), AttemptStoreConfigMap, f.prepared()); err != nil {
		t.Fatal(err)
	}
	f.store.mu.Lock()
	f.store.readErr[AttemptStoreAnnotation] = errors.New("etcdserver: request timed out")
	f.store.mu.Unlock()
	if err := f.tm.RestoreAttempts(context.Background()); err == nil {
		t.Fatal("the restore reported no error")
	}
	if !f.tm.attemptsUnknown() || f.tm.attemptHold() == "" || f.tm.attemptBlocksLift("dc1") == "" {
		t.Fatalf("unknown=%v hold=%q lift=%q; want every decision held", f.tm.attemptsUnknown(), f.tm.attemptHold(), f.tm.attemptBlocksLift("dc1"))
	}
	if !eatHasEvent(f.events(), v1beta1.EventFailoverAttemptUnresolved) {
		t.Error("no FailoverAttemptUnresolved Event for unreadable markers")
	}
	f.store.mu.Lock()
	clear(f.store.readErr)
	f.store.mu.Unlock()
	f.dc2.pinErr = errors.New("connection refused")
	f.tm.resolveEmergencyAttempts(context.Background())
	if f.tm.attemptsUnknown() {
		t.Fatal("the markers are still unknown after a readable poll")
	}
	if as := f.tm.possibleWriterAttempts(); len(as) != 1 || as[0].ID != "attempt-1" {
		t.Fatalf("possible writers %+v, want the ConfigMap's prepared marker", as)
	}
}

// opus F8: a candidate this poll's probe could not reach is not dialled
// by the resolution.
func TestEmergencyAttemptFix_UnreachableCandidateIsNotDialled(t *testing.T) {
	f := newEatFixture(t)
	f.restore(t, f.prepared())
	f.dc2.pinErr = errors.New("must not be dialled")
	f.tm.mu.Lock()
	f.tm.sites[1].probeFailed = true
	f.tm.mu.Unlock()
	if got := f.resolve(t); got != attemptUnresolved {
		t.Fatalf("outcome %q, want unresolved", got)
	}
	ts := f.tm.trackedAttempts()
	ts[0].mu.Lock()
	reason := ts[0].unresolvedReason
	ts[0].mu.Unlock()
	if !strings.Contains(reason, "this poll's probe failed") {
		t.Fatalf("reason %q: the candidate was dialled", reason)
	}
}

// F5, opus F4: with the failover record dirty (a copy needs repair), a
// marker older than the record this process holds is stale: it is not
// probed, records nothing and moves no authority.
func TestEmergencyAttemptFix_DirtyRecordStillJudgesStale(t *testing.T) {
	f := newEatFixture(t)
	later := f.clk.Now()
	f.tm.mu.Lock()
	f.tm.lastFailover, f.tm.lastFailoverTarget, f.tm.lastFailoverSequence = later, "dc1", 3
	f.tm.failoverStateDirty = true
	f.tm.mu.Unlock()
	a := f.prepared()
	a.PriorSequence = 1
	f.dc2.mockMySQL.readOnly, f.dc2.mockMySQL.superReadOnly = false, false // would be Landed
	f.restore(t, a)
	if got := f.resolve(t); got != AttemptStale {
		t.Fatalf("outcome %q, want %q", got, AttemptStale)
	}
	if at, target, _ := f.record(); !at.Equal(later) || target != "dc1" {
		t.Fatalf("record %s %s, want dc1 at %s untouched", target, at, later)
	}
	if len(f.tm.possibleWriterAttempts()) != 0 {
		t.Fatal("the stale attempt is still a possible writer")
	}
}

// opus F3: the newest attempt is resolved first, and the resolution
// stops after a landed one: an older attempt is not recorded over it.
func TestEmergencyAttemptFix_NewestFirstStopsAfterLanded(t *testing.T) {
	f := newEatFixture(t)
	older := f.prepared()
	older.ID, older.AttemptAt = "attempt-0", f.at.Add(-time.Minute)
	older.Candidate.Site, older.Candidate.ServerUUID, older.Members = "dc1", eatOtherUUID, []string{"dc2"}
	newer := f.prepared()
	if err := f.store.WriteAttempt(context.Background(), AttemptStoreConfigMap, older); err != nil {
		t.Fatal(err)
	}
	f.dc2.mockMySQL.readOnly, f.dc2.mockMySQL.superReadOnly = false, false
	f.dc1.mockMySQL.readOnly, f.dc1.mockMySQL.superReadOnly = false, false
	f.restore(t, newer)
	f.tm.resolveEmergencyAttempts(context.Background())
	if _, target, _ := f.record(); target != "dc2" {
		t.Fatalf("recorded %q, want the newest attempt's dc2", target)
	}
	f.tm.resolveEmergencyAttempts(context.Background())
	if _, target, _ := f.record(); target != "dc2" {
		t.Fatalf("an older attempt replaced the newest record: %q", target)
	}
}

// F14: a resolution that records an attempt long after it was made keeps
// the record's time at the attempt, but the pending promotion (and the
// holds it starts) from now, so the answers name the target for the whole
// window.
func TestEmergencyAttemptFix_LateResolutionPendsFromNow(t *testing.T) {
	f := newEatFixture(t)
	a := f.prepared()
	a.AttemptAt = f.clk.Now().Add(-10 * time.Minute)
	f.dc2.mockMySQL.readOnly, f.dc2.mockMySQL.superReadOnly = false, false
	f.restore(t, a)
	if got := f.resolve(t); got != AttemptLanded {
		t.Fatalf("outcome %q, want %q", got, AttemptLanded)
	}
	f.tm.mu.RLock()
	at, pending := f.tm.lastFailover, f.tm.lastRecordedPromotion
	f.tm.mu.RUnlock()
	if !at.Equal(a.AttemptAt.UTC().Truncate(time.Second)) && !at.Equal(a.AttemptAt) {
		t.Errorf("record at %s, want the attempt's %s", at, a.AttemptAt)
	}
	if !pending.at.Equal(f.clk.Now()) || pending.target != "dc2" {
		t.Errorf("pending promotion %+v, want dc2 from now (%s)", pending, f.clk.Now())
	}
}

// F13: committed attempts' markers go once a durable record covers them,
// whichever path made it durable, so they never fill a store's slots.
func TestEmergencyAttemptFix_CommittedMarkersLeaveWithTheDurableRecord(t *testing.T) {
	f := newEatFixture(t)
	ctx := context.Background()
	f.store.mu.Lock()
	f.store.deny[AttemptStoreAnnotation] = errors.New("forbidden")
	f.store.mu.Unlock()
	for i := 1; i <= maxStoredAttempts+2; i++ {
		a := f.prepared()
		a.ID = fmt.Sprintf("attempt-%d", i)
		if err := f.store.WriteAttempt(ctx, AttemptStoreConfigMap, a); err != nil {
			t.Fatalf("promotion %d: %v (the committed markers filled the store)", i, err)
		}
		tr := &trackedAttempt{a: a, local: true, clearsSent: true, committed: true, committedSeq: int64(i)}
		f.tm.mu.Lock()
		f.tm.trackAttemptLocked(tr)
		f.tm.mu.Unlock()
		f.tm.noteDurableFailoverRecord(ctx, FailoverRecord{Sequence: int64(i)}) // the status copy, say
		if n := f.store.count(); n != 0 {
			t.Fatalf("promotion %d: %d markers left after a durable record covers them", i, n)
		}
	}
}

// F12: the attempt store's goroutines are joined by the manager's
// joinWork, so a leader that stops does not leave one that writes later.
func TestEmergencyAttemptFix_StoreWorkIsJoined(t *testing.T) {
	f := newEatFixture(t)
	bs := &blockingAttemptStore{eatStore: f.store, release: make(chan struct{}), entered: make(chan struct{}, 4)}
	f.tm.SetAttemptStore(bs, "leader-b")
	tr := &trackedAttempt{a: f.prepared(), local: true, ended: true}
	f.tm.mu.Lock()
	f.tm.trackAttemptLocked(tr)
	f.tm.mu.Unlock()
	f.tm.deleteAttemptMarker(context.Background(), tr)
	<-bs.entered
	joined := make(chan struct{})
	go func() {
		f.tm.joinWork()
		close(joined)
	}()
	select {
	case <-joined:
		t.Fatal("joinWork returned while an attempt store call was running")
	case <-time.After(100 * time.Millisecond):
	}
	close(bs.release)
	select {
	case <-joined:
	case <-time.After(10 * time.Second):
		t.Fatal("joinWork did not return after the store call ended")
	}
}

// blockingAttemptStore is eatStore whose writes and deletes block until
// release, asynchronously (SynchronousAttemptWrites false).
type blockingAttemptStore struct {
	*eatStore
	once    sync.Once
	release chan struct{}
	entered chan struct{}
}

func (s *blockingAttemptStore) SynchronousAttemptWrites() bool { return false }

func (s *blockingAttemptStore) DeleteAttempt(ctx context.Context, kind AttemptStoreKind, a EmergencyAttempt) error {
	s.entered <- struct{}{}
	<-s.release
	return s.eatStore.DeleteAttempt(ctx, kind, a)
}

// F8: while an attempt is unresolved its members' demotion stays
// published, even with a member the only writable site, and the
// active-site answer names neither its candidate nor the candidate's pod.
func TestEmergencyAttemptFix_UnresolvedKeepsTheDemotionAndNamesNoActivePod(t *testing.T) {
	f := newEatFixture(t)
	f.tm.cfg.SidecarFence = sidecar.NewFenceTiming(20*time.Second, 5*time.Second, 1)
	f.dc2.pinErr = errors.New("connection refused")
	f.tm.mu.Lock()
	f.tm.sites[1].state = state.StateWritable
	f.tm.sites[1].writablePod = "mysql-dc2-a"
	f.tm.mu.Unlock()
	f.restore(t, f.prepared())
	if ans, _ := f.tm.AnswerActiveSiteFrom(nil, AuxRequest{}); ans.ActiveSite == "dc2" || ans.ActivePod != "" {
		t.Errorf("answer %+v names the unresolved candidate", ans)
	}
	if got := f.tm.demotionPendingSites(); !eatContains(got, "dc1") {
		t.Fatalf("demotion published for %v, want the attempt's member dc1", got)
	}
	f.tm.mu.Lock()
	f.tm.sites[0].state, f.tm.sites[1].state = state.StateWritable, state.StateUnreachable
	f.tm.mu.Unlock()
	f.tm.withdrawDemotionOfServingPrimary()
	if got := f.tm.demotionPendingSites(); !eatContains(got, "dc1") {
		t.Errorf("the members' demotion was withdrawn while the attempt is unresolved: %v", got)
	}
}

var _ mysql.GuardedClearer = (*guardedSpy)(nil)

// guardedSpy records the deadline of each guarded clear.
type guardedSpy struct {
	mu        sync.Mutex
	deadlines []int64
}

func (g *guardedSpy) ClearSuperReadOnlyBefore(_ context.Context, d int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.deadlines = append(g.deadlines, d)
	return nil
}

func (g *guardedSpy) ClearReadOnlyBefore(_ context.Context, d int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.deadlines = append(g.deadlines, d)
	return nil
}

// F11: both clears carry one deadline, the candidate's clock at the
// snapshot plus the time since its answer plus attemptClearBudget.
func TestEmergencyAttemptFix_GuardedClearsDeadline(t *testing.T) {
	g := &guardedSpy{}
	c := guardedClears{g: g, deadline: 1_000_000 + attemptClearBudget.Microseconds()}
	ctx := context.Background()
	if err := c.superReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.readOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if len(g.deadlines) != 2 || g.deadlines[0] != g.deadlines[1] || g.deadlines[0] != 1_000_000+attemptClearBudget.Microseconds() {
		t.Fatalf("deadlines %v", g.deadlines)
	}
}
