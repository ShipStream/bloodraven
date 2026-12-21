package leaderlease

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

type fakeLock struct {
	updates []resourcelock.LeaderElectionRecord
	gets    int
}

func (f *fakeLock) Get(context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	f.gets++
	return &resourcelock.LeaderElectionRecord{HolderIdentity: "me"}, nil, nil
}
func (f *fakeLock) Create(context.Context, resourcelock.LeaderElectionRecord) error { return nil }
func (f *fakeLock) Update(_ context.Context, ler resourcelock.LeaderElectionRecord) error {
	f.updates = append(f.updates, ler)
	return nil
}
func (f *fakeLock) RecordEvent(string) {}
func (f *fakeLock) Identity() string   { return "me" }
func (f *fakeLock) Describe() string   { return "ns/lease" }

type blockingRunnable struct {
	started chan struct{}
	release chan struct{}
}

func (b *blockingRunnable) Start(context.Context) error {
	close(b.started)
	<-b.release
	return nil
}

type optOut struct{ manager.RunnableFunc }

func (optOut) NeedLeaderElection() bool { return false }

type warmup struct {
	manager.RunnableFunc
	warmed bool
}

func (w *warmup) Warmup(context.Context) error {
	w.warmed = true
	return nil
}

func (*warmup) NeedLeaderElection() bool { return true }

func TestTrackerCountsOnlyLeaderOnlyRunnables(t *testing.T) {
	tr := NewTracker()
	noop := manager.RunnableFunc(func(context.Context) error { return nil })

	if got := tr.Track(optOut{noop}); got == nil {
		t.Fatal("nil runnable")
	} else if _, wrapped := got.(*trackedRunnable); wrapped {
		t.Fatal("a runnable that opts out of leader election was tracked")
	}
	if ok, pending := tr.Quiescent(); !ok {
		t.Fatalf("untracked runnable counted: %v", pending)
	}

	leader := tr.Track(noop)
	if ok, pending := tr.Quiescent(); ok || len(pending) != 1 || !strings.Contains(pending[0], "not started") {
		t.Fatalf("a leader-only runnable that has not started must count as work; got %v %v", ok, pending)
	}
	if le, ok := leader.(manager.LeaderElectionRunnable); !ok || !le.NeedLeaderElection() {
		t.Fatal("the tracked runnable must stay leader-only")
	}
	if err := leader.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ok, pending := tr.Quiescent(); !ok {
		t.Fatalf("returned runnable still counted: %v", pending)
	}
}

func TestTrackerSeesRunnableUntilItReturns(t *testing.T) {
	tr := NewTracker()
	b := &blockingRunnable{started: make(chan struct{}), release: make(chan struct{})}
	r := tr.Track(b)
	done := make(chan error, 1)
	go func() { done <- r.Start(context.Background()) }()
	<-b.started
	if ok, pending := tr.Quiescent(); ok || len(pending) != 1 || !strings.Contains(pending[0], "running") {
		t.Fatalf("running runnable not reported: %v %v", ok, pending)
	}
	close(b.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if ok, _ := tr.Quiescent(); !ok {
		t.Fatal("runnable still counted after Start returned")
	}
}

func TestTrackerKeepsControllerWarmup(t *testing.T) {
	tr := NewTracker()
	w := &warmup{RunnableFunc: func(context.Context) error { return nil }}
	r := tr.Track(w)
	wr, ok := r.(interface{ Warmup(context.Context) error })
	if !ok {
		t.Fatal("Warmup hidden by tracking: the manager would never warm the controller up")
	}
	if err := wr.Warmup(context.Background()); err != nil || !w.warmed {
		t.Fatalf("Warmup not delegated: %v %v", err, w.warmed)
	}
}

func TestTrackerCountsHandlerRequests(t *testing.T) {
	tr := NewTracker()
	entered, leave := make(chan struct{}), make(chan struct{})
	h := tr.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-leave
	}))
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/deploy/v1", nil))
		close(done)
	}()
	<-entered
	if ok, pending := tr.Quiescent(); ok || len(pending) != 1 {
		t.Fatalf("request in flight not counted: %v %v", ok, pending)
	}
	close(leave)
	<-done
	if ok, pending := tr.Quiescent(); !ok {
		t.Fatalf("finished request still counted: %v", pending)
	}
}

func TestLockGatesOnlyTheRelease(t *testing.T) {
	quiet := false
	var logs bytes.Buffer
	inner := &fakeLock{}
	lock := &Lock{
		id: "lease", namespace: "ns", inner: inner,
		quiescent: func() (bool, []string) {
			if quiet {
				return true, nil
			}
			return false, []string{"*controller.TopologyManagerRunner (running)"}
		},
		logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	ctx := context.Background()

	// Acquire and renew name this process and are never held back.
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatalf("renew refused: %v", err)
	}
	// client-go's release (no holder) is refused while work runs.
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{LeaseDurationSeconds: 1}); !errors.Is(err, ErrWorkRunning) {
		t.Fatalf("release with work running: got %v, want ErrWorkRunning", err)
	}
	if len(inner.updates) != 1 {
		t.Fatalf("refused release reached the API: %+v", inner.updates)
	}
	if !strings.Contains(logs.String(), msgKept) || !strings.Contains(logs.String(), "TopologyManagerRunner") {
		t.Fatalf("refusal not logged with what runs: %s", logs.String())
	}

	quiet = true
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{LeaseDurationSeconds: 1}); err != nil {
		t.Fatalf("release once quiescent: %v", err)
	}
	if len(inner.updates) != 2 || inner.updates[1].HolderIdentity != "" {
		t.Fatalf("release not written: %+v", inner.updates)
	}
	if !strings.Contains(logs.String(), msgReleased) {
		t.Fatalf("release not logged: %s", logs.String())
	}
}

func TestUnboundLockFailsClosed(t *testing.T) {
	lock := &Lock{id: "lease", namespace: "ns", quiescent: func() (bool, []string) { return true, nil }}
	if err := lock.Update(context.Background(), resourcelock.LeaderElectionRecord{}); err == nil {
		t.Fatal("unbound lock wrote")
	}
	if lock.Identity() != "" {
		t.Fatal("unbound lock has an identity; client-go must refuse to elect with it")
	}
}

// TestLockGetFailsFastOnceRenewalIsOver: after a failed renewal client-go
// reads the Lease before it releases it, and stops this process's
// runnables only afterwards. With leader-only work running the release is
// refused anyway, so the read must not spend the margin before the
// Lease expires on an API server that stopped answering.
func TestLockGetFailsFastOnceRenewalIsOver(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	quiet := false
	inner := &fakeLock{}
	lock := &Lock{
		id: "lease", namespace: "ns", inner: inner,
		quiescent: func() (bool, []string) { return quiet, []string{"runner (running)"} },
		logger:    slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)),
		now:       func() time.Time { return now },
	}
	ctx := context.Background()

	// A standby that never held the Lease reads it whatever runs.
	if _, _, err := lock.Get(ctx); err != nil || inner.gets != 1 {
		t.Fatalf("standby read: err %v, reads %d", err, inner.gets)
	}
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	// Within the renew window client-go may still be renewing.
	now = now.Add(renewWindow)
	if _, _, err := lock.Get(ctx); err != nil || inner.gets != 2 {
		t.Fatalf("read inside the renew window: err %v, reads %d", err, inner.gets)
	}
	// Past it, with work running, the release's read fails at once.
	now = now.Add(time.Millisecond)
	if _, _, err := lock.Get(ctx); !errors.Is(err, ErrWorkRunning) || inner.gets != 2 {
		t.Fatalf("read after the renew window with work running: err %v, reads %d", err, inner.gets)
	}
	// Once nothing runs, the release goes ahead.
	quiet = true
	if _, _, err := lock.Get(ctx); err != nil || inner.gets != 3 {
		t.Fatalf("read with nothing running: err %v, reads %d", err, inner.gets)
	}
	// A renewal by another holder's record is not ours.
	quiet = false
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "other"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := lock.Get(ctx); !errors.Is(err, ErrWorkRunning) {
		t.Fatalf("another holder's write restarted the window: %v", err)
	}
}

type refusingManager struct{ manager.Manager }

func (refusingManager) Add(manager.Runnable) error { return errors.New("manager already stopped") }

func TestManagerForgetsARefusedRunnable(t *testing.T) {
	tr := NewTracker()
	noop := manager.RunnableFunc(func(context.Context) error { return nil })
	if err := tr.Manager(refusingManager{}).Add(noop); err == nil {
		t.Fatal("refusal not returned")
	}
	if ok, pending := tr.Quiescent(); !ok {
		t.Fatalf("a runnable the manager refused would block every release: %v", pending)
	}
}

type namedController struct{ Name string }

func (*namedController) Start(context.Context) error { return nil }

func TestRunnableNameNamesControllers(t *testing.T) {
	tr := NewTracker()
	tr.Track(&namedController{Name: "mysqlfailovergroup"})
	tr.Track(manager.RunnableFunc(func(context.Context) error { return nil }))
	_, pending := tr.Quiescent()
	if len(pending) != 2 || !strings.Contains(pending[0], `"mysqlfailovergroup"`) || !strings.Contains(pending[1], "RunnableFunc") {
		t.Fatalf("names: %v", pending)
	}
}

// TestHeldSinceFollowsHolderWrites: HeldSince is the start of this
// process's last holder write. Acquire and renewals move it, a release and
// another holder's record do not, and a failed write leaves it alone. The
// emergency promotion's leadership check rests on it.
func TestHeldSinceFollowsHolderWrites(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	inner := &fakeLock{}
	lock := &Lock{
		id: "lease", namespace: "ns", inner: inner,
		quiescent: func() (bool, []string) { return true, nil },
		logger:    slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)),
		now:       func() time.Time { return now },
	}
	ctx := context.Background()
	if got := lock.HeldSince(); !got.IsZero() {
		t.Fatalf("HeldSince before any write = %v, want zero", got)
	}
	if err := lock.Create(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	if got := lock.HeldSince(); !got.Equal(now) {
		t.Fatalf("HeldSince after acquire = %v, want %v", got, now)
	}
	now = now.Add(800 * time.Millisecond)
	renewed := now
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "me"}); err != nil {
		t.Fatal(err)
	}
	if got := lock.HeldSince(); !got.Equal(renewed) {
		t.Fatalf("HeldSince after renewal = %v, want %v", got, renewed)
	}
	// Another holder's record and the release (no holder) are not ours.
	now = now.Add(time.Second)
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{HolderIdentity: "other"}); err != nil {
		t.Fatal(err)
	}
	if err := lock.Update(ctx, resourcelock.LeaderElectionRecord{}); err != nil {
		t.Fatal(err)
	}
	if got := lock.HeldSince(); !got.Equal(renewed) {
		t.Fatalf("HeldSince after a release and another holder's write = %v, want %v", got, renewed)
	}
}
