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

	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

type fakeLock struct {
	updates []resourcelock.LeaderElectionRecord
}

func (f *fakeLock) Get(context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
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
