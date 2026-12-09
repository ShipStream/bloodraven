// Package leaderlease releases the operator's leader Lease when the process
// stops, and only when nothing that runs on the leader alone can still act.
//
// controller-runtime's LeaderElectionReleaseOnCancel clears the Lease's
// holder as soon as the manager's stop procedure ends, so the next replica
// acquires it at its next retry instead of waiting for the Lease to expire.
// The stop procedure also ends when GracefulShutdownTimeout runs out with a
// runnable still running, and client-go releases after a failed renewal
// while every runnable still runs. A Lease released then lets a new leader
// act beside the old one. Lock refuses the release in both cases: it lets
// it through only when the Tracker reports that every leader-only runnable
// has returned and no request of a leader-only HTTP handler is in flight.
// A refused release leaves the Lease to expire, which is what happens
// without release on cancel.
package leaderlease

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	crleaderelection "sigs.k8s.io/controller-runtime/pkg/leaderelection"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
)

// The operator's leader election timing. LeaseDuration and RenewDeadline
// are controller-runtime's defaults: the old leader stops at its renew
// deadline, 5 seconds before another replica may take an unreleased Lease.
// RetryPeriod is how often a standby replica tries to acquire, with up to
// 120% jitter: 800ms keeps a released Lease's handover under 2 seconds
// (at most 1.76s plus one request), where the 2s default takes up to 4.4s.
// The leader also renews at that period.
const (
	LeaseDuration = 15 * time.Second
	RenewDeadline = 10 * time.Second
	RetryPeriod   = 800 * time.Millisecond
)

// GracefulShutdownTimeout bounds how long the manager waits for its
// runnables to return after SIGTERM. A stop that takes longer keeps the
// Lease (it expires LeaseDuration after the last renewal) and the process
// exits with what is still running. The chart's
// terminationGracePeriodSeconds (25) leaves room for this wait and the
// release request, which is bounded by RenewDeadline.
const GracefulShutdownTimeout = 10 * time.Second

const (
	msgReleased = "leader lease released"
	msgKept     = "leader lease kept: leader-only work is still running"
)

// ErrWorkRunning is returned by Lock.Update for a release while leader-only
// work still runs.
var ErrWorkRunning = errors.New("leader-only work is still running; the lease is left to expire")

type runnableState int

const (
	notStarted runnableState = iota
	running
	returned
)

func (s runnableState) String() string {
	switch s {
	case notStarted:
		return "not started"
	case running:
		return "running"
	default:
		return "returned"
	}
}

// Tracker records the process's leader-only work: the runnables the
// manager starts only on the leader, and the requests of HTTP handlers that
// act only while this process leads.
type Tracker struct {
	mu        sync.Mutex
	runnables []*trackedRunnable
	requests  int
}

// NewTracker returns an empty Tracker.
func NewTracker() *Tracker {
	return &Tracker{}
}

// Quiescent reports whether no leader-only work can act: every tracked
// runnable has returned and no tracked request is in flight. A runnable
// that has not started counts as work: the manager may still start it. The
// second result names what has not finished.
func (t *Tracker) Quiescent() (bool, []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var pending []string
	for _, r := range t.runnables {
		if r.state != returned {
			pending = append(pending, fmt.Sprintf("%s (%s)", r.name, r.state))
		}
	}
	if t.requests > 0 {
		pending = append(pending, fmt.Sprintf("%d leader-only HTTP request(s)", t.requests))
	}
	return len(pending) == 0, pending
}

// Track returns r wrapped so the Tracker sees it start and return, when
// the manager runs r only on the leader. Other runnables (caches, webhook
// servers, runnables that opt out of leader election) are returned as they
// are.
func (t *Tracker) Track(r manager.Runnable) manager.Runnable {
	if !leaderOnly(r) {
		return r
	}
	tr := &trackedRunnable{tracker: t, inner: r, name: fmt.Sprintf("%T", r)}
	t.mu.Lock()
	t.runnables = append(t.runnables, tr)
	t.mu.Unlock()
	if w, ok := r.(warmupRunnable); ok {
		return &trackedWarmupRunnable{trackedRunnable: tr, warmup: w}
	}
	return tr
}

// Manager returns mgr with Add wrapped by Track, so the controllers that
// builders register and every runnable added through it are tracked.
func (t *Tracker) Manager(mgr manager.Manager) manager.Manager {
	return &trackingManager{Manager: mgr, tracker: t}
}

// Handler counts h's requests in flight. Wrap handlers that act only while
// this process leads.
func (t *Tracker) Handler(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.mu.Lock()
		t.requests++
		t.mu.Unlock()
		defer func() {
			t.mu.Lock()
			t.requests--
			t.mu.Unlock()
		}()
		h.ServeHTTP(w, r)
	})
}

func (t *Tracker) setState(r *trackedRunnable, s runnableState) {
	t.mu.Lock()
	r.state = s
	t.mu.Unlock()
}

// leaderOnly mirrors how the manager groups runnables: caches and webhook
// servers have groups of their own, a LeaderElectionRunnable runs on the
// leader when it asks to, and any other runnable runs on the leader.
func leaderOnly(r manager.Runnable) bool {
	switch r.(type) {
	case hasCache, webhook.Server:
		return false
	}
	if le, ok := r.(manager.LeaderElectionRunnable); ok {
		return le.NeedLeaderElection()
	}
	return true
}

type hasCache interface {
	GetCache() cache.Cache
}

type warmupRunnable interface {
	Warmup(context.Context) error
}

type trackedRunnable struct {
	tracker *Tracker
	inner   manager.Runnable
	name    string
	state   runnableState // guarded by tracker.mu
}

func (r *trackedRunnable) Start(ctx context.Context) error {
	r.tracker.setState(r, running)
	defer r.tracker.setState(r, returned)
	return r.inner.Start(ctx)
}

func (r *trackedRunnable) NeedLeaderElection() bool { return true }

// trackedWarmupRunnable keeps a controller's Warmup visible to the manager.
type trackedWarmupRunnable struct {
	*trackedRunnable
	warmup warmupRunnable
}

func (r *trackedWarmupRunnable) Warmup(ctx context.Context) error { return r.warmup.Warmup(ctx) }

type trackingManager struct {
	manager.Manager
	tracker *Tracker
}

func (m *trackingManager) Add(r manager.Runnable) error {
	return m.Manager.Add(m.tracker.Track(r))
}

// Lock is the manager's leader election lock: the Lease lock
// controller-runtime would build, with the release write gated on
// quiescent. Configure creates it; Bind supplies the Lease lock once the
// manager exists.
type Lock struct {
	id        string
	namespace string
	quiescent func() (bool, []string)
	logger    *slog.Logger
	inner     resourcelock.Interface
}

var _ resourcelock.Interface = (*Lock)(nil)

// Configure sets opts up for leader election on the Lease id in namespace
// ("" is the pod's namespace, as controller-runtime finds it), releasing
// the Lease on a stop only once quiescent reports no leader-only work. It
// returns the lock, which must be bound (Bind) before the manager starts.
func Configure(opts *manager.Options, id, namespace string, quiescent func() (bool, []string), logger *slog.Logger) *Lock {
	lock := &Lock{id: id, namespace: namespace, quiescent: quiescent, logger: logger}
	leaseDuration, renewDeadline, retryPeriod := LeaseDuration, RenewDeadline, RetryPeriod
	opts.LeaderElection = true
	opts.LeaderElectionID = id
	opts.LeaderElectionNamespace = namespace
	opts.LeaseDuration = &leaseDuration
	opts.RenewDeadline = &renewDeadline
	opts.RetryPeriod = &retryPeriod
	opts.LeaderElectionReleaseOnCancel = true
	opts.LeaderElectionResourceLockInterface = lock
	return lock
}

// Bind builds the Lease lock exactly as controller-runtime does for these
// options (identity, client timeout, events from provider, normally the
// manager).
func (l *Lock) Bind(cfg *rest.Config, provider recorder.Provider) error {
	inner, err := crleaderelection.NewResourceLock(cfg, provider, crleaderelection.Options{
		LeaderElection:          true,
		LeaderElectionID:        l.id,
		LeaderElectionNamespace: l.namespace,
		RenewDeadline:           RenewDeadline,
	})
	if err != nil {
		return err
	}
	l.inner = inner
	return nil
}

var errUnbound = errors.New("leader election lock is not bound")

func (l *Lock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	if l.inner == nil {
		return nil, nil, errUnbound
	}
	return l.inner.Get(ctx)
}

func (l *Lock) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	if l.inner == nil {
		return errUnbound
	}
	return l.inner.Create(ctx, ler)
}

// Update writes ler. A record without a holder is client-go's release
// (acquire and renew always name this process), and goes through only
// while quiescent holds.
func (l *Lock) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	if l.inner == nil {
		return errUnbound
	}
	if ler.HolderIdentity != "" {
		return l.inner.Update(ctx, ler)
	}
	if ok, pending := l.quiescent(); !ok {
		l.logger.Warn(msgKept, "lease", l.inner.Describe(), "running", pending)
		return ErrWorkRunning
	}
	if err := l.inner.Update(ctx, ler); err != nil {
		return err
	}
	l.logger.Info(msgReleased, "lease", l.inner.Describe())
	return nil
}

func (l *Lock) RecordEvent(s string) {
	if l.inner != nil {
		l.inner.RecordEvent(s)
	}
}

func (l *Lock) Identity() string {
	if l.inner == nil {
		return ""
	}
	return l.inner.Identity()
}

func (l *Lock) Describe() string {
	if l.inner == nil {
		return l.namespace + "/" + l.id
	}
	return l.inner.Describe()
}
