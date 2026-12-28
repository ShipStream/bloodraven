//go:build envtest

package envtest

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/shipstream/bloodraven/internal/leaderlease"
)

const leaderLeaseName = "bloodraven-envtest-leader"

// syncBuffer is a log sink the leader election goroutine writes while the
// test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type leaderManager struct {
	mgr  manager.Manager
	lock *leaderlease.Lock
	logs *syncBuffer
	stop context.CancelFunc
	// returned is closed when Start has returned, with its error in err.
	returned chan struct{}
	err      error
}

// startLeaderManager starts a manager wired as the operator's main wires
// it (leaderlease.Configure, Bind, the tracking manager), with work as its
// only leader-only runnable.
// leaseTransport, when set, wraps the transport of the leader election
// client only, as a fault on the path to the Lease.
func startLeaderManager(t *testing.T, ns string, grace time.Duration, work manager.RunnableFunc, leaseTransport ...func(http.RoundTripper) http.RoundTripper) *leaderManager {
	t.Helper()
	tracker := leaderlease.NewTracker()
	logs := &syncBuffer{}
	opts := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:  "0",
		GracefulShutdownTimeout: &grace,
	}
	lock := leaderlease.Configure(&opts, leaderLeaseName, ns, tracker.Quiescent, slog.New(slog.NewJSONHandler(logs, nil)))
	base, err := ctrl.NewManager(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	lockCfg := rest.CopyConfig(cfg)
	for _, wrap := range leaseTransport {
		lockCfg.Wrap(wrap)
	}
	if err := lock.Bind(lockCfg, base); err != nil {
		t.Fatal(err)
	}
	mgr := tracker.Manager(base)
	if err := mgr.Add(work); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	lm := &leaderManager{mgr: mgr, lock: lock, logs: logs, stop: stop, returned: make(chan struct{})}
	go func() {
		lm.err = mgr.Start(runCtx)
		close(lm.returned)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-lm.returned:
		case <-time.After(30 * time.Second):
		}
	})
	return lm
}

func (lm *leaderManager) waitElected(t *testing.T, within time.Duration) time.Time {
	t.Helper()
	select {
	case <-lm.mgr.Elected():
		return time.Now()
	case <-time.After(within):
		t.Fatalf("%s was not elected within %s", lm.lock.Identity(), within)
	}
	return time.Time{}
}

func (lm *leaderManager) shutdown(t *testing.T) error {
	t.Helper()
	lm.stop()
	select {
	case <-lm.returned:
		return lm.err
	case <-time.After(30 * time.Second):
		t.Fatal("manager did not return")
	}
	return nil
}

func readLeaderLease(t *testing.T, ns string) coordinationv1.Lease {
	t.Helper()
	var lease coordinationv1.Lease
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: leaderLeaseName}, &lease); err != nil {
		t.Fatal(err)
	}
	return lease
}

func holder(lease coordinationv1.Lease) string {
	if lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}

// waitForStop is a leader-only runnable that returns when it is told to
// stop, as the operator's runnables do.
func waitForStop(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

// TestLeaderLeaseReleasedOnGracefulShutdown: a leader whose leader-only
// work returns on SIGTERM clears the Lease's holder before its manager
// returns, and a standby that was waiting takes the Lease within a retry
// period instead of the 15-second lease duration (issue #352).
func TestLeaderLeaseReleasedOnGracefulShutdown(t *testing.T) {
	ns := createNamespace(t, "leader-release")

	leader := startLeaderManager(t, ns, leaderlease.GracefulShutdownTimeout, waitForStop)
	leader.waitElected(t, 30*time.Second)
	if got := holder(readLeaderLease(t, ns)); got != leader.lock.Identity() {
		t.Fatalf("lease holder %q, want the leader %q", got, leader.lock.Identity())
	}

	// A standby that has observed the Lease held, as the new pod of a
	// rolling update has, retries at RetryPeriod.
	standby := startLeaderManager(t, ns, leaderlease.GracefulShutdownTimeout, waitForStop)
	time.Sleep(2 * leaderlease.RetryPeriod)
	select {
	case <-standby.mgr.Elected():
		t.Fatal("standby elected while the leader holds the lease")
	default:
	}

	if err := leader.shutdown(t); err != nil {
		t.Fatalf("graceful stop: %v", err)
	}
	stopped := time.Now()
	if !strings.Contains(leader.logs.String(), "leader lease released") {
		t.Fatalf("release not logged: %s", leader.logs.String())
	}
	if got := holder(readLeaderLease(t, ns)); got == leader.lock.Identity() {
		t.Fatal("the stopped leader still holds the lease")
	}

	elected := standby.waitElected(t, leaderlease.LeaseDuration)
	handover := elected.Sub(stopped)
	t.Logf("standby elected %s after the leader stopped", handover)
	// RetryPeriod with its jitter is at most 1.76s; the rest is margin for
	// a loaded CI host. Without the release this takes up to
	// leaderlease.LeaseDuration.
	if handover > 3*time.Second {
		t.Fatalf("handover took %s; a released lease is taken within a retry period", handover)
	}
	if got := holder(readLeaderLease(t, ns)); got != standby.lock.Identity() {
		t.Fatalf("lease holder %q, want the standby %q", got, standby.lock.Identity())
	}
}

// TestLeaderLeaseKeptWhileLeaderWorkRuns: when a leader-only runnable has
// not returned by the end of the graceful shutdown timeout, the manager
// gives up on it and returns, but the Lease is not released under it: it
// still names the old leader and expires on its own.
func TestLeaderLeaseKeptWhileLeaderWorkRuns(t *testing.T) {
	ns := createNamespace(t, "leader-kept")

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	stuck := func(context.Context) error {
		<-release
		return nil
	}
	leader := startLeaderManager(t, ns, time.Second, stuck)
	leader.waitElected(t, 30*time.Second)

	if err := leader.shutdown(t); err == nil {
		t.Fatal("manager reported a clean stop with a runnable still running")
	}
	lease := readLeaderLease(t, ns)
	if got := holder(lease); got != leader.lock.Identity() {
		t.Fatalf("lease holder %q after an unclean stop, want the old leader %q (released under running work)", got, leader.lock.Identity())
	}
	if lease.Spec.LeaseDurationSeconds == nil || *lease.Spec.LeaseDurationSeconds != int32(leaderlease.LeaseDuration/time.Second) {
		t.Fatalf("lease duration %v, want the full %s", lease.Spec.LeaseDurationSeconds, leaderlease.LeaseDuration)
	}
	logs := leader.logs.String()
	if !strings.Contains(logs, "leader lease kept: leader-only work is still running") {
		t.Fatalf("kept lease not logged: %s", logs)
	}
}

// hangingTransport makes every request hang, once hang is set, until its
// context ends: an API server that stopped answering this client.
type hangingTransport struct {
	base http.RoundTripper
	hang *atomic.Bool
}

func (h hangingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if h.hang.Load() {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	return h.base.RoundTrip(req)
}

// TestLeaderLeaseKeptAfterFailedRenewal: when the leader's Lease requests
// stop being answered while its leader-only work runs, client-go gives up
// at the renew deadline and tries to release the Lease. The release is
// refused without waiting on the API server, so the old leader stops well
// before the Lease expires and the standby takes it only after that.
func TestLeaderLeaseKeptAfterFailedRenewal(t *testing.T) {
	ns := createNamespace(t, "leader-renewal")

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	stuck := func(context.Context) error {
		<-release
		return nil
	}
	var hang atomic.Bool
	leader := startLeaderManager(t, ns, leaderlease.GracefulShutdownTimeout, stuck, func(rt http.RoundTripper) http.RoundTripper {
		return hangingTransport{base: rt, hang: &hang}
	})
	leader.waitElected(t, 30*time.Second)
	standby := startLeaderManager(t, ns, leaderlease.GracefulShutdownTimeout, waitForStop)
	time.Sleep(2 * leaderlease.RetryPeriod)

	hang.Store(true)
	var err error
	select {
	case <-leader.returned:
		err = leader.err
	case <-time.After(leaderlease.LeaseDuration + 10*time.Second):
		t.Fatal("the leader did not stop after its renewal failed")
	}
	stopped := time.Now()
	if err == nil {
		t.Fatal("the leader reported a clean stop after losing its renewal")
	}

	lease := readLeaderLease(t, ns)
	if got := holder(lease); got != leader.lock.Identity() && got != standby.lock.Identity() {
		t.Fatalf("lease holder %q: the old leader released it with its work running", got)
	}
	if lease.Spec.RenewTime == nil {
		t.Fatal("lease has no renew time")
	}
	if holder(lease) == leader.lock.Identity() {
		expires := lease.Spec.RenewTime.Add(leaderlease.LeaseDuration)
		margin := expires.Sub(stopped)
		t.Logf("old leader stopped %s before its lease expired", margin)
		// The renew deadline leaves 4s; a release that waited on the API
		// server's client timeout (3s) would leave 1s.
		if margin < 2*time.Second {
			t.Fatalf("old leader stopped only %s before its lease expired", margin)
		}
	}

	elected := standby.waitElected(t, leaderlease.LeaseDuration+10*time.Second)
	if elected.Before(stopped) {
		t.Fatal("the standby was elected while the old leader still ran")
	}
	if got := holder(readLeaderLease(t, ns)); got != standby.lock.Identity() {
		t.Fatalf("lease holder %q, want the standby %q", got, standby.lock.Identity())
	}
}
