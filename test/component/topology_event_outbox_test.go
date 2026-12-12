package component

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

func drainOutboxComponentEvents(rec *record.FakeRecorder) string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return strings.Join(out, "\n")
		}
	}
}

// A replica's divergence is detected by the replica GTID audit and cleared
// before any status write succeeds (here because status writes fail while
// the divergence exists). No stored status ever shows RecoveryBlocked, yet
// once writes succeed both DivergentReplicaDetected and DivergenceResolved
// are emitted in order (#368).
func TestTopologyEventOutbox_CoalescedAuditDivergenceAcrossFailedWrites(t *testing.T) {
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	dc1Host := "mysql-lion-dc1-internal.default.svc.cluster.local"
	dc2Host := "mysql-lion-dc2-internal.default.svc.cluster.local"
	lag := int64(0)
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: div202Primary}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: div202Primary,
		replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: dc1Host, SecondsBehindSource: &lag}}
	sites := []controller.SiteTopologyConfig{
		{Name: "dc1", Zone: "lion-dc1", LoadBalancerIP: "10.0.0.1", Role: state.SiteRolePrimaryCandidate, Host: dc1Host},
		{Name: "dc2", Zone: "lion-dc2", LoadBalancerIP: "10.0.0.2", Role: state.SiteRolePrimaryCandidate, Host: dc2Host},
	}
	clk := clock.NewFakeClock(time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC))
	fc := controller.NewFailoverController(logger)
	updater := controller.NewUpdateController(fc, logger)
	tm := controller.NewTopologyManagerWithClock(
		controller.TopologyConfig{Name: "lion", Namespace: "default", Sites: sites, FailureThreshold: 3, RecoveryThreshold: 2},
		[]mysql.Checker{dc1, dc2}, fc, updater, nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"},
		newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)

	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "default"},
		Spec:       v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "dc1", ServerID: 101}, {Name: "dc2", ServerID: 102}}},
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var failWrites atomic.Bool
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(fg).WithObjects(fg).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if failWrites.Load() {
					return errors.New("etcdserver: request timed out")
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	rec := record.NewFakeRecorder(100)
	runner := controller.NewTopologyManagerRunner(c, nil, nil, rec, logger)
	nn := client.ObjectKeyFromObject(fg)
	runner.SetManagerForTest(nn, tm)
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		tm.MarkStatusWriteResult(runner.WriteStatusForTest(context.Background(), nn, snap))
	}

	// Converge baseline healthy status.
	for i := 0; i < 4; i++ {
		clk.Advance(time.Second)
		tm.Poll(context.Background())
	}
	drainOutboxComponentEvents(rec)

	// Start failing status writes, inject errant transactions on dc2, and
	// advance past the replica GTID audit interval so the audit detects it.
	failWrites.Store(true)
	dc2.mu.Lock()
	dc2.gtidExecuted = div202Replica
	dc2.mu.Unlock()
	clk.Advance(2 * time.Minute)
	tm.Poll(context.Background())
	if evs := drainOutboxComponentEvents(rec); strings.Contains(evs, "DivergentReplicaDetected") {
		t.Fatalf("event emitted before any status write succeeded: %q", evs)
	}

	// Reconcile the divergence (primary now contains the errant set) while
	// status writes are still failing, and let the next audit clear it.
	dc1.mu.Lock()
	dc1.gtidExecuted = div202Replica
	dc1.mu.Unlock()
	clk.Advance(2 * time.Minute)
	tm.Poll(context.Background())
	if evs := drainOutboxComponentEvents(rec); strings.Contains(evs, "Divergence") {
		t.Fatalf("event emitted while writes still failing: %q", evs)
	}

	// Status writes recover: both DivergentReplicaDetected and
	// DivergenceResolved are emitted in order despite neither stored status
	// ever showing RecoveryBlocked.
	failWrites.Store(false)
	clk.Advance(time.Second)
	tm.Poll(context.Background())

	evs := drainOutboxComponentEvents(rec)
	det := strings.Index(evs, "Warning DivergentReplicaDetected 221 transactions on dc2")
	res := strings.Index(evs, "Normal DivergenceResolved Replica dc2 no longer holds transactions the primary lacks")
	if det < 0 || res < det || strings.Count(evs, "DivergentReplicaDetected") != 1 || strings.Count(evs, "DivergenceResolved") != 1 {
		t.Fatalf("events = %q, want DivergentReplicaDetected then DivergenceResolved once each", evs)
	}

	// Subsequent polls emit no duplicates.
	clk.Advance(time.Second)
	tm.Poll(context.Background())
	if more := drainOutboxComponentEvents(rec); strings.Contains(more, "Divergen") {
		t.Fatalf("duplicate events on subsequent poll: %q", more)
	}
}

// Failover executes while status writes are failing, and the old primary
// recovers cleanly before any status write lands: once writes succeed, both
// FailoverExecuted and OldPrimaryRecovered are emitted in order (#368).
func TestTopologyEventOutbox_FailoverAndRecoveryAcrossFailedWrites(t *testing.T) {
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	dc1Host := "mysql-lion-dc1-internal.default.svc.cluster.local"
	dc2Host := "mysql-lion-dc2-internal.default.svc.cluster.local"
	lag := int64(0)
	baseGTID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100"
	dc1 := &mockMySQL{readOnly: false, gtidExecuted: baseGTID}
	dc2 := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: baseGTID,
		replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: dc1Host, SecondsBehindSource: &lag}}
	sites := []controller.SiteTopologyConfig{
		{Name: "dc1", Zone: "lion-dc1", LoadBalancerIP: "10.0.0.1", Role: state.SiteRolePrimaryCandidate, Host: dc1Host},
		{Name: "dc2", Zone: "lion-dc2", LoadBalancerIP: "10.0.0.2", Role: state.SiteRolePrimaryCandidate, Host: dc2Host},
	}
	clk := clock.NewFakeClock(time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC))
	fc := controller.NewFailoverController(logger)
	updater := controller.NewUpdateController(fc, logger)
	tm := controller.NewTopologyManagerWithClock(
		controller.TopologyConfig{
			Name:                   "lion",
			Namespace:              "default",
			Sites:                  sites,
			FailureThreshold:       3,
			RecoveryThreshold:      2,
			ConnectionDrainTimeout: int64(5 * time.Second),
		},
		[]mysql.Checker{dc1, dc2}, fc, updater, nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "secret"},
		newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)

	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "default"},
		Spec:       v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "dc1", ServerID: 101}, {Name: "dc2", ServerID: 102}}},
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	var failWrites atomic.Bool
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(fg).WithObjects(fg).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if failWrites.Load() {
					return errors.New("etcdserver: request timed out")
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).Build()
	rec := record.NewFakeRecorder(100)
	runner := controller.NewTopologyManagerRunner(c, nil, nil, rec, logger)
	nn := client.ObjectKeyFromObject(fg)
	runner.SetManagerForTest(nn, tm)
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		tm.MarkStatusWriteResult(runner.WriteStatusForTest(context.Background(), nn, snap))
	}

	// Converge baseline healthy status.
	for i := 0; i < 4; i++ {
		clk.Advance(time.Second)
		tm.Poll(context.Background())
	}
	drainOutboxComponentEvents(rec)

	// Fail status writes, take dc1 down to trigger failover to dc2.
	failWrites.Store(true)
	dc1.mu.Lock()
	dc1.err = errors.New("connection refused")
	dc1.mu.Unlock()
	for i := 0; i < 6; i++ {
		clk.Advance(time.Second)
		tm.Poll(context.Background())
	}

	// Bring dc1 back fenced (read-only) with no divergence so auto-recovery
	// attaches it to dc2 and clears recovery — all while status writes fail.
	dc1.mu.Lock()
	dc1.err = nil
	dc1.readOnly = true
	dc1.superReadOnly = true
	dc1.mu.Unlock()
	for i := 0; i < 10; i++ {
		clk.Advance(time.Second)
		tm.Poll(context.Background())
	}
	if evs := drainOutboxComponentEvents(rec); strings.Contains(evs, "FailoverExecuted") || strings.Contains(evs, "OldPrimaryRecovered") {
		t.Fatalf("events emitted while writes were failing: %q", evs)
	}

	// Status writes recover: both FailoverExecuted and OldPrimaryRecovered
	// are emitted in order.
	failWrites.Store(false)
	clk.Advance(time.Second)
	tm.Poll(context.Background())

	evs := drainOutboxComponentEvents(rec)
	fo := strings.Index(evs, "Normal FailoverExecuted Failover completed: dc2 promoted as new primary")
	recov := strings.Index(evs, "Normal OldPrimaryRecovered Old primary dc1 recovered and is now replicating")
	if fo < 0 || recov < fo || strings.Count(evs, "FailoverExecuted") != 1 || strings.Count(evs, "OldPrimaryRecovered") != 1 {
		t.Fatalf("events = %q, want FailoverExecuted then OldPrimaryRecovered once each; logs:\n%s", evs, logs.String())
	}
}
