package component

import (
	"context"
	"log/slog"
	"os"
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// spec.deployment.admitDuringNonActiveRecovery (#323) waives a non-active
// site's recovery on the runner's attribution of every cause
// (status.topologyProblems, #366). These cases drive the real topology
// manager and the runner's status write through the headline scenarios and
// check the attribution written and the lease manager's admission with the
// policy off and on, so a change to the condition writers fails here and
// not only in hand-built status fixtures.

const (
	admissionDC1UUID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	admissionDC2UUID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

// sampledMySQL is a mockMySQL that also answers the poll's identity
// sample, so status carries each site's server_uuid as in production.
type sampledMySQL struct{ *mockMySQL }

func (s sampledMySQL) ReadIdentitySample(context.Context) (mysql.GTIDSnapshot, error) {
	return s.readGTIDSnapshot(nil)
}

type admissionHarness struct {
	t        *testing.T
	tm       *controller.TopologyManager
	c        client.Client
	nn       client.ObjectKey
	leases   *controller.DeploymentLeaseManager
	runner   *controller.TopologyManagerRunner
	clock    *clock.FakeClock
	dc1, dc2 *mockMySQL
}

func newAdmissionHarness(t *testing.T) *admissionHarness {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	dc1 := &mockMySQL{readOnly: false, serverUUID: admissionDC1UUID, gtidExecuted: admissionDC1UUID + ":1-10"}
	dc2 := &mockMySQL{readOnly: true, serverUUID: admissionDC2UUID, gtidExecuted: admissionDC1UUID + ":1-10",
		replicaStatus: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: defaultTwoSiteConfig()[0].Host, ExecutedGtidSet: admissionDC1UUID + ":1-10"}}
	clk := clock.NewFakeClock(time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC))
	tm := controller.NewTopologyManagerWithClock(
		controller.TopologyConfig{Name: "lion", Namespace: "default", Sites: defaultTwoSiteConfig(), PollInterval: int64(50 * time.Millisecond),
			FailureThreshold: 3, RecoveryThreshold: 2},
		[]mysql.Checker{sampledMySQL{dc1}, sampledMySQL{dc2}}, controller.NewFailoverController(logger), nil, nil,
		controller.BootstrapConfig{ReplUser: "repl", ReplPassword: "replpass"},
		newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "default", UID: "lion-uid"},
		Spec:       v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "dc1", ServerID: 101}, {Name: "dc2", ServerID: 102}}},
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(fg).WithObjects(fg).Build()
	runner := controller.NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), logger)
	nn := client.ObjectKeyFromObject(fg)
	runner.SetManagerForTest(nn, tm)
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		tm.MarkStatusWriteResult(runner.WriteStatusForTest(context.Background(), nn, snap))
	}
	leases := controller.NewDeploymentLeaseManager(c, c, nil)
	leases.SetGroupRefusals(runner)
	return &admissionHarness{t: t, tm: tm, c: c, nn: nn, leases: leases, runner: runner, clock: clk, dc1: dc1, dc2: dc2}
}

func (h *admissionHarness) poll(n int) {
	for i := 0; i < n; i++ {
		h.clock.Advance(time.Second)
		h.tm.Poll(context.Background())
	}
}

// admission returns AdmissionReason on the stored group without and with
// the policy.
func (h *admissionHarness) admission() (off string, on string, waived []controller.NonActiveSiteRecovery) {
	h.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := h.c.Get(context.Background(), h.nn, &fg); err != nil {
		h.t.Fatal(err)
	}
	fg.Spec.Deployment = nil
	off, offWaived := h.leases.AdmissionReason(&fg)
	if offWaived != nil {
		h.t.Fatalf("policy off waived %v", offWaived)
	}
	fg.Spec.Deployment = &v1beta1.DeploymentAPISpec{AdmitDuringNonActiveRecovery: true}
	on, waived = h.leases.AdmissionReason(&fg)
	return off, on, waived
}

func (h *admissionHarness) requireStableBaseline() {
	h.t.Helper()
	h.poll(6)
	if off, on, waived := h.admission(); off != "" || on != "" || waived != nil {
		var fg v1beta1.MysqlFailoverGroup
		_ = h.c.Get(context.Background(), h.nn, &fg)
		h.t.Fatalf("baseline: off %q, on %q %v; want stable both ways\nstatus: %+v", off, on, waived, fg.Status)
	}
}

func (h *admissionHarness) requireWaived(wantOff string, want []controller.NonActiveSiteRecovery) {
	h.t.Helper()
	off, on, waived := h.admission()
	if off != wantOff {
		h.t.Errorf("policy off: %q, want %q", off, wantOff)
	}
	if on != "" || !reflect.DeepEqual(waived, want) {
		var fg v1beta1.MysqlFailoverGroup
		_ = h.c.Get(context.Background(), h.nn, &fg)
		h.t.Fatalf("policy on: %q %v, want stable with %v\nstatus: %+v", on, waived, want, fg.Status)
	}
}

// requireProblems checks the attribution the runner wrote: complete and
// current, with exactly want.
func (h *admissionHarness) requireProblems(want ...v1beta1.TopologyProblem) {
	h.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := h.c.Get(context.Background(), h.nn, &fg); err != nil {
		h.t.Fatal(err)
	}
	b := fg.Status.TopologyProblems
	if b == nil || b.Truncated || b.Digest == "" {
		h.t.Fatalf("status.topologyProblems = %+v, want a complete attribution", b)
	}
	if !reflect.DeepEqual(b.Items, want) {
		h.t.Fatalf("status.topologyProblems.items = %+v, want %+v", b.Items, want)
	}
}

func TestDeploymentAdmission_DeadReplica(t *testing.T) {
	h := newAdmissionHarness(t)
	h.requireStableBaseline()
	h.requireProblems()
	h.dc2.setError(errDown)
	h.poll(4)
	h.requireProblems(v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonSiteUnhealthy, Site: "dc2"})
	h.requireWaived(v1beta1.ReasonSiteUnhealthy, []controller.NonActiveSiteRecovery{{Site: "dc2", Reason: v1beta1.UnstableReasonSiteNotReady}})
}

// A cause of the whole group beside a waivable one (here a refusal) is
// attributed to the group, next to the site's own cause, and the waiver
// refuses.
func TestDeploymentAdmission_GroupCauseRefusesTheWaiver(t *testing.T) {
	h := newAdmissionHarness(t)
	h.requireStableBaseline()
	h.dc2.setError(errDown)
	h.poll(4)
	var fg v1beta1.MysqlFailoverGroup
	if err := h.c.Get(context.Background(), h.nn, &fg); err != nil {
		t.Fatal(err)
	}
	h.runner.SetGroupRefusal(&fg, "annotation/example", v1beta1.ReasonMetadataVersionUnsupported, "unreadable payload")
	h.tm.RequestStatusRefresh()
	h.poll(1)
	h.requireProblems(
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonMetadataVersionUnsupported},
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonSiteUnhealthy, Site: "dc2"},
	)
	if _, on, waived := h.admission(); on == "" || waived != nil {
		t.Fatalf("policy on: %q %v, want refused", on, waived)
	}
}

func TestDeploymentAdmission_BrokenReplication(t *testing.T) {
	h := newAdmissionHarness(t)
	h.requireStableBaseline()
	h.dc2.mu.Lock()
	h.dc2.replicaStatus.SQLRunning = false
	h.dc2.replicaStatus.LastError = "Error 1062 executing row event"
	h.dc2.mu.Unlock()
	// The operator's restart of the channel keeps failing.
	h.dc2.failNextCalls("StartReplica", 1000)
	h.poll(3)
	h.requireProblems(
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonReplicationBroken, Site: "dc2"},
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonReplicationError, Site: "dc2"},
		v1beta1.TopologyProblem{Condition: v1beta1.ConditionDegraded, Reason: v1beta1.ReasonReplicationSourceMismatch, Site: "dc2"},
	)
	h.requireWaived(v1beta1.ReasonReplicationError, []controller.NonActiveSiteRecovery{{Site: "dc2", Reason: v1beta1.UnstableReasonSourceConvergencePending}})
}

func TestDeploymentAdmission_DivergentOldPrimaryAwaitingReclone(t *testing.T) {
	h := newAdmissionHarness(t)
	h.requireStableBaseline()
	h.dc1.setError(errDown)
	h.poll(5) // failover to dc2, confirmed
	if h.dc2.isReadOnly() {
		t.Fatal("dc2 was not promoted")
	}
	// dc1 returns fenced, holding transactions dc2 never received.
	h.dc1.setError(nil)
	h.dc1.setReadOnly(true)
	h.dc1.setGtidExecuted(admissionDC1UUID + ":1-15")
	h.poll(4)
	h.requireWaived(v1beta1.ReasonDivergentTransactions, []controller.NonActiveSiteRecovery{{Site: "dc1", Reason: string(v1beta1.RecoveryStateBlocked)}})
}
