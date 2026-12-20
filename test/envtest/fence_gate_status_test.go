//go:build envtest

package envtest

import (
	"log/slog"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/state"
)

// status.fenceGate against the real API server (plans/final.md §3): the
// group reconciler writes sidecarTiming, the topology status write writes
// lastPrimary and the fence failures, and neither undoes the other. The
// subtree passes the schema (CEL duration bounds, MaxItems) on status
// writes, which the API server validates without ratcheting on the 1.31
// floor.
func TestEnvtest_FenceGateStatusOwnership(t *testing.T) {
	ns := "envtest-fence-gate-status"
	ensureNamespace(t, ns)
	ensureSecret(t, ns)
	fg := newTestFG(ns)
	if err := k8sClient.Create(ctx, fg); err != nil {
		t.Fatal(err)
	}
	nn := types.NamespacedName{Name: fg.Name, Namespace: ns}
	r := &controller.MysqlFailoverGroupReconciler{Client: k8sClient, Scheme: scheme, Recorder: record.NewFakeRecorder(32)}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got v1beta1.MysqlFailoverGroup
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.FenceGate == nil || got.Status.FenceGate.SidecarTiming == nil {
		t.Fatalf("the reconciler did not record the timing ceiling: %+v", got.Status.FenceGate)
	}
	timing := got.Status.FenceGate.SidecarTiming.DeepCopy()
	if timing.LeaseTimeout.Duration <= 0 || !timing.LegacyPossible {
		t.Fatalf("initial ceiling %+v, want the spec's lease with legacyPossible (no pod reported protocol 3)", timing)
	}

	// The topology status write: lastPrimary and a fence failure.
	runner := controller.NewTopologyManagerRunner(k8sClient, nil, nil, record.NewFakeRecorder(16), slog.New(slog.DiscardHandler))
	snap := controller.TopologySnapshot{
		ActiveSite: "dc1", ActivePod: "mysql-lion-dc1-a", DegradedReason: v1beta1.ReasonHealthy,
		ObservedAt:     time.Now(),
		FenceGateKnown: true,
		FenceFailures:  []controller.FenceFailureEntry{{Site: "dc2", Pod: "mysql-lion-dc2-a", ReportedAt: time.Now().Truncate(time.Minute)}},
		Sites: []controller.SiteSnapshot{
			{Name: "dc1", Role: state.SiteRolePrimaryCandidate, State: state.StateWritable},
			{Name: "dc2", Role: state.SiteRolePrimaryCandidate, State: state.StateReadOnly},
		},
	}
	if err := runner.WriteStatusForTest(ctx, nn, snap); err != nil {
		t.Fatalf("topology status write: %v", err)
	}
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatal(err)
	}
	g := got.Status.FenceGate
	if g == nil || g.LastPrimary == nil || g.LastPrimary.Pod != "mysql-lion-dc1-a" || len(g.UnresolvedFenceFailures) != 1 {
		t.Fatalf("fenceGate after the topology write: %+v", g)
	}
	if g.SidecarTiming == nil || g.SidecarTiming.LeaseTimeout != timing.LeaseTimeout || g.SidecarTiming.LegacyPossible != timing.LegacyPossible {
		t.Fatalf("the topology write changed sidecarTiming: %+v, was %+v", g.SidecarTiming, timing)
	}

	// The reconciler again: it keeps the topology write's fields.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatal(err)
	}
	g = got.Status.FenceGate
	if g == nil || g.LastPrimary == nil || g.LastPrimary.Pod != "mysql-lion-dc1-a" || len(g.UnresolvedFenceFailures) != 1 || g.SidecarTiming == nil {
		t.Fatalf("fenceGate after the second reconcile: %+v", g)
	}

	// NoPrimary keeps lastPrimary.
	snap.ActiveSite, snap.ActivePod, snap.DegradedReason = "", "", v1beta1.ReasonNoPrimary
	snap.Sites[0].State = state.StateReadOnly
	snap.TopologyGeneration = got.Status.TopologyGeneration
	if err := runner.WriteStatusForTest(ctx, nn, snap); err != nil {
		t.Fatalf("NoPrimary status write: %v", err)
	}
	if err := k8sClient.Get(ctx, nn, &got); err != nil {
		t.Fatal(err)
	}
	if lp := got.Status.FenceGate.LastPrimary; lp == nil || lp.Site != "dc1" {
		t.Fatalf("NoPrimary cleared lastPrimary: %+v", lp)
	}

	// The schema refuses an out-of-bounds ceiling (a status write is not
	// ratcheted on the floor).
	bad := got.DeepCopy()
	bad.Status.FenceGate.SidecarTiming.LeaseTimeout = metav1.Duration{Duration: 11 * time.Minute}
	if err := k8sClient.Status().Update(ctx, bad); err == nil {
		t.Fatal("a sidecarTiming lease above 10m was accepted")
	}
}
