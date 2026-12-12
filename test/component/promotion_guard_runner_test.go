package component

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

func newThreeSiteObservationTM(t *testing.T, thirdRole state.SiteRole, dc1, dc2, dc3 *mockMySQL) (*controller.TopologyManager, *clock.FakeClock) {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	tainter := newMockTainter()
	hub := platform.NewHub(logger)
	dns := &mockDNS{}
	fc := controller.NewFailoverController(logger)
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))

	sites := append(defaultTwoSiteConfig(), controller.SiteTopologyConfig{
		Name:           "dc3",
		Zone:           "lion-dc3",
		LoadBalancerIP: "3.3.3.3",
		Role:           thirdRole,
		TaintSelector:  taintSelector("dc3"),
		Host:           "mysql-lion-dc3.default.svc.cluster.local",
	})
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             sites,
		PollInterval:      int64(50 * time.Millisecond),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		FailoverCooldown:  int64(5 * time.Minute),
	}
	tm := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2, dc3}, fc, nil, nil, controller.BootstrapConfig{}, tainter, hub, dns, logger, clk)
	return tm, clk
}

func newPromotionGuardRunner(t *testing.T, fg *v1beta1.MysqlFailoverGroup) (*controller.TopologyManagerRunner, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(fg).WithObjects(fg).Build()
	r := controller.NewTopologyManagerRunner(c, nil, nil, nil, slog.New(slog.DiscardHandler))
	r.SetAPIReader(c)
	return r, c
}

func bindGuardManager(t *testing.T, ctx context.Context, r *controller.TopologyManagerRunner, c client.Client, nn types.NamespacedName, tm *controller.TopologyManager) {
	t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &fg); err != nil {
		t.Fatal(err)
	}
	r.SetManagerForTest(nn, tm)
	if err := r.BindPrimaryObservation(ctx, tm, &fg); err != nil {
		t.Fatal(err)
	}
	tm.RestoreFailoverStateForSim(&fg, noopRecorder())
	tm.StatusCallback = func(snap controller.TopologySnapshot) {
		if err := r.WriteStatusForTest(ctx, nn, snap); err != nil {
			t.Error(err)
		}
	}
}

func pollTM(tm *controller.TopologyManager, clk *clock.FakeClock, n int) {
	ctx := context.Background()
	for range n {
		tm.Poll(ctx)
		clk.Advance(time.Second)
	}
}

// TestPromotionGuard_WritableReaderAndDRNeverClearHold verifies that a writable
// non-promotable site (reader or dr) can never clear the primary-observation
// hold or trigger automatic promotion; the hold clears only when a single
// promotable primary candidate is confirmed writable.
func TestPromotionGuard_WritableReaderAndDRNeverClearHold(t *testing.T) {
	for _, tc := range []struct {
		name      string
		apiRole   v1beta1.SiteRole
		stateRole state.SiteRole
	}{
		{name: "reader", apiRole: v1beta1.SiteRoleReadOnly, stateRole: state.SiteRoleReadOnly},
		{name: "dr", apiRole: v1beta1.SiteRoleDisasterRecovery, stateRole: state.SiteRoleDROnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dc1, dc2 := runningGroupSites()
			dc1.setError(errDown)
			// Non-promotable site is writable and refuses fencing so it stays
			// writable across polls while dc1 is down.
			dc3 := &mockMySQL{
				readOnly:     false,
				gtidExecuted: dc2.gtidExecuted,
			}
			dc3.failNextCalls("SetSuperReadOnly", 100)
			dc3.failNextCalls("SetReadOnly", 100)

			tm, clk := newThreeSiteObservationTM(t, tc.stateRole, dc1, dc2, dc3)
			fg := durableTestGroup(lostStatusAnnotations(t, clk.Now(), "dc1"))
			fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{
				Name: "dc3", ServerID: 103, Role: tc.apiRole,
			})
			r, c := newPromotionGuardRunner(t, fg)
			nn := client.ObjectKeyFromObject(fg)

			bindGuardManager(t, ctx, r, c, nn, tm)
			pollTM(tm, clk, 8)

			if !dc2.isReadOnly() {
				t.Fatalf("writable %s allowed automatic promotion of dc2", tc.name)
			}
			var live v1beta1.MysqlFailoverGroup
			if err := c.Get(ctx, nn, &live); err != nil {
				t.Fatal(err)
			}
			if got := controller.DeploymentUnstableReason(&live); got != v1beta1.ReasonAwaitingPrimaryObservation {
				t.Fatalf("deployment reason = %q, want %q while only %s is writable", got, v1beta1.ReasonAwaitingPrimaryObservation, tc.name)
			}

			// Even if dc1 returns writable while dc3 is still writable, two
			// writers exist so the hold must stay until dc3 is fenced.
			dc1.setError(nil)
			dc1.setReadOnly(false)
			pollTM(tm, clk, 3)
			if err := c.Get(ctx, nn, &live); err != nil {
				t.Fatal(err)
			}
			if got := controller.DeploymentUnstableReason(&live); got != v1beta1.ReasonAwaitingPrimaryObservation {
				t.Fatalf("deployment reason = %q while both dc1 and %s are writable", got, tc.name)
			}

			// Once dc3 is fenced read-only and dc1 is the sole writable primary
			// candidate, current authority is observed and the hold clears.
			dc3.setReadOnly(true)
			pollTM(tm, clk, 4)
			if err := c.Get(ctx, nn, &live); err != nil {
				t.Fatal(err)
			}
			if got := controller.DeploymentUnstableReason(&live); got == v1beta1.ReasonAwaitingPrimaryObservation {
				t.Fatalf("hold did not clear after dc1 became the sole writable primary candidate (status=%+v)", live.Status)
			}
			if live.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation] != "" {
				t.Fatalf("observation annotation remained after authoritative clear: %v", live.Annotations)
			}
		})
	}
}

// TestPromotionGuard_ExpiredWriterObservationNeverClearsHold verifies that a
// transient or expired writable answer does not clear the observation hold,
// and that an unexpired writable blip on another site blocks confirmation
// until it expires.
func TestPromotionGuard_ExpiredWriterObservationNeverClearsHold(t *testing.T) {
	ctx := context.Background()
	dc1, dc2 := runningGroupSites()
	dc1.setError(errDown)
	h := newBootstrapHarness(t, dc1, dc2)
	fg := durableTestGroup(lostStatusAnnotations(t, h.clock.Now(), "dc1"))
	r, c := newPromotionGuardRunner(t, fg)
	nn := client.ObjectKeyFromObject(fg)

	bindGuardManager(t, ctx, r, c, nn, h.tm)

	// Start with dc1 unreachable.
	h.pollN(4)

	// dc1 answers writable once (below RecoveryThreshold=2), then goes down
	// again until its observation expires.
	dc1.setError(nil)
	dc1.setReadOnly(false)
	h.pollN(1)
	dc1.setError(errDown)
	h.pollN(5)

	if !dc2.isReadOnly() {
		t.Fatal("expired single-poll writer observation allowed promotion of dc2")
	}
	var live v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatal(err)
	}
	if got := controller.DeploymentUnstableReason(&live); got != v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("deployment reason = %q, want %q after expired writer observation", got, v1beta1.ReasonAwaitingPrimaryObservation)
	}

	// Now dc1 is healthy and writable, while dc2 is unreachable and emits a
	// single writable blip. While dc2's blip is unexpired, the hold must stay.
	dc2.setError(errors.New("dc2 unreachable"))
	h.pollN(4)
	dc1.setError(nil)
	dc1.setReadOnly(false)
	dc2.setError(nil)
	dc2.setReadOnly(false)
	h.pollN(1)
	dc2.setError(errors.New("dc2 unreachable again"))
	h.pollN(1) // dc1 reaches RecoveryThreshold=2, dc2 still has failCount < FailureThreshold(3)

	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatal(err)
	}
	if got := controller.DeploymentUnstableReason(&live); got != v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("unexpired writable blip on dc2 did not keep observation hold: reason=%q", got)
	}

	// Once dc2 fails enough polls to expire its writable blip, dc1 is confirmed
	// as the sole current writer and the hold clears.
	h.pollN(4)
	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatal(err)
	}
	if got := controller.DeploymentUnstableReason(&live); got == v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("hold did not clear after dc2's writable blip expired: %+v", live.Status)
	}
}

// TestPromotionGuard_LeaderReplacementAndRecreatedUID exercises operator/leader
// replacement and group recreation under a new UID with the production runner
// status writer, verifying that the hold survives replacement and clears only
// with current authority on the matching incarnation.
func TestPromotionGuard_LeaderReplacementAndRecreatedUID(t *testing.T) {
	ctx := context.Background()
	dc1, dc2 := runningGroupSites()
	dc1.setError(errDown)
	h1 := newBootstrapHarness(t, dc1, dc2)
	fg := durableTestGroup(lostStatusAnnotations(t, h1.clock.Now(), "dc1"))
	fg.UID = "lion-uid-1"
	r1, c := newPromotionGuardRunner(t, fg)
	nn := client.ObjectKeyFromObject(fg)

	bindGuardManager(t, ctx, r1, c, nn, h1.tm)
	h1.pollN(6)

	// Replace the leader with a brand-new TopologyManagerRunner and manager.
	r2 := controller.NewTopologyManagerRunner(c, nil, nil, nil, slog.New(slog.DiscardHandler))
	r2.SetAPIReader(c)
	h2 := newBootstrapHarness(t, dc1, dc2)
	bindGuardManager(t, ctx, r2, c, nn, h2.tm)
	h2.pollN(6)

	if !dc2.isReadOnly() {
		t.Fatal("leader replacement promoted dc2 without observing a primary")
	}
	var live v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatal(err)
	}
	if got := controller.DeploymentUnstableReason(&live); got != v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("deployment reason = %q after leader replacement, want %q", got, v1beta1.ReasonAwaitingPrimaryObservation)
	}

	// Bring dc1 back writable: current authority is observed and the hold clears.
	dc1.setError(nil)
	dc1.setReadOnly(false)
	h2.pollN(4)
	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatal(err)
	}
	if live.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation] != "" {
		t.Fatalf("hold did not clear after observing dc1 writable: annotations=%v", live.Annotations)
	}

	// After the hold clears with current authority, a subsequent loss of dc1
	// fails over to dc2 normally.
	dc1.setError(errDown)
	h2.pollN(10)
	if dc2.isReadOnly() {
		t.Fatal("automatic failover remained blocked after hold was authoritatively cleared")
	}
}

// TestPromotionGuard_IntactStatusControlPromotesNormally is the control test:
// a group with intact status starts without arming the observation hold and
// promotes normally when the primary fails.
func TestPromotionGuard_IntactStatusControlPromotesNormally(t *testing.T) {
	ctx := context.Background()
	dc1, dc2 := runningGroupSites()
	h := newBootstrapHarness(t, dc1, dc2)
	fg := durableTestGroup(lostStatusAnnotations(t, h.clock.Now(), "dc1"))
	fg.Status = v1beta1.MysqlFailoverGroupStatus{
		ActiveSite:         "dc1",
		TopologyGeneration: 3,
		Conditions: []metav1.Condition{{
			Type:   v1beta1.ConditionReady,
			Status: metav1.ConditionTrue,
			Reason: v1beta1.ReasonHealthy,
		}},
	}
	r, c := newPromotionGuardRunner(t, fg)
	nn := client.ObjectKeyFromObject(fg)

	bindGuardManager(t, ctx, r, c, nn, h.tm)
	h.pollN(2)

	var live v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatal(err)
	}
	if live.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation] != "" {
		t.Fatalf("intact-status control armed observation hold: %v", live.Annotations)
	}

	dc1.setError(errDown)
	h.pollN(10)
	if dc2.isReadOnly() {
		t.Fatal("intact-status control failed to promote dc2 when dc1 went down")
	}
}
