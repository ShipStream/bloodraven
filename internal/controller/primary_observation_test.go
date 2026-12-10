package controller

import (
	"context"
	"errors"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

func TestPrimaryObservationSurvivesStatusWriteAndRestart(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	fg.UID = "first-incarnation"
	fg.Status = v1beta1.MysqlFailoverGroupStatus{}
	fg.Annotations = map[string]string{v1beta1.LastFailoverTargetAnnotation: "dc1"}
	r, c := newReconciler(fg)
	tm, _ := withFenceRunner(r, c, fg)
	if err := r.Runner.armPrimaryObservation(ctx, tm, getFG(t, c, fg)); err != nil {
		t.Fatal(err)
	}
	fresh := getFG(t, c, fg)
	fresh.Status.TopologyGeneration = 7
	fresh.Status.ActiveSite = "dc1"
	if err := c.Status().Update(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	fresh = getFG(t, c, fg)
	if got := DeploymentUnstableReason(fresh); got != v1beta1.ReasonAwaitingPrimaryObservation {
		t.Fatalf("deployment reason = %q", got)
	}
	tm, mocks := withFenceRunner(r, c, fg)
	if err := r.Runner.armPrimaryObservation(ctx, tm, fresh); err != nil {
		t.Fatal(err)
	}
	tm.clearPrimaryObservation = func(ctx context.Context) (bool, error) {
		return r.Runner.clearPrimaryObservation(ctx, client.ObjectKeyFromObject(fg), fg.UID)
	}
	if began, _ := tm.beginAutoPromotionOf("dc2"); began {
		t.Fatal("automatic promotion was admitted after restart")
	}
	if tm.seedFreshDeploy(ctx) != "" {
		t.Fatal("fresh-deploy seeding was admitted while held")
	}

	mocks["dc1"].readOnly = true
	mocks["dc1"].gtidExecuted = convergenceTestGTID
	for range tm.cfg.FailureThreshold + tm.cfg.RecoveryThreshold {
		tm.Poll(ctx)
	}
	if !tm.awaitingPrimaryObservation {
		t.Fatal("all-read-only group ended the wait")
	}
	mocks["dc1"].readOnly = false
	for range tm.cfg.RecoveryThreshold {
		tm.Poll(ctx)
	}
	if tm.awaitingPrimaryObservation || needsPrimaryObservation(getFG(t, c, fg)) {
		t.Fatal("a fresh unique writer did not remove the durable hold")
	}
	fresh.UID = "second-incarnation"
	if _, marked, _ := primaryObservationState(fresh); marked {
		t.Fatal("copied marker applies to a different group UID")
	}
}

func TestPrimaryObservationExpiresWritableBlipOnAlreadyUnreachablePeer(t *testing.T) {
	fg := newTestFG()
	tm, mocks := fenceTopologyManager(fg)
	ctx := context.Background()
	mocks["dc1"].readOnly = false
	mocks["dc2"].err = errors.New("probe refused")
	for range tm.cfg.FailureThreshold + tm.cfg.RecoveryThreshold {
		tm.Poll(ctx)
	}
	mocks["dc2"].err = nil
	mocks["dc2"].readOnly = false
	tm.Poll(ctx)
	if tm.sites[1].state != state.StateUnreachable || tm.observedPrimaryForRecoveryLocked() {
		t.Fatal("a below-threshold writable reply did not prevent confirmation")
	}
	mocks["dc2"].err = errors.New("probe refused again")
	for range tm.cfg.FailureThreshold {
		tm.Poll(ctx)
	}
	if !tm.observedPrimaryForRecoveryLocked() {
		t.Fatal("the unreachable peer's writable reply did not expire")
	}
}
