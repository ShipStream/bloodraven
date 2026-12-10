package controller

import (
	"context"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func TestFailedFullRestoreKeepsPrimaryFencedUntilAccepted(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret(), primaryFencedPod(fg.Name, site))
	_, mocks := withFenceRunner(r, c, fg)
	mocks[site].eventScheduler = "ON"
	for range 4 {
		stepFullRestore(t, r, c, fg)
	}
	damage := fg.Status.RestoreDamage
	if damage == nil || damage.Site != site || !fg.Status.RestoreInPlace.JobCreating {
		t.Fatalf("loader launched without a damage record: %+v", fg.Status.RestoreInPlace)
	}
	job := getJob(t, c, runningInPlaceJob(fg, site, fg.Spec.RestoreInPlace.Confirm, damage.Since.Time))
	job.Status.Failed = 1
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	stepFullRestore(t, r, c, fg)
	if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceFailed || fg.Status.RestoreDamage == nil ||
		!inPlaceRestoreFreezesTopology(fg) || !inPlaceRestoreFencesPrimaryService(fg) {
		t.Fatalf("failed loader dropped its guards: %+v", fg.Status)
	}

	// Both processes restarted after a loader that could have changed data
	// without binlogging it.
	tm, mocks := withFenceRunner(r, c, fg)
	if err := r.Runner.initRestoreProtection(ctx, tm, fg, nil); err != nil {
		t.Fatal(err)
	}
	mocks[site].eventScheduler = "ON"
	tm.Poll(ctx)
	if !mocks[site].offlineMode || mocks[site].eventScheduler != "OFF" {
		t.Fatal("the replacement manager did not re-fence MySQL")
	}
	fg.Annotations = map[string]string{v1beta1.RestoreAcceptDamagedAnnotation: damage.OriginRunID}
	if err := c.Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	stepFullRestore(t, r, c, fg)
	if fg.Status.RestoreDamage != nil || fg.Status.RestoreOfflineFence != nil ||
		mocks[site].offlineMode || mocks[site].eventScheduler != "ON" {
		t.Fatalf("explicit acceptance did not release the fences: %+v", fg.Status)
	}
	if q := fg.Status.RestoreReclones; q == nil || q.Phase != v1beta1.RestoreReclonesHeld {
		t.Fatalf("peer hold after acceptance = %+v", q)
	}
}
