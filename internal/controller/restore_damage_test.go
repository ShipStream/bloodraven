package controller

import (
	"context"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
	condition := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced)
	if condition == nil || condition.LastTransitionTime.IsZero() {
		t.Fatal("the write-ahead condition has no transition time")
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

	// Lose the entire status, then replace the manager and reconcile.
	fg.Status = v1beta1.MysqlFailoverGroupStatus{}
	if err := c.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	tm, mocks := withFenceRunner(r, c, fg)
	if err := r.Runner.initRestoreProtection(ctx, tm, fg, nil); err != nil {
		t.Fatal(err)
	}
	mocks[site].eventScheduler = "ON"
	tm.Poll(ctx)
	if !mocks[site].offlineMode || mocks[site].eventScheduler != "OFF" {
		t.Fatal("the replacement manager did not re-fence MySQL")
	}
	if err := r.recoverRestoreDamage(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if fg.Status.RestoreDamage == nil || fg.Status.RestoreDamage.OriginRunID != damage.OriginRunID {
		t.Fatal("reconcile did not recover restore damage from metadata")
	}
	fg.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] = damage.OriginRunID
	if err := c.Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	stale := fg.DeepCopy()
	stepFullRestore(t, r, c, fg)
	if fg.Status.RestoreDamage != nil || fg.Status.RestoreOfflineFence != nil ||
		mocks[site].offlineMode || mocks[site].eventScheduler != "ON" {
		t.Fatalf("explicit acceptance did not release the fences: %+v", fg.Status)
	}
	if q := fg.Status.RestoreReclones; q == nil || q.Phase != v1beta1.RestoreReclonesHeld {
		t.Fatalf("peer hold after acceptance = %+v", q)
	}

	tm, mocks = withFenceRunner(r, c, fg)
	r.Runner.SetAPIReader(c)
	if err := r.Runner.initRestoreProtection(ctx, tm, stale, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Runner.applyRestoreProtection(ctx, tm, stale, false); err != nil {
		t.Fatal(err)
	}
	tm.Poll(ctx)
	if mocks[site].offlineMode {
		t.Fatal("replacement re-applied the already released fence from a stale list")
	}
}

func TestFullRestoreRepairReachesLoaderAfterPrimaryBootsReadOnly(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	oldConfirm, runID := fg.Spec.RestoreInPlace.Confirm, "damaged-run"
	fg.Spec.RestoreInPlace.Confirm = "2026-04-17T15:00:00Z"
	fg.Status.ActiveSite = ""
	fg.Status.Sites[0].State = v1beta1.SiteStateReadOnly
	fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceFailed,
		TargetSite: site, ConfirmTokenUsed: oldConfirm}
	offline := false
	fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: site, RunID: runID, ConfirmToken: oldConfirm,
		PriorOfflineMode: &offline, PriorEventScheduler: "ON", SessionsEvicted: true}
	fg.Status.RestoreDamage = &v1beta1.RestoreDamageStatus{Site: site, OriginRunID: runID, RunID: runID, Since: metav1.Now()}
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret(), primaryFencedPod(fg.Name, site))
	tm, checks := withFenceRunner(r, c, fg)
	primary := checks[site]
	primary.readOnly, primary.superReadOnly, primary.eventScheduler = true, true, "ON"
	if err := r.Runner.initRestoreProtection(ctx, tm, fg, nil); err != nil {
		t.Fatal(err)
	}
	tm.Poll(ctx)
	for range 3 {
		stepFullRestore(t, r, c, fg)
	}
	if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceRestoring || primary.readOnly || primary.superReadOnly ||
		!primary.offlineMode || primary.eventScheduler != "OFF" {
		t.Fatalf("repair did not reach the loader with the primary fenced: %+v", fg.Status)
	}
}
