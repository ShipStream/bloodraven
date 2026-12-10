package controller

import (
	"context"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func restoreDamageMessage(damage *v1beta1.RestoreDamageStatus) string {
	return fmt.Sprintf("Site %s may hold a partial restore from run %s. Complete a full-instance repair or explicitly accept the dataset.", damage.Site, damage.OriginRunID)
}

func applySafetyConditions(fg *v1beta1.MysqlFailoverGroup, now metav1.Time, gen int64) {
	reason := primaryObservationReason(fg)
	message := primaryObservationMessage
	if damage := fg.Status.RestoreDamage; damage != nil {
		reason, message = v1beta1.ReasonRestoreDamagedPrimary, restoreDamageMessage(damage)
	}
	if reason == "" {
		return
	}
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: message, LastTransitionTime: now, ObservedGeneration: gen})
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
		Reason: reason, Message: message, LastTransitionTime: now, ObservedGeneration: gen})
}

func completeRestoreLoader(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
			return job.Status.Succeeded == 1 && job.Status.Failed == 0
		}
	}
	return false
}

// acceptRestoreDamage leaves the fence in place until no loader can run and
// all peers are held and verified stopped, including peers added since failure.
func (r *MysqlFailoverGroupReconciler) acceptRestoreDamage(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	damage := fg.Status.RestoreDamage
	if damage == nil || damage.OriginRunID == "" || fg.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] != damage.OriginRunID ||
		inPlaceRestoreInFlight(fg) {
		return 0, nil
	}
	stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
	if err != nil {
		return 0, err
	}
	if !stopped {
		return 15 * time.Second, nil
	}
	nn := client.ObjectKeyFromObject(fg)
	if on, err := r.Runner.RestoreOfflineMode(ctx, nn, damage.Site); err != nil || !on {
		return 15 * time.Second, nil
	}
	peers := restoreRecloneRecipients(fg, damage.Site)
	if _, err := r.mutateRestoreReclones(ctx, fg, func(fresh *v1beta1.MysqlFailoverGroup) bool {
		q := fresh.Status.RestoreReclones
		if q != nil && q.Phase == v1beta1.RestoreReclonesHeld && isSubset(peers, q.Pending) {
			return false
		}
		pending := peers
		if q != nil {
			pending = sortedUnion(peers, q.Pending)
		}
		fresh.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{
			Phase: v1beta1.RestoreReclonesHeld, ConfirmToken: damage.OriginRunID, Pending: pending,
		}
		return true
	}); err != nil {
		return 0, err
	}
	if r.Runner != nil {
		r.Runner.SetRestorePeerHold(ctx, fg)
	}
	for _, site := range peers {
		outcome, err := r.Runner.StopRestorePeerReplication(ctx, nn, site, "", false)
		if err != nil || !outcome.Stopped {
			return 15 * time.Second, nil
		}
	}

	accepted := false
	err = k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.restoreHoldReader().Get(ctx, nn, &fresh); err != nil {
			return err
		}
		if fresh.UID != fg.UID || fresh.Generation != fg.Generation || fresh.Status.RestoreDamage == nil ||
			fresh.Status.RestoreDamage.OriginRunID != damage.OriginRunID ||
			fresh.Status.RestoreDamage.RunID != damage.RunID || fresh.Status.RestoreDamage.Site != damage.Site ||
			inPlaceRestoreInFlight(&fresh) ||
			fresh.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] != damage.OriginRunID {
			return nil
		}
		fresh.Status.RestoreDamage = nil
		setCondition(&fresh.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced, Status: metav1.ConditionFalse,
			Reason: v1beta1.ReasonAccepted, Message: "An administrator accepted the fenced dataset", ObservedGeneration: fresh.Generation})
		if err := r.Status().Update(ctx, &fresh); err != nil {
			return err
		}
		accepted, *fg = true, fresh
		return nil
	})
	if err != nil || !accepted {
		return 0, err
	}
	r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceDamagedPrimaryReleased,
		"accepted the dataset on %s from restore run %s", damage.Site, damage.OriginRunID)
	if r.Runner != nil {
		r.Runner.requestRestoreSafetyStatus(fg)
	}
	base := fg.DeepCopy()
	delete(fg.Annotations, v1beta1.RestoreAcceptDamagedAnnotation)
	if err := r.Patch(ctx, fg, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return 0, err
	}
	return 0, nil
}

func recordRestoreDamage(fg *v1beta1.MysqlFailoverGroup, next *v1beta1.RestoreInPlaceStatus, loaderIntent bool) {
	damage := fg.Status.RestoreDamage
	owner := next.RunID
	if owner == "" {
		owner = next.RunConfirm
	}
	legacyLoader := next.Phase == v1beta1.RestoreInPlaceFailed && fg.Status.RestoreOfflineFence != nil
	_, schema := inPlaceRunScope(fg)
	if (loaderIntent || legacyLoader) && (next.JobCreating || next.JobName != "") && damage == nil && schema == "" &&
		(next.Scope == nil || next.Scope.Type == v1beta1.RestoreScopeFull) {
		if owner == "" {
			owner = next.ConfirmTokenUsed
		}
		damage = &v1beta1.RestoreDamageStatus{OriginRunID: owner, RunID: owner, Site: next.TargetSite, Since: metav1.Now()}
		fg.Status.RestoreDamage = damage
	}
	if damage == nil {
		return
	}
	switch next.Phase {
	case v1beta1.RestoreInPlaceFencing:
		if next.TargetSite == damage.Site && (next.Scope == nil || next.Scope.Type == v1beta1.RestoreScopeFull) {
			damage.RunID = owner
		}
	case v1beta1.RestoreInPlaceSucceeded:
		if prev := fg.Status.RestoreInPlace; prev != nil && prev.Phase == v1beta1.RestoreInPlaceResuming &&
			next.TargetSite == damage.Site && (damage.RunID == owner || (next.RunID == "" && damage.RunID == prev.RunConfirm)) {
			fg.Status.RestoreDamage = nil
			setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced, Status: metav1.ConditionFalse,
				Reason: v1beta1.ReasonRepaired, Message: "The full-instance repair completed", ObservedGeneration: fg.Generation})
			return
		}
	}
	applySafetyConditions(fg, metav1.Now(), fg.Generation)
	reason := v1beta1.ReasonRestoreFailedAfterJob
	if damage.RunID == owner && (next.Phase == v1beta1.RestoreInPlaceRestoring || next.Phase == v1beta1.RestoreInPlaceResuming) {
		reason = v1beta1.ReasonRestoreInProgress
	}
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced, Status: metav1.ConditionTrue,
		Reason: reason, Message: restoreDamageMessage(damage), ObservedGeneration: fg.Generation})
}

func (r *TopologyManagerRunner) requestRestoreSafetyStatus(fg *v1beta1.MysqlFailoverGroup) {
	r.mu.RLock()
	mt := r.managers[client.ObjectKeyFromObject(fg)]
	r.mu.RUnlock()
	if mt != nil {
		mt.tm.RequestStatusRefresh()
	}
}
