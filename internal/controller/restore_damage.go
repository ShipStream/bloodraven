package controller

import (
	"context"
	"fmt"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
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
	if reason == v1beta1.ReasonMetadataVersionUnsupported {
		message = primaryObservationUnsupportedMessage
	}
	if damage := effectiveRestoreDamage(fg); damage != nil {
		reason, message = v1beta1.ReasonRestoreDamagedPrimary, restoreDamageMessage(damage)
		if apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced) == nil {
			setRestoreDamageCondition(fg, metav1.ConditionTrue, v1beta1.ReasonRestoreFailedAfterJob, message)
		}
	}
	if reason == "" {
		return
	}
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: message, LastTransitionTime: now, ObservedGeneration: gen})
	if degraded := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionDegraded); degraded != nil &&
		(degraded.Reason == v1beta1.ReasonSplitBrain || degraded.Reason == v1beta1.ReasonTotalLoss) {
		return
	}
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
		Reason: reason, Message: message, LastTransitionTime: now, ObservedGeneration: gen})
}

func setRestoreDamageCondition(fg *v1beta1.MysqlFailoverGroup, status metav1.ConditionStatus, reason, message string) {
	setCondition(&fg.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced,
		Status: status, Reason: reason, Message: message, LastTransitionTime: metav1.Now(),
		ObservedGeneration: fg.Status.ObservedGeneration})
}

func restoreRepairPending(fg *v1beta1.MysqlFailoverGroup) bool {
	spec := fg.Spec.RestoreInPlace
	if spec == nil {
		return false
	}
	if _, schema := inPlaceRestoreScope(spec); schema != "" {
		return false
	}
	advance, err := confirmAdvances(spec.Confirm, lastConsumedConfirm(fg.Status.RestoreInPlace))
	return err == nil && advance
}

func (r *MysqlFailoverGroupReconciler) clearDamageAcceptance(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	key := v1beta1.RestoreAcceptDamagedAnnotation
	value, present := fg.Annotations[key]
	if !present {
		return nil
	}
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.restoreHoldReader().Get(ctx, client.ObjectKeyFromObject(fg), &fresh); err != nil {
			return client.IgnoreNotFound(err)
		}
		if fresh.UID != fg.UID || fresh.Annotations[key] != value {
			return nil
		}
		base := fresh.DeepCopy()
		delete(fresh.Annotations, key)
		if err := r.Patch(ctx, &fresh, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		*fg = fresh
		return nil
	})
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
		(inPlaceRestoreInFlight(fg) || restoreRepairPending(fg)) {
		return 0, nil
	}
	uid, generation := fg.UID, fg.Generation
	stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
	if err != nil {
		return 0, err
	}
	if !stopped {
		return r.restoreAcceptanceWait(ctx, fg, damage.OriginRunID, "Waiting for all restore Jobs and pods to stop.")
	}
	nn := client.ObjectKeyFromObject(fg)
	if ready, err := r.Runner.restoreFenceConfirmed(ctx, nn, damage.Site); err != nil || !ready {
		message := fmt.Sprintf("Waiting to confirm the offline and event scheduler fences on %s.", damage.Site)
		if err != nil {
			message += " " + err.Error()
		}
		return r.restoreAcceptanceWait(ctx, fg, damage.OriginRunID, message)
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
			message := fmt.Sprintf("Waiting to verify that the replication receiver on %s is stopped.", site)
			if err != nil {
				message += " " + err.Error()
			}
			return r.restoreAcceptanceWait(ctx, fg, damage.OriginRunID, message)
		}
	}

	accepted := false
	err = k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.restoreHoldReader().Get(ctx, nn, &fresh); err != nil {
			return err
		}
		if fresh.UID != uid || fresh.Generation != generation || fresh.Status.RestoreDamage == nil ||
			fresh.Status.RestoreDamage.OriginRunID != damage.OriginRunID ||
			fresh.Status.RestoreDamage.RunID != damage.RunID || fresh.Status.RestoreDamage.Site != damage.Site ||
			inPlaceRestoreInFlight(&fresh) || restoreRepairPending(&fresh) ||
			fresh.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] != damage.OriginRunID {
			return nil
		}
		fresh.Status.RestoreDamage = nil
		setRestoreDamageCondition(&fresh, metav1.ConditionFalse, v1beta1.ReasonAccepted, "An administrator accepted the fenced dataset")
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
	return 0, r.clearDamageAcceptance(ctx, fg)
}

// restoreAcceptanceWait makes the failed proof visible without rewriting
// status on each poll when the same check still blocks release.
func (r *MysqlFailoverGroupReconciler) restoreAcceptanceWait(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, origin, detail string) (time.Duration, error) {
	err := r.mutateRestoreOfflineFence(ctx, fg, func(fresh *v1beta1.MysqlFailoverGroup) bool {
		damage := fresh.Status.RestoreDamage
		if damage == nil || damage.OriginRunID != origin || fresh.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] != origin {
			return false
		}
		msg := restoreDamageMessage(damage) + " " + detail
		if condition := apimeta.FindStatusCondition(fresh.Status.Conditions, v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced); condition != nil && condition.Message == msg {
			return false
		}
		setRestoreDamageCondition(fresh, metav1.ConditionTrue, v1beta1.ReasonRestoreFailedAfterJob, msg)
		return true
	})
	return 15 * time.Second, err
}

func recordRestoreDamage(fg *v1beta1.MysqlFailoverGroup, next *v1beta1.RestoreInPlaceStatus, loaderIntent bool) {
	damage := fg.Status.RestoreDamage
	owner := next.RunID
	if owner == "" {
		owner = next.RunConfirm
	}
	prev := fg.Status.RestoreInPlace
	fence := fg.Status.RestoreOfflineFence
	legacyLoader := next.Phase == v1beta1.RestoreInPlaceFailed && prev != nil &&
		prev.Phase == v1beta1.RestoreInPlaceRestoring && (prev.JobCreating || prev.JobName != "") &&
		fence != nil && fence.Site == next.TargetSite && prev.TargetSite == fence.Site &&
		(prev.RunID == "" || prev.RunID == fence.RunID)
	if legacyLoader {
		owner = fenceOwner(fence)
	}
	_, schema := inPlaceRunScope(fg)
	if (loaderIntent || legacyLoader) && (next.JobCreating || next.JobName != "") && next.TargetSite != "" && damage == nil && schema == "" &&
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
			next.TargetSite == damage.Site && (damage.RunID == prev.RunID || (prev.RunID == "" && damage.RunID == prev.RunConfirm)) {
			fg.Status.RestoreDamage = nil
			setRestoreDamageCondition(fg, metav1.ConditionFalse, v1beta1.ReasonRepaired, "The full-instance repair completed")
			return
		}
	}
	applySafetyConditions(fg, metav1.Now(), fg.Status.ObservedGeneration)
	reason := v1beta1.ReasonRestoreFailedAfterJob
	if damage.RunID == owner && (next.Phase == v1beta1.RestoreInPlaceRestoring || next.Phase == v1beta1.RestoreInPlaceResuming) {
		reason = v1beta1.ReasonRestoreInProgress
	}
	setRestoreDamageCondition(fg, metav1.ConditionTrue, reason, restoreDamageMessage(damage))
}

func (r *TopologyManagerRunner) requestRestoreSafetyStatus(fg *v1beta1.MysqlFailoverGroup) {
	r.mu.RLock()
	mt := r.managers[client.ObjectKeyFromObject(fg)]
	r.mu.RUnlock()
	if mt != nil {
		mt.tm.RequestStatusRefresh()
	}
}
