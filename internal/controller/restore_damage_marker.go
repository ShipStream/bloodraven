package controller

import (
	"context"
	"encoding/json"
	"fmt"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type restoreDamageMarker struct {
	Version int                               `json:"version"`
	UID     types.UID                         `json:"uid"`
	Damage  v1beta1.RestoreDamageStatus       `json:"damage"`
	Fence   v1beta1.RestoreOfflineFenceStatus `json:"fence"`
}

func restoreDamageFromMetadata(fg *v1beta1.MysqlFailoverGroup) *restoreDamageMarker {
	raw := fg.Annotations[v1beta1.RestoreDamageAnnotation]
	if raw == "" {
		return nil
	}
	var marker restoreDamageMarker
	if err := json.Unmarshal([]byte(raw), &marker); err != nil || marker.Version != 1 ||
		marker.UID != fg.UID || marker.Damage.Site == "" || marker.Damage.Site != marker.Fence.Site {
		return nil
	}
	return &marker
}

func restoreDamageStatusReleased(fg *v1beta1.MysqlFailoverGroup) bool {
	cond := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced)
	return fg.Status.RestoreDamage == nil && cond != nil && cond.Status == metav1.ConditionFalse &&
		(cond.Reason == v1beta1.ReasonAccepted || cond.Reason == v1beta1.ReasonRepaired)
}

func effectiveRestoreDamage(fg *v1beta1.MysqlFailoverGroup) *v1beta1.RestoreDamageStatus {
	if fg.Status.RestoreDamage != nil {
		return fg.Status.RestoreDamage
	}
	if marker := restoreDamageFromMetadata(fg); marker != nil && !restoreDamageStatusReleased(fg) {
		return &marker.Damage
	}
	return nil
}

func (r *MysqlFailoverGroupReconciler) writeRestoreDamageMarker(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, remove bool) error {
	nn := client.ObjectKeyFromObject(fg)
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.restoreHoldReader().Get(ctx, nn, &fresh); err != nil {
			return err
		}
		if fresh.UID != fg.UID {
			return fmt.Errorf("group %s was recreated while writing restore protection", nn)
		}
		base := fresh.DeepCopy()
		if remove {
			if _, ok := fresh.Annotations[v1beta1.RestoreDamageAnnotation]; !ok {
				return nil
			}
			if !restoreDamageStatusReleased(&fresh) {
				return fmt.Errorf("group %s has no completed restore release", nn)
			}
			delete(fresh.Annotations, v1beta1.RestoreDamageAnnotation)
		} else {
			damage, fence := fresh.Status.RestoreDamage, fresh.Status.RestoreOfflineFence
			if damage == nil || fence == nil || damage.Site != fence.Site || fence.PriorOfflineMode == nil {
				return fmt.Errorf("group %s has no recorded database fence for its restore damage", nn)
			}
			payload, err := json.Marshal(restoreDamageMarker{Version: 1, UID: fresh.UID, Damage: *damage, Fence: *fence})
			if err != nil {
				return err
			}
			if fresh.Annotations[v1beta1.RestoreDamageAnnotation] == string(payload) {
				return nil
			}
			if fresh.Annotations == nil {
				fresh.Annotations = map[string]string{}
			}
			fresh.Annotations[v1beta1.RestoreDamageAnnotation] = string(payload)
		}
		if err := r.Patch(ctx, &fresh, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		*fg = fresh
		return nil
	})
}

func (r *MysqlFailoverGroupReconciler) recoverRestoreDamage(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	if fg.Status.RestoreDamage != nil {
		if fg.Status.RestoreOfflineFence != nil && fg.Status.RestoreOfflineFence.PriorOfflineMode != nil && restoreDamageFromMetadata(fg) == nil {
			return r.writeRestoreDamageMarker(ctx, fg, false)
		}
		return nil
	}
	if effectiveRestoreDamage(fg) == nil {
		return nil
	}
	nn := client.ObjectKeyFromObject(fg)
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.restoreHoldReader().Get(ctx, nn, &fresh); err != nil {
			return err
		}
		if fresh.UID != fg.UID {
			return fmt.Errorf("group %s was recreated while recovering restore protection", nn)
		}
		if damage := effectiveRestoreDamage(&fresh); damage != nil && fresh.Status.RestoreDamage == nil {
			marker := restoreDamageFromMetadata(&fresh)
			fresh.Status.RestoreDamage = damage
			fresh.Status.RestoreOfflineFence = &marker.Fence
			if fresh.Status.RestoreInPlace == nil {
				fresh.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{
					Phase: v1beta1.RestoreInPlaceFailed, TargetSite: damage.Site,
					Scope:            &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull},
					ConfirmTokenUsed: marker.Fence.ConfirmToken,
					Message:          "Recovered a potentially damaged restore from its durable fence record",
				}
			}
			peers := restoreRecloneRecipients(&fresh, damage.Site)
			if len(peers) != 0 && fresh.Status.RestoreReclones == nil {
				fresh.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{
					Phase: v1beta1.RestoreReclonesHeld, Pending: peers, ConfirmToken: marker.Fence.ConfirmToken,
				}
			}
			setRestoreDamageCondition(&fresh, metav1.ConditionTrue, v1beta1.ReasonRestoreFailedAfterJob, restoreDamageMessage(damage))
			if err := r.Status().Update(ctx, &fresh); err != nil {
				return err
			}
		}
		*fg = fresh
		return nil
	})
}
