package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

const primaryObservationUnsupportedMessage = "The awaiting-primary-observation annotation is unreadable. Use a compatible operator or acknowledge the hold after verifying live authority."

const primaryObservationMessage = "Automatic promotion and deployment leases are held until a unique writable primary candidate is observed"

type primaryObservationMarker struct {
	SchemaVersion int       `json:"schemaVersion"`
	UID           types.UID `json:"uid"`
	ArmedAt       time.Time `json:"armedAt"`
}

func primaryObservationState(fg *v1beta1.MysqlFailoverGroup) (raw string, required bool, unsupported bool) {
	raw, present := fg.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation]
	if !present {
		return "", false, false
	}
	var marker primaryObservationMarker
	if err := json.Unmarshal([]byte(raw), &marker); err != nil {
		return raw, true, true
	}
	if marker.UID != "" && marker.UID != fg.UID {
		return "", false, false
	}
	return raw, true, marker.SchemaVersion != 1 || marker.UID != fg.UID || marker.ArmedAt.IsZero()
}

func needsPrimaryObservation(fg *v1beta1.MysqlFailoverGroup) bool {
	if _, marked, _ := primaryObservationState(fg); marked {
		return true
	}
	if heldPrimaryObservationCondition(fg) {
		return true
	}
	if fg.Status.ActiveSite != "" || fg.Status.TopologyGeneration != 0 {
		return false
	}
	if fg.Status.LastFailover != nil {
		return true
	}
	for _, key := range []string{
		v1beta1.LastFailoverAnnotation, v1beta1.LastFailoverTargetAnnotation,
		v1beta1.PromotionGtidExecutedAnnotation, v1beta1.PromotionGtidExecutedForAnnotation,
		v1beta1.PromotionGtidExecutedRefAnnotation,
		v1beta1.FailoverSequenceAnnotation,
	} {
		if _, ok := fg.Annotations[key]; ok {
			return true
		}
	}
	return false
}

func heldPrimaryObservationCondition(fg *v1beta1.MysqlFailoverGroup) bool {
	ready := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionReady)
	return ready != nil && ready.Status == metav1.ConditionFalse &&
		(ready.Reason == v1beta1.ReasonAwaitingPrimaryObservation ||
			(ready.Reason == v1beta1.ReasonMetadataVersionUnsupported && ready.Message == primaryObservationUnsupportedMessage))
}

func primaryObservationReason(fg *v1beta1.MysqlFailoverGroup) string {
	if _, _, unsupported := primaryObservationState(fg); unsupported {
		return v1beta1.ReasonMetadataVersionUnsupported
	}
	if needsPrimaryObservation(fg) {
		return v1beta1.ReasonAwaitingPrimaryObservation
	}
	return ""
}

// BindPrimaryObservation installs the startup guard and the observation
// callback on a manager before its first poll. Simulations use the same
// implementation with their API client.
func (r *TopologyManagerRunner) BindPrimaryObservation(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup) error {
	nn, uid := client.ObjectKeyFromObject(fg), fg.UID
	tm.clearPrimaryObservation = func(ctx context.Context, observed bool) (bool, error) {
		return r.clearPrimaryObservation(ctx, nn, uid, observed)
	}
	if err := r.armPrimaryObservation(ctx, tm, fg); err != nil {
		return err
	}
	return nil
}

// armPrimaryObservation receives the object version the caller checked. Its
// optimistic patch must win before a status writer can cover the lost shape.
func (r *TopologyManagerRunner) armPrimaryObservation(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup) error {
	if tm == nil || !needsPrimaryObservation(fg) {
		return nil
	}
	tm.primaryObservationMu.Lock()
	defer tm.primaryObservationMu.Unlock()
	if r.apiReader != nil {
		nn, uid := client.ObjectKeyFromObject(fg), fg.UID
		return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
			var live v1beta1.MysqlFailoverGroup
			if err := r.apiReader.Get(ctx, nn, &live); err != nil {
				return err
			}
			if live.UID != uid {
				return fmt.Errorf("group %s was recreated", nn)
			}
			if err := r.armPrimaryObservationLocked(ctx, tm, &live); err != nil {
				return err
			}
			*fg = live
			return nil
		})
	}
	return r.armPrimaryObservationLocked(ctx, tm, fg)
}

func (r *TopologyManagerRunner) armPrimaryObservationLocked(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup) error {
	if !needsPrimaryObservation(fg) {
		return nil
	}
	tm.mu.Lock()
	if !tm.awaitingPrimaryObservation {
		tm.awaitingPrimaryObservation = true
		tm.statusRefreshRequested = true
		tm.deploymentTopologyPendingLocked()
	}
	tm.mu.Unlock()
	if _, marked, unsupported := primaryObservationState(fg); marked {
		if unsupported {
			r.SetGroupRefusal(fg, "primary-observation", v1beta1.ReasonMetadataVersionUnsupported, primaryObservationUnsupportedMessage)
		}
		return nil
	}
	base := fg.DeepCopy()
	armedAt := time.Now().UTC()
	if tm.clock != nil {
		armedAt = tm.clock.Now().UTC()
	}
	raw, err := json.Marshal(primaryObservationMarker{SchemaVersion: 1, UID: fg.UID, ArmedAt: armedAt})
	if err != nil {
		return err
	}
	if fg.Annotations == nil {
		fg.Annotations = make(map[string]string)
	}
	fg.Annotations[v1beta1.AwaitingPrimaryObservationAnnotation] = string(raw)
	if err := r.client.Patch(ctx, fg, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("record primary observation hold: %w", err)
	}
	r.logger.Warn("awaiting primary observation after status loss", "fg", client.ObjectKeyFromObject(fg).String())
	if r.recorder != nil {
		r.recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventAwaitingPrimaryObservation, primaryObservationMessage)
	}
	return nil
}

func (r *TopologyManagerRunner) clearPrimaryObservation(ctx context.Context, nn types.NamespacedName, uid types.UID, allowObservation bool) (bool, error) {
	reader := r.apiReader
	if reader == nil {
		reader = r.client
	}
	var fresh v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fresh); err != nil {
		return false, err
	}
	if fresh.UID != uid {
		return false, nil
	}
	raw, marked, unsupported := primaryObservationState(&fresh)
	if !marked {
		return allowObservation && !needsPrimaryObservation(&fresh), nil
	}
	ack := fresh.Annotations[v1beta1.AcknowledgePrimaryObservationAnnotation]
	acknowledged := ack != "" && ack == string(uid)+":"+raw
	if !acknowledged && (!allowObservation || unsupported) {
		return false, nil
	}
	// Persist the generation baseline before removing the marker. A crash
	// between the two operations leaves the hold in place, and a late
	// cached status snapshot cannot restore generation zero.
	if fresh.Status.TopologyGeneration == 0 || heldPrimaryObservationCondition(&fresh) {
		fresh.Status.TopologyGeneration = max(1, fresh.Status.TopologyGeneration)
		if heldPrimaryObservationCondition(&fresh) {
			setCondition(&fresh.Status.Conditions, metav1.Condition{Type: v1beta1.ConditionReady,
				Status: metav1.ConditionUnknown, Reason: v1beta1.ReasonInitializing,
				Message: "Refreshing readiness after primary observation", LastTransitionTime: metav1.Now(),
				ObservedGeneration: fresh.Status.ObservedGeneration})
		}
		if err := r.client.Status().Update(ctx, &fresh); err != nil {
			return false, err
		}
	}
	base := fresh.DeepCopy()
	delete(fresh.Annotations, v1beta1.AwaitingPrimaryObservationAnnotation)
	if acknowledged {
		delete(fresh.Annotations, v1beta1.AcknowledgePrimaryObservationAnnotation)
	}
	if err := r.client.Patch(ctx, &fresh, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, err
	}
	r.ClearGroupRefusal(nn, "primary-observation")
	r.logger.Info("primary observation hold cleared", "fg", nn.String())
	return true, nil
}

// observedPrimaryForRecoveryLocked counts debounced writers and unexpired
// writable answers, including those from a recovering or non-promotable peer.
func (tm *TopologyManager) observedPrimaryForRecoveryLocked() bool {
	writers := 0
	confirmed := false
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.state == state.StateWritable || (s.lastAnswerWritable && s.failCount < tm.cfg.FailureThreshold) {
			writers++
			confirmed = s.state == state.StateWritable && s.isPromotable() && s.lastAnswerWritable && !s.probeFailed
		}
	}
	return writers == 1 && confirmed
}

func (tm *TopologyManager) reconcilePrimaryObservation(ctx context.Context) {
	tm.primaryObservationMu.Lock()
	defer tm.primaryObservationMu.Unlock()
	tm.mu.RLock()
	waiting, clear := tm.awaitingPrimaryObservation, tm.clearPrimaryObservation
	observed := tm.observedPrimaryForRecoveryLocked()
	freshPossible := tm.lastFailoverTarget == ""
	tm.mu.RUnlock()
	if !waiting || clear == nil {
		return
	}
	cleared, err := clear(ctx, observed || (freshPossible && tm.isFreshDeploy(ctx)))
	if err != nil {
		tm.logger.Error("could not clear primary observation hold", "error", err)
		return
	}
	if cleared {
		tm.mu.Lock()
		tm.awaitingPrimaryObservation = false
		tm.topologyGeneration = max(1, tm.topologyGeneration)
		tm.statusRefreshRequested = true
		tm.mu.Unlock()
		tm.armCrossSiteRetryFor(CrossSiteRetryPrimaryObservation)
	}
}
