package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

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
	if fg.Status.ActiveSite != "" || fg.Status.TopologyGeneration != 0 {
		return false
	}
	if fg.Status.LastFailover != nil {
		return true
	}
	for _, key := range []string{
		v1beta1.LastFailoverAnnotation, v1beta1.LastFailoverTargetAnnotation,
		v1beta1.PromotionGtidExecutedAnnotation, v1beta1.PromotionGtidExecutedForAnnotation,
		v1beta1.FailoverSequenceAnnotation,
	} {
		if _, ok := fg.Annotations[key]; ok {
			return true
		}
	}
	return false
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

// armPrimaryObservation receives the object version the caller checked. Its
// optimistic patch must win before a status writer can cover the lost shape.
func (r *TopologyManagerRunner) armPrimaryObservation(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup) error {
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
	if _, marked, _ := primaryObservationState(fg); marked {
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

func (r *TopologyManagerRunner) clearPrimaryObservation(ctx context.Context, nn types.NamespacedName, uid types.UID) (bool, error) {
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
	_, marked, unsupported := primaryObservationState(&fresh)
	if !marked || unsupported {
		return !marked && !needsPrimaryObservation(&fresh), nil
	}
	base := fresh.DeepCopy()
	delete(fresh.Annotations, v1beta1.AwaitingPrimaryObservationAnnotation)
	if err := r.client.Patch(ctx, &fresh, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return false, err
	}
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
	tm.mu.RLock()
	waiting, clear := tm.awaitingPrimaryObservation, tm.clearPrimaryObservation
	observed := tm.observedPrimaryForRecoveryLocked()
	freshPossible := tm.lastFailoverTarget == ""
	tm.mu.RUnlock()
	if !waiting || clear == nil || (!observed && !(freshPossible && tm.probeFreshDeploy(ctx, true))) {
		return
	}
	cleared, err := clear(ctx)
	if err != nil {
		tm.logger.Error("could not clear primary observation hold", "error", err)
		return
	}
	if cleared {
		tm.mu.Lock()
		tm.awaitingPrimaryObservation = false
		tm.statusRefreshRequested = true
		tm.mu.Unlock()
		tm.armCrossSiteRetry()
	}
}
