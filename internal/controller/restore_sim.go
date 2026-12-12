package controller

import (
	"context"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Hooks for the deterministic simulation of the in-place restore damage
// guard (internal/dst, restore_guard_*.go). They drive the production
// restore-damage recovery, in-place restore state machine, offline/event
// fence, peer reclone queue, and Service pod-label sync from outside this
// package. They are not used in production.

// ReconcileRestoreGuardStepForSim runs one reconcile pass of the in-place
// restore and damage-guard pipeline in the same order as Reconcile:
// recoverRestoreDamage -> reconcileInPlaceRestore -> reconcileRestoreOfflineFence
// -> reconcileRestoreReclones -> syncPodLabels.
func (r *MysqlFailoverGroupReconciler) ReconcileRestoreGuardStepForSim(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) error {
	if err := r.recoverRestoreDamage(ctx, fg); err != nil {
		return err
	}
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		return err
	}
	if _, err := r.reconcileRestoreOfflineFence(ctx, fg); err != nil {
		return err
	}
	if _, err := r.reconcileRestoreReclones(ctx, fg); err != nil {
		return err
	}
	return r.syncPodLabels(ctx, fg)
}

// InitRestoreProtectionForSim initializes tm's restore freeze, peer hold,
// and offline/event fence from an uncached read of fg, as startManager does
// before the first Poll.
func (r *TopologyManagerRunner) InitRestoreProtectionForSim(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup) error {
	return r.initRestoreProtection(ctx, tm, fg, nil)
}

// ApplyRestoreProtectionForSim updates tm's restore freeze, peer hold, and
// offline/event fence from fg, as sync() does on every pass.
func (r *TopologyManagerRunner) ApplyRestoreProtectionForSim(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup) error {
	return r.applyRestoreProtection(ctx, tm, fg, false)
}
