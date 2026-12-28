// Package controller — in-place restore state machine.
//
// This file implements spec.restoreInPlace: a re-triggerable destructive
// restore that loads a previous dump into the currently-active primary
// WITHOUT a teardown/rename cycle. Unlike initFromBackup (one-shot,
// greenfield), an in-place restore runs against a live cluster.
//
// Two modes, selected by spec.restoreInPlace.loadOptions.includeSchemas:
//
//   - Full-instance (includeSchemas empty): drops every user schema on
//     the primary, re-loads from the dump, then hands off to the
//     existing reclone-annotation machinery to resync the replica via
//     CLONE INSTANCE. Writes are fenced at the Service layer by
//     stripping the primary role label (so the -primary Service sheds
//     endpoints).
//
//   - Per-schema (exactly one includeSchemas entry): drops only the
//     named schema, re-loads just that schema, and relies on MySQL
//     replication to propagate the DROP+load to the replica. The
//     primary Service stays up — other tenants keep writing — and the
//     caller is responsible for putting the affected tenant into
//     application-level maintenance mode.
//
// The state machine advances one phase per reconcile so operator
// restarts land on a well-defined observable state.
package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// inPlaceRestoreInFlight reports whether an in-place restore run is
// active. Once a run is observed its status decides, whatever the spec
// says now: removing or editing spec.restoreInPlace does not stop a
// destructive Job that may already be running, so the guards must hold
// until the run reaches a terminal phase. Before the first observation a
// set spec counts as in flight. The runner calls this to set the
// topology-frozen gate on every sync.
func inPlaceRestoreInFlight(fg *v1beta1.MysqlFailoverGroup) bool {
	if fg.Status.RestoreInPlace == nil {
		// Spec is set but we have not yet observed it; treat as in-flight
		// so the next reconcile does preflight before any cross-site
		// action can fire.
		return fg.Spec.RestoreInPlace != nil
	}
	switch fg.Status.RestoreInPlace.Phase {
	case v1beta1.RestoreInPlaceSucceeded, v1beta1.RestoreInPlaceFailed, "":
		return false
	}
	return true
}

// plannedFailoverBlocksRestore reports whether a full-instance restore in
// Preflight waits for the planned-failover run: one that owns the sites or
// is Publishing, or whose Admitting run holds a provisional claim. A run
// that owns nothing (Deferred, or Admitting without a claim) is not waited
// for: its admission is refused while the restore is in flight (the
// deployment admission reservation, and validation), so the two would only
// wait for each other.
func (r *MysqlFailoverGroupReconciler) plannedFailoverBlocksRestore(fg *v1beta1.MysqlFailoverGroup) bool {
	if plannedFailoverOwnsSites(fg) {
		return true
	}
	if pf, marked := plannedFailoverRun(fg); pf != nil && !marked && pf.Phase == v1beta1.PlannedFailoverPhasePublishing {
		return true
	}
	return r.plannedRunClaimHeld(client.ObjectKeyFromObject(fg))
}

func inPlaceRestoreFreezesTopology(fg *v1beta1.MysqlFailoverGroup) bool {
	// Preflight may wait indefinitely on a renewed deployment hold. No MySQL
	// mutation has started, so emergency failover must remain available.
	return effectiveRestoreDamage(fg) != nil || inPlaceRestoreInFlight(fg) && fg.Status.RestoreInPlace != nil && fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlacePreflight
}

// inPlaceRestoreFencesPrimaryService reports whether the current
// in-place restore phase should cause syncPodLabels to strip the
// primary role label on the active site (and thus drain the -primary
// Service). True for full-instance restores in Fencing, Restoring, or
// Resuming phases, or while a damage record holds. False for per-schema restores (other tenants keep
// writing) and when no in-place restore is in flight. The scope is the
// one the run was accepted with (see inPlaceRunScope), not the spec's.
func inPlaceRestoreFencesPrimaryService(fg *v1beta1.MysqlFailoverGroup) bool {
	if effectiveRestoreDamage(fg) != nil {
		return true
	}
	if fg.Status.RestoreInPlace == nil {
		// Spec set but not yet observed — be conservative and fence
		// starting with the next reconcile. Safer than letting a
		// restore-in-progress Service flip flap.
		if fg.Spec.RestoreInPlace == nil {
			return false
		}
		_, schema := inPlaceRestoreScope(fg.Spec.RestoreInPlace)
		return schema == ""
	}
	if _, schema := inPlaceRunScope(fg); schema != "" {
		// Per-schema: Service stays up.
		return false
	}
	switch fg.Status.RestoreInPlace.Phase {
	case v1beta1.RestoreInPlaceFencing,
		v1beta1.RestoreInPlaceRestoring,
		v1beta1.RestoreInPlaceResuming:
		return true
	}
	return false
}

// inPlaceRestoreTerminal reports whether the observed phase is a
// terminal state (Succeeded or Failed) — used to skip the reconciler
// work while still allowing the user to re-arm via a newer confirm
// timestamp.
func inPlaceRestoreTerminal(s *v1beta1.RestoreInPlaceStatus) bool {
	if s == nil {
		return false
	}
	return s.Phase == v1beta1.RestoreInPlaceSucceeded || s.Phase == v1beta1.RestoreInPlaceFailed
}

// inPlaceRestoreJobName is distinct from the bootstrap restoreJobName
// so both kinds of restore Jobs can coexist if the user re-applies
// initFromBackup after a previous bootstrap.
func inPlaceRestoreJobName(fgName, siteName string) string {
	return truncateDNS1123(fmt.Sprintf("mysql-%s-%s-inplace-restore", fgName, siteName))
}

// inPlaceRestoreJobConfirm returns the confirm token a Job was created for,
// or "" when it carries none (a Job from before this annotation existed).
func inPlaceRestoreJobConfirm(job *batchv1.Job) string {
	if job == nil {
		return ""
	}
	return job.GetAnnotations()[v1beta1.RestoreInPlaceConfirmAnnotation]
}

// inPlaceRestoreJobIsForConfirm reports whether job was created for the
// given confirm token. A Job with no recorded confirm (e.g. a leftover
// from before this annotation existed, or from a prior restore request)
// never matches a non-empty confirm, so it is always treated as stale and
// cleared before a fresh request reuses the fixed Job name.
func inPlaceRestoreJobIsForConfirm(job *batchv1.Job, confirm string) bool {
	if job == nil || confirm == "" {
		return false
	}
	return inPlaceRestoreJobConfirm(job) == confirm
}

// inPlaceRestoreJobAccepted reports whether the Job under the fixed in-place
// restore name is the one THIS run owns, i.e. whether its outcome may be
// attributed to the current status. Two ways to own it:
//
//   - The Job carries the current spec.confirm — the normal case: we created it
//     for exactly this request. (Also covers a crash between Create and the
//     status patch, where the status does not yet name the Job.)
//   - The Job carries the run's own confirm (status runConfirm), which it is
//     built with. That covers the same crash window after the user changed
//     spec.confirm to a value that does not advance past runConfirm, where
//     the Job keeps the run's confirm.
//   - The observed status names the Job while Restoring — this run created it,
//     whatever token it carries. That is the case when the user changes
//     spec.confirm while the Job is running (the run stays bound to the confirm
//     it was accepted under), and when an operator upgraded mid-restore onto a
//     Job that predates the confirm annotation.
//
// Everything else is a leftover from some other request that merely shares the
// fixed Job name — its phase (and its stale backup path) must not become this
// request's outcome.
func inPlaceRestoreJobAccepted(job *batchv1.Job, cur *v1beta1.RestoreInPlaceStatus, specConfirm string) bool {
	if job == nil {
		return false
	}
	if inPlaceRestoreJobIsForConfirm(job, specConfirm) {
		return true
	}
	if cur != nil && inPlaceRestoreJobIsForConfirm(job, cur.RunConfirm) {
		return true
	}
	return cur != nil && cur.JobName == job.Name && cur.Phase == v1beta1.RestoreInPlaceRestoring
}

// inPlaceRestoreAcceptedConfirm returns the confirm token the in-flight Job
// actually executes under — the token stamped on the Job, falling back to the
// current spec for a Job that predates the annotation. Terminal status is
// recorded against THIS value, not against spec.confirm, so a confirm that the
// user changed mid-run cannot be marked consumed by a Job that never ran with it.
func inPlaceRestoreAcceptedConfirm(job *batchv1.Job, specConfirm string) string {
	if c := inPlaceRestoreJobConfirm(job); c != "" {
		return c
	}
	return specConfirm
}

// parseConfirmTimestamp parses spec.restoreInPlace.confirm. The confirm
// field must be RFC 3339 so the monotonicity check is well-defined and
// programmatic callers can just send time.Now().UTC().Format(time.RFC3339).
func parseConfirmTimestamp(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, fmt.Errorf("confirm is required")
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("confirm must be an RFC 3339 timestamp (e.g. %q): %w",
			time.Now().UTC().Format(time.RFC3339), err)
	}
	return t, nil
}

// confirmAdvances reports whether the spec confirm is strictly greater
// than the last-used confirm (monotonic check). The empty string on
// either side is treated as "no prior value" (advancing permitted).
func confirmAdvances(specConfirm, lastUsed string) (bool, error) {
	specT, err := parseConfirmTimestamp(specConfirm)
	if err != nil {
		return false, err
	}
	if lastUsed == "" {
		return true, nil
	}
	lastT, err := time.Parse(time.RFC3339, lastUsed)
	if err != nil {
		// Prior value unparseable — treat as "replace it" so we do not
		// wedge the controller on stale garbage.
		return true, nil
	}
	return specT.After(lastT), nil
}

// inPlaceRestoreScope returns the scope the spec asks for: Full, or Schema
// with the one schema in loadOptions.includeSchemas. The second return
// value is the bare schema name ("" for Full) used for DROP DATABASE and
// for the mysqlbinlog --database filter.
func inPlaceRestoreScope(spec *v1beta1.RestoreInPlaceSpec) (*v1beta1.RestoreScope, string) {
	if spec == nil || spec.LoadOptions == nil || len(spec.LoadOptions.IncludeSchemas) == 0 {
		return &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull}, ""
	}
	name := spec.LoadOptions.IncludeSchemas[0]
	return &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeSchema, Schema: name}, name
}

// inPlaceRunScope returns the scope of the observed run: the one recorded
// in status at Preflight, which later spec edits do not change. It falls
// back to the spec only before a run records one (a rejection before
// Preflight).
func inPlaceRunScope(fg *v1beta1.MysqlFailoverGroup) (*v1beta1.RestoreScope, string) {
	if cur := fg.Status.RestoreInPlace; cur != nil && cur.Scope != nil {
		return cur.Scope, restoreScopeSchema(cur.Scope)
	}
	return inPlaceRestoreScope(fg.Spec.RestoreInPlace)
}

// restoreScopeSchema is the schema a Schema scope restores, or "".
func restoreScopeSchema(s *v1beta1.RestoreScope) string {
	if s == nil || s.Type != v1beta1.RestoreScopeSchema {
		return ""
	}
	return s.Schema
}

// sameRestoreScope reports whether a and b restore the same thing.
func sameRestoreScope(a, b *v1beta1.RestoreScope) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Type == b.Type && restoreScopeSchema(a) == restoreScopeSchema(b)
}

// restoreScopeString describes a scope in a message: Full, or Schema "x".
func restoreScopeString(s *v1beta1.RestoreScope) string {
	if s == nil {
		return "unset"
	}
	if s.Type == v1beta1.RestoreScopeSchema {
		return fmt.Sprintf("%s %q", s.Type, s.Schema)
	}
	return string(s.Type)
}

// validateInPlaceRestoreSpec enforces invariants that cannot be (or are
// awkward to) encode as CEL rules. Returns a human-readable error
// suitable for stamping into status.message. These checks run at
// reconcile time rather than admission so an already-stored object with
// an unsupported spec still accepts unrelated updates.
func validateInPlaceRestoreSpec(spec *v1beta1.RestoreInPlaceSpec) error {
	if spec == nil {
		return fmt.Errorf("restoreInPlace is nil")
	}
	if _, err := parseConfirmTimestamp(spec.Confirm); err != nil {
		return err
	}
	if spec.LoadOptions != nil && len(spec.LoadOptions.IncludeSchemas) > 1 {
		return fmt.Errorf("restoreInPlace.loadOptions.includeSchemas supports at most one schema (got %d); use a full-instance restore instead",
			len(spec.LoadOptions.IncludeSchemas))
	}
	// Admission refuses an empty name; a Go-built spec must not reach the
	// restore scope with one, which its status rule refuses.
	if spec.LoadOptions != nil && len(spec.LoadOptions.IncludeSchemas) == 1 && spec.LoadOptions.IncludeSchemas[0] == "" {
		return fmt.Errorf("restoreInPlace.loadOptions.includeSchemas names an empty schema")
	}
	// Source must be set to exactly one of the five alternatives. The
	// CEL rule on RestoreSource already enforces this but we
	// re-check so we emit a clean preflight error instead of crashing
	// inside buildRestoreJob.
	src := spec.Source
	setCount := 0
	if src.BackupRef != nil {
		setCount++
	}
	if src.S3 != nil {
		setCount++
	}
	if src.PVC != nil {
		setCount++
	}
	if src.GCS != nil {
		setCount++
	}
	if src.AzureBlob != nil {
		setCount++
	}
	if setCount != 1 {
		return fmt.Errorf("restoreInPlace.source must set exactly one of backupRef, s3, pvc, gcs, azureBlob (got %d)", setCount)
	}
	return nil
}

// reconcileInPlaceRestore drives the state machine for spec.restoreInPlace.
// Like reconcileRestoreJob it returns a non-zero requeue duration when
// the caller should wake back up before the default resync, and no
// error when it has already stamped a terminal status (i.e. the
// reconciler should not crash-loop on a user-recoverable error).
func (r *MysqlFailoverGroupReconciler) reconcileInPlaceRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	if fg.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] != "" &&
		(fg.Status.RestoreDamage == nil || restoreRepairPending(fg)) {
		if err := r.clearDamageAcceptance(ctx, fg); err != nil {
			return 0, err
		}
	}
	if damage := fg.Status.RestoreDamage; damage != nil {
		if q := fg.Status.RestoreOfflineFence; q != nil && q.PriorEventScheduler == "" {
			wait, err := r.ensureRestoreOfflineFence(ctx, fg, q)
			if wait != "" {
				return 2 * time.Second, err
			}
			if err != nil {
				return 0, err
			}
		}
	}
	if wait, err := r.acceptRestoreDamage(ctx, fg); wait > 0 || err != nil {
		return wait, err
	}
	// A run that ended (Succeeded or Failed) no longer reads its source
	// backup: release the hold it took (holdRestoreBackup).
	r.releaseTerminalRestoreHold(ctx, fg, restoreKindInPlace)
	if fg.Spec.RestoreInPlace == nil {
		return r.reconcileInPlaceRestoreWithoutSpec(ctx, fg)
	}

	spec := fg.Spec.RestoreInPlace
	cur := fg.Status.RestoreInPlace
	prev := cur

	// Terminal states hold until the user advances spec.confirm past
	// status.confirmTokenUsed. Note: terminal status stays in place
	// across the re-arm so users can still see the previous outcome.
	if inPlaceRestoreTerminal(cur) {
		advances, err := confirmAdvances(spec.Confirm, cur.ConfirmTokenUsed)
		if err != nil {
			// Invalid new confirm: leave the terminal status alone but
			// surface the error on the CR events so the user knows
			// why the re-arm did not take.
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreInPlaceConfirmIgnored,
				"invalid spec.restoreInPlace.confirm: %v", err)
			return 0, nil
		}
		if !advances {
			// Current terminal status already reflects this confirm
			// value (or an older one). Nothing to do.
			return 0, nil
		}
		// User bumped confirm past the last-used value — start a fresh
		// run. Fall through.
		cur = nil
	}

	// If we have no status yet, validate the spec up-front and move to
	// Preflight. Keeping the initial transition in one place makes the
	// phase-dispatch below trivially table-driven.
	if cur == nil {
		if damage := fg.Status.RestoreDamage; damage != nil {
			if _, schema := inPlaceRestoreScope(spec); schema != "" {
				r.rejectInPlaceRestore(ctx, fg, prev, lastConsumedConfirm(prev), damage.Site, nil,
					restoreDamageMessage(damage)+" A per-schema restore cannot repair the instance.")
				return 0, nil
			}
			stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
			if err != nil {
				return 0, err
			}
			if !stopped {
				return 15 * time.Second, nil
			}
		}
		// The previous run's reclone queue must be settled against that
		// run's own (terminal) status before a new run replaces it: once
		// the new run's status is written, a Job the previous run created
		// is no longer visible to the settlement, which would then read
		// "never executed" and resume peers the previous restore may have
		// damaged. Settlement waits (with the previous fence up) while it
		// cannot decide yet; the new run waits with it.
		if q := fg.Status.RestoreReclones; q != nil && q.Phase == v1beta1.RestoreReclonesArmed {
			wait, err := r.settleArmedRestoreReclones(ctx, fg)
			if err != nil {
				return 0, fmt.Errorf("settle the previous in-place restore's reclone queue: %w", err)
			}
			if wait > 0 {
				// Not started yet, and nothing of this run exists: let the
				// rest of the pass run (reconcileRestoreOfflineFence and
				// reconcileRestoreReclones keep settling and requeue).
				r.noteWaitingForPreviousQueue(fg, q.ConfirmToken, spec.Confirm)
				return 0, nil
			}
		}
		// So is its fence, by the rest of this pass
		// (reconcileRestoreOfflineFence), whose write starts the next one:
		// whether the previous run may have changed the server's settings,
		// which its release puts back, shows in that run's status only. A
		// fence on another site does not hold the new run here: that site may
		// be a former primary that never comes back. A full-instance run
		// still waits for it in Preflight.
		if q, active := fg.Status.RestoreOfflineFence, fg.Status.ActiveSite; q != nil && !restoreOfflineFenceWanted(fg) &&
			(active == "" || q.Site == active) {
			return 0, nil
		}
		if r.refuseInPlaceBeforeInitRestore(ctx, fg) {
			return 0, nil
		}
		if err := validateInPlaceRestoreSpec(spec); err != nil {
			// Pure validation rejection: nothing executed, so do not
			// consume the confirm (keeping the last executed one preserves
			// the invalid-timestamp behavior and lets the user fix the spec
			// and retry with the same confirm).
			r.rejectInPlaceRestore(ctx, fg, prev, lastConsumedConfirm(prev), "", nil, err.Error())
			return 0, nil
		}
		// The same privilege rejection inPlacePreflight applies, checked
		// here too so a repeated rejection is a no-op instead of cycling
		// through Preflight on every reconcile. The check queries MySQL,
		// so a standing rejection repeats it at most once a minute.
		if !r.restorePrivilegeRecheckDue(fg, prev, spec) {
			return 0, nil
		}
		msg, _ := r.inPlaceFencePrivilegeRejection(ctx, fg, spec, fg.Status.ActiveSite)
		r.noteRestorePrivilegeCheck(fg, spec, msg != "")
		if msg != "" {
			r.rejectInPlaceRestore(ctx, fg, prev, lastConsumedConfirm(prev), "", nil, msg)
			return 0, nil
		}
		scope, _ := inPlaceRestoreScope(spec)
		now := metav1.Now()
		next := &v1beta1.RestoreInPlaceStatus{
			Phase: v1beta1.RestoreInPlacePreflight,
			Scope: scope,
			// Keep the last executed confirm until this run executes its
			// own: if this request is cancelled or rejected, an older
			// manifest must still be unable to run its restore again.
			ConfirmTokenUsed: lastConsumedConfirm(prev),
			RunConfirm:       spec.Confirm,
			RunID:            string(uuid.NewUUID()),
			StartTime:        &now,
			BackupRef:        boundBackupRefForConfirm(prev, spec),
			Message:          "validating preconditions",
		}
		applyRestoreMetadataToInPlaceStatus(next, r.restoreSourceMetadata(ctx, fg, spec.Source))
		r.setInPlaceRestoreStatus(ctx, fg, next)
		r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceStarted,
			"starting in-place restore (scope=%s, confirm=%s)", restoreScopeString(scope), spec.Confirm)
		return 5 * time.Second, nil
	}

	// A confirm that does not advance past the run's own before its Job
	// exists cancels the run. That is how a GitOps revert to the previous,
	// already executed manifest looks: building the Job from that spec
	// would restore what the revert was meant to undo. Nothing has run,
	// but the run's confirm is used: otherwise a value moved back to one
	// still newer than confirmTokenUsed would start a new run on the next
	// pass, and a cancel would only be a restart. An advancing confirm is
	// rebound to the run before the Job is built (inPlaceRestoring).
	if cur.RunConfirm != "" && spec.Confirm != cur.RunConfirm && cur.JobName == "" && !cur.JobCreating {
		switch cur.Phase {
		case v1beta1.RestoreInPlacePreflight, v1beta1.RestoreInPlaceFencing, v1beta1.RestoreInPlaceRestoring:
			if advances, err := confirmAdvances(spec.Confirm, cur.RunConfirm); err != nil || !advances {
				used := cur.ConfirmTokenUsed
				if later, err := confirmAdvances(cur.RunConfirm, used); err == nil && later {
					used = cur.RunConfirm
				}
				if !r.stampTerminalFailure(ctx, fg, cur.TargetSite, cur.Scope, used,
					fmt.Sprintf("cancelled: spec.restoreInPlace.confirm changed from %s to %s, which does not advance past it, before the restore Job was created; nothing was restored. "+
						"The cancelled run's confirm is used: set a confirm newer than %s to restore", cur.RunConfirm, spec.Confirm, used), v1beta1.EventRestoreInPlaceCanceled) {
					return 0, fmt.Errorf("record the cancelled in-place restore")
				}
				return 0, nil
			}
		}
	}

	switch cur.Phase {
	case v1beta1.RestoreInPlacePreflight:
		return r.inPlacePreflight(ctx, fg)
	case v1beta1.RestoreInPlaceFencing:
		return r.inPlaceFencing(ctx, fg)
	case v1beta1.RestoreInPlaceRestoring:
		return r.inPlaceRestoring(ctx, fg)
	case v1beta1.RestoreInPlaceResuming:
		return r.inPlaceResuming(ctx, fg)
	}

	// Unknown phase (forward compatibility): treat as fresh start.
	r.setInPlaceRestoreStatus(ctx, fg, nil)
	return 5 * time.Second, nil
}

// inPlaceBeforeInitRestoreMessage does not change with the bootstrap's
// progress, so the refusal is recorded once.
const inPlaceBeforeInitRestoreMessage = "restoreInPlace waits for the group's initFromBackup restore, which has not succeeded; nothing was restored in place. " +
	"It starts by itself, under the same confirm, once status.restore.phase is Succeeded. Remove spec.restoreInPlace if you do not want that"

// refuseInPlaceBeforeInitRestore refuses a new in-place restore while the
// group's initFromBackup restore has not succeeded, and reports whether it
// did: the two would load into the same server. The confirm is not consumed.
// A run that was admitted goes on, and so may the repair of what one damaged.
func (r *MysqlFailoverGroupReconciler) refuseInPlaceBeforeInitRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) bool {
	spec, prev := fg.Spec.RestoreInPlace, fg.Status.RestoreInPlace
	if spec == nil || !restoreInFlight(fg) || fg.Status.RestoreDamage != nil {
		return false
	}
	if prev != nil {
		if advances, err := confirmAdvances(spec.Confirm, prev.ConfirmTokenUsed); !inPlaceRestoreTerminal(prev) || err != nil || !advances {
			return false
		}
	}
	r.rejectInPlaceRestore(ctx, fg, prev, lastConsumedConfirm(prev), "", nil, inPlaceBeforeInitRestoreMessage)
	return true
}

// inPlaceBeforeInitRestore reports whether an in-place restore that was
// admitted before the group's initFromBackup restore succeeded has to end
// first, with its fence and its reclone queue: a new bootstrap Job would load
// into the same server. So does the repair or acceptance of a dataset that
// one damaged. A bootstrap Job that runs already goes first.
func inPlaceBeforeInitRestore(fg *v1beta1.MysqlFailoverGroup) bool {
	return restoreInFlight(fg) && (fg.Status.Restore == nil || fg.Status.Restore.Phase != v1beta1.BackupPhaseRunning) &&
		inPlaceBlocksInitRestore(fg)
}

// inPlaceBlocksInitRestore reports whether no new bootstrap Job may be created
// for the reasons above, whatever became of the last one.
func inPlaceBlocksInitRestore(fg *v1beta1.MysqlFailoverGroup) bool {
	rip, q := fg.Status.RestoreInPlace, fg.Status.RestoreReclones
	return fg.Status.RestoreDamage != nil ||
		rip != nil && rip.Phase != "" && !inPlaceRestoreTerminal(rip) ||
		fg.Status.RestoreOfflineFence != nil && !restoreOfflineFenceWanted(fg) ||
		q != nil && q.Phase == v1beta1.RestoreReclonesArmed
}

// noteWaitingForPreviousQueue emits a RestoreInPlaceWaitingForPreviousQueue
// Event once per (previous queue, requested confirm): the new run has not
// started, so status.restoreInPlace still shows the previous run.
func (r *MysqlFailoverGroupReconciler) noteWaitingForPreviousQueue(fg *v1beta1.MysqlFailoverGroup, previous, requested string) {
	nn := client.ObjectKeyFromObject(fg)
	key := previous + "\x00" + requested
	r.restorePeerStopMu.Lock()
	if r.restoreSettleNoted == nil {
		r.restoreSettleNoted = map[types.NamespacedName]string{}
	}
	seen := r.restoreSettleNoted[nn] == key
	r.restoreSettleNoted[nn] = key
	r.restorePeerStopMu.Unlock()
	if !seen {
		r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceDeferredPreviousQueue,
			"in-place restore confirm=%s waits until the reclone queue of the previous restore (confirm=%s) is settled: "+
				"its Job's pods may still be running, or the primary is briefly unreadable (at most ten minutes)", requested, previous)
	}
}

// inPlacePreflight validates that the cluster is in a state where a
// restore can safely proceed (active primary writable, deployment
// rolled out) and resolves the target site. On success it transitions
// to Fencing.
func (r *MysqlFailoverGroupReconciler) inPlacePreflight(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	spec := fg.Spec.RestoreInPlace
	cur := fg.Status.RestoreInPlace
	// An invalid spec (a stored object, or one edited mid-Preflight) is
	// rejected before the deployment-hold and writable-primary waits
	// below, which could otherwise hold the rejection back indefinitely.
	// Nothing has been fenced yet, so the confirm is not consumed.
	if err := validateInPlaceRestoreSpec(spec); err != nil {
		runConfirm, backupRef := r.bindUnusedConfirmBackupRef(ctx, fg, cur)
		r.stampTerminalFailureWithBinding(ctx, fg, cur.TargetSite, cur.Scope, cur.ConfirmTokenUsed, runConfirm, backupRef, err.Error(), v1beta1.EventRestoreInPlaceRejected)
		return 0, nil
	}
	// Every check below is for the scope the run was accepted with.
	if ended, err := r.endOnScopeChange(ctx, fg); ended || err != nil {
		return 0, err
	}
	// Pin and hold the source backup before anything waits or is fenced
	// (#275): from here on retention, artifact cleanup and the PITR binlog
	// cutoff leave it alone until the run ends, and a backup that cannot be
	// held ends the run before applications are evicted.
	if ended, wait, err := r.holdInPlaceRestoreBackup(ctx, fg, ""); ended || wait > 0 || err != nil {
		return wait, err
	}
	cur = fg.Status.RestoreInPlace
	if m := r.deploymentLeaseManager(); m != nil {
		hold, err := m.BeginPlanned(ctx, fg, deploymentOperationRestoreInPlace)
		var le *DeploymentLeaseError
		if errors.As(err, &le) && le.Status == 423 {
			// Another operation holds the sites (a planned failover's claim
			// or automation hold, an ordered update), or a topology change
			// is not persisted yet. Nothing has been fenced: wait, as the
			// planned-failover wait below does. A reconcile error here
			// would return before the planned-failover engine, which then
			// could not drive the run that holds the sites or see the
			// hold's acknowledgement.
			wait := fmt.Sprintf("waiting for a concurrent operation to finish (%s)", le.Reason)
			if h := PlannedHoldFrom(fg); h != nil {
				wait = fmt.Sprintf("waiting for the automation hold of planned failover %s to be acknowledged (%s=%s)",
					h.RunID, v1beta1.AcknowledgePlannedFailoverHoldAnnotation, h.RunID)
			}
			if cur.Message != wait {
				next := cur.DeepCopy()
				next.Message = wait
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
			return 15 * time.Second, nil
		}
		if err != nil {
			return 0, err
		}
		if hold != nil {
			next := cur.DeepCopy()
			next.Message = fmt.Sprintf("DeploymentHold: operation %s instance %s until %s", hold.OperationID, hold.Instance, hold.ExpiresAt.UTC().Format(time.RFC3339))
			r.setInPlaceRestoreStatus(ctx, fg, next)
			return max(time.Second, hold.ExpiresAt.Sub(m.now())+time.Nanosecond), nil
		}
		defer m.EndPlanned(fg)
	}

	damage := fg.Status.RestoreDamage
	if fg.Status.ActiveSite == "" && damage == nil {
		next := &v1beta1.RestoreInPlaceStatus{
			Phase:            v1beta1.RestoreInPlacePreflight,
			Scope:            cur.Scope,
			ConfirmTokenUsed: cur.ConfirmTokenUsed,
			RunConfirm:       cur.RunConfirm,
			RunID:            cur.RunID,
			StartTime:        cur.StartTime,
			Message:          "waiting for status.activeSite to be populated",
		}
		applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
		r.setInPlaceRestoreStatus(ctx, fg, next)
		return 15 * time.Second, nil
	}
	target := fg.Status.ActiveSite
	if damage != nil {
		target = damage.Site
	}

	// The active site must look writable. We refuse to run in-place
	// restore while a failover is in progress or the primary is fenced
	// for some other reason — the restore would either stall (loadDump
	// can't write to super_read_only=ON) or race the topology manager.
	var activeStatus *v1beta1.SiteStatus
	for i := range fg.Status.Sites {
		if fg.Status.Sites[i].Name == target {
			activeStatus = &fg.Status.Sites[i]
			break
		}
	}
	if activeStatus == nil || (activeStatus.State != v1beta1.SiteStateWritable &&
		(damage == nil || activeStatus.State != v1beta1.SiteStateReadOnly)) {
		observedState := "<unknown>"
		if activeStatus != nil {
			observedState = string(activeStatus.State)
		}
		next := &v1beta1.RestoreInPlaceStatus{
			Phase:            v1beta1.RestoreInPlacePreflight,
			TargetSite:       target,
			Scope:            cur.Scope,
			ConfirmTokenUsed: cur.ConfirmTokenUsed,
			RunConfirm:       cur.RunConfirm,
			RunID:            cur.RunID,
			StartTime:        cur.StartTime,
			Message: fmt.Sprintf("waiting for active site %q to be writable (observed: %s)",
				target, observedState),
		}
		applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
		r.setInPlaceRestoreStatus(ctx, fg, next)
		return 15 * time.Second, nil
	}

	_, schema := inPlaceRunScope(fg)
	if schema == "" {
		// A full-instance restore fences application sessions with
		// offline_mode, which only works if the operator account itself
		// is exempt. No fallback to the label-only fence.
		msg, waitErr := r.inPlaceFencePrivilegeRejection(ctx, fg, spec, target)
		if msg != "" {
			r.noteRestorePrivilegeCheck(fg, spec, true)
			r.rejectInPlaceRestore(ctx, fg, cur, cur.ConfirmTokenUsed, target, cur.Scope, msg)
			return 0, nil
		}
		if q := fg.Status.RestoreOfflineFence; damage == nil && q != nil && (q.Site != target || fenceOwner(q) != restoreRunOwner(fg)) {
			// An earlier restore's fence that has not been released yet
			// (its run is no longer active, so this releases it now).
			if _, err := r.reconcileRestoreOfflineFence(ctx, fg); err != nil {
				return 0, err
			}
		}
		if q := fg.Status.RestoreOfflineFence; q != nil && (q.Site != target || (damage == nil && fenceOwner(q) != restoreRunOwner(fg))) && waitErr == nil {
			waitErr = errPreviousRestoreFence
		}
		if waitErr != nil {
			wait := fmt.Sprintf("waiting to verify the operator account's privileges on %s: %v", target, waitErr)
			var peerWait *restorePeerWaitError
			if errors.As(waitErr, &peerWait) {
				wait = fmt.Sprintf("waiting for peer %s to be reachable: %v", peerWait.site, peerWait.err)
			}
			if errors.Is(waitErr, errPreviousRestoreFence) {
				wait = fmt.Sprintf("waiting for the offline_mode fence of the previous restore on %s to be released",
					fg.Status.RestoreOfflineFence.Site)
			}
			next := cur.DeepCopy()
			next.TargetSite, next.Message = target, wait
			if cur.Message != wait {
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
			return 15 * time.Second, nil
		}
	}

	// Accepted. A full-instance restore replaces the primary's data, so
	// fix the set of peers it must reclone now, before anything is
	// destroyed: from here on they are not promoted automatically. Its
	// offline_mode fence is recorded before anything touches offline_mode.
	if schema == "" {
		// An ordered update, planned failover or clone that is running may
		// start a peer's replication; let it finish before the fence goes
		// up (Fencing re-checks, bounded, once the topology is frozen).
		wait, err := r.Runner.RestoreMutationInFlight(client.ObjectKeyFromObject(fg), false)
		if err != nil {
			wait, err = fmt.Sprintf("waiting for the topology manager: %v", err), nil
		}
		if wait == "" && r.plannedFailoverBlocksRestore(fg) {
			wait = "waiting for the planned failover to finish"
		}
		if wait == "" {
			wait, err = r.restoreReclonesReadyForNewRestore(ctx, fg)
		}
		if err != nil {
			return 0, fmt.Errorf("prepare in-place restore reclone queue: %w", err)
		}
		if wait != "" {
			cur = fg.Status.RestoreInPlace
			if cur.Message != wait || cur.TargetSite != target {
				next := cur.DeepCopy()
				next.TargetSite, next.Message = target, wait
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
			return 15 * time.Second, nil
		}
		if err := r.armRestoreReclones(ctx, fg, target, spec.Confirm, cur.RunConfirm); err != nil {
			return 0, fmt.Errorf("record in-place restore reclone queue: %w", err)
		}
		if err := r.recordRestoreOfflineFence(ctx, fg, target, spec.Confirm, cur.RunID); err != nil {
			return 0, fmt.Errorf("record in-place restore offline_mode fence: %w", err)
		}
	}

	next := &v1beta1.RestoreInPlaceStatus{
		Phase:            v1beta1.RestoreInPlaceFencing,
		TargetSite:       target,
		Scope:            cur.Scope,
		ConfirmTokenUsed: cur.ConfirmTokenUsed,
		RunConfirm:       cur.RunConfirm,
		RunID:            cur.RunID,
		StartTime:        cur.StartTime,
		Message:          "applying pre-restore fence",
	}
	applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
	r.setInPlaceRestoreStatus(ctx, fg, next)
	return 2 * time.Second, nil
}

// inPlaceFencing advances to Restoring once the topology manager has
// observed the frozen flag. We do not block here waiting for the
// fencing to "take" because the topology runner re-reads
// status.restoreInPlace.phase on every tick — by the time the restore
// Job starts the frozen flag is already propagated.
//
// For full-instance restores the primary role label strip also happens
// via syncPodLabels, which keys on the current phase. By the time we
// move on to Restoring the label sweep has run at least once.
func (r *MysqlFailoverGroupReconciler) inPlaceFencing(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	if ended, err := r.endOnScopeChange(ctx, fg); ended || err != nil {
		return 0, err
	}
	cur := fg.Status.RestoreInPlace

	// Ensure pod labels reflect the fenced state before we advance. If
	// syncPodLabels has not yet run for this phase (reconciler just
	// entered Fencing this tick), requeue briefly.
	_, schema := inPlaceRunScope(fg)
	isFullInstance := schema == ""
	// A peer added since the restore was accepted ends the run before
	// offline_mode goes up: the re-run fences once, with the current peers,
	// instead of evicting applications twice. (A run whose queue is not
	// armed yet, from an older operator, is checked once it is armed.)
	if q := fg.Status.RestoreReclones; isFullInstance && q != nil && q.Phase == v1beta1.RestoreReclonesArmed && r.cancelOnPeerSetChange(ctx, fg) {
		return 0, nil
	}
	if isFullInstance && !r.primaryPodLabelFenced(ctx, fg) {
		return 2 * time.Second, nil
	}
	// The label fence only stops new connections through the -primary
	// Service. Nothing destructive starts until offline_mode is on and no
	// application session from before it remains.
	if isFullInstance {
		wait, err := r.enforceRestoreOfflineFence(ctx, fg)
		if errors.Is(err, errInPlaceRunEnded) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if wait != "" {
			cur = fg.Status.RestoreInPlace
			if cur.Message != wait {
				next := cur.DeepCopy()
				next.Message = wait
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
			return 2 * time.Second, nil
		}
		// offline_mode does not stop replication (the replication account
		// may hold CONNECTION_ADMIN, and a disconnected one reconnects when
		// the fence is released), so stop every peer's receiver before the
		// Job can drop anything.
		wait, err = r.stopRestorePeerReplication(ctx, fg)
		if errors.Is(err, errInPlaceRunEnded) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		if wait != "" {
			cur = fg.Status.RestoreInPlace
			if cur.Message != wait {
				next := cur.DeepCopy()
				next.Message = wait
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
			return 2 * time.Second, nil
		}
		cur = fg.Status.RestoreInPlace
		if fg.Status.RestoreDamage != nil {
			if err := r.Runner.prepareRestoreRepair(ctx, client.ObjectKeyFromObject(fg), cur.TargetSite); err != nil {
				return 0, err
			}
		}
	}

	next := &v1beta1.RestoreInPlaceStatus{
		Phase:            v1beta1.RestoreInPlaceRestoring,
		TargetSite:       cur.TargetSite,
		Scope:            cur.Scope,
		ConfirmTokenUsed: cur.ConfirmTokenUsed,
		RunConfirm:       cur.RunConfirm,
		RunID:            cur.RunID,
		StartTime:        cur.StartTime,
		Message:          "creating restore Job",
	}
	applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
	r.setInPlaceRestoreStatus(ctx, fg, next)
	return 2 * time.Second, nil
}

// inPlaceRestoring creates the restore Job (if missing) and waits for
// it to reach a terminal state.
func (r *MysqlFailoverGroupReconciler) inPlaceRestoring(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	spec := fg.Spec.RestoreInPlace
	cur := fg.Status.RestoreInPlace
	target := cur.TargetSite
	_, schema := inPlaceRunScope(fg)
	isFullInstance := schema == ""
	// specConfirm is the current request's confirm, or "" once the spec
	// was removed: the run then only finishes the Job it already owns.
	specConfirm := ""
	if spec != nil {
		specConfirm = spec.Confirm
	}

	credsName := restoreCredsSecretName(fg.Name)

	var job batchv1.Job
	jobExists := true
	jobName := inPlaceRestoreJobName(fg.Name, target)
	jobKey := types.NamespacedName{Namespace: fg.Namespace, Name: jobName}
	if err := r.inPlaceJobReader().Get(ctx, jobKey, &job); err != nil {
		if !apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("get in-place restore job: %w", err)
		}
		jobExists = false
	}

	if isFullInstance && !jobExists && r.Runner != nil && fg.Status.RestoreOfflineFence == nil &&
		cur.JobName == "" && !cur.JobCreating {
		next := cur.DeepCopy()
		next.Phase = v1beta1.RestoreInPlaceFencing
		next.Message = "recording the database fence before launching the restore"
		if !r.setInPlaceRestoreStatus(ctx, fg, next) {
			return 0, fmt.Errorf("return restore to Fencing")
		}
		return 2 * time.Second, nil
	}

	if q := fg.Status.RestoreOfflineFence; isFullInstance && q != nil && q.Site == target && q.PriorEventScheduler == "" {
		wait, err := r.ensureRestoreOfflineFence(ctx, fg, q)
		if wait != "" {
			return 2 * time.Second, err
		}
		if err != nil {
			return 0, err
		}
		cur = fg.Status.RestoreInPlace
	}

	// Keep the restore credentials Secret in place — the Job mounts it, and a
	// restarting pod needs it to still be there. A failure is terminal only
	// while no Job exists: once one does, nothing destructive may be aborted by
	// a transient API error on a Secret its pod already holds. Failing the run
	// there would also unfreeze the topology underneath a live DROP/load.
	if !jobExists && spec == nil {
		// Callers only get here without a spec when a Job exists; never
		// build a destructive Job for a request that is gone.
		return 0, fmt.Errorf("in-place restore Job %s is missing and spec.restoreInPlace was removed", jobName)
	}
	if !jobExists && (cur.JobName != "" || cur.JobCreating) {
		// This run created its Job (or recorded that it was about to)
		// and the Job is gone. It may have run: never build a second one.
		return r.stampInPlaceJobLost(ctx, fg, "")
	}
	if !jobExists {
		if ended, err := r.endOnScopeChange(ctx, fg); ended || err != nil {
			return 0, err
		}
		// A confirm bumped before the Job exists re-authorizes this run:
		// the Job is built from the current spec, so it runs under the new
		// confirm. Bind it durably before Create, so the Job's annotation,
		// a JobLost and the terminal status all record the confirm the Job
		// actually ran with, and the new confirm does not start a second
		// restore after this one.
		if cur.RunConfirm != "" && spec.Confirm != cur.RunConfirm {
			if advances, err := confirmAdvances(spec.Confirm, cur.RunConfirm); err == nil && advances {
				if err := r.rebindRestoreReclones(ctx, fg, cur.RunConfirm, spec.Confirm); err != nil {
					return 0, fmt.Errorf("rebind in-place restore reclone queue: %w", err)
				}
				next := cur.DeepCopy()
				next.RunConfirm = spec.Confirm
				next.Message = fmt.Sprintf("spec.restoreInPlace.confirm changed from %s to %s before the restore Job was created; the Job runs under %s",
					cur.RunConfirm, spec.Confirm, spec.Confirm)
				r.setInPlaceRestoreStatus(ctx, fg, next)
				r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceConfirmRebound, "%s", next.Message)
				return 2 * time.Second, nil
			}
		}
	}
	if err := r.ensureRestoreCredsSecret(ctx, fg, credsName); err != nil {
		if !jobExists {
			// Nothing has executed: a clean terminal for this confirm.
			r.stampTerminalFailure(ctx, fg, target, cur.Scope, inPlaceRunConfirm(cur, spec),
				fmt.Sprintf("ensure restore creds: %v", err), v1beta1.EventRestoreInPlaceBuildFailed)
			return 0, nil
		}
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreInPlaceCredsRefreshFailed,
			"could not refresh restore credentials Secret %s while restore Job %s exists: %v",
			credsName, job.Name, err)
	}

	if !jobExists {
		// The spec the Job is built from, and the scope check above read.
		builtGeneration := fg.Generation
		built, err := r.buildInPlaceRestoreJob(ctx, fg, target, credsName, isFullInstance, schema)
		if err != nil {
			r.stampTerminalFailure(ctx, fg, target, cur.Scope, inPlaceRunConfirm(cur, spec), err.Error(), v1beta1.EventRestoreInPlaceBuildFailed)
			return 0, nil
		}
		if err := controllerutil.SetControllerReference(fg, built, r.Scheme); err != nil {
			return 0, fmt.Errorf("set in-place restore job owner ref: %w", err)
		}
		// Last look before the Job exists: the backup it was built from
		// must be the one this run pinned in Preflight and still carry its
		// hold (holdRestoreBackup). A backup deleted since Preflight stays
		// Terminating under that hold and is read all the same: the run is
		// past its fence, and the hold is what keeps the artifact until it
		// ends. A run that entered Restoring under an operator that did not
		// pin takes its hold here, and is refused a backup being deleted.
		if ended, wait, err := r.holdInPlaceRestoreBackup(ctx, fg, built.Annotations[v1beta1.RestoreBackupUIDAnnotation]); ended || wait > 0 || err != nil {
			return wait, err
		}
		cur = fg.Status.RestoreInPlace
		if isFullInstance {
			if err := r.Create(ctx, built.DeepCopy(), client.DryRunAll); err != nil {
				if apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err) {
					r.stampTerminalFailure(ctx, fg, target, cur.Scope, inPlaceRunConfirm(cur, spec),
						fmt.Sprintf("restore Job admission dry run: %v", err), v1beta1.EventRestoreInPlaceBuildFailed)
					return 0, nil
				}
				return 0, fmt.Errorf("dry-run in-place restore Job: %w", err)
			}
		}
		if isFullInstance && fg.Status.RestoreOfflineFence != nil && r.Runner != nil {
			confirmed, err := r.Runner.restoreFenceConfirmed(ctx, client.ObjectKeyFromObject(fg), target)
			if err != nil {
				return 0, fmt.Errorf("confirm restore fence before authorizing loader: %w", err)
			}
			if !confirmed {
				return 2 * time.Second, nil
			}
		}

		// Write-ahead: record that the Job may start, with the confirm it
		// is built with, before it exists. A crash or a lost status write
		// right after Create then still shows that this run may have
		// executed. No Job is created unless the write succeeded. The
		// write is refused when the spec changed since the Job was built
		// (an edit stored after the scope check), so that edit is judged
		// on the next pass instead of being run over; once the intent is
		// stored, the Job runs the spec it was built from.
		intent := cur.DeepCopy()
		intent.JobCreating = true
		intent.RunConfirm = inPlaceRestoreJobConfirm(built)
		intent.Message = "creating restore Job"
		if !r.writeInPlaceRestoreStatus(ctx, fg, intent, &builtGeneration) {
			return 0, fmt.Errorf("record in-place restore Job creation before creating Job %s", built.Name)
		}
		if _, schema := inPlaceRunScope(fg); schema == "" && fg.Status.RestoreDamage == nil {
			return 0, fmt.Errorf("the API server did not retain restoreDamage; install the current CRDs before running a full-instance restore")
		}
		if isFullInstance && fg.Status.RestoreOfflineFence != nil {
			if err := r.writeRestoreDamageMarker(ctx, fg, false); err != nil {
				return 0, err
			}
		}
		if err := r.Create(ctx, built); err != nil {
			if fg.Status.RestoreDamage == nil && (apierrors.IsInvalid(err) || apierrors.IsForbidden(err) || apierrors.IsBadRequest(err)) {
				// The API server refused the Job outright, so none was
				// created: withdraw the write-ahead so a retry stays a
				// run that never executed.
				undo := fg.Status.RestoreInPlace.DeepCopy()
				undo.JobCreating = false
				r.setInPlaceRestoreStatus(ctx, fg, undo)
			}
			// Any other error leaves JobCreating: the Job may exist. If it
			// does not on the next pass the run ends JobLost.
			return 0, fmt.Errorf("create in-place restore job: %w", err)
		}
		next := &v1beta1.RestoreInPlaceStatus{
			Phase:            v1beta1.RestoreInPlaceRestoring,
			JobName:          built.Name,
			JobCreating:      true,
			TargetSite:       target,
			Scope:            cur.Scope,
			ConfirmTokenUsed: cur.ConfirmTokenUsed,
			RunConfirm:       cur.RunConfirm,
			RunID:            cur.RunID,
			StartTime:        cur.StartTime,
			Message:          "restore Job created",
		}
		// The confirm the Job runs with (a JobLost consumes it).
		next.RunConfirm = inPlaceRestoreJobConfirm(built)
		applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
		r.setInPlaceRestoreStatus(ctx, fg, next)
		r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceJobCreated,
			"created in-place restore Job %s targeting site %s (scope=%s)",
			built.Name, target, restoreScopeString(cur.Scope))
		return 15 * time.Second, nil
	}

	// A Job already exists under the fixed in-place restore name. Work out
	// two things before touching it: whether it has finished, and whether it
	// belongs to this request.
	phase, message := jobPhase(&job, "in-place restore")
	accepted := inPlaceRestoreJobAccepted(&job, cur, specConfirm)
	acceptedConfirm := inPlaceRestoreAcceptedConfirm(&job, specConfirm)

	if !accepted {
		// A Job from some other request under the fixed name. If it is still
		// running it is a destructive restore in flight — it may be mid-DROP
		// or mid-load on the live primary right now. Deleting it would kill
		// the pod part-way through and race a second loader over the wreckage,
		// so we wait for it to terminate no matter whose it is.
		if phase == "" {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreInPlaceJobBusy,
				"in-place restore Job %s from an earlier request is still running; waiting for it to finish before starting confirm=%s",
				job.Name, specConfirm)
			return 15 * time.Second, nil
		}

		// Terminal and not ours: a retained Job from a prior attempt that
		// merely shares the fixed name. Its phase (and its stale backup path)
		// must not become this request's outcome — that is how a fresh
		// confirmed request ends up Failed without ever running. Delete it
		// (background propagation drops its pods too) and requeue; once it is
		// gone the create branch above builds a clean Job for this request.
		if spec == nil {
			return 0, fmt.Errorf("in-place restore Job %s does not belong to the run and spec.restoreInPlace was removed", job.Name)
		}
		if job.GetDeletionTimestamp() == nil {
			bg := metav1.DeletePropagationBackground
			if err := r.Delete(ctx, &job, &client.DeleteOptions{PropagationPolicy: &bg}); err != nil && !apierrors.IsNotFound(err) {
				return 0, fmt.Errorf("delete stale in-place restore job %s: %w", job.Name, err)
			}
			r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceStaleJobRemoved,
				"removed stale in-place restore Job %s from a prior request before starting confirm=%s",
				job.Name, spec.Confirm)
		}
		return 3 * time.Second, nil
	}

	// This run's Job is still running. If the user changed spec.confirm while
	// it runs, the run stays bound to the confirm it was accepted under: the
	// destructive Job is never interrupted, and the newer confirm re-arms its
	// own run once this one is terminal. Say so on the CR.
	if phase == "" {
		if spec == nil {
			waitMsg := fmt.Sprintf("spec.restoreInPlace was removed; holding the fence until restore Job %s (confirm=%s) finishes",
				job.Name, acceptedConfirm)
			if cur.Message != waitMsg {
				r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreInPlaceSpecRemoved,
					"%s: a running restore Job is never interrupted", waitMsg)
				next := cur.DeepCopy()
				next.JobName, next.Message = job.Name, waitMsg
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
			return 15 * time.Second, nil
		}
		if acceptedConfirm != spec.Confirm {
			waitMsg := fmt.Sprintf("in-flight restore Job %s is running under confirm=%s; confirm=%s starts a new run once it finishes",
				job.Name, acceptedConfirm, spec.Confirm)
			if advances, err := confirmAdvances(spec.Confirm, acceptedConfirm); err != nil || !advances {
				waitMsg = fmt.Sprintf("in-flight restore Job %s is running under confirm=%s; confirm=%s does not advance past it and starts nothing",
					job.Name, acceptedConfirm, spec.Confirm)
			}
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreInPlaceConfirmDeferred,
				"spec.restoreInPlace.confirm=%s changed while the restore Job %s (confirm=%s) is running, which is never interrupted: %s",
				spec.Confirm, job.Name, acceptedConfirm, waitMsg)
			if cur.Message != waitMsg {
				next := &v1beta1.RestoreInPlaceStatus{
					Phase:            v1beta1.RestoreInPlaceRestoring,
					JobName:          job.Name,
					TargetSite:       target,
					Scope:            cur.Scope,
					ConfirmTokenUsed: cur.ConfirmTokenUsed,
					RunConfirm:       cur.RunConfirm,
					RunID:            cur.RunID,
					StartTime:        cur.StartTime,
					Message:          waitMsg,
				}
				applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
				r.setInPlaceRestoreStatus(ctx, fg, next)
			}
		}
		return 15 * time.Second, nil
	}

	if phase == v1beta1.BackupPhaseSucceeded {
		if fg.Status.RestoreDamage != nil {
			if !jobFinished(&job) {
				return 2 * time.Second, nil
			}
			if !completeRestoreLoader(&job) {
				r.stampTerminalFailure(ctx, fg, target, cur.Scope, acceptedConfirm,
					"the restore Job did not prove exactly one successful loader execution", v1beta1.EventRestoreInPlaceFailed)
				return 0, nil
			}
			stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
			if err != nil {
				return 0, err
			}
			if !stopped {
				return 2 * time.Second, nil
			}
		}
		now := metav1.Now()
		curMeta := restoreMetadataFromInPlaceStatus(cur)
		meta := curMeta
		if spec != nil && curMeta.SourceSizeBytes == 0 && curMeta.SourceGtidExecuted == "" && curMeta.SourceBinlogFile == "" && curMeta.SourceBinlogPos == 0 {
			meta = r.restoreSourceMetadata(ctx, fg, spec.Source)
		}
		if parsed, ok := r.tailRestoreCompletion(ctx, &job); ok {
			meta = parsed
		}
		jobStart := job.Status.StartTime
		if jobStart == nil {
			jobStart = cur.StartTime
		}
		if jobStart == nil {
			jobStart = &now
		}
		r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceLoaded,
			"in-place restore Job %s completed: %s", job.Name, message)
		next := &v1beta1.RestoreInPlaceStatus{
			Phase:      v1beta1.RestoreInPlaceResuming,
			JobName:    job.Name,
			TargetSite: target,
			Scope:      cur.Scope,
			// Carry the confirm the Job actually ran with into the terminal
			// status (inPlaceResuming stamps it). If the user changed
			// spec.confirm while this Job was running, the new confirm must
			// not be marked consumed by a run it never requested — it re-arms
			// its own run once this one is terminal.
			ConfirmTokenUsed: acceptedConfirm,
			RunConfirm:       cur.RunConfirm,
			RunID:            cur.RunID,
			StartTime:        cur.StartTime,
			Message:          "load complete; lifting fence",
		}
		applyRestoreMetadataToInPlaceStatus(next, meta)
		if r.setInPlaceRestoreStatus(ctx, fg, next) {
			emitRestoreSuccessMetrics(fg, "in_place", target, meta.SourceSizeBytes, jobStart, now)
		}
		return 2 * time.Second, nil
	}

	// Failure. This is an accepted confirm whose restore Job ran and
	// failed — record the confirm the Job ran with (not whatever spec.confirm
	// says right now) so the terminal Failed holds and the destructive restore
	// is not silently re-armed on the same confirm; the user must bump confirm
	// to a strictly newer timestamp to retry. stampTerminalFailure emits
	// the RestoreInPlaceFailed Event.
	warning := ""
	if !isFullInstance {
		var wait time.Duration
		if warning, wait = r.settleSchemaRestoreSettings(ctx, fg, target); wait > 0 {
			return wait, nil
		}
	}
	if !r.stampTerminalFailure(ctx, fg, target, cur.Scope, acceptedConfirm, message, v1beta1.EventRestoreInPlaceFailed) {
		return restorePodStopRetry, nil // the run holds off failover until it is stored
	}
	r.warnRestoreSettings(fg, warning)
	if fg.Status.RestoreDamage != nil && fg.Status.RestoreOfflineFence != nil {
		return 0, r.writeRestoreDamageMarker(ctx, fg, false)
	}
	return 0, nil
}

// inPlaceResuming lifts the fence: stamps the confirm token, releases
// the peer reclone queue for full-instance restores, and transitions to
// Succeeded. The topology manager unfreezes automatically once the
// runner next observes the terminal phase. The peers are recloned after
// Succeeded (reconcileRestoreReclones); Succeeded means the primary has
// the restored data.
func (r *MysqlFailoverGroupReconciler) inPlaceResuming(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	spec := fg.Spec.RestoreInPlace
	cur := fg.Status.RestoreInPlace
	target := cur.TargetSite
	_, schema := inPlaceRunScope(fg)
	isFullInstance := schema == ""

	// Stamp the confirm the restore actually ran with. inPlaceRestoring carries
	// it over from the Job that performed the load; it differs from spec.confirm
	// only when the user changed confirm mid-run, and in that case the new
	// confirm must NOT be consumed here — it re-arms its own run.
	confirmUsed := cur.ConfirmTokenUsed
	if confirmUsed == "" && spec != nil {
		confirmUsed = spec.Confirm
	}

	// The peers still hold pre-restore data. Release the queue before
	// Succeeded is written, so a restart between the two cannot leave a
	// succeeded restore whose queue is discarded as failed.
	warning := ""
	if isFullInstance {
		if fg.Status.RestoreOfflineFence == nil {
			// The release of the fence puts the settings back. A restore
			// that an operator without the fence started has none.
			var err error
			if warning, err = r.putBackInPlaceRestoreSettings(ctx, fg, target, true); err != nil {
				return restoreSettingsRetry, nil
			}
		}
		if err := r.releaseRestoreReclones(ctx, fg, target, confirmUsed); err != nil {
			return 0, fmt.Errorf("release in-place restore reclone queue: %w", err)
		}
	}

	now := metav1.Now()
	next := &v1beta1.RestoreInPlaceStatus{
		Phase:            v1beta1.RestoreInPlaceSucceeded,
		JobName:          cur.JobName,
		TargetSite:       target,
		Scope:            cur.Scope,
		ConfirmTokenUsed: confirmUsed,
		StartTime:        cur.StartTime,
		CompletionTime:   &now,
		Message:          "in-place restore complete",
	}
	applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
	if !r.setInPlaceRestoreStatus(ctx, fg, next) {
		return 0, fmt.Errorf("commit successful in-place restore of %s", target)
	}
	r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreInPlaceSucceeded,
		"in-place restore complete (scope=%s, site=%s)", restoreScopeString(cur.Scope), target)
	r.warnRestoreSettings(fg, warning)
	return 0, nil
}

// setInPlaceRestoreStatus patches fg.status.restoreInPlace.
func (r *MysqlFailoverGroupReconciler) setInPlaceRestoreStatus(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, s *v1beta1.RestoreInPlaceStatus) bool {
	return r.writeInPlaceRestoreStatus(ctx, fg, s, nil)
}

// errSpecChangedSinceBuild refuses a status write whose group no longer has
// the generation the caller acted on.
var errSpecChangedSinceBuild = errors.New("the group's spec changed since the restore Job was built")

// writeInPlaceRestoreStatus is setInPlaceRestoreStatus, refused (false)
// when atGeneration is set and the stored group has another generation.
// The update carries the resourceVersion of the object compared, so an edit
// stored in between makes it conflict and be compared again.
func (r *MysqlFailoverGroupReconciler) writeInPlaceRestoreStatus(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, s *v1beta1.RestoreInPlaceStatus, atGeneration *int64) bool {
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		fresh := &v1beta1.MysqlFailoverGroup{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(fg), fresh); err != nil {
			return err
		}
		if atGeneration != nil && fresh.Generation != *atGeneration {
			return errSpecChangedSinceBuild
		}
		// Invalidate even a same-site or ultimately failed restore before any
		// destructive work. The phase and generation commit atomically.
		if s != nil && s.Phase == v1beta1.RestoreInPlaceFencing && (fresh.Status.RestoreInPlace == nil || fresh.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceFencing) {
			fresh.Status.TopologyGeneration++
		}
		// The pinned source backup stays with the run, and on the terminal
		// status that ends it. A status that starts a new run does not
		// inherit it: the run pins again in Preflight, under a new hold ID.
		if prev := fresh.Status.RestoreInPlace; s != nil && s.BackupRef == nil && prev != nil && prev.BackupRef != nil &&
			!inPlaceRestoreTerminal(prev) && prev.Phase != "" {
			s.BackupRef = prev.BackupRef.DeepCopy()
		}
		previousDamage := fresh.Status.RestoreDamage != nil
		if s != nil {
			recordRestoreDamage(fresh, s, atGeneration != nil)
		}
		fresh.Status.RestoreInPlace = s
		if err := r.Status().Update(ctx, fresh); err != nil {
			return err
		}
		if fresh.Status.TopologyGeneration != fg.Status.TopologyGeneration {
			if m := r.deploymentLeaseManager(); m != nil {
				m.TopologyPending(client.ObjectKeyFromObject(fg))
			}
		}
		*fg = *fresh
		if !previousDamage && fresh.Status.RestoreDamage != nil && r.Recorder != nil {
			r.Recorder.Event(fresh, corev1.EventTypeWarning, v1beta1.EventRestoreInPlaceDamagedPrimaryFenced, restoreDamageMessage(fresh.Status.RestoreDamage))
		}
		return nil
	})
	if errors.Is(err, errSpecChangedSinceBuild) {
		log.FromContext(ctx).Info("in-place restore Job not created: the spec changed since it was built; re-checking", "fg", fg.Name)
		return false
	}
	if err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "update in-place restore status", "fg", fg.Name)
		return false
	} else if apierrors.IsNotFound(err) {
		return false
	}
	// Bring the topology manager's restore guards (the freeze, the peer
	// hold and re-stop, the clone block, the promotion exclusion and the
	// offline_mode fence) up to date now, rather than at the runner's
	// 30-second re-sync: otherwise the manager could fire a cross-site
	// action (promotion, auto-clone, recovery) against a cluster that is
	// being restored. They are applied from one snapshot confirmed by an
	// uncached read (applyRestoreProtection). With no manager running yet
	// (fresh deploy) there is nothing to update; the runner's
	// startManager reads status uncached before the manager's first poll.
	if r.Runner != nil {
		r.Runner.hydrateDeploymentGeneration(fg)
		r.Runner.SetRestorePeerHold(ctx, fg)
		r.Runner.requestRestoreSafetyStatus(fg)
	}
	return true
}

// stampTerminalFailure writes a Failed status with the given message
// and preserves prior metadata (scope, startTime, target).
//
// confirmUsed records the spec.restoreInPlace.confirm value this terminal
// failure leaves used (status.confirmTokenUsed, the last used confirm: it
// need not have run a Job). A confirm authorises one request, as accepted
// at Preflight, now. It MUST be the run's confirm (inPlaceRunConfirm) when
// the run's Job was created or may have been, when the fenced run could
// not go on by itself (PeerStopFailed: a retry would fence again in a
// loop), when the run's source cannot be used (a Job or credentials that
// cannot be built, a backup that cannot be held, in Preflight too: see
// holdInPlaceRestoreBackup), when the scope was edited after the run was
// accepted (endOnScopeChange), or when confirm was moved back (a cancel).
// Recording it makes the terminal Failed stable on the same confirm, so
// the reconciler does not silently re-arm and re-run the destructive
// restore — a user must bump confirm to a strictly newer RFC 3339
// timestamp to retry. For a refusal before the run was accepted (an
// invalid spec, a missing privilege), a removed spec and a changed peer
// set it MUST be the last used confirm (lastConsumedConfirm, "" when
// none), never the rejected one: that keeps the rejected confirm usable
// once the spec is fixed, keeps the invalid-timestamp behavior (a
// still-invalid spec.Confirm keeps failing confirmAdvances, so the status
// holds), and still stops an older manifest from re-running the restore it
// already ran. The restore docs ("When the confirm counts as used") list
// every ending.
//
// It reports whether the terminal status was stored. The Event is emitted
// only then: an Event saying the run ended (and its confirm is used) must
// not stand beside a status that still shows the run in flight.
func (r *MysqlFailoverGroupReconciler) stampTerminalFailure(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, target string, scope *v1beta1.RestoreScope, confirmUsed, msg, eventReason string) bool {
	return r.stampTerminalFailureWithBinding(ctx, fg, target, scope, confirmUsed, "", nil, msg, eventReason)
}

func (r *MysqlFailoverGroupReconciler) stampTerminalFailureWithBinding(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, target string, scope *v1beta1.RestoreScope, confirmUsed, runConfirm string, backupRef *v1beta1.RestoreBackupRef, msg, eventReason string) bool {
	now := metav1.Now()
	cur := fg.Status.RestoreInPlace
	var start *metav1.Time
	var jobName string
	if cur != nil {
		start = cur.StartTime
		jobName = cur.JobName
	}
	if start == nil {
		start = &now
	}
	jobCreating := cur != nil && cur.JobCreating
	next := &v1beta1.RestoreInPlaceStatus{
		Phase:            v1beta1.RestoreInPlaceFailed,
		JobName:          jobName,
		JobCreating:      jobCreating,
		TargetSite:       target,
		Scope:            scope,
		ConfirmTokenUsed: confirmUsed,
		RunConfirm:       runConfirm,
		BackupRef:        backupRef,
		StartTime:        start,
		CompletionTime:   &now,
		Message:          msg,
	}
	applyRestoreMetadataToInPlaceStatus(next, restoreMetadataFromInPlaceStatus(cur))
	if !r.setInPlaceRestoreStatus(ctx, fg, next) {
		return false
	}
	if eventReason != "" {
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, eventReason, "%s", msg)
	}
	return true
}

// boundBackupRefForConfirm returns the backupRef (without HoldID) that
// prev bound to spec.Confirm while the request waited without consuming
// its confirm (#369). Passing it into Preflight makes holdRestoreBackup
// refuse a same-name replacement under that confirm (and consume it),
// while a newer confirm drops the old binding and resolves the name fresh.
func boundBackupRefForConfirm(prev *v1beta1.RestoreInPlaceStatus, spec *v1beta1.RestoreInPlaceSpec) *v1beta1.RestoreBackupRef {
	if prev == nil || spec == nil || spec.Source.BackupRef == nil || spec.Source.BackupRef.Name == "" {
		return nil
	}
	if prev.RunConfirm == "" || prev.RunConfirm != spec.Confirm {
		return nil
	}
	if prev.BackupRef == nil || prev.BackupRef.UID == "" || prev.BackupRef.Name != spec.Source.BackupRef.Name {
		return nil
	}
	return &v1beta1.RestoreBackupRef{
		Name: prev.BackupRef.Name,
		UID:  prev.BackupRef.UID,
	}
}

// bindUnusedConfirmBackupRef resolves and returns the (runConfirm, backupRef)
// binding to record on a non-consuming terminal rejection (#369).
//
// If prev already binds this spec.Confirm to spec.Source.BackupRef.Name,
// the original bound UID is preserved (never overwritten with a
// replacement backup's UID). Otherwise, the named MysqlBackup is read
// uncached and its UID is recorded with HoldID: "" (no hold).
//
// Returns ("", nil) when the spec has no valid confirm, no backupRef, or
// the named backup does not exist yet.
func (r *MysqlFailoverGroupReconciler) bindUnusedConfirmBackupRef(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, prev *v1beta1.RestoreInPlaceStatus) (string, *v1beta1.RestoreBackupRef) {
	spec := fg.Spec.RestoreInPlace
	if spec == nil || spec.Source.BackupRef == nil || spec.Source.BackupRef.Name == "" {
		return "", nil
	}
	if _, err := parseConfirmTimestamp(spec.Confirm); err != nil {
		return "", nil
	}
	name := spec.Source.BackupRef.Name
	if prev != nil && prev.RunConfirm == spec.Confirm && prev.BackupRef != nil && prev.BackupRef.Name == name && prev.BackupRef.UID != "" {
		return spec.Confirm, prev.BackupRef.DeepCopy()
	}
	var backup v1beta1.MysqlBackup
	if err := r.restoreHoldReader().Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: name}, &backup); err != nil || backup.UID == "" {
		return "", nil
	}
	return spec.Confirm, &v1beta1.RestoreBackupRef{Name: backup.Name, UID: string(backup.UID)}
}

func sameRestoreBackupRef(a, b *v1beta1.RestoreBackupRef) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// rejectInPlaceRestore stamps a validation rejection: Failed, keeping the
// last used confirm (keepConfirm) rather than consuming the rejected
// one, so a fixed spec can run on the same confirm. When spec.Source.BackupRef
// resolves to an existing MysqlBackup, its UID is bound to spec.Confirm
// (with HoldID: "") so a same-name replacement while waiting is refused
// once the request is accepted (#369). Because the confirm is not consumed,
// every later reconcile re-validates the same spec; when prev already
// records this exact rejection and binding it is left alone. Re-stamping
// would bump completionTime, and that status write would trigger the next
// reconcile, a hot loop of writes and events.
func (r *MysqlFailoverGroupReconciler) rejectInPlaceRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, prev *v1beta1.RestoreInPlaceStatus, keepConfirm, target string, scope *v1beta1.RestoreScope, msg string) {
	runConfirm, backupRef := r.bindUnusedConfirmBackupRef(ctx, fg, prev)
	if prev != nil && prev.Phase == v1beta1.RestoreInPlaceFailed &&
		prev.ConfirmTokenUsed == keepConfirm && prev.Message == msg &&
		prev.RunConfirm == runConfirm && sameRestoreBackupRef(prev.BackupRef, backupRef) {
		return
	}
	r.stampTerminalFailureWithBinding(ctx, fg, target, scope, keepConfirm, runConfirm, backupRef, msg, v1beta1.EventRestoreInPlaceRejected)
}

// errPreviousRestoreFence holds Preflight while an earlier restore's
// offline_mode fence is still recorded (its release keeps retrying).
var errPreviousRestoreFence = errors.New("an earlier restore's offline_mode fence is not released yet")

// inPlaceFencePrivilegeRejection returns the rejection message for a
// full-instance restore whose operator account lacks one of
// mysql.RestoreFencePrivileges on target, or the error that kept the check
// from completing.
func (r *MysqlFailoverGroupReconciler) inPlaceFencePrivilegeRejection(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, spec *v1beta1.RestoreInPlaceSpec, target string) (string, error) {
	if _, schema := inPlaceRestoreScope(spec); schema != "" || target == "" {
		return "", nil
	}
	err := r.Runner.RestoreFencePrivileges(ctx, client.ObjectKeyFromObject(fg), target)
	if errors.Is(err, errRestoreFenceNoPrivilege) {
		if strings.Contains(err.Error(), "performance_schema") {
			return fmt.Sprintf("%s%v on %s. Enable performance_schema at MySQL startup or give the operator account SELECT on performance_schema.threads as indicated. The restore rechecks this prerequisite with the same confirm.", restorePrivilegeRejectionPrefix, err, target), nil
		}
		return fmt.Sprintf("%s%v on %s. A full-instance restore disconnects application sessions with offline_mode and kills the ones "+
			"that remain, and the operator account must keep working under it; grant these ON *.* to the operator account (%s). "+
			"The restore is retried with the same confirm about once a minute",
			restorePrivilegeRejectionPrefix, strings.TrimPrefix(err.Error(), errRestoreFenceNoPrivilege.Error()+" "), target,
			fg.Spec.Credentials.OperatorSecretName), nil
	}
	if err != nil {
		return "", err
	}
	// Every peer's replication receiver is stopped in Fencing; check it
	// can be before anything is fenced.
	return r.inPlacePeerStopRejection(ctx, fg, target)
}

// restorePrivilegeRejectionPrefix starts the status message of a
// full-instance restore rejected for missing operator privileges.
var restorePrivilegeRejectionPrefix = "restoreInPlace rejected: " + errRestoreFenceNoPrivilege.Error() + " "

// restorePrivilegeRecheck bounds how often a standing privilege rejection
// re-checks the grants. The rejection does not consume the confirm, so
// every reconcile would otherwise query MySQL again (and wait out the
// safety timeout when the primary is unreachable).
const restorePrivilegeRecheck = time.Minute

type restorePrivilegeCheck struct {
	confirm    string
	generation int64
	at         time.Time
}

// restorePrivilegeRecheckDue reports whether the privileges must be
// checked now. They are, unless prev is a privilege rejection that this
// operator recorded for the same confirm and generation less than
// restorePrivilegeRecheck ago.
func (r *MysqlFailoverGroupReconciler) restorePrivilegeRecheckDue(fg *v1beta1.MysqlFailoverGroup, prev *v1beta1.RestoreInPlaceStatus, spec *v1beta1.RestoreInPlaceSpec) bool {
	if prev == nil || prev.Phase != v1beta1.RestoreInPlaceFailed || !strings.HasPrefix(prev.Message, restorePrivilegeRejectionPrefix) {
		return true
	}
	r.restorePrivMu.Lock()
	defer r.restorePrivMu.Unlock()
	last, ok := r.restorePrivRejected[client.ObjectKeyFromObject(fg)]
	return !ok || last.confirm != spec.Confirm || last.generation != fg.Generation || time.Since(last.at) >= restorePrivilegeRecheck
}

// restorePrivilegeRecheckRequeue is when Reconcile must run again to
// re-check a standing privilege rejection (0 when there is none): the
// rejection does not consume the confirm, so the restore starts by itself
// once the grant is in place, but only if a reconcile happens.
func (r *MysqlFailoverGroupReconciler) restorePrivilegeRecheckRequeue(fg *v1beta1.MysqlFailoverGroup) time.Duration {
	spec, rip := fg.Spec.RestoreInPlace, fg.Status.RestoreInPlace
	if spec == nil || rip == nil || rip.Phase != v1beta1.RestoreInPlaceFailed || !strings.HasPrefix(rip.Message, restorePrivilegeRejectionPrefix) {
		return 0
	}
	if advances, err := confirmAdvances(spec.Confirm, rip.ConfirmTokenUsed); err != nil || !advances {
		return 0
	}
	r.restorePrivMu.Lock()
	defer r.restorePrivMu.Unlock()
	last, ok := r.restorePrivRejected[client.ObjectKeyFromObject(fg)]
	if !ok || last.confirm != spec.Confirm || last.generation != fg.Generation {
		return time.Second
	}
	return max(time.Second, restorePrivilegeRecheck-time.Since(last.at)+time.Millisecond)
}

// noteRestorePrivilegeCheck records the outcome of a privilege check.
func (r *MysqlFailoverGroupReconciler) noteRestorePrivilegeCheck(fg *v1beta1.MysqlFailoverGroup, spec *v1beta1.RestoreInPlaceSpec, rejected bool) {
	r.restorePrivMu.Lock()
	defer r.restorePrivMu.Unlock()
	nn := client.ObjectKeyFromObject(fg)
	if !rejected {
		delete(r.restorePrivRejected, nn)
		return
	}
	if r.restorePrivRejected == nil {
		r.restorePrivRejected = map[types.NamespacedName]restorePrivilegeCheck{}
	}
	r.restorePrivRejected[nn] = restorePrivilegeCheck{confirm: spec.Confirm, generation: fg.Generation, at: time.Now()}
}

// lastConsumedConfirm is the last used confirm, as recorded on the
// previous status (nil when there was none).
func lastConsumedConfirm(prev *v1beta1.RestoreInPlaceStatus) string {
	if prev == nil {
		return ""
	}
	return prev.ConfirmTokenUsed
}

// reconcileInPlaceRestoreWithoutSpec handles a removed spec.restoreInPlace.
// Removal is not a cancel button for destructive work: a run whose Job
// exists keeps its guards and finishes normally from status and the Job
// alone. A run with no Job yet has not touched any data, so it is
// cancelled. A terminal status is kept, so its confirmTokenUsed still
// blocks a re-applied older manifest.
func (r *MysqlFailoverGroupReconciler) reconcileInPlaceRestoreWithoutSpec(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	cur := fg.Status.RestoreInPlace
	if cur == nil || inPlaceRestoreTerminal(cur) {
		return 0, nil
	}
	switch cur.Phase {
	case v1beta1.RestoreInPlaceResuming:
		return r.inPlaceResuming(ctx, fg)
	case v1beta1.RestoreInPlaceRestoring:
		job, ours, err := r.inPlaceRunJob(ctx, fg)
		if err != nil {
			return 0, err
		}
		if ours {
			return r.inPlaceRestoring(ctx, fg)
		}
		if job != nil {
			if phase, _ := jobPhase(job, "in-place restore"); phase == "" {
				// Some restore Job is still running on the target. Keep
				// the guards up until it stops, whoever started it.
				return 15 * time.Second, nil
			}
		}
		if cur.JobName != "" || cur.JobCreating {
			// The run created a Job (or was about to, and may have: the
			// write-ahead JobCreating) that is now gone. Its outcome is
			// unknown; do not report success and never load again.
			return r.stampInPlaceJobLost(ctx, fg, "spec.restoreInPlace was removed and ")
		}
	}
	// Preflight, Fencing, or Restoring before the Job was created.
	r.stampTerminalFailure(ctx, fg, cur.TargetSite, cur.Scope, cur.ConfirmTokenUsed,
		fmt.Sprintf("cancelled: spec.restoreInPlace was removed in phase %s, before the restore Job started; nothing was restored", cur.Phase),
		v1beta1.EventRestoreInPlaceCanceled)
	return 0, nil
}

// inPlaceJobReader reads the in-place restore Job. A missing Job ends a
// run as JobLost. The lookup must be
// authoritative: right after Create (and the status write that records
// it) the Job informer may not have seen the Job yet, and a cache miss
// would end the run under a Job that is running. It uses the uncached
// APIReader when there is one (SetupWithManager always sets it); a read
// error is returned, so the guards stay up and the reconcile retries.
func (r *MysqlFailoverGroupReconciler) inPlaceJobReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// inPlaceRunConfirm is the confirm the run's Job is built with: the
// run's bound confirm, or the spec's for a run that predates runConfirm.
func inPlaceRunConfirm(cur *v1beta1.RestoreInPlaceStatus, spec *v1beta1.RestoreInPlaceSpec) string {
	if cur != nil && cur.RunConfirm != "" {
		return cur.RunConfirm
	}
	return spec.Confirm
}

// endOnScopeChange ends the run when spec.restoreInPlace asks for another
// scope than the one the run was accepted with, before its Job exists
// (Preflight, Fencing, or Restoring before the Job). The fence and the
// checks before it were made for the accepted scope, and a Job for another
// one would drop what the fence does not cover. The confirm authorised the
// accepted request only, so it is used: the edited scope runs under a newer
// confirm, which re-resolves its source too. ended says the terminal status
// was stored; err that it could not be, so nothing may go on.
func (r *MysqlFailoverGroupReconciler) endOnScopeChange(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (ended bool, err error) {
	spec, cur := fg.Spec.RestoreInPlace, fg.Status.RestoreInPlace
	if spec == nil || cur == nil || cur.Scope == nil {
		return false, nil
	}
	specScope, _ := inPlaceRestoreScope(spec)
	if sameRestoreScope(specScope, cur.Scope) {
		return false, nil
	}
	confirm := inPlaceRunConfirm(cur, spec)
	if !r.stampTerminalFailure(ctx, fg, cur.TargetSite, cur.Scope, confirm,
		fmt.Sprintf("spec.restoreInPlace scope changed from %s to %s after the restore was accepted under confirm %s; nothing was restored. "+
			"That confirm authorised the %s restore and is used: bump spec.restoreInPlace.confirm to restore with the new scope",
			restoreScopeString(cur.Scope), restoreScopeString(specScope), confirm, restoreScopeString(cur.Scope)),
		v1beta1.EventRestoreInPlaceRejected) {
		return false, fmt.Errorf("record the end of the in-place restore whose scope changed")
	}
	return true, nil
}

// stampInPlaceJobLost ends a run whose restore Job is gone before its
// outcome was seen. The Job may have run, so the confirm it was bound to
// is consumed: re-applying its manifest must not run the restore again.
// The terminal status keeps JobName/JobCreating, which tells the reclone
// queue settlement that the primary may have changed. The duration is how
// long to wait before the run can end: a deleted Job's pod may still run.
func (r *MysqlFailoverGroupReconciler) stampInPlaceJobLost(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, why string) (time.Duration, error) {
	cur := fg.Status.RestoreInPlace
	confirm := cur.RunConfirm
	switch {
	case confirm != "":
	case fg.Spec.RestoreInPlace != nil:
		// A run started by an operator that predates runConfirm built its
		// Job from the spec's confirm.
		confirm = fg.Spec.RestoreInPlace.Confirm
	default:
		confirm = cur.ConfirmTokenUsed
	}
	jobName := cur.JobName
	if jobName == "" {
		jobName = inPlaceRestoreJobName(fg.Name, cur.TargetSite)
	}
	warning := ""
	if _, schema := inPlaceRunScope(fg); schema != "" {
		var wait time.Duration
		if warning, wait = r.settleSchemaRestoreSettings(ctx, fg, cur.TargetSite); wait > 0 {
			return wait, nil
		}
	}
	if !r.stampTerminalFailure(ctx, fg, cur.TargetSite, cur.Scope, confirm,
		fmt.Sprintf("%srestore Job %s no longer exists; the restore outcome is unknown. Check the target's data before using it", why, jobName),
		v1beta1.EventRestoreInPlaceJobLost) {
		return restorePodStopRetry, nil // the run holds off failover until it is stored
	}
	r.warnRestoreSettings(fg, warning)
	return 0, nil
}

// inPlaceRunJob returns the Job under the run's fixed name (nil when there
// is none) and whether it is this run's. The status names the Job once it
// is created; a Job made just before a crash that lost that status write
// is recognised by the write-ahead (jobCreating with the Job's confirm) or
// by having been created after the run started (a leftover from an
// earlier run predates it) and is recorded on the status here. The lookup
// is authoritative (inPlaceJobReader).
func (r *MysqlFailoverGroupReconciler) inPlaceRunJob(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (*batchv1.Job, bool, error) {
	cur := fg.Status.RestoreInPlace
	var job batchv1.Job
	key := types.NamespacedName{Namespace: fg.Namespace, Name: inPlaceRestoreJobName(fg.Name, cur.TargetSite)}
	if err := r.inPlaceJobReader().Get(ctx, key, &job); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get in-place restore job: %w", err)
	}
	if cur.JobName == job.Name {
		return &job, true, nil
	}
	// The write-ahead names the confirm the run's Job is built with, which
	// identifies the Job without relying on timestamps.
	byIntent := cur.JobCreating && cur.RunConfirm != "" && inPlaceRestoreJobIsForConfirm(&job, cur.RunConfirm)
	byTime := cur.StartTime != nil && !job.CreationTimestamp.Before(cur.StartTime)
	if cur.JobName != "" || (!byIntent && !byTime) {
		return &job, false, nil
	}
	next := cur.DeepCopy()
	next.JobName = job.Name
	if c := inPlaceRestoreJobConfirm(&job); c != "" {
		// The Job's confirm is the one it runs with (a JobLost consumes it).
		next.RunConfirm = c
	}
	r.setInPlaceRestoreStatus(ctx, fg, next)
	return &job, true, nil
}

// buildInPlaceRestoreJob constructs the Job used by the in-place
// restore path. It delegates to buildRestoreJobSpec and adds the
// preflight env vars the restore script consumes:
//
//   - Full-instance: BLOODRAVEN_DROP_ALL_USER_SCHEMAS=1,
//     BLOODRAVEN_RESET_REPLICATION=1, BLOODRAVEN_REQUIRE_OFFLINE_MODE=1.
//   - Per-schema: BLOODRAVEN_DROP_SCHEMAS=<schema>.
//
// Only a full-instance restore defers index builds by default and gets
// BLOODRAVEN_RESTORE_SETTINGS: a per-schema one shares the server, its
// replication and its settings with live schemas.
//
// For per-schema restores it also forces LoadOptions.SkipBinlog=false
// so the DROP+load flows through the primary's binlog to the replica
// and the replica resyncs via normal replication.
func (r *MysqlFailoverGroupReconciler) buildInPlaceRestoreJob(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, targetSite, credsName string, isFullInstance bool, schema string) (*batchv1.Job, error) {
	spec := fg.Spec.RestoreInPlace

	// Copy LoadOptions so we can force skipBinlog=false for per-schema
	// without mutating the user-supplied spec.
	var loadOpts *v1beta1.LoadOptions
	if spec.LoadOptions != nil {
		copied := *spec.LoadOptions
		loadOpts = &copied
	} else {
		loadOpts = &v1beta1.LoadOptions{}
	}
	if !isFullInstance {
		// Per-schema: the load must be binlogged so replication
		// propagates the DROP+load to the replica.
		f := false
		loadOpts.SkipBinlog = &f
	} else {
		loadOpts = deferIndexesByDefault(loadOpts)
	}

	var extraEnv []corev1.EnvVar
	if isFullInstance {
		extraEnv = append(extraEnv,
			corev1.EnvVar{Name: "BLOODRAVEN_DROP_ALL_USER_SCHEMAS", Value: "1"},
			corev1.EnvVar{Name: "BLOODRAVEN_RESET_REPLICATION", Value: "1"},
			// The operator applies the offline_mode fence before it creates
			// this Job; the script refuses to drop anything without it.
			corev1.EnvVar{Name: "BLOODRAVEN_REQUIRE_OFFLINE_MODE", Value: "1"},
			corev1.EnvVar{Name: "BLOODRAVEN_RESTORE_EXECUTION_LOCK", Value: "1"},
		)
		settingsEnv, err := restoreSettingsEnv(ctx, fg, targetSite, false, false)
		if err != nil {
			return nil, err
		}
		extraEnv = append(extraEnv, settingsEnv...)
	} else {
		extraEnv = append(extraEnv,
			corev1.EnvVar{Name: "BLOODRAVEN_DROP_SCHEMAS", Value: schema},
		)
	}

	// FreshTarget stays false: the target is the live primary, whose own
	// GTID history rules out installing the dump's GTID set.
	job, err := r.buildRestoreJobSpec(ctx, fg, restoreJobInputs{
		JobName:     inPlaceRestoreJobName(fg.Name, targetSite),
		TargetSite:  targetSite,
		CredsName:   credsName,
		Source:      spec.Source,
		LoadOptions: loadOpts,
		Decryption:  spec.Decryption,
		FieldPath:   "restoreInPlace",
		ExtraEnv:    extraEnv,
	})
	if err != nil {
		return nil, err
	}
	if isFullInstance {
		deadline := *job.Spec.ActiveDeadlineSeconds
		if deadline >= 31536000 {
			return nil, fmt.Errorf("the full-instance loader deadline must be shorter than MySQL's maximum session timeout")
		}
		container := &job.Spec.Template.Spec.Containers[0]
		container.Env = append(container.Env, corev1.EnvVar{Name: "BLOODRAVEN_RESTORE_JOB_DEADLINE", Value: fmt.Sprint(deadline)})
	}

	// Stamp the confirm token so inPlaceRestoring can distinguish this
	// request's Job from a leftover Job that shares the fixed name. It is
	// the run's durable confirm (inPlaceRestoring binds a confirm bumped
	// before the Job exists into it first); a run from before runConfirm
	// uses the spec's.
	confirm := spec.Confirm
	if cur := fg.Status.RestoreInPlace; cur != nil && cur.RunConfirm != "" {
		confirm = cur.RunConfirm
	}
	if job.Annotations == nil {
		job.Annotations = map[string]string{}
	}
	job.Annotations[v1beta1.RestoreInPlaceConfirmAnnotation] = confirm
	return job, nil
}

// primaryPodLabelFenced returns true when the pod(s) on the active site
// have had their role label stripped ("fenced" or empty) — which is the
// signal that the -primary Service has shed endpoints and the fence is
// observable to clients.
func (r *MysqlFailoverGroupReconciler) primaryPodLabelFenced(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) bool {
	target := fg.Status.ActiveSite
	if damage := effectiveRestoreDamage(fg); damage != nil {
		target = damage.Site
	}
	if target == "" {
		return false
	}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods,
		client.InNamespace(fg.Namespace),
		client.MatchingLabels{
			labelAppName:      "mysql",
			labelInstance:     fg.Name,
			v1beta1.SiteLabel: target,
		},
	); err != nil {
		return false
	}
	if len(pods.Items) == 0 {
		return false
	}
	for i := range pods.Items {
		role := pods.Items[i].Labels[v1beta1.RoleLabel]
		if role == "primary" {
			return false
		}
	}
	return true
}
