package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

func seedBackupWithUID(name string, uid types.UID) *v1beta1.MysqlBackup {
	b := succeededSeedBackup()
	b.Name = name
	b.UID = uid
	return b
}

func expirePrivilegeRecheck(r *MysqlFailoverGroupReconciler, fg *v1beta1.MysqlFailoverGroup) {
	nn := client.ObjectKeyFromObject(fg)
	r.restorePrivMu.Lock()
	if last, ok := r.restorePrivRejected[nn]; ok {
		last.at = time.Now().Add(-2 * restorePrivilegeRecheck)
		r.restorePrivRejected[nn] = last
	}
	r.restorePrivMu.Unlock()
}

func replaceBackupWithUID(t *testing.T, c client.Client, name string, newUID types.UID) *v1beta1.MysqlBackup {
	t.Helper()
	ctx := context.Background()
	var old v1beta1.MysqlBackup
	if err := c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: name}, &old); err != nil {
		t.Fatalf("get old backup %s: %v", name, err)
	}
	if err := c.Delete(ctx, &old); err != nil {
		t.Fatalf("delete old backup %s: %v", name, err)
	}
	replacement := seedBackupWithUID(name, newUID)
	if err := c.Create(ctx, replacement); err != nil {
		t.Fatalf("create replacement backup %s: %v", name, err)
	}
	return replacement
}

// Issue #369: A privilege rejection before Preflight does not consume
// spec.restoreInPlace.confirm, so the operator binds the resolved
// MysqlBackup UID (with HoldID: "") to that unused confirm via
// status.restoreInPlace.runConfirm + backupRef. No hold is stamped on the
// backup, and the terminal status is not treated as an active reader.
func TestReconcileInPlaceRestore_PrivilegeRejectionBindsBackupRefWithoutHold(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	seed := seedBackupWithUID("seed", "uid-seed-1")
	r, c := newReconciler(fg, seed, operatorCredsSecret())
	_, mocks := withFenceRunner(r, c, fg)
	mocks[fg.Spec.Sites[0].Name].noConnectionAdmin = true

	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}

	got := getFG(t, c, fg)
	st := got.Status.RestoreInPlace
	if st == nil || st.Phase != v1beta1.RestoreInPlaceFailed {
		t.Fatalf("status = %+v, want Failed", st)
	}
	if st.ConfirmTokenUsed != "" {
		t.Fatalf("confirmTokenUsed = %q, want empty (confirm must remain unused)", st.ConfirmTokenUsed)
	}
	if st.RunConfirm != fg.Spec.RestoreInPlace.Confirm {
		t.Fatalf("runConfirm = %q, want %q", st.RunConfirm, fg.Spec.RestoreInPlace.Confirm)
	}
	if st.BackupRef == nil || st.BackupRef.Name != "seed" || st.BackupRef.UID != "uid-seed-1" || st.BackupRef.HoldID != "" {
		t.Fatalf("backupRef = %+v, want {Name:seed UID:uid-seed-1 HoldID:\"\"}", st.BackupRef)
	}
	if keys := restoreHoldAnnotations(fetchBackup(t, c, "seed")); len(keys) != 0 {
		t.Fatalf("holds on backup = %v, want none", keys)
	}
	if groupRestoreReads(got, fetchBackup(t, c, "seed"), true) {
		t.Fatal("terminal privilege-rejected status must not count as an active backup reader")
	}
}

// Issue #369: Deleting and recreating the MysqlBackup under the same name
// while waiting for a privilege grant causes acceptance after the grant to
// refuse the backup as replaced and consume the confirm.
func TestReconcileInPlaceRestore_PrivilegeRejectionRefusesReplacedBackupAfterGrant(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	seed := seedBackupWithUID("seed", "uid-seed-1")
	r, c := newReconciler(fg, seed, operatorCredsSecret())
	_, mocks := withFenceRunner(r, c, fg)
	mocks[site].noConnectionAdmin = true

	// Step 1: Privilege rejection binds uid-seed-1 to confirm without consuming it.
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" {
		t.Fatalf("after rejection: backupRef = %+v, want uid-seed-1", st.BackupRef)
	}

	// Step 2: Delete and recreate the backup under the same name with a new UID.
	replaceBackupWithUID(t, c, "seed", "uid-seed-2")

	// Step 3: Grant the privilege and let the recheck fire.
	mocks[site].noConnectionAdmin = false
	expirePrivilegeRecheck(r, fg)

	// Pass 1: Enters Preflight carrying the bound uid-seed-1 (no HoldID).
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlacePreflight ||
		st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" || st.BackupRef.HoldID != "" {
		t.Fatalf("after grant (Preflight): status = %+v, want Preflight carrying uid-seed-1 without HoldID", st)
	}

	// Pass 2: Preflight calls holdInPlaceRestoreBackup -> detects UID mismatch,
	// refuses as replaced, and consumes the confirm.
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	got := getFG(t, c, fg)
	st := got.Status.RestoreInPlace
	if st.Phase != v1beta1.RestoreInPlaceFailed {
		t.Fatalf("status = %+v, want Failed (replaced)", st)
	}
	if !strings.Contains(st.Message, "was replaced by another backup of the same name") {
		t.Fatalf("message = %q, want replacement refusal", st.Message)
	}
	if st.ConfirmTokenUsed != fg.Spec.RestoreInPlace.Confirm {
		t.Fatalf("confirmTokenUsed = %q, want %q (confirm must be consumed)", st.ConfirmTokenUsed, fg.Spec.RestoreInPlace.Confirm)
	}
	if st.RunConfirm != "" {
		t.Fatalf("runConfirm = %q, want empty on consumed terminal status", st.RunConfirm)
	}
	if st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" {
		t.Fatalf("backupRef = %+v, want original uid-seed-1", st.BackupRef)
	}
	if keys := restoreHoldAnnotations(fetchBackup(t, c, "seed")); len(keys) != 0 {
		t.Fatalf("holds on replacement backup = %v, want none", keys)
	}
	if _, ok := restoreJobExists(t, c, inPlaceRestoreJobName(fg.Name, site)); ok {
		t.Fatal("restore Job must not be created from the replacement backup")
	}
	if got.Status.RestoreOfflineFence != nil {
		t.Fatalf("offline_mode fence must not be recorded on replacement refusal, got %+v", got.Status.RestoreOfflineFence)
	}

	// Pass 3: Reconciling again with the same confirm is a no-op.
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlaceFailed || st.ConfirmTokenUsed != fg.Spec.RestoreInPlace.Confirm {
		t.Fatalf("after re-reconcile: status = %+v, want stable terminal Failed", st)
	}
}

// Issue #369: When the named MysqlBackup still has the same UID once the
// privilege grant is in place, the run proceeds and acquires a hold normally.
func TestReconcileInPlaceRestore_PrivilegeRejectionProceedsWhenBackupUIDUnchanged(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	seed := seedBackupWithUID("seed", "uid-seed-1")
	r, c := newReconciler(fg, seed, operatorCredsSecret())
	_, mocks := withFenceRunner(r, c, fg)
	mocks[site].noConnectionAdmin = true

	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlaceFailed || st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" {
		t.Fatalf("after rejection: status = %+v, want Failed bound to uid-seed-1", st)
	}

	mocks[site].noConnectionAdmin = false
	expirePrivilegeRecheck(r, fg)

	// Pass 1: Enters Preflight carrying uid-seed-1.
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	// Pass 2: Preflight confirms uid-seed-1, acquires a new HoldID, stamps hold, and advances to Fencing.
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	st := getFG(t, c, fg).Status.RestoreInPlace
	if st.Phase != v1beta1.RestoreInPlaceFencing {
		t.Fatalf("phase = %s (message=%q), want Fencing", st.Phase, st.Message)
	}
	if st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" || st.BackupRef.HoldID == "" {
		t.Fatalf("backupRef = %+v, want uid-seed-1 with a non-empty HoldID", st.BackupRef)
	}
	wantKey := restoreHoldKey(st.BackupRef.HoldID)
	if keys := restoreHoldAnnotations(fetchBackup(t, c, "seed")); len(keys) != 1 || keys[0] != wantKey {
		t.Fatalf("holds on backup = %v, want [%s]", keys, wantKey)
	}
}

// Issue #369: Repeated privilege rejections while waiting preserve the
// original bound UID even if the backup is deleted and recreated mid-wait
// (both when the rejection message is unchanged and when it changes).
func TestReconcileInPlaceRestore_RepeatedPrivilegeRejectionsPreserveOriginalBoundUID(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	seed := seedBackupWithUID("seed", "uid-seed-1")
	r, c := newReconciler(fg, seed, operatorCredsSecret())
	_, mocks := withFenceRunner(r, c, fg)
	mocks[site].missingFencePrivs = []string{"CONNECTION_ADMIN", "PROCESS"}

	// Initial rejection binds uid-seed-1.
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" {
		t.Fatalf("initial rejection: backupRef = %+v, want uid-seed-1", st.BackupRef)
	}

	// Replace the backup mid-wait.
	replaceBackupWithUID(t, c, "seed", "uid-seed-2")

	// Recheck 1: Same missing privileges -> dedup preserves uid-seed-1.
	expirePrivilegeRecheck(r, fg)
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" || st.RunConfirm != fg.Spec.RestoreInPlace.Confirm {
		t.Fatalf("after identical re-rejection: status = %+v, want uid-seed-1 preserved", st)
	}

	// Recheck 2: One privilege granted so the rejection message changes ->
	// status is re-stamped, and MUST still preserve uid-seed-1 (never overwrite with uid-seed-2).
	mocks[site].missingFencePrivs = []string{"PROCESS"}
	expirePrivilegeRecheck(r, fg)
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" || st.RunConfirm != fg.Spec.RestoreInPlace.Confirm || !strings.Contains(st.Message, "PROCESS") {
		t.Fatalf("after changed re-rejection: status = %+v, want uid-seed-1 preserved with new message", st)
	}

	// Grant the remaining privilege -> Preflight refuses uid-seed-2 as replaced and consumes confirm.
	mocks[site].missingFencePrivs = nil
	expirePrivilegeRecheck(r, fg)
	for i := 0; i < 2; i++ {
		*fg = *getFG(t, c, fg)
		if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	st := getFG(t, c, fg).Status.RestoreInPlace
	if st.Phase != v1beta1.RestoreInPlaceFailed || st.ConfirmTokenUsed != fg.Spec.RestoreInPlace.Confirm || !strings.Contains(st.Message, "was replaced by another backup of the same name") {
		t.Fatalf("after grant: status = %+v, want Failed (replaced) consuming confirm", st)
	}
}

// Issue #369: Advancing spec.restoreInPlace.confirm past the bound confirm
// drops the old binding and resolves the backup name fresh (both when
// privileges are now granted and when privileges are still missing).
func TestReconcileInPlaceRestore_NewerConfirmDropsOldBinding(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	seed := seedBackupWithUID("seed", "uid-seed-1")
	r, c := newReconciler(fg, seed, operatorCredsSecret())
	_, mocks := withFenceRunner(r, c, fg)
	mocks[site].noConnectionAdmin = true

	// Initial rejection under C1 binds uid-seed-1.
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	replaceBackupWithUID(t, c, "seed", "uid-seed-2")

	// Bump confirm to C2 while privileges are still missing -> binding updates to C2 + uid-seed-2.
	confirm2 := "2026-04-18T14:00:00Z"
	*fg = *getFG(t, c, fg)
	fg.Spec.RestoreInPlace.Confirm = confirm2
	if err := c.Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlaceFailed ||
		st.RunConfirm != confirm2 || st.BackupRef == nil || st.BackupRef.UID != "uid-seed-2" {
		t.Fatalf("after confirm bump while still rejected: status = %+v, want RunConfirm=%s bound to uid-seed-2", st, confirm2)
	}

	// Replace again with uid-seed-3, bump confirm to C3 and grant privileges ->
	// C3 drops C2's binding and proceeds with uid-seed-3.
	replaceBackupWithUID(t, c, "seed", "uid-seed-3")
	confirm3 := "2026-04-18T15:00:00Z"
	*fg = *getFG(t, c, fg)
	fg.Spec.RestoreInPlace.Confirm = confirm3
	if err := c.Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	mocks[site].noConnectionAdmin = false

	// Pass 1: Enters Preflight with no inherited pin.
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if st := getFG(t, c, fg).Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlacePreflight || st.BackupRef != nil {
		t.Fatalf("after C3 Preflight: status = %+v, want Preflight with nil BackupRef", st)
	}
	// Pass 2: Pins and holds uid-seed-3 and advances to Fencing.
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	st := getFG(t, c, fg).Status.RestoreInPlace
	if st.Phase != v1beta1.RestoreInPlaceFencing || st.BackupRef == nil || st.BackupRef.UID != "uid-seed-3" || st.BackupRef.HoldID == "" {
		t.Fatalf("after C3 hold: status = %+v, want Fencing holding uid-seed-3", st)
	}
	wantKey := restoreHoldKey(st.BackupRef.HoldID)
	if keys := restoreHoldAnnotations(fetchBackup(t, c, "seed")); len(keys) != 1 || keys[0] != wantKey {
		t.Fatalf("holds on uid-seed-3 = %v, want [%s]", keys, wantKey)
	}
}

// Issue #369: A privilege rejection discovered inside Preflight (after
// holdInPlaceRestoreBackup already pinned and stamped a hold) releases its
// hold on the next pass while keeping the confirm bound to the pinned UID.
func TestReconcileInPlaceRestore_PreflightPrivilegeRejectionPreservesBindingAndReleasesHold(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	seed := seedBackupWithUID("seed", "uid-seed-1")
	now := metav1.Now()
	fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{
		Phase:      v1beta1.RestoreInPlacePreflight,
		Scope:      &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull},
		RunConfirm: fg.Spec.RestoreInPlace.Confirm,
		RunID:      "run-1",
		StartTime:  &now,
	}
	r, c := newReconciler(fg, seed, operatorCredsSecret())
	_, mocks := withFenceRunner(r, c, fg)
	mocks[site].noConnectionAdmin = true

	// Preflight takes the hold, then hits the privilege rejection.
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	st := getFG(t, c, fg).Status.RestoreInPlace
	if st.Phase != v1beta1.RestoreInPlaceFailed || st.ConfirmTokenUsed != "" ||
		st.RunConfirm != fg.Spec.RestoreInPlace.Confirm || st.BackupRef == nil || st.BackupRef.UID != "uid-seed-1" || st.BackupRef.HoldID == "" {
		t.Fatalf("after Preflight rejection: status = %+v, want Failed bound to uid-seed-1 with HoldID to release", st)
	}

	// Next pass releases the hold on uid-seed-1 while keeping the binding.
	*fg = *getFG(t, c, fg)
	if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if keys := restoreHoldAnnotations(fetchBackup(t, c, "seed")); len(keys) != 0 {
		t.Fatalf("hold not released after Preflight privilege rejection: %v", keys)
	}

	// Replace seed and grant privilege -> refused as replaced and consumes confirm.
	replaceBackupWithUID(t, c, "seed", "uid-seed-2")
	mocks[site].noConnectionAdmin = false
	expirePrivilegeRecheck(r, fg)
	for i := 0; i < 2; i++ {
		*fg = *getFG(t, c, fg)
		if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	st = getFG(t, c, fg).Status.RestoreInPlace
	if st.Phase != v1beta1.RestoreInPlaceFailed || st.ConfirmTokenUsed != fg.Spec.RestoreInPlace.Confirm ||
		!strings.Contains(st.Message, "was replaced by another backup of the same name") {
		t.Fatalf("after grant: status = %+v, want Failed (replaced) consuming confirm", st)
	}
}
