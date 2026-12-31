package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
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

// unfencedServer is a site whose pooled reads find the fenced server, and
// whose pinned connection reaches another one that lacks offline_mode.
type unfencedServer struct{ *mockMySQL }

type unfencedSession struct{ mysql.Session }

func (unfencedSession) GetOfflineMode(context.Context) (bool, error) { return false, nil }

func (m unfencedServer) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := m.mockMySQL.PinSession(ctx)
	return unfencedSession{s}, err
}

// eventfulServer is a site whose pinned connection reaches a server that has
// offline_mode and still runs scheduled events.
type eventfulServer struct{ *mockMySQL }

type eventfulSession struct{ mysql.Session }

func (eventfulSession) EventsStopped(context.Context) (bool, error) { return false, nil }

func (m eventfulServer) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := m.mockMySQL.PinSession(ctx)
	return eventfulSession{s}, err
}

// The repair makes the server of its pinned connection writable, so that one
// must have the restore's fence, whatever pooled reads say.
func TestRestoreRepairNeedsTheFenceOnTheServerItClears(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret(), primaryFencedPod(fg.Name, site))
	tm, checks := withFenceRunner(r, c, fg)
	primary := checks[site]
	primary.readOnly, primary.superReadOnly, primary.offlineMode, primary.eventScheduler = true, true, true, "OFF"
	tm.SetTopologyFrozen(true)
	tm.cfg.SidecarFence = gateTiming
	primary.hostname = "mysql-repair"
	tm.lastActiveSite = fg.Spec.Sites[1].Name
	tm.fence.mu.Lock()
	tm.noteClearPodLocked(site, "mysql-repair", tm.clock.Now().Add(time.Minute))
	tm.beginEvidenceHoldLocked(site, tm.clock.Now())
	tm.fence.mu.Unlock()
	tm.getSite(site).mysql = unfencedServer{primary}
	err := r.Runner.prepareRestoreRepair(ctx, client.ObjectKeyFromObject(fg), site)
	if err == nil || !strings.Contains(err.Error(), "does not have it") || !primary.readOnly {
		t.Fatalf("repair = %v, read-only %v; want it refused", err, primary.readOnly)
	}
	tm.getSite(site).mysql = eventfulServer{primary}
	if err := r.Runner.prepareRestoreRepair(ctx, client.ObjectKeyFromObject(fg), site); err == nil || !strings.Contains(err.Error(), "scheduled events") || !primary.readOnly {
		t.Fatalf("repair = %v, read-only %v; want it refused for the events", err, primary.readOnly)
	}
	if !tm.heldSite(site) {
		t.Fatal("refused repair withdrew the target's hold")
	}
	checked := false
	tm.getSite(site).mysql = &liftHookMock{mockMySQL: primary, onLift: func() {
		checked = true
		if tm.heldSite(site) {
			t.Fatal("admitted repair still demoted before the first clear")
		}
		tm.settleHolds()
		if tm.heldSite(site) {
			t.Fatal("proof driver republished the repair target during the lift")
		}
	}}
	peer := checks[fg.Spec.Sites[1].Name]
	peer.setReadOnly(false)
	if err := r.Runner.prepareRestoreRepair(ctx, client.ObjectKeyFromObject(fg), site); err == nil || checked || !primary.readOnly || !tm.heldSite(site) {
		t.Fatalf("repair admitted beside a writable peer: %v", err)
	}
	peer.setReadOnly(true)
	if err := r.Runner.prepareRestoreRepair(ctx, client.ObjectKeyFromObject(fg), site); err != nil || primary.readOnly {
		t.Fatalf("repair of the fenced server = %v, read-only %v", err, primary.readOnly)
	}
	if !checked || !primary.offlineMode {
		t.Fatal("repair did not keep its offline fence through the lift")
	}
}

// DST regression: if the operator crashes between writing status.restoreDamage
// (jobCreating write-ahead) and patching the durable RestoreDamageAnnotation,
// the next reconcile's recoverRestoreDamage must persist the missing marker so
// a subsequent status loss still recovers both status.restoreDamage and the
// original PriorOfflineMode / PriorEventScheduler.
func TestRecoverRestoreDamagePersistsMissingMarkerAfterWriteAheadCrash(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	offline := false
	fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{
		Site:                site,
		RunID:               "run-crash",
		ConfirmToken:        fg.Spec.RestoreInPlace.Confirm,
		PriorOfflineMode:    &offline,
		PriorEventScheduler: "ON",
		SessionsEvicted:     true,
	}
	fg.Status.RestoreDamage = &v1beta1.RestoreDamageStatus{
		Site:        site,
		OriginRunID: "run-crash",
		RunID:       "run-crash",
		Since:       metav1.Now(),
	}
	// RestoreDamageAnnotation is absent (simulating crash before marker patch).
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret(), primaryFencedPod(fg.Name, site))

	if err := r.recoverRestoreDamage(ctx, fg); err != nil {
		t.Fatalf("recoverRestoreDamage: %v", err)
	}
	if restoreDamageFromMetadata(getFG(t, c, fg)) == nil {
		t.Fatal("recoverRestoreDamage did not persist the missing durable marker")
	}

	// Now lose the entire status subresource and recover from the durable marker.
	fresh := getFG(t, c, fg)
	fresh.Status = v1beta1.MysqlFailoverGroupStatus{}
	if err := c.Status().Update(ctx, fresh); err != nil {
		t.Fatalf("wipe status: %v", err)
	}
	fresh = getFG(t, c, fg)
	if err := r.recoverRestoreDamage(ctx, fresh); err != nil {
		t.Fatalf("recoverRestoreDamage after status loss: %v", err)
	}
	if fresh.Status.RestoreDamage == nil || fresh.Status.RestoreDamage.OriginRunID != "run-crash" {
		t.Fatalf("damage not recovered after status loss: %+v", fresh.Status.RestoreDamage)
	}
	if fresh.Status.RestoreOfflineFence == nil || fresh.Status.RestoreOfflineFence.PriorOfflineMode == nil ||
		*fresh.Status.RestoreOfflineFence.PriorOfflineMode || fresh.Status.RestoreOfflineFence.PriorEventScheduler != "ON" {
		t.Fatalf("prior fence values not recovered after status loss: %+v", fresh.Status.RestoreOfflineFence)
	}
}
