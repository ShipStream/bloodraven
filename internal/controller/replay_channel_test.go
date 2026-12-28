package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	mysqldriver "github.com/go-sql-driver/mysql"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// setReplayChannel leaves the replay channel on m; removal, when set, is what
// removing it does.
func setReplayChannel(m *mockMySQL, removal func(context.Context) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.replayChannel, m.onRemoveReplayChannel = true, removal
}

// replayFixture is initSettingsFixtureWith for a restore with pointInTime,
// which alone can leave a replay channel.
func replayFixture(t *testing.T, prepare func(*TopologyManager, *mockMySQL)) (*MysqlFailoverGroupReconciler, client.Client, *mockMySQL, *batchv1.Job) {
	t.Helper()
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })
	r, c, seed, job := initSettingsFixtureWith(t, prepare)
	fg := fetchGroup(t, c, "lion")
	fg.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{StopTime: stopAt(outcomeStop), ArchiveProfileName: addSourceArchiveProfile(fg)}
	bindings := fg.Status.PITRArchiveBindings
	if err := c.Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	fg.Status.PITRArchiveBindings = bindings
	if err := c.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	return r, c, seed, job
}

func noPreparation(*TopologyManager, *mockMySQL) {}

func replayChannelState(m *mockMySQL) (present bool, removals int, settingsBeside bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.replayChannel, m.replayChannelRemovals, m.settingsBesideChannel
}

// A server that goes on applying a replay must neither count as restored nor
// get its settings back.
func TestInitRestoreRemovesReplayChannelBeforeItSucceeds(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		r, c, seed, job := replayFixture(t, func(tm *TopologyManager, seed *mockMySQL) {
			tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return "server-a", nil }}
		})
		setReplayChannel(seed, func(context.Context) error { return errors.New("access denied") })
		endRestoreJob(t, c, job, batchv1.JobComplete)
		rs, wait := stepInitRestore(t, r, c)
		if deleted {
			if err := c.Delete(context.Background(), job); err != nil {
				t.Fatal(err)
			}
			rs, wait = stepInitRestore(t, r, c)
		}
		if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, reasonReplayChannel) || len(seed.settingsWanted) != 1 {
			t.Fatalf("Job deleted %v, with the channel: %+v, wait %v, settings ensured %d times", deleted, rs, wait, len(seed.settingsWanted))
		}
		if _, exists := restoreJobExists(t, c, job.Name); exists == deleted {
			t.Fatalf("Job deleted %v, exists %v: the load runs again", deleted, exists)
		}
		setReplayChannel(seed, nil)
		rs, _ = stepInitRestore(t, r, c)
		if present, _, beside := replayChannelState(seed); rs.Phase != v1beta1.BackupPhaseSucceeded || present || beside || len(seed.settingsWanted) != 2 {
			t.Fatalf("Job deleted %v, without it: %+v, channel %v, settings put back beside it %v", deleted, rs, present, beside)
		}
	}
}

func TestInitRestoreRetryRemovesReplayChannelFirst(t *testing.T) {
	r, c, seed, job := replayFixture(t, noPreparation)
	setReplayChannel(seed, func(context.Context) error { return errors.New("access denied") })
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		removal error
		why     string
	}{
		{errors.New("access denied"), reasonReplayChannel},
		// It says nothing about the attempt that failed.
		{mysql.ErrReplayChannelBusy, reasonReplayChannel},
	} {
		setReplayChannel(seed, func(context.Context) error { return tc.removal })
		rs, wait := stepInitRestore(t, r, c)
		if _, exists := restoreJobExists(t, c, job.Name); exists || rs.Phase != v1beta1.BackupPhaseFailed || wait == 0 || !strings.HasPrefix(rs.Message, "restore job failed; the retry waits until site iad is clean") ||
			!strings.HasSuffix(rs.Message, tc.why) || strings.Count(rs.Message, "the retry waits") != 1 {
			t.Fatalf("%v: restore = %+v, wait %v, Job exists: %v", tc.removal, rs, wait, exists)
		}
		if _, ready := initRestoreReadyCondition(fetchGroup(t, c, "lion")); !strings.Contains(ready, "creates a new restore Job by itself") || strings.Contains(ready, "delete the restore Job") {
			t.Fatalf("no Job is left to delete: %s", ready)
		}
	}
	setReplayChannel(seed, nil)
	rs, _ := stepInitRestore(t, r, c)
	if _, exists := restoreJobExists(t, c, job.Name); !exists || rs.Phase != v1beta1.BackupPhaseRunning {
		t.Fatalf("the retry did not start: %+v", rs)
	}
	if present, _, beside := replayChannelState(seed); present || beside {
		t.Fatalf("channel %v, settings put back beside it %v", present, beside)
	}
}

// The record of an attempt whose Job was deleted is all that names the
// server to clean, so it stays until that is done, whether or not the new Job
// could be built, and across an operator restart.
func TestInitRestoreRetryKeepsTheRecordUntilTheTargetIsClean(t *testing.T) {
	ctx := context.Background()
	uuidChecker := func(tm *TopologyManager, seed *mockMySQL) {
		tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return "server-a", nil }}
	}
	r, c, seed, job := replayFixture(t, uuidChecker)
	down := fmt.Errorf("%w: connection refused", mysql.ErrRestoreSettingsUnread)
	setReplayChannel(seed, nil)
	seed.replayChannelErr = down
	fg := fetchGroup(t, c, "lion")
	for i := range fg.Status.PITRArchiveBindings {
		b := &fg.Status.PITRArchiveBindings[i]
		b.State, b.Reason = v1beta1.PITRArchiveBindingRefused, v1beta1.PITRArchiveBindingReasonKeyMismatch
	}
	if err := c.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	waits := func(when string) {
		t.Helper()
		rs, wait := stepInitRestore(t, r, c)
		if rs.Phase != v1beta1.BackupPhaseFailed || rs.CompletionTime == nil || wait == 0 || rs.JobName != job.Name || rs.JobUID != string(job.UID) ||
			rs.TargetSite != "iad" || rs.TargetServerUUID != "server-a" || !strings.Contains(rs.Message, reasonNoAnswer) {
			t.Fatalf("%s: %+v, wait %v", when, rs, wait)
		}
	}
	waits("the server is down")
	waits("still down")

	r = restartedGroupReconciler(c)
	tm, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
	seed = mocks["iad"]
	uuidChecker(tm, seed)
	setReplayChannel(seed, nil)
	seed.replayChannelErr = down
	waits("after an operator restart")

	seed.replayChannelErr = nil
	rs, _ := stepInitRestore(t, r, c)
	if present, removals, beside := replayChannelState(seed); present || beside || removals != 1 || seed.replayChannelServer != "server-a" || len(seed.settingsWanted) != 1 {
		t.Fatalf("channel %v, %d removals on %q, settings put back beside it %v, %d times", present, removals, seed.replayChannelServer, beside, len(seed.settingsWanted))
	}
	if rs.Phase != v1beta1.BackupPhasePending || rs.JobName != "" || !strings.Contains(rs.Message, string(v1beta1.PITRArchiveBindingReasonKeyMismatch)) {
		t.Fatalf("the retry waits for its archive: %+v", rs)
	}
}

// The Job was deleted while it ran, and so was the backup it held: the wait
// names both.
func TestInitRestoreRetryWaitNamesTheDeletedBackup(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := replayFixture(t, noPreparation)
	pin := fetchGroup(t, c, "lion").Status.Restore.BackupRef
	backup := fetchBackup(t, c, pin.Name)
	backup.Finalizers = append(backup.Finalizers, v1beta1.MysqlBackupFinalizer)
	if err := c.Update(ctx, backup); err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{backup, job} {
		if err := c.Delete(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	seed.replayChannelErr = errors.New("connection refused")
	for pass := range 2 {
		rs, wait := stepInitRestore(t, r, c)
		if rs.Phase != v1beta1.BackupPhasePending || wait == 0 || !strings.HasPrefix(rs.Message, retryWaitsForSite) ||
			strings.Count(rs.Message, "MysqlBackup "+pin.Name+", which this restore has pinned, is being deleted") != 1 {
			t.Fatalf("pass %d: %+v, wait %v", pass, rs, wait)
		}
	}
}

// A writer that still holds an attempt's failure does not put it back over
// what came after it.
func TestInitRestoreLateFailureKeepsTheNextAttempt(t *testing.T) {
	r, c, _, job := replayFixture(t, noPreparation)
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	late := fetchGroup(t, c, "lion")
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	next, _ := stepInitRestore(t, r, c)
	if next.Phase != v1beta1.BackupPhaseRunning || next.JobUID == string(job.UID) {
		t.Fatalf("the retry: %+v", next)
	}
	amended := late.Status.Restore.DeepCopy()
	amended.Message += ". late"
	if r.setRestoreStatus(context.Background(), late, amended) {
		t.Fatal("a late failure was stored")
	}
	if got := fetchGroup(t, c, "lion").Status.Restore; !equality.Semantic.DeepEqual(got, next) {
		t.Fatalf("status.restore = %+v, was %+v", got, next)
	}
}

// A whole reconcile tries the cleanup once, whether it was the failure's or is
// the retry's, and says so in the log and the status.
func TestInitRestoreRetryCleansUpOncePerReconcile(t *testing.T) {
	r, c, seed, job := replayFixture(t, noPreparation)
	setReplayChannel(seed, func(context.Context) error { return errors.New("access denied") })
	endRestoreJob(t, c, job, batchv1.JobFailed)
	var logs bytes.Buffer
	ctx := log.IntoContext(context.Background(), logr.FromSlogHandler(slog.NewTextHandler(&logs, nil)))
	nn := types.NamespacedName{Namespace: "ns", Name: "lion"}
	pass := func(when string, attempts int, phase v1beta1.BackupPhase, uid string) {
		t.Helper()
		_, before, _ := replayChannelState(seed)
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
			t.Fatal(err)
		}
		_, after, _ := replayChannelState(seed)
		if rs := fetchGroup(t, c, "lion").Status.Restore; after-before != attempts || rs.Phase != phase || rs.JobUID != uid {
			t.Fatalf("%s: %d attempts, want %d; restore = %+v, want %s", when, after-before, attempts, rs, phase)
		}
	}
	pass("the failure", 1, v1beta1.BackupPhaseFailed, string(job.UID))
	retryCleanup(r, fetchGroup(t, c, "lion"))
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	const waits = "the retry waits until the previous restore's target is clean"
	for i, when := range []string{"the Job is deleted", "again"} {
		pass(when, 1, v1beta1.BackupPhaseFailed, string(job.UID))
		if n := strings.Count(logs.String(), waits); n != 1 {
			t.Fatalf("pass %d: %d lines %q, want one", i, n, waits)
		}
	}
	r = restartedGroupReconciler(c)
	_, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
	seed = mocks["iad"]
	setReplayChannel(seed, func(context.Context) error { return errors.New("access denied") })
	pass("after an operator restart", 1, v1beta1.BackupPhaseFailed, string(job.UID))
	setReplayChannel(seed, nil)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn}); err != nil {
		t.Fatal(err)
	}
	retried, exists := restoreJobExists(t, c, job.Name)
	if rs := fetchGroup(t, c, "lion").Status.Restore; !exists || retried.UID == job.UID || rs.Phase != v1beta1.BackupPhaseRunning || rs.JobUID != string(retried.UID) {
		t.Fatalf("the retry: Job %v, restore = %+v", exists, rs)
	}
	pass("the retry runs", 0, v1beta1.BackupPhaseRunning, string(retried.UID))
}

// restoreWrites fails the writes of status.restore that fail accepts, as an
// operator that stops before them would, and the Job creates that lose does,
// after they took effect.
func restoreWrites(c client.Client, fail func(*v1beta1.RestoreStatus) bool, lose func() bool) client.Client {
	return interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if fg, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && fg.Status.Restore != nil && fail(fg.Status.Restore) {
				return errors.New("the operator is gone")
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			err := c.Create(ctx, obj, opts...)
			if _, ok := obj.(*batchv1.Job); ok && err == nil && lose() {
				return errors.New("i/o timeout")
			}
			return err
		},
	})
}

// refuseArchive makes the archive unusable for a new Job.
func refuseArchive(t *testing.T, c client.Client) {
	t.Helper()
	fg := fetchGroup(t, c, "lion")
	for i := range fg.Status.PITRArchiveBindings {
		b := &fg.Status.PITRArchiveBindings[i]
		b.State, b.Reason = v1beta1.PITRArchiveBindingRefused, v1beta1.PITRArchiveBindingReasonKeyMismatch
	}
	if err := c.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
}

// Wherever the operator stops around the creation of a restore Job, the server
// it may have loaded is on record, and is cleaned before the next attempt.
func TestInitRestoreJobCreationCrashPoints(t *testing.T) {
	ctx := context.Background()
	const uuid = "server-a"
	never := func(*v1beta1.RestoreStatus) bool { return false }
	planned := func(rs *v1beta1.RestoreStatus) bool {
		return rs.Phase == v1beta1.BackupPhasePending && rs.JobName != ""
	}
	running := func(rs *v1beta1.RestoreStatus) bool { return rs.JobUID != "" }
	for _, tc := range []struct {
		name    string
		fail    func(*v1beta1.RestoreStatus) bool
		lose    bool // the answer to the create is lost
		noJob   bool // the first operator creates none
		observe bool // the next operator sees the Job while it runs
		deleted bool // the Job is deleted, its channel stays
	}{
		{name: "record not written, so no Job is created", fail: planned, noJob: true},
		{name: "Job created, UID not recorded: repaired from the running Job", fail: running, observe: true},
		{name: "Job created, UID not recorded: repaired, then the Job is deleted", fail: running, observe: true, deleted: true},
		{name: "Job created, UID not recorded, Job deleted unseen", fail: running, deleted: true},
		{name: "Job created, create answer lost, UID not recorded, Job deleted unseen", fail: running, lose: true, deleted: true},
		{name: "Job created, create answer lost: repaired from the running Job", fail: never, lose: true, observe: true},
		{name: "UID recorded, Job deleted unseen", fail: never, deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The fixture's Job makes the archive binding; the case starts
			// from the group before any attempt.
			r, c, _, job := replayFixture(t, noPreparation)
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
			fg := fetchGroup(t, c, "lion")
			fg.Status.Restore = nil
			if err := c.Status().Update(ctx, fg); err != nil {
				t.Fatal(err)
			}
			operator := func(c client.Client) *mockMySQL {
				r = restartedGroupReconciler(c)
				tm, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
				seed := mocks["iad"]
				tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return uuid, nil }}
				return seed
			}
			operator(restoreWrites(c, tc.fail, func() bool { return tc.lose }))
			_, err := r.reconcileRestoreJob(ctx, fetchGroup(t, c, "lion"))
			if (err != nil) != tc.lose {
				t.Fatal(err)
			}
			job, exists := restoreJobExists(t, c, job.Name)
			if exists == tc.noJob {
				t.Fatalf("Job exists: %v", exists)
			}
			rs := fetchGroup(t, c, "lion").Status.Restore
			if !tc.noJob && (rs.JobName != job.Name || rs.TargetSite != "iad" || rs.TargetServerUUID != uuid) {
				t.Fatalf("the record beside the Job: %+v", rs)
			}

			seed := operator(c)
			if tc.observe {
				rs, _ = stepInitRestore(t, r, c)
				if rs.Phase != v1beta1.BackupPhaseRunning || rs.JobUID != string(job.UID) || rs.TargetServerUUID != uuid || rs.StartTime == nil {
					t.Fatalf("the record was not repaired: %+v", rs)
				}
			}
			if !tc.deleted {
				rs, _ = stepInitRestore(t, r, c)
				now, exists := restoreJobExists(t, c, restoreJobName("lion", "iad"))
				if !exists || rs.Phase != v1beta1.BackupPhaseRunning || rs.JobUID != string(now.UID) || job != nil && now.UID != job.UID {
					t.Fatalf("restore = %+v, Job %+v", rs, now)
				}
				return
			}
			setReplayChannel(seed, nil)
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
			refuseArchive(t, c)
			rs, _ = stepInitRestore(t, r, c)
			if present, removals, beside := replayChannelState(seed); present || beside || removals != 1 || seed.replayChannelServer != uuid {
				t.Fatalf("channel %v, %d removals on %q; restore = %+v", present, removals, seed.replayChannelServer, rs)
			}
			if _, exists := restoreJobExists(t, c, job.Name); exists || rs.Phase != v1beta1.BackupPhasePending || !strings.Contains(rs.Message, string(v1beta1.PITRArchiveBindingReasonKeyMismatch)) {
				t.Fatalf("Job exists %v, restore = %+v", exists, rs)
			}
		})
	}
}

// A Job that is not the group's, and an answer of the cache that is behind,
// repair nothing.
func TestInitRestoreRecordIsRepairedFromTheGroupsJobOnly(t *testing.T) {
	ctx := context.Background()
	r, c, _, job := replayFixture(t, noPreparation)
	recorded := fetchGroup(t, c, "lion").Status.Restore
	behind := fetchGroup(t, c, "lion")
	behind.Status.Restore.JobUID = ""
	if _, err := r.reconcileRestoreJob(ctx, behind); err != nil {
		t.Fatal(err)
	}
	fg := fetchGroup(t, c, "lion")
	if !equality.Semantic.DeepEqual(fg.Status.Restore, recorded) {
		t.Fatalf("status.restore = %+v, was %+v", fg.Status.Restore, recorded)
	}
	fg.Status.Restore.JobUID = "earlier"
	if err := c.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	job.OwnerReferences = nil
	if err := c.Update(ctx, job); err != nil {
		t.Fatal(err)
	}
	if rs, _ := stepInitRestore(t, r, c); rs.JobUID != "earlier" {
		t.Fatalf("repaired from a foreign Job: %+v", rs)
	}
}

// The look that finds no channel is asked of the recorded server. Another
// server's answer is no answer, and the recorded one is not clean.
func TestReplayChannelLookIsForTheRecordedServer(t *testing.T) {
	r, c, seed, job := replayFixture(t, func(tm *TopologyManager, seed *mockMySQL) {
		tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return "server-a", nil }}
	})
	endRestoreJob(t, c, job, batchv1.JobFailed)
	seed.replayChannelErr = fmt.Errorf("%w: server_uuid server-b, not server-a", mysql.ErrReplayChannelOtherServer)
	stepInitRestore(t, r, c)
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	before := len(seed.settingsWanted)
	rs, wait := stepInitRestore(t, r, c)
	if _, exists := restoreJobExists(t, c, job.Name); exists || wait == 0 || rs.Phase != v1beta1.BackupPhaseFailed || seed.replayChannelAsked != "server-a" || len(seed.settingsWanted) != before {
		t.Fatalf("Job exists %v, wait %v, asked %q, settings put back %d times more; restore = %+v", exists, wait, seed.replayChannelAsked, len(seed.settingsWanted)-before, rs)
	}
	seed.replayChannelErr = nil
	if rs, _ := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning {
		t.Fatalf("restore = %+v", rs)
	}
}

// Nothing is left to clean on another server, and the retry goes on there.
func TestInitRestoreRetryLeavesAnotherServerAlone(t *testing.T) {
	var server atomic.Value
	server.Store("server-a")
	r, c, seed, job := replayFixture(t, func(tm *TopologyManager, seed *mockMySQL) {
		tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return server.Load().(string), nil }}
	})
	setReplayChannel(seed, func(context.Context) error { return mysql.ErrReplayChannelOtherServer })
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if seed.replayChannelServer != "server-a" {
		t.Fatalf("the removal was for server %q", seed.replayChannelServer)
	}
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	server.Store("server-b")
	setReplayChannel(seed, nil)
	seed.mu.Lock()
	seed.replayChannel, seed.replayChannelRemovals = false, 0
	seed.mu.Unlock()
	rs, _ := stepInitRestore(t, r, c)
	if _, removals, _ := replayChannelState(seed); removals != 0 || rs.Phase != v1beta1.BackupPhaseRunning || rs.TargetServerUUID != "server-b" {
		t.Fatalf("%d removals, restore = %+v", removals, rs)
	}
	// Each Job, with pointInTime or without, checks which server it reaches.
	retried, _ := restoreJobExists(t, c, job.Name)
	for uuid, job := range map[string]*batchv1.Job{"server-a": job, "server-b": retried} {
		if got := envMap(job.Spec.Template.Spec.Containers[0].Env)["BLOODRAVEN_RESTORE_TARGET_SERVER_UUID"]; got != uuid {
			t.Fatalf("the Job for %s was told %q", uuid, got)
		}
	}
}

// Without pointInTime no Job ever makes the channel, so nothing asks for it,
// and the account needs no privilege for that.
func TestRestoreWithoutPointInTimeNeverReadsTheReplayChannel(t *testing.T) {
	r, c, seed, job := initSettingsFixtureWith(t, func(_ *TopologyManager, seed *mockMySQL) {
		seed.replayChannel, seed.replayChannelErr = true, &mysqldriver.MySQLError{Number: 1227}
	})
	endRestoreJob(t, c, job, batchv1.JobComplete)
	rs, _ := stepInitRestore(t, r, c)
	if _, removals, _ := replayChannelState(seed); removals != 0 || rs.Phase != v1beta1.BackupPhaseSucceeded {
		t.Fatalf("%d removals, restore = %+v", removals, rs)
	}
}

func TestReplayChannelReasonNamesThePrivilege(t *testing.T) {
	refused := func(n uint16) error { return &mysqldriver.MySQLError{Number: n, Message: "denied"} }
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("%w: %w", mysql.ErrRestoreSettingsUnread, refused(1227)), reasonNoReplicationClient},
		{fmt.Errorf("%w: %w", mysql.ErrRestoreSettingsUnread, refused(1142)), reasonNoReplicationClient},
		{fmt.Errorf("%w: %w", mysql.ErrRestoreSettingsUnread, refused(1040)), reasonNoAnswer},
		// STOP REPLICA needs another privilege.
		{refused(1227), reasonReplayChannel},
	} {
		if got := replayChannelReason(tc.err); got != tc.want {
			t.Errorf("%v: %q, want %q", tc.err, got, tc.want)
		}
	}

	r, c, _, job := replayFixture(t, noPreparation)
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	r = restartedGroupReconciler(c)
	_, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
	seed := mocks["iad"]
	seed.replayChannelErr = refused(1227)
	if rs, _ := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseFailed || !strings.Contains(rs.Message, "REPLICATION CLIENT") {
		t.Fatalf("restore = %+v", rs)
	}
}

// retryCleanup makes the cleanup due again.
func retryCleanup(r *MysqlFailoverGroupReconciler, fg *v1beta1.MysqlFailoverGroup) {
	r.initRestoreCleanupMu.Lock()
	defer r.initRestoreCleanupMu.Unlock()
	c := r.initRestoreCleanups[client.ObjectKeyFromObject(fg)]
	c.tried = time.Now().Add(-restoreSettingsRetry)
	r.initRestoreCleanups[client.ObjectKeyFromObject(fg)] = c
}

// After a failure the operator goes on until the target is clean, also after
// a restart. The recorded failure stays as it is, and nothing but the log
// tells about it.
func TestFailedInitRestoreIsCleanedUpUntilConfirmed(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := replayFixture(t, noPreparation)
	setReplayChannel(seed, func(context.Context) error { return errors.New("access denied") })
	endRestoreJob(t, c, job, batchv1.JobFailed)
	failed, _ := stepInitRestore(t, r, c)
	if failed.Phase != v1beta1.BackupPhaseFailed {
		t.Fatalf("restore = %+v", failed)
	}
	events := r.Recorder.(*record.FakeRecorder).Events
	for len(events) > 0 {
		<-events
	}
	fg := fetchGroup(t, c, "lion")
	for i := range 3 {
		if wait := r.cleanUpFailedInitRestore(ctx, fg); wait <= 0 || wait > restoreSettingsRetry {
			t.Fatalf("attempt %d: wait %v", i, wait)
		}
		if _, removals, _ := replayChannelState(seed); removals != i+1 {
			t.Fatalf("%d attempts, want %d: one every %v", removals, i+1, restoreSettingsRetry)
		}
		retryCleanup(r, fg)
	}

	// The operator restarts while the channel is still there.
	restarted := restartedGroupReconciler(c)
	_, mocks := withFenceRunner(restarted, c, fg)
	setReplayChannel(mocks["iad"], nil)
	if wait := restarted.cleanUpFailedInitRestore(ctx, fg); wait != 0 {
		t.Fatalf("wait %v after the cleanup", wait)
	}
	if present, _, beside := replayChannelState(mocks["iad"]); present || beside || len(mocks["iad"].settingsWanted) != 1 {
		t.Fatalf("channel %v, settings put back beside it %v, ensured %d times", present, beside, len(mocks["iad"].settingsWanted))
	}
	setReplayChannel(mocks["iad"], nil)
	if wait := restarted.cleanUpFailedInitRestore(ctx, fg); wait != 0 || len(mocks["iad"].settingsWanted) != 1 {
		t.Fatalf("a confirmed cleanup ran again (wait %v)", wait)
	}
	if got := fetchGroup(t, c, "lion").Status.Restore; got.Phase != failed.Phase || got.Message != failed.Message || got.Reason != failed.Reason || !got.CompletionTime.Equal(failed.CompletionTime) {
		t.Fatalf("the recorded failure changed: %+v, was %+v", got, failed)
	}
	if len(events)+len(restarted.Recorder.(*record.FakeRecorder).Events) != 0 {
		t.Fatal("the cleanup raised an Event")
	}
}

// While a pod of the restore may still run, a removal would not last.
func TestFailedInitRestoreCleanupWaitsForThePods(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := replayFixture(t, noPreparation)
	setReplayChannel(seed, nil)
	pod := jobPodFor(job, "restore-pod", corev1.PodRunning, job.Labels)
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if _, removals, _ := replayChannelState(seed); removals != 0 || len(seed.settingsWanted) != 1 {
		t.Fatalf("beside a running pod: %d removals, settings ensured %d times", removals, len(seed.settingsWanted))
	}
	pod.Status.Phase = corev1.PodFailed
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	fg := fetchGroup(t, c, "lion")
	retryCleanup(r, fg)
	if wait := r.cleanUpFailedInitRestore(ctx, fg); wait != 0 {
		t.Fatalf("wait %v", wait)
	}
	if present, _, beside := replayChannelState(seed); present || beside || len(seed.settingsWanted) != 2 {
		t.Fatalf("channel %v, settings put back beside it %v, ensured %d times", present, beside, len(seed.settingsWanted))
	}
}

func TestFailedInitRestoreCleanupLeavesAnotherServerAlone(t *testing.T) {
	var server atomic.Value
	server.Store("server-a")
	r, c, seed, job := replayFixture(t, func(tm *TopologyManager, seed *mockMySQL) {
		tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return server.Load().(string), nil }}
	})
	setReplayChannel(seed, nil)
	server.Store("server-b")
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	fg := fetchGroup(t, c, "lion")
	if wait := r.cleanUpFailedInitRestore(context.Background(), fg); wait != 0 {
		t.Fatalf("wait %v, want the cleanup to end", wait)
	}
	if _, removals, _ := replayChannelState(seed); removals != 0 || len(seed.settingsWanted) != 1 {
		t.Fatalf("%d removals, settings ensured %d times on another server", removals, len(seed.settingsWanted))
	}
}

// The cleanup of a failed restore only brings the next pass forward: what
// follows in the pass runs, however long the removal takes.
func TestFailedInitRestoreCleanupHoldsNothingUp(t *testing.T) {
	ctx := context.Background()
	fg := fgInitFromMysqlBackup()
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret())
	key := client.ObjectKeyFromObject(fg)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	live := fetchGroup(t, c, fg.Name)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "restore", Namespace: fg.Namespace, UID: "job"},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}}}
	if err := c.Create(ctx, job); err != nil {
		t.Fatal(err)
	}
	live.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{StopTime: stopAt(outcomeStop)}
	if err := c.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	live.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseFailed, JobName: "restore", JobUID: "job", TargetSite: "iad", CompletionTime: ptrTime(time.Now())}
	if err := c.Status().Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "mysql-lion-pdx-0", Namespace: fg.Namespace, Labels: map[string]string{
		labelAppName: "mysql", labelInstance: fg.Name, v1beta1.FailoverGroupLabel: fg.Name, v1beta1.SiteLabel: "pdx", labelManagedBy: managerName, v1beta1.RoleLabel: "primary"}}}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	tm, mocks := withFenceRunner(r, c, live)
	setReplayChannel(mocks["iad"], func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	if err != nil || res.RequeueAfter <= 0 || res.RequeueAfter > restoreSettingsRetry {
		t.Fatalf("result %+v, err %v, want a pass within %v", res, err, restoreSettingsRetry)
	}
	if _, removals, _ := replayChannelState(mocks["iad"]); removals != 1 {
		t.Fatalf("%d removals", removals)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
		t.Fatal(err)
	}
	if pod.Labels[v1beta1.RoleLabel] == "primary" {
		t.Fatal("the pass ended before the pod labels were synced")
	}
	tm.abortRestoreWork()
	tm.joinWork()
}

// One removal runs at a time, it outlives the reconcile that asked for it,
// and a retired manager neither starts one nor waits for one.
func TestEnsureReplayChannelRemoved(t *testing.T) {
	ctx := context.Background()
	fg := fgInitFromMysqlBackup()
	never := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	const grace = 20 * time.Millisecond

	t.Run("absent", func(t *testing.T) {
		tm, mocks := fenceTopologyManager(fg)
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); err != nil {
			t.Fatal(err)
		}
		if _, removals, _ := replayChannelState(mocks["iad"]); removals != 0 {
			t.Fatal("a server without the channel was changed")
		}
	})
	t.Run("unreadable and busy", func(t *testing.T) {
		tm, mocks := fenceTopologyManager(fg)
		mocks["iad"].replayChannelErr = errors.New("connection refused")
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); err == nil || !errors.Is(err, mysql.ErrRestoreSettingsUnread) {
			t.Fatalf("err = %v", err)
		}
		mocks["iad"].replayChannelErr = mysql.ErrReplayChannelBusy
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); !errors.Is(err, errReplayChannelRemoving) {
			t.Fatalf("err = %v", err)
		}
		if _, removals, _ := replayChannelState(mocks["iad"]); removals != 0 {
			t.Fatal("removed beside another session")
		}
	})
	t.Run("a slow one", func(t *testing.T) {
		tm, mocks := fenceTopologyManager(fg)
		release := make(chan struct{})
		setReplayChannel(mocks["iad"], func(context.Context) error { <-release; return nil })
		for range 3 {
			if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); !errors.Is(err, errReplayChannelRemoving) {
				t.Fatalf("err = %v", err)
			}
			// The STOP may read as done while the RESET is still to come.
			mocks["iad"].mu.Lock()
			mocks["iad"].replayChannel = false
			mocks["iad"].mu.Unlock()
		}
		close(release)
		tm.joinWork()
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); err != nil {
			t.Fatal(err)
		}
		if _, removals, _ := replayChannelState(mocks["iad"]); removals != 1 {
			t.Fatalf("%d removals, want 1", removals)
		}
	})
	t.Run("one that fails late", func(t *testing.T) {
		tm, mocks := fenceTopologyManager(fg)
		release := make(chan struct{})
		setReplayChannel(mocks["iad"], func(context.Context) error { <-release; return errors.New("access denied") })
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); !errors.Is(err, errReplayChannelRemoving) {
			t.Fatalf("err = %v", err)
		}
		close(release)
		tm.joinWork()
		setReplayChannel(mocks["iad"], func(context.Context) error { return mysql.ErrReplayChannelBusy })
		for range 2 {
			if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); err == nil || restoreWorkRunning(err) || replayChannelReason(err) != reasonReplayChannel {
				t.Fatalf("err = %v, want the failure until a removal succeeds", err)
			}
		}
		setReplayChannel(mocks["iad"], nil)
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); err != nil {
			t.Fatal(err)
		}
		setReplayChannel(mocks["iad"], func(context.Context) error { return mysql.ErrReplayChannelBusy })
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); !errors.Is(err, errReplayChannelRemoving) {
			t.Fatalf("err = %v, want the failure forgotten", err)
		}
	})
	t.Run("a cancelled reconcile leaves it running", func(t *testing.T) {
		tm, mocks := fenceTopologyManager(fg)
		release := make(chan struct{})
		setReplayChannel(mocks["iad"], func(ctx context.Context) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		short, cancel := context.WithTimeout(ctx, grace)
		defer cancel()
		if err := tm.EnsureReplayChannelRemoved(short, "iad", "", time.Minute); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
		close(release)
		tm.joinWork()
		if present, _, _ := replayChannelState(mocks["iad"]); present {
			t.Fatal("the removal ended with the reconcile")
		}
	})
	t.Run("a retired manager", func(t *testing.T) {
		tm, mocks := fenceTopologyManager(fg)
		setReplayChannel(mocks["iad"], never)
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); !errors.Is(err, errReplayChannelRemoving) {
			t.Fatalf("err = %v", err)
		}
		tm.retire()
		tm.abortRestoreWork()
		tm.joinWork()
		if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", grace); err == nil || errors.Is(err, errReplayChannelRemoving) {
			t.Fatalf("err = %v, want a refusal", err)
		}
		if _, removals, _ := replayChannelState(mocks["iad"]); removals != 1 {
			t.Fatalf("%d removals, want 1", removals)
		}
	})
}

// channelsMockMySQL is a mockMySQL whose SHOW REPLICA STATUS tells about the
// replay channel, as the production checker's does.
type channelsMockMySQL struct {
	*mockMySQL
	reads int
}

func (m *channelsMockMySQL) ShowReplicationChannels(ctx context.Context) (*mysql.ReplicaStatus, bool, error) {
	m.reads++
	if m.replayChannelErr != nil {
		return nil, false, m.replayChannelErr
	}
	rs, err := m.ShowReplicaStatus(ctx)
	return rs, m.replayChannel, err
}

func (m *channelsMockMySQL) ReplayChannelPresent(context.Context, string) (bool, error) {
	panic("the poll asks the server again")
}

// Status reads skip the channel, so one Event tells about an orphan, from
// the read the poll does anyway. A restore in flight owns the channel.
func TestReplayChannelOrphanEvent(t *testing.T) {
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	peer := &channelsMockMySQL{mockMySQL: &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true}}}
	tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{&mockMySQL{}, peer}, NewFailoverController(testLogger()), nil, nil,
		BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger(), clk)
	rec := record.NewFakeRecorder(20)
	tm.SetAttemptEvents(rec, &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Name: "lion", Namespace: "ns"}})
	for range 3 {
		tm.Poll(context.Background())
	}
	poll := func(want int, why string) {
		t.Helper()
		reads := peer.reads
		tm.Poll(context.Background())
		if got := drainEventsMatching(rec, v1beta1.EventRestoreReplayChannelOrphaned); got != want || peer.reads != reads+1 {
			t.Fatalf("%s: %d Events, want %d, from %d reads", why, got, want, peer.reads-reads)
		}
	}
	poll(0, "no channel")
	peer.replayChannel = true
	tm.SetAutoBootstrapSuppressed(true)
	poll(0, "during a restore")
	tm.SetAutoBootstrapSuppressed(false)
	poll(1, "an orphan")
	poll(0, "the same orphan")
	peer.replayChannelErr = &mysqldriver.MySQLError{Number: 1040}
	poll(0, "unreadable")
	peer.replayChannelErr = nil
	poll(0, "readable again")
	peer.replayChannel = false
	poll(0, "gone")
	peer.replayChannel = true
	poll(1, "another orphan")
	if _, removals, _ := replayChannelState(peer.mockMySQL); removals != 0 {
		t.Fatal("the poll removed a channel")
	}
}

// Only an initFromBackup restore with pointInTime may replay in parallel.
func TestRestoreJobOffersParallelReplay(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	initFrom := func(mutate func(*v1beta1.MysqlFailoverGroup)) *batchv1.Job {
		t.Helper()
		fg := fgInitFromMysqlBackup()
		fg.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{StopTime: stopAt(outcomeStop), ArchiveProfileName: addSourceArchiveProfile(fg)}
		mutate(fg)
		r, _ := newReconciler(fg, succeededSeedBackup())
		job, err := r.buildRestoreJob(context.Background(), fg, "iad", "creds")
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	parts := func(job *batchv1.Job) (download *corev1.Container, main corev1.Container, tools *corev1.Volume) {
		pod := job.Spec.Template.Spec
		for i := range pod.InitContainers {
			if pod.InitContainers[i].Name == restorePITRInitContainerName {
				download = &pod.InitContainers[i]
			}
		}
		for i := range pod.Volumes {
			if pod.Volumes[i].Name == pitrToolsVolumeName {
				tools = &pod.Volumes[i]
			}
		}
		return download, pod.Containers[0], tools
	}
	toolsMount := func(c corev1.Container) *corev1.VolumeMount {
		for i := range c.VolumeMounts {
			if c.VolumeMounts[i].Name == pitrToolsVolumeName {
				return &c.VolumeMounts[i]
			}
		}
		return nil
	}
	none := func(name string, job *batchv1.Job, mode string) {
		t.Helper()
		download, main, tools := parts(job)
		env := envMap(main.Env)
		if env["BLOODRAVEN_PITR_REPLAY_MODE"] != mode || env["BLOODRAVEN_PITR_REPLAY_TOOL"] != "" || tools != nil || len(main.Ports) != 0 || toolsMount(main) != nil ||
			download != nil && envMap(download.Env)["BLOODRAVEN_PITR_REPLAY_TOOL_DIR"] != "" {
			t.Errorf("%s: mode %q, tools %v, ports %v, want mode %q and nothing else", name, env["BLOODRAVEN_PITR_REPLAY_MODE"], tools, main.Ports, mode)
		}
	}

	t.Run("offered", func(t *testing.T) {
		job := initFrom(func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Annotations = map[string]string{v1beta1.PITRReplayModeAnnotation: "fast"}
			fg.Spec.Sites[0].ServerID, fg.Spec.Sites[1].ServerID = 4294967294, 102
		})
		download, main, tools := parts(job)
		if tools == nil || tools.EmptyDir == nil {
			t.Fatalf("tools volume = %+v", tools)
		}
		if m := toolsMount(*download); m == nil || m.ReadOnly || m.MountPath != "/pitr-tools" || envMap(download.Env)["BLOODRAVEN_PITR_REPLAY_TOOL_DIR"] != "/pitr-tools" {
			t.Fatalf("pitr-download mounts %+v", m)
		}
		if m := toolsMount(main); m == nil || !m.ReadOnly || m.MountPath != "/pitr-tools" {
			t.Fatalf("main mounts %+v", m)
		}
		env := envMap(main.Env)
		for name, want := range map[string]string{
			"BLOODRAVEN_PITR_REPLAY_MODE":      "parallel",
			"BLOODRAVEN_PITR_REPLAY_TOOL":      "/pitr-tools/bloodraven",
			"BLOODRAVEN_PITR_REPLAY_PORT":      "3307",
			"BLOODRAVEN_PITR_AVOID_SERVER_IDS": "4294967294,102",
			"BLOODRAVEN_PITR_REPLAY_SOURCE_CA": "",
			"BLOODRAVEN_PITR_REPLAY_TLS_CERT":  "",
			"BLOODRAVEN_PITR_REPLAY_TLS_KEY":   "",
			"BLOODRAVEN_TERMINATION_MESSAGE_LIMIT": envMap(initFrom(func(fg *v1beta1.MysqlFailoverGroup) {
				fg.Annotations = map[string]string{v1beta1.PITRReplayModeAnnotation: "serial"}
			}).Spec.Template.Spec.Containers[0].Env)["BLOODRAVEN_TERMINATION_MESSAGE_LIMIT"],
		} {
			if env[name] != want {
				t.Errorf("%s = %q, want %q", name, env[name], want)
			}
		}
		i := slices.IndexFunc(main.Env, func(e corev1.EnvVar) bool { return e.Name == "POD_IP" })
		if i < 0 || main.Env[i].ValueFrom == nil || main.Env[i].ValueFrom.FieldRef.FieldPath != "status.podIP" {
			t.Error("POD_IP is not the pod's address")
		}
		if len(main.Ports) != 1 || main.Ports[0].ContainerPort != 3307 {
			t.Errorf("ports = %+v", main.Ports)
		}
	})
	t.Run("with TLS", func(t *testing.T) {
		job := initFrom(func(fg *v1beta1.MysqlFailoverGroup) { fg.Spec.TLS = &v1beta1.TLSSpec{SecretName: "lion-tls"} })
		_, main, _ := parts(job)
		env := envMap(main.Env)
		for name, want := range map[string]string{
			"BLOODRAVEN_PITR_REPLAY_SOURCE_CA": "/etc/mysql/tls/ca.crt",
			"BLOODRAVEN_PITR_REPLAY_TLS_CERT":  "/etc/mysql/tls/tls.crt",
			"BLOODRAVEN_PITR_REPLAY_TLS_KEY":   "/etc/mysql/tls/tls.key",
		} {
			if env[name] != want {
				t.Errorf("%s = %q, want %q", name, env[name], want)
			}
		}
	})
	none("the annotation", initFrom(func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Annotations = map[string]string{v1beta1.PITRReplayModeAnnotation: "serial"}
	}), "serial")
	none("no pointInTime", initFrom(func(fg *v1beta1.MysqlFailoverGroup) { fg.Spec.InitFromBackup.PointInTime = nil }), "")

	inPlace := fgInPlaceRestore("")
	r, _ := newReconciler(inPlace, succeededSeedBackup())
	job, err := r.buildInPlaceRestoreJob(context.Background(), inPlace, "iad", "creds", true, "")
	if err != nil {
		t.Fatal(err)
	}
	none("restoreInPlace", job, "")
}

func TestReplayRelayBudget(t *testing.T) {
	fg := fgInitFromMysqlBackup()
	for size, want := range map[string]int64{"1Gi": 256 << 20, "10Gi": 512 << 20, "500Gi": 1 << 30, "junk": 256 << 20} {
		fg.Spec.Sites[0].Storage.Size = v1beta1.StorageQuantity(size)
		if got := replayRelayBudget(fg, fg.Spec.Sites[0].Name); got != want {
			t.Errorf("%s: %d, want %d", size, got, want)
		}
	}
}

// The cleanup also undoes the redo log capacity the Job raised, once and on
// the server it loaded only. A failure of that holds nothing up, and the log
// claims no more than what was put back.
func TestFailedInitRestoreCleanupResetsRedoCapacity(t *testing.T) {
	const (
		clean    = "the failed restore's target is clean: no replay channel, and the MySQL settings are back"
		capacity = "the failed restore's target is clean, but the redo log capacity it raised is not back"
		gone     = "nothing to clean up after the failed restore"
	)
	const raised = uint64(1 << 30)
	for _, tc := range []struct {
		name    string
		err     error
		server  string
		noJob   bool
		channel bool // it cannot be removed
		resets  []uint64
		says    string // "" while the cleanup goes on
	}{
		{name: "reset", server: "server-a", resets: []uint64{raised}, says: clean},
		{name: "the Job is gone", server: "server-a", noJob: true, resets: []uint64{raised}, says: clean},
		{name: "refused", server: "server-a", err: errors.New("access denied"), resets: []uint64{raised}, says: capacity},
		{name: "another server", server: "server-b", says: gone},
		{name: "beside the channel", server: "server-a", channel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var server atomic.Value
			server.Store("server-a")
			r, c, seed, job := replayFixture(t, func(tm *TopologyManager, seed *mockMySQL) {
				tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return server.Load().(string), nil }}
			})
			endRestoreJob(t, c, job, batchv1.JobFailed)
			fg := fetchGroup(t, c, "lion")
			fg.Status.Restore.Phase, fg.Status.Restore.CompletionTime = v1beta1.BackupPhaseFailed, ptrTime(time.Now())
			if tc.noJob {
				if err := c.Delete(context.Background(), job); err != nil {
					t.Fatal(err)
				}
			}
			if tc.channel {
				setReplayChannel(seed, func(context.Context) error { return errors.New("access denied") })
			}
			server.Store(tc.server)
			seed.redoCapacityResets, seed.redoCapacityErr = nil, tc.err
			events := r.Recorder.(*record.FakeRecorder).Events
			for len(events) > 0 {
				<-events
			}
			var logs bytes.Buffer
			ctx := log.IntoContext(context.Background(), logr.FromSlogHandler(slog.NewTextHandler(&logs, nil)))
			for i := range 2 {
				if wait := r.cleanUpFailedInitRestore(ctx, fg); (wait == 0) != (tc.says != "") {
					t.Fatalf("pass %d: wait %v\n%s", i, wait, logs.String())
				}
			}
			if !slices.Equal(seed.redoCapacityResets, tc.resets) {
				t.Errorf("undone from %d, want %d", seed.redoCapacityResets, tc.resets)
			}
			for _, line := range []string{clean, capacity, gone} {
				want := 0
				if line == tc.says {
					want = 1
				}
				if got := strings.Count(logs.String(), line); got != want {
					t.Errorf("%q is logged %d times, want %d:\n%s", line, got, want, logs.String())
				}
			}
			if len(events) != 0 {
				t.Errorf("the cleanup raised an Event: %s", <-events)
			}
		})
	}
}
