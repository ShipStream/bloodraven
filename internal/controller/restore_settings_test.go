package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

type mysqlConf = map[string]v1beta1.MysqlConfValue

func TestRestoreSettingsForSite(t *testing.T) {
	for _, tc := range []struct {
		name        string
		group, site mysqlConf
		sync        uint32
		flush       uint8
		localInfile bool
		redo        uint64
		redoSized   bool
		err         string
	}{
		{name: "the operator's own values", sync: 1, flush: 2},
		{name: "group values", group: mysqlConf{"sync_binlog": "0", "innodb-flush-log-at-trx-commit": "1"}, sync: 0, flush: 1},
		{name: "the site overrides the group", group: mysqlConf{"sync_binlog": "0"}, site: mysqlConf{"sync-binlog": "100"}, sync: 100, flush: 2},
		{name: "loose wins over plain", group: mysqlConf{"loose_sync_binlog": "7", "sync_binlog": "3"}, sync: 7, flush: 2},
		{name: "a suffix", group: mysqlConf{"sync_binlog": "1K"}, sync: 1024, flush: 2},
		{name: "sync_binlog is not a number", group: mysqlConf{"sync_binlog": "often"}, flush: 2, err: `sync-binlog="often"`},
		{name: "sync_binlog out of range", group: mysqlConf{"sync_binlog": "8G"}, flush: 2, err: `sync-binlog="8G"`},
		{name: "flush out of range", group: mysqlConf{"innodb_flush_log_at_trx_commit": "3"}, sync: 1, err: `innodb-flush-log-at-trx-commit="3"`},
		{name: "a configured redo capacity", group: mysqlConf{"innodb_redo_log_capacity": "8G"}, sync: 1, flush: 2, redo: 8 << 30, redoSized: true},
		{name: "a redo capacity MySQL does not take", group: mysqlConf{"innodb_redo_log_capacity": "8T"}, sync: 1, flush: 2, redoSized: true},
		{name: "the older redo options", group: mysqlConf{"innodb_log_file_size": "1G"}, sync: 1, flush: 2, redoSized: true},
		{name: "the older redo file count", site: mysqlConf{"loose_innodb_log_files_in_group": "4"}, sync: 1, flush: 2, redoSized: true},
		{name: "a dedicated server sizes its own redo log", group: mysqlConf{"innodb_dedicated_server": "ON"}, sync: 1, flush: 2, redoSized: true},
		{name: "not a dedicated server", group: mysqlConf{"innodb_dedicated_server": "OFF"}, sync: 1, flush: 2},
		{name: "local_infile on", group: mysqlConf{"local_infile": "ON"}, sync: 1, flush: 2, localInfile: true},
		{name: "local_infile without a value", group: mysqlConf{"local-infile": ""}, sync: 1, flush: 2, localInfile: true},
		{name: "local_infile off on the site", group: mysqlConf{"local_infile": "1"}, site: mysqlConf{"local_infile": "0"}, sync: 1, flush: 2},
		{name: "skip- sorts last", group: mysqlConf{"local_infile": "1", "skip_local_infile": ""}, sync: 1, flush: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := fgWithBackup()
			fg.Spec.MysqlConf, fg.Spec.Sites[1].MysqlConf = tc.group, tc.site
			got, err := restoreSettingsForSite(fg, "pdx")
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v, want it to name %s", err, tc.err)
				}
				if got.syncBinlog != nil && got.flushLogAtTrxCommit != nil {
					t.Fatal("the refused value was returned")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if *got.syncBinlog != tc.sync || *got.flushLogAtTrxCommit != tc.flush || got.localInfile != tc.localInfile ||
				got.redoLogCapacity != tc.redo || got.redoLogSized != tc.redoSized {
				t.Fatalf("settings = sync %d flush %d %+v", *got.syncBinlog, *got.flushLogAtTrxCommit, got)
			}
		})
	}
	if _, err := restoreSettingsForSite(fgWithBackup(), "nowhere"); err == nil {
		t.Fatal("no error for a site that is not in the spec")
	}
}

func TestRestoreRedoCapacity(t *testing.T) {
	for _, tc := range []struct {
		size     v1beta1.StorageQuantity
		observed string
		want     int64
	}{
		{size: "10Gi", want: 1 << 30},
		{size: "2Ti", want: 4 << 30},
		{size: "40Gi", want: 4 << 30},
		{size: "1Gi", want: 102 << 20},
		{size: "1000Mi", want: 0}, // exactly the server's default
		{size: "512Mi", want: 0},
		{size: "100Gi", observed: "10Gi", want: 1 << 30}, // an expansion that has not happened
		{size: "10Gi", observed: "100Gi", want: 1 << 30},
	} {
		fg := fgWithBackup()
		fg.Spec.Sites[0].Storage.Size = tc.size
		if tc.observed != "" {
			fg.Status.Storage = &v1beta1.StorageStatus{Sites: []v1beta1.SiteStorageStatus{{Name: "iad", Capacity: tc.observed}}}
		}
		if got := restoreRedoCapacity(fg, "iad"); got != tc.want {
			t.Errorf("volume %s (observed %q): %d, want %d", tc.size, tc.observed, got, tc.want)
		}
	}
}

// What each caller's Job is told to tune. A per-schema restore shares the
// server with live schemas and gets neither settings nor deferred indexes.
func TestRestoreJobSettingsPerCaller(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	const configured = `"configured":{"innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"DEFAULT","sync_binlog":"1"}}`
	off := false
	for _, tc := range []struct {
		name     string
		conf     mysqlConf
		load     *v1beta1.LoadOptions
		pitr     bool
		recreate bool
		inPlace  bool
		schema   string
		settings string // "" for none
		deferred any
	}{
		{name: "initFromBackup", settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":1073741824,"disableRedoLog":true,` + configured, deferred: "all"},
		{name: "initFromBackup with a replay", pitr: true, settings: `{"v":1,"relaxReplaySync":true,"redoCapacityBytes":1073741824,"disableRedoLog":true,` + configured, deferred: "all"},
		{name: "initFromBackup with its own values", pitr: true, conf: mysqlConf{"sync_binlog": "5", "innodb_flush_log_at_trx_commit": "1", "innodb_redo_log_capacity": "2G"},
			settings: `{"v":1,"relaxReplaySync":true,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"innodb_flush_log_at_trx_commit":"1","innodb_redo_log_capacity":"2147483648","sync_binlog":"5"}}`, deferred: "all"},
		{name: "a configured redo log", conf: mysqlConf{"innodb_redo_log_capacity": "2G"}, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"2147483648","sync_binlog":"1"}}`, deferred: "all"},
		{name: "Recreate may replace the seed's pod", recreate: true, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":1073741824,"disableRedoLog":false,` + configured, deferred: "all"},
		{name: "nothing to tune", recreate: true, conf: mysqlConf{"innodb_redo_log_capacity": "2G"}, deferred: "all"},
		{name: "a replay that syncs nothing already", pitr: true, conf: mysqlConf{"sync_binlog": "0", "innodb_redo_log_capacity": "2G"}, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"2147483648","sync_binlog":"0"}}`, deferred: "all"},
		{name: "a value that could not be put back", pitr: true, conf: mysqlConf{"sync_binlog": "often"}, deferred: "all"},
		{name: "loadIndexes false keeps the load's own default", load: &v1beta1.LoadOptions{LoadIndexes: &off}, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":1073741824,"disableRedoLog":true,` + configured},
		{name: "an explicit choice", load: &v1beta1.LoadOptions{DeferTableIndexes: v1beta1.DeferTableIndexesFulltext}, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":1073741824,"disableRedoLog":true,` + configured, deferred: "fulltext"},
		{name: "full-instance restoreInPlace", inPlace: true, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":1073741824,"disableRedoLog":false,` + configured, deferred: "all"},
		{name: "per-schema restoreInPlace", inPlace: true, schema: "orders"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var job *batchv1.Job
			var err error
			if tc.inPlace {
				fg := fgInPlaceRestore(tc.schema)
				fg.Spec.MysqlConf = tc.conf
				r, _ := newReconciler(fg, succeededSeedBackup())
				job, err = r.buildInPlaceRestoreJob(context.Background(), fg, "iad", "creds", tc.schema == "", tc.schema)
			} else {
				fg := fgInitFromMysqlBackup()
				fg.Spec.MysqlConf = tc.conf
				fg.Spec.InitFromBackup.LoadOptions = tc.load
				if tc.recreate {
					fg.Spec.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreate
				}
				if tc.pitr {
					fg.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{StopTime: stopAt(outcomeStop), ArchiveProfileName: addSourceArchiveProfile(fg)}
				}
				r, _ := newReconciler(fg, succeededSeedBackup())
				job, err = r.buildRestoreJob(context.Background(), fg, "iad", "creds")
			}
			if err != nil {
				t.Fatal(err)
			}
			env := envMap(job.Spec.Template.Spec.Containers[0].Env)
			got, present := env[restoreSettingsEnvName]
			if got != tc.settings || present != (tc.settings != "") || jobTunesServer(job) != present {
				t.Errorf("%s = %q (set: %v), want %q", restoreSettingsEnvName, got, present, tc.settings)
			}
			opts := map[string]any{}
			if err := json.Unmarshal([]byte(env["BLOODRAVEN_LOAD_OPTIONS"]), &opts); err != nil {
				t.Fatal(err)
			}
			if opts["deferTableIndexes"] != tc.deferred {
				t.Errorf("deferTableIndexes = %v, want %v", opts["deferTableIndexes"], tc.deferred)
			}
		})
	}
}

// initSettingsFixture is an initFromBackup group with a running manager,
// whose restore Job has been created.
func initSettingsFixture(t *testing.T) (*MysqlFailoverGroupReconciler, client.Client, *mockMySQL, *batchv1.Job) {
	t.Helper()
	r, c, jobName := initRestoreFixture(t, restoreHoldSeed())
	r.Recorder = record.NewFakeRecorder(50)
	_, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
	if _, err := r.reconcileRestoreJob(context.Background(), fetchGroup(t, c, "lion")); err != nil {
		t.Fatal(err)
	}
	job, ok := restoreJobExists(t, c, jobName)
	if !ok {
		t.Fatalf("no restore Job: %+v", fetchGroup(t, c, "lion").Status.Restore)
	}
	return r, c, mocks["iad"], job
}

func stepInitRestore(t *testing.T, r *MysqlFailoverGroupReconciler, c client.Client) (*v1beta1.RestoreStatus, time.Duration) {
	t.Helper()
	wait, err := r.reconcileRestoreJob(context.Background(), fetchGroup(t, c, "lion"))
	if err != nil {
		t.Fatal(err)
	}
	return fetchGroup(t, c, "lion").Status.Restore, wait
}

func wantBootstrapSettings(t *testing.T, got mysql.RestoreSettings) {
	t.Helper()
	if got.SyncBinlog == nil || *got.SyncBinlog != 1 || got.FlushLogAtTrxCommit == nil || *got.FlushLogAtTrxCommit != 2 ||
		got.LocalInfile == nil || *got.LocalInfile || got.ResetRedoLogCapacity != 4<<30 {
		t.Fatalf("settings asked for = %+v", got)
	}
}

// A bootstrap restore counts as Succeeded, which lets applications and
// clones in, only once its pods stopped and the settings read back.
func TestInitRestoreSucceedsOnlyWithSettingsBack(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := initSettingsFixture(t)
	if len(seed.settingsWanted) != 1 {
		t.Fatalf("settings ensured %d times before the Job was created, want once", len(seed.settingsWanted))
	}
	wantBootstrapSettings(t, seed.settingsWanted[0])

	pod := jobPodFor(job, "restore-pod", corev1.PodRunning, job.Labels)
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	endRestoreJob(t, c, job, batchv1.JobComplete)
	rs, wait := stepInitRestore(t, r, c)
	if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, "pods to stop") || len(seed.settingsWanted) != 1 {
		t.Fatalf("with the pod running: %+v, wait %v, ensured %d times", rs, wait, len(seed.settingsWanted))
	}

	pod.Status.Phase = corev1.PodSucceeded
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	seed.settingsErr = errors.New("sync_binlog=0 (want 1)")
	for range 3 {
		rs, wait = stepInitRestore(t, r, c)
		if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || rs.JobName != job.Name || !strings.Contains(rs.Message, "sync_binlog=0 (want 1)") ||
			!restoreInFlight(fetchGroup(t, c, "lion")) {
			t.Fatalf("with the settings still changed: %+v, wait %v", rs, wait)
		}
	}
	if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored); n != 1 {
		t.Fatalf("%d %s events, want one", n, v1beta1.EventRestoreSettingsNotRestored)
	}

	// The operator restarts, and has no manager for the group at first.
	runner := r.Runner
	r = restartedGroupReconciler(c)
	r.Runner = &TopologyManagerRunner{client: c, logger: testLogger()}
	if rs, wait = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 {
		t.Fatalf("without a manager: %+v, wait %v", rs, wait)
	}
	r.Runner = runner
	seed.settingsErr = nil
	if rs, wait = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseSucceeded || wait != 0 {
		t.Fatalf("with the settings back: %+v, wait %v", rs, wait)
	}
	wantBootstrapSettings(t, seed.settingsWanted[len(seed.settingsWanted)-1])
}

// A killed Job leaves its settings behind. The failure is recorded whether
// or not they can be put back, and the next Job waits for both the old pod
// and the settings.
func TestInitRestoreRetryPutsSettingsBackFirst(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := initSettingsFixture(t)
	pod := jobPodFor(job, "restore-pod", corev1.PodRunning, job.Labels)
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	endRestoreJob(t, c, job, batchv1.JobFailed)
	seed.settingsErr = errors.New("connection refused")
	rs, _ := stepInitRestore(t, r, c)
	if rs.Phase != v1beta1.BackupPhaseFailed || len(seed.settingsWanted) != 2 {
		t.Fatalf("after the failure: %+v, ensured %d times", rs, len(seed.settingsWanted))
	}
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	expectPending := func(why string) {
		t.Helper()
		rs, wait := stepInitRestore(t, r, c)
		if _, exists := restoreJobExists(t, c, job.Name); exists || rs.Phase != v1beta1.BackupPhasePending || wait == 0 || !strings.Contains(rs.Message, why) {
			t.Fatalf("restore = %+v, wait %v, Job exists: %v; want Pending: %s", rs, wait, exists, why)
		}
	}
	expectPending("earlier restore Job and its pods")
	pod.Status.Phase = corev1.PodFailed
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	expectPending("connection refused")
	seed.settingsErr = nil
	rs, _ = stepInitRestore(t, r, c)
	if _, exists := restoreJobExists(t, c, job.Name); !exists || rs.Phase != v1beta1.BackupPhaseRunning {
		t.Fatalf("the retry did not start: %+v", rs)
	}
	wantBootstrapSettings(t, seed.settingsWanted[len(seed.settingsWanted)-1])
}

// A Job the cache has not shown yet is not mistaken for an earlier attempt:
// the status that records it stays.
func TestInitRestoreKeepsStatusOnCacheLag(t *testing.T) {
	r, c, seed, job := initSettingsFixture(t)
	fg := fetchGroup(t, c, "lion")
	built, err := r.buildRestoreJob(context.Background(), fg, "iad", "creds")
	if err != nil {
		t.Fatal(err)
	}
	wait, err := r.prepareInitRestoreSettings(context.Background(), fg, "iad", built)
	if err != nil || wait == 0 {
		t.Fatalf("wait %v, err %v", wait, err)
	}
	if rs := fetchGroup(t, c, "lion").Status.Restore; rs.Phase != v1beta1.BackupPhaseRunning || rs.JobName != job.Name || len(seed.settingsWanted) != 1 {
		t.Fatalf("restore = %+v, ensured %d times", rs, len(seed.settingsWanted))
	}
}

// A mysqlConf value the operator cannot put back means an untuned Job, and
// must not keep that Job from counting.
func TestInitRestoreUntunedJobIgnoresUnparsableValue(t *testing.T) {
	fg := fgInitFromMysqlBackup()
	fg.Spec.MysqlConf = mysqlConf{"sync_binlog": "often"}
	r, c := newReconciler(fg)
	_, mocks := withFenceRunner(r, c, fg)
	untuned := &batchv1.Job{}
	if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", untuned); err != nil {
		t.Fatal(err)
	}
	if want := mocks["iad"].settingsWanted; len(want) != 1 || want[0].SyncBinlog != nil || want[0].LocalInfile == nil {
		t.Fatalf("settings asked for = %+v", want)
	}
	tuned := &batchv1.Job{}
	tuned.Spec.Template.Spec.Containers = []corev1.Container{{Env: []corev1.EnvVar{{Name: restoreSettingsEnvName, Value: "{}"}}}}
	if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", tuned); err == nil || !strings.Contains(err.Error(), "sync-binlog") {
		t.Fatalf("err = %v, want it to name the value", err)
	}
}

// failedFullRestore is a full-instance restore whose loader ran and failed,
// so its damage record holds the fence.
func failedFullRestore(t *testing.T) (*MysqlFailoverGroupReconciler, client.Client, *v1beta1.MysqlFailoverGroup, *mockMySQL) {
	t.Helper()
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })
	fg := fgInPlaceRestore("")
	site := fg.Spec.Sites[0].Name
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret(), primaryFencedPod(fg.Name, site))
	r.Recorder = record.NewFakeRecorder(50)
	_, mocks := withFenceRunner(r, c, fg)
	for range 4 {
		stepFullRestore(t, r, c, fg)
	}
	damage := fg.Status.RestoreDamage
	if damage == nil {
		t.Fatalf("no loader was authorised: %+v", fg.Status.RestoreInPlace)
	}
	job := getJob(t, c, runningInPlaceJob(fg, site, fg.Spec.RestoreInPlace.Confirm, damage.Since.Time))
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepFullRestore(t, r, c, fg)
	if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceFailed || fg.Status.RestoreOfflineFence == nil {
		t.Fatalf("status = %+v", fg.Status)
	}
	return r, c, fg, mocks[site]
}

// An administrator who accepts the dataset of a killed full restore gets the
// configured settings back before applications can connect; a failure is
// reported and does not keep them out.
func TestAcceptedRestoreDamagePutsSettingsBackBehindTheFence(t *testing.T) {
	for _, settingsErr := range []error{nil, errors.New("access denied")} {
		r, c, fg, primary := failedFullRestore(t)
		if len(primary.settingsWanted) != 0 {
			t.Fatal("the settings were put back while the damage record holds the fence")
		}
		primary.settingsErr = settingsErr
		if fg.Annotations == nil {
			fg.Annotations = map[string]string{}
		}
		fg.Annotations[v1beta1.RestoreAcceptDamagedAnnotation] = fg.Status.RestoreDamage.OriginRunID
		if err := c.Update(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reconcileInPlaceRestore(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reconcileRestoreOfflineFence(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
		if primary.offlineMode || getFG(t, c, fg).Status.RestoreOfflineFence != nil {
			t.Fatal("the fence was not released")
		}
		if !slices.Equal(primary.settingsAtOffline, []bool{true}) {
			t.Fatalf("settings put back with offline_mode %v, want once behind the fence", primary.settingsAtOffline)
		}
		if got := primary.settingsWanted[0]; got.SyncBinlog != nil || got.FlushLogAtTrxCommit != nil || got.LocalInfile == nil || *got.LocalInfile || got.ResetRedoLogCapacity == 0 {
			t.Fatalf("settings asked for = %+v, want local_infile and the redo log only", got)
		}
		events := strings.Join(drainEvents(r.Recorder.(*record.FakeRecorder)), "\n")
		if strings.Contains(events, v1beta1.EventRestoreSettingsNotRestored) != (settingsErr != nil) {
			t.Fatalf("events with settings error %v:\n%s", settingsErr, events)
		}
		if settingsErr != nil && !strings.Contains(events, "SET GLOBAL local_infile = OFF; SET GLOBAL innodb_redo_log_capacity = DEFAULT") {
			t.Fatalf("the event has no remedy:\n%s", events)
		}
	}
}

func TestSuccessfulFullRestorePutsSettingsBackInResuming(t *testing.T) {
	fg := fgInPlaceRestore("")
	fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceResuming, TargetSite: "iad", JobName: "job",
		Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull}, ConfirmTokenUsed: fg.Spec.RestoreInPlace.Confirm}
	r, c := newReconciler(fg)
	_, mocks := withFenceRunner(r, c, fg)
	mocks["iad"].settingsErr = errors.New("connection refused")
	if _, err := r.inPlaceResuming(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	if n := len(mocks["iad"].settingsWanted); n != 1 || fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceSucceeded {
		t.Fatalf("settings ensured %d times, restore %+v", n, fg.Status.RestoreInPlace)
	}
}

// A full restore cancelled before its Job existed changed no setting, so a
// value an administrator set at run time stays.
func TestCancelledFullRestoreLeavesSettingsAlone(t *testing.T) {
	r, c, fg, primary := fencingRestore(t)
	if _, err := r.reconcileInPlaceRestore(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	*fg = *getFG(t, c, fg)
	fg.Spec.RestoreInPlace = nil
	if err := c.Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		stepFullRestore(t, r, c, fg)
	}
	if fg.Status.RestoreOfflineFence != nil || primary.offlineMode {
		t.Fatalf("the fence was not released: %+v", fg.Status.RestoreOfflineFence)
	}
	if len(primary.settingsWanted) != 0 {
		t.Fatalf("settings changed for a restore that never ran: %+v", primary.settingsWanted)
	}
}

// A killed per-schema Job can only leave local_infile on.
func TestFailedSchemaRestorePutsLocalInfileBack(t *testing.T) {
	for _, lost := range []bool{false, true} {
		fg := fgInPlaceRestore("orders")
		start := metav1.NewTime(time.Now().Add(-time.Minute))
		fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceRestoring, TargetSite: "iad",
			JobName: inPlaceRestoreJobName("lion", "iad"), RunConfirm: fg.Spec.RestoreInPlace.Confirm, StartTime: &start,
			Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeSchema, Schema: "orders"}}
		objs := []client.Object{fg, succeededSeedBackup(), operatorCredsSecret()}
		if !lost {
			job := runningInPlaceJob(fg, "iad", fg.Spec.RestoreInPlace.Confirm, time.Now())
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
			objs = append(objs, job)
		}
		r, c := newReconciler(objs...)
		_, mocks := withFenceRunner(r, c, fg)
		if _, err := r.inPlaceRestoring(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
		if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceFailed {
			t.Fatalf("restore = %+v", fg.Status.RestoreInPlace)
		}
		want := mocks["iad"].settingsWanted
		if len(want) != 1 || want[0].LocalInfile == nil || *want[0].LocalInfile || want[0].SyncBinlog != nil ||
			want[0].FlushLogAtTrxCommit != nil || want[0].ResetRedoLogCapacity != 0 {
			t.Fatalf("Job lost: %v: settings asked for = %+v, want local_infile only", lost, want)
		}
	}
}

// The redo log is off only for a load whose seed nothing but a fault stops:
// a changed pod template, which the keyring seal roll, a rotated Secret and a
// new operator version all are, reaches the seed's Deployment at once under
// Recreate and not at all under OrderedUpdate.
func TestInitRestoreRedoLogOffOnlyWhereTheSeedIsNotRolled(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	ctx := context.Background()
	for _, strategy := range []v1beta1.UpdateStrategyType{"", v1beta1.UpdateStrategyOrderedUpdate, v1beta1.UpdateStrategyRecreate} {
		fg := fgInitFromMysqlBackup()
		fg.Spec.UpdateStrategy.Type = strategy
		r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret())
		key := client.ObjectKeyFromObject(fg)
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		fg = fetchGroup(t, c, fg.Name)
		fg.Spec.Image = "mysql:9.7.1"
		if err := c.Update(ctx, fg); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		var seed appsv1.Deployment
		if err := c.Get(ctx, client.ObjectKey{Namespace: fg.Namespace, Name: resourceName(fg.Name, "iad")}, &seed); err != nil {
			t.Fatal(err)
		}
		rolled := seed.Spec.Template.Spec.Containers[0].Image == "mysql:9.7.1"
		if rolled != (strategy == v1beta1.UpdateStrategyRecreate) || initRestoreDisablesRedoLog(fg, "iad") == rolled {
			t.Errorf("strategy %q: seed rolled during the restore: %v, redo log off: %v", strategy, rolled, initRestoreDisablesRedoLog(fg, "iad"))
		}
	}
}

// While the restore has not succeeded the topology manager neither rolls the
// drifted seed nor clones from it nor promotes or fences around it, also when
// the seed stops answering.
func TestInitRestoreSeedIsLeftAloneDuringTheLoad(t *testing.T) {
	fg := fgInitFromMysqlBackup()
	tm, mocks := fenceTopologyManager(fg)
	seed, peer := mocks["iad"], mocks["pdx"]
	tm.SetAutoBootstrapSuppressed(true)
	tm.SetInitRestoreSeed("iad")
	tm.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	var applied atomic.Int32
	tm.ApplyUpdate = func(context.Context, string) error { applied.Add(1); return nil }
	tm.SetSpecDriftSites([]string{"iad", "pdx"})
	check := func(when string) {
		t.Helper()
		tm.joinWork()
		seed.mu.Lock()
		fenced := seed.superReadOnly || seed.superReadOnlyCalls > 0 || seed.readOnly
		seed.mu.Unlock()
		peer.mu.Lock()
		promoted, clones := !peer.readOnly, peer.cloneCalls+seed.cloneCalls
		peer.mu.Unlock()
		if applied.Load() != 0 || clones != 0 || fenced || promoted || tm.lastFailoverTarget != "" {
			t.Fatalf("%s: %d Deployment changes, %d clones, seed fenced: %v, peer promoted: %v, failover to %q",
				when, applied.Load(), clones, fenced, promoted, tm.lastFailoverTarget)
		}
	}
	pollN(tm, 10)
	check("while the load runs")
	seed.mu.Lock()
	seed.err = errors.New("i/o timeout")
	seed.mu.Unlock()
	pollN(tm, 10)
	check("with the seed not answering")
}

// The redo log is part of the gates: one statement at a time turns it back
// on, a slow one is reported as waiting and not as a failure, and it holds up
// neither the reconcile nor a manager that is replaced.
func TestInitRestoreWaitsForRedoLog(t *testing.T) {
	r, c, seed, job := initSettingsFixture(t)
	if seed.redoLogEnables != 0 {
		t.Fatal("an enabled redo log was switched")
	}
	nn := client.ObjectKeyFromObject(fetchGroup(t, c, "lion"))
	tm := r.Runner.managers[nn].tm
	set := func(f func()) { seed.mu.Lock(); defer seed.mu.Unlock(); f() }
	release := make(chan struct{})
	set(func() {
		seed.redoLogOff = true
		seed.onEnableRedoLog = func(ctx context.Context) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	for range 3 {
		if err := tm.EnsureRedoLogEnabled(context.Background(), "iad", time.Millisecond); !errors.Is(err, errRedoLogEnabling) {
			t.Fatalf("err = %v while the server writes out its buffer pool", err)
		}
	}
	if seed.redoLogEnables != 1 {
		t.Fatalf("%d statements at once", seed.redoLogEnables)
	}
	endRestoreJob(t, c, job, batchv1.JobComplete)
	rs, wait := stepInitRestore(t, r, c)
	if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, "being turned back on") {
		t.Fatalf("restore = %+v, wait %v", rs, wait)
	}
	if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored); n != 0 {
		t.Fatal("waiting for the server was reported as a failure")
	}

	// Another setting that is not back is a failure, whatever the redo log does.
	set(func() { seed.settingsErr = errors.New("sync_binlog=0 (want 1)") })
	if rs, _ = stepInitRestore(t, r, c); !strings.Contains(rs.Message, "sync_binlog=0 (want 1)") || strings.Contains(rs.Message, "turned back on") {
		t.Fatalf("restore = %+v", rs)
	}
	set(func() { seed.settingsErr = nil })

	// A replaced manager ends its wait at once; the statement goes on in the
	// server, and the next manager sends none beside it.
	r.Runner.mu.Lock()
	r.Runner.retireManagerLocked(nn, r.Runner.managers[nn])
	r.Runner.mu.Unlock()
	joined := make(chan struct{})
	go func() { tm.joinWork(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("a retired manager still waits for the server")
	}
	if err := tm.EnsureRedoLogEnabled(context.Background(), "iad", time.Second); err == nil || errors.Is(err, errRedoLogEnabling) {
		t.Fatalf("a retired manager started work: %v", err)
	}
	next, _ := fenceTopologyManager(fetchGroup(t, c, "lion"))
	next.getSite("iad").mysql = seed
	r.Runner.mu.Lock()
	r.Runner.managers[nn] = &managedTopology{tm: next}
	r.Runner.mu.Unlock()
	set(func() { seed.onEnableRedoLog = func(context.Context) error { return mysql.ErrRedoLogSwitching } })
	if rs, wait = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, "being turned back on") {
		t.Fatalf("restore = %+v, wait %v", rs, wait)
	}

	set(func() { seed.onEnableRedoLog = func(context.Context) error { return errors.New("access denied") } })
	if rs, _ = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || !strings.Contains(rs.Message, "access denied") ||
		drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored) == 0 {
		t.Fatalf("restore = %+v, want the failure and its event", rs)
	}

	set(func() { seed.onEnableRedoLog = nil })
	if rs, wait = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseSucceeded || wait != 0 || seed.redoLogOff {
		t.Fatalf("restore = %+v, wait %v, redo log off: %v", rs, wait, seed.redoLogOff)
	}
}

// A seed whose mysqld was killed during a load without the redo log never
// starts again. The restore says so with the recovery, once, in every state
// it can wait in; a seed that fails for another reason is not taken for one.
func TestInitRestoreReportsLostSeed(t *testing.T) {
	ctx := context.Background()
	const lostLog = "[ERROR] [MY-013598] [InnoDB] Server was killed when InnoDB redo logging was disabled. Data files could be corrupt.\n"
	r, c, _, job := initSettingsFixture(t)
	var logs atomic.Value
	logs.Store("[ERROR] [MY-012592] [InnoDB] Operating system error number 28 in a file operation.\n")
	var previous atomic.Value
	previous.Store("")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		previous.Store(req.URL.Query().Get("previous"))
		_, _ = io.WriteString(w, logs.Load().(string))
	}))
	t.Cleanup(server.Close)
	var err error
	if r.Clientset, err = kubernetes.NewForConfig(&rest.Config{Host: server.URL}); err != nil {
		t.Fatal(err)
	}
	pod := primaryFencedPod("lion", "iad")
	died := &corev1.ContainerStateTerminated{ExitCode: 1}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "mysql", RestartCount: 2,
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
		LastTerminationState: corev1.ContainerState{Terminated: died}}}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	events := r.Recorder.(*record.FakeRecorder)
	step := func(phase v1beta1.BackupPhase, lost bool, wantEvents int) *v1beta1.RestoreStatus {
		t.Helper()
		var rs *v1beta1.RestoreStatus
		for range 3 {
			rs, _ = stepInitRestore(t, r, c)
		}
		if rs.Phase != phase || strings.Contains(rs.Message, "never starts again") != lost {
			t.Fatalf("restore = %+v, want %s, lost %v", rs, phase, lost)
		}
		if n := drainEventsMatching(events, v1beta1.EventRestoreTargetLost); n != wantEvents {
			t.Fatalf("%d %s events, want %d", n, v1beta1.EventRestoreTargetLost, wantEvents)
		}
		return rs
	}
	step(v1beta1.BackupPhaseRunning, false, 0)
	logs.Store(lostLog)
	if rs := step(v1beta1.BackupPhaseRunning, true, 1); !strings.Contains(rs.Message, "kubectl delete pvc,pod -l app.kubernetes.io/instance=lion") ||
		!strings.Contains(rs.Message, "then delete the restore Job") || rs.JobName != job.Name {
		t.Fatalf("restore = %+v, want the recovery", rs)
	}
	if previous.Load() != "" {
		t.Fatalf("previous=%v for a container that waits to start again", previous.Load())
	}
	// While another attempt runs, the reason is in the previous log.
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	step(v1beta1.BackupPhaseRunning, true, 0)
	if previous.Load() != "true" {
		t.Fatalf("previous=%v for a running container", previous.Load())
	}

	// The Job fails before the next start has refused.
	logs.Store("mysqld: starting\n")
	endRestoreJob(t, c, job, batchv1.JobFailed)
	step(v1beta1.BackupPhaseFailed, false, 0)
	if _, wait := stepInitRestore(t, r, c); wait == 0 {
		t.Fatal("the operator does not look again at a seed that is down")
	}
	logs.Store(lostLog)
	if rs := step(v1beta1.BackupPhaseFailed, true, 1); rs.JobName != job.Name || rs.CompletionTime == nil {
		t.Fatalf("restore = %+v", rs)
	}
	if _, wait := stepInitRestore(t, r, c); wait != 0 {
		t.Fatalf("still looking after %v once the seed is known to be lost", wait)
	}
	if _, msg := initRestoreReadyCondition(fetchGroup(t, c, "lion")); !strings.Contains(msg, "MY-013598") || strings.Count(msg, "kubectl delete pvc,pod") != 1 {
		t.Fatalf("Ready message = %s", msg)
	}

	// Only the Job was deleted: the seed stays down.
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	fg := fetchGroup(t, c, "lion")
	fg.Status.Sites[0].State = v1beta1.SiteStateUnreachable
	if err := c.Status().Update(ctx, fg); err != nil {
		t.Fatal(err)
	}
	step(v1beta1.BackupPhasePending, true, 1)

	// The recovery: a new pod on an empty claim.
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	step(v1beta1.BackupPhasePending, false, 0)
}
