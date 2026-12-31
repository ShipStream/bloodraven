package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	mysqldriver "github.com/go-sql-driver/mysql"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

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
		redoSized   bool
		err         string
	}{
		{name: "the operator's own values", sync: 1, flush: 2},
		{name: "group values", group: mysqlConf{"sync_binlog": "0", "innodb-flush-log-at-trx-commit": "1"}, sync: 0, flush: 1},
		{name: "the site overrides the group", group: mysqlConf{"sync_binlog": "0"}, site: mysqlConf{"sync-binlog": "100"}, sync: 100, flush: 2},
		{name: "sync_binlog sorts after its loose form", group: mysqlConf{"loose_sync_binlog": "7", "sync_binlog": "3"}, sync: 3, flush: 2},
		{name: "the operator's own sync_binlog sorts after a loose one", group: mysqlConf{"loose_sync_binlog": "0"}, sync: 1, flush: 2},
		{name: "a loose innodb option sorts last", group: mysqlConf{"loose_innodb_flush_log_at_trx_commit": "0", "innodb_flush_log_at_trx_commit": "1",
			"loose_innodb_redo_log_capacity": "4G", "innodb_redo_log_capacity": "2G"}, sync: 1, flush: 0, redoSized: true},
		{name: "a suffix", group: mysqlConf{"sync_binlog": "1K"}, sync: 1024, flush: 2},
		{name: "sync_binlog is not a number", group: mysqlConf{"sync_binlog": "often"}, flush: 2, err: `sync-binlog="often"`},
		{name: "sync_binlog out of range", group: mysqlConf{"sync_binlog": "8G"}, flush: 2, err: `sync-binlog="8G"`},
		{name: "flush out of range", group: mysqlConf{"innodb_flush_log_at_trx_commit": "3"}, sync: 1, err: `innodb-flush-log-at-trx-commit="3"`},
		{name: "a cap on flush", group: mysqlConf{"maximum_innodb_flush_log_at_trx_commit": "1"}, sync: 1, err: "maximum-innodb-flush-log-at-trx-commit"},
		{name: "a loose cap on flush", site: mysqlConf{"loose-maximum-innodb-flush-log-at-trx-commit": "1"}, sync: 1, err: "loose-maximum-innodb-flush-log-at-trx-commit"},
		{name: "a cap on sync_binlog", group: mysqlConf{"maximum_sync_binlog": "1"}, flush: 2, err: "maximum-sync-binlog"},
		{name: "a configured redo capacity", group: mysqlConf{"innodb_redo_log_capacity": "8G"}, sync: 1, flush: 2, redoSized: true},
		{name: "a redo capacity MySQL does not take", group: mysqlConf{"innodb_redo_log_capacity": "8T"}, sync: 1, flush: 2, redoSized: true},
		{name: "the older redo options", group: mysqlConf{"innodb_log_file_size": "1G"}, sync: 1, flush: 2, redoSized: true},
		{name: "the older redo file count", site: mysqlConf{"loose_innodb_log_files_in_group": "4"}, sync: 1, flush: 2, redoSized: true},
		{name: "a dedicated server sizes its own redo log", group: mysqlConf{"innodb_dedicated_server": "ON"}, sync: 1, flush: 2, redoSized: true},
		{name: "not a dedicated server", group: mysqlConf{"innodb_dedicated_server": "OFF"}, sync: 1, flush: 2},
		{name: "enable-innodb-dedicated-server", group: mysqlConf{"enable_innodb_dedicated_server": ""}, sync: 1, flush: 2, redoSized: true},
		{name: "a value is no more than its prefix", group: mysqlConf{"loose_enable_innodb_dedicated_server": "OFF"}, sync: 1, flush: 2, redoSized: true},
		{name: "skip- set to 0 turns it on", group: mysqlConf{"skip_innodb_dedicated_server": "0"}, sync: 1, flush: 2, redoSized: true},
		{name: "disable- sorts before the plain option", group: mysqlConf{"disable_innodb_dedicated_server": "", "innodb_dedicated_server": "1"}, sync: 1, flush: 2, redoSized: true},
		{name: "skip- sorts after the plain option", group: mysqlConf{"skip_innodb_dedicated_server": "", "innodb_dedicated_server": "1"}, sync: 1, flush: 2},
		{name: "local_infile on", group: mysqlConf{"local_infile": "ON"}, sync: 1, flush: 2, localInfile: true},
		{name: "local_infile without a value", group: mysqlConf{"local-infile": ""}, sync: 1, flush: 2, localInfile: true},
		{name: "local_infile off on the site", group: mysqlConf{"local_infile": "1"}, site: mysqlConf{"local_infile": "0"}, sync: 1, flush: 2},
		{name: "a comment after a value", group: mysqlConf{"sync_binlog": "100 # every hundred", "innodb_flush_log_at_trx_commit": "1#durable"}, sync: 100, flush: 1},
		{name: "quoted values", group: mysqlConf{"sync_binlog": `"1K"`, "innodb_flush_log_at_trx_commit": "'0' # fast"}, sync: 1024, flush: 0},
		{name: "a quoted number with a comment mark", group: mysqlConf{"sync_binlog": `"1#2"`}, flush: 2, err: `sync-binlog="1#2"`},
		{name: "quotes that do not match", group: mysqlConf{"sync_binlog": `"1'`}, flush: 2, err: "sync-binlog"},
		{name: "a commented local_infile", group: mysqlConf{"local_infile": "ON # for loads"}, sync: 1, flush: 2, localInfile: true},
		{name: "local_infile with only a comment", group: mysqlConf{"local_infile": "# for loads"}, sync: 1, flush: 2},
		{name: "a quoted dedicated server", group: mysqlConf{"innodb_dedicated_server": `"ON"`}, sync: 1, flush: 2, redoSized: true},
		{name: "skip- set to a commented 0", group: mysqlConf{"skip_innodb_dedicated_server": "0 # on"}, sync: 1, flush: 2, redoSized: true},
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
				got.redoLogSized != tc.redoSized {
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
			settings: `{"v":1,"relaxReplaySync":true,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"innodb_flush_log_at_trx_commit":"1","innodb_redo_log_capacity":"DEFAULT","sync_binlog":"5"}}`, deferred: "all"},
		{name: "a configured redo log", conf: mysqlConf{"innodb_redo_log_capacity": "2G"}, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"DEFAULT","sync_binlog":"1"}}`, deferred: "all"},
		{name: "Recreate may replace the seed's pod", recreate: true, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":1073741824,"disableRedoLog":false,` + configured, deferred: "all"},
		{name: "nothing to tune", recreate: true, conf: mysqlConf{"innodb_redo_log_capacity": "2G"}, deferred: "all"},
		{name: "a replay that syncs nothing already", pitr: true, conf: mysqlConf{"sync_binlog": "0", "innodb_redo_log_capacity": "2G"}, settings: `{"v":1,"relaxReplaySync":false,"redoCapacityBytes":0,"disableRedoLog":true,"configured":{"innodb_flush_log_at_trx_commit":"2","innodb_redo_log_capacity":"DEFAULT","sync_binlog":"0"}}`, deferred: "all"},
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
	return initSettingsFixtureWith(t, func(*TopologyManager, *mockMySQL) {})
}

// initSettingsFixtureWith is initSettingsFixture with the seed's checker set
// up before the Job is created.
func initSettingsFixtureWith(t *testing.T, prepare func(*TopologyManager, *mockMySQL)) (*MysqlFailoverGroupReconciler, client.Client, *mockMySQL, *batchv1.Job) {
	t.Helper()
	r, c, jobName := initRestoreFixture(t, restoreHoldSeed())
	r.Recorder = record.NewFakeRecorder(50)
	tm, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
	prepare(tm, mocks["iad"])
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
		got.LocalInfile == nil || *got.LocalInfile {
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
	// The error's text changes with every attempt; what is reported does not.
	stored := ""
	for i := range 3 {
		seed.settingsErr = fmt.Errorf("sync_binlog=0 (want 1), attempt %d", i)
		rs, wait = stepInitRestore(t, r, c)
		if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || rs.JobName != job.Name || !strings.Contains(rs.Message, reasonNotTaken) ||
			!restoreInFlight(fetchGroup(t, c, "lion")) {
			t.Fatalf("with the settings still changed: %+v, wait %v", rs, wait)
		}
		if version := fetchGroup(t, c, "lion").ResourceVersion; stored != "" && version != stored {
			t.Fatal("a retry wrote the status again")
		} else {
			stored = version
		}
	}
	if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored); n != 1 {
		t.Fatalf("%d %s events, want one", n, v1beta1.EventRestoreSettingsNotRestored)
	}

	// The operator restarts, and has no manager for the group at first.
	runner := r.Runner
	r = restartedGroupReconciler(c)
	r.Runner = &TopologyManagerRunner{client: c, logger: testLogger()}
	if rs, wait = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, reasonNoManager) {
		t.Fatalf("without a manager: %+v, wait %v", rs, wait)
	}
	if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored); n != 0 {
		t.Fatal("a manager that has not started yet was reported as a failure")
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
	seed.settingsErr = fmt.Errorf("%w: connection refused", mysql.ErrRestoreSettingsUnread)
	rs, _ := stepInitRestore(t, r, c)
	// The pod could still change them again.
	if rs.Phase != v1beta1.BackupPhaseFailed || len(seed.settingsWanted) != 1 {
		t.Fatalf("after the failure: %+v, ensured %d times", rs, len(seed.settingsWanted))
	}
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	expectWait := func(why string) {
		t.Helper()
		rs, wait := stepInitRestore(t, r, c)
		if _, exists := restoreJobExists(t, c, job.Name); exists || rs.Phase != v1beta1.BackupPhaseFailed || wait == 0 || !strings.Contains(rs.Message, "the retry waits") || !strings.Contains(rs.Message, why) {
			t.Fatalf("restore = %+v, wait %v, Job exists: %v; want the failure and why the retry waits: %s", rs, wait, exists, why)
		}
	}
	expectWait("earlier restore Job and its pods")
	pod.Status.Phase = corev1.PodFailed
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	expectWait(reasonNoAnswer)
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
	if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", "", &batchv1.Job{}); err != nil {
		t.Fatal(err)
	}
	built := &batchv1.Job{}
	built.Spec.Template.Spec.Containers = []corev1.Container{{}}
	if wait, err := r.prepareInitRestoreSettings(context.Background(), fg, "iad", built); wait != 0 || err != nil {
		t.Fatalf("before the first Job: wait %v, err %v", wait, err)
	}
	if want := mocks["iad"].settingsWanted; len(want) != 2 || want[0].SyncBinlog != nil || want[0].LocalInfile == nil || !reflect.DeepEqual(want[0], want[1]) {
		t.Fatalf("settings asked for = %+v", want)
	}
	tuned := &batchv1.Job{}
	tuned.Spec.Template.Spec.Containers = []corev1.Container{{Env: []corev1.EnvVar{{Name: restoreSettingsEnvName, Value: "{}"}}}}
	if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", "", tuned); err == nil || !strings.Contains(err.Error(), "sync-binlog") {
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
		primary.settingsErr, primary.redoCapacityErr = settingsErr, settingsErr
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
		if got := primary.settingsWanted[0]; got.SyncBinlog != nil || got.FlushLogAtTrxCommit != nil || got.LocalInfile == nil || *got.LocalInfile {
			t.Fatalf("settings asked for = %+v, want local_infile only", got)
		}
		if !slices.Equal(primary.redoCapacityResets, []uint64{1 << 30}) {
			t.Fatalf("redo log capacity undone from %d, want the one the Job set", primary.redoCapacityResets)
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
			want[0].FlushLogAtTrxCommit != nil || len(mocks["iad"].redoCapacityResets) != 0 {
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
	if rs, _ = stepInitRestore(t, r, c); !strings.Contains(rs.Message, reasonNotTaken) || strings.Contains(rs.Message, "turned back on") {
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
	if rs, _ = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || !strings.Contains(rs.Message, reasonRedoLogNotOn) ||
		drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored) == 0 {
		t.Fatalf("restore = %+v, want the failure and its event", rs)
	}

	set(func() { seed.onEnableRedoLog = nil })
	if rs, wait = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseSucceeded || wait != 0 || seed.redoLogOff {
		t.Fatalf("restore = %+v, wait %v, redo log off: %v", rs, wait, seed.redoLogOff)
	}
}

// A statement that fails after the pass that sent it is reported by the next
// ones, once and with the same text, and not taken back by a retry that runs.
func TestInitRestoreReportsARedoLogEnableThatFailedLate(t *testing.T) {
	r, c, seed, job := initSettingsFixture(t)
	tm := r.Runner.managers[client.ObjectKeyFromObject(fetchGroup(t, c, "lion"))].tm
	set := func(f func()) { seed.mu.Lock(); defer seed.mu.Unlock(); f() }
	send := func(result error) (finish func()) {
		t.Helper()
		release := make(chan struct{})
		set(func() {
			seed.redoLogOff, seed.onEnableRedoLog = true, func(ctx context.Context) error {
				select {
				case <-release:
					return result
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		})
		if err := tm.EnsureRedoLogEnabled(context.Background(), "iad", time.Millisecond); err == nil {
			t.Fatal("the redo log is on")
		}
		return func() { close(release); tm.joinWork() }
	}
	endRestoreJob(t, c, job, batchv1.JobComplete)
	finish := send(errors.New("disk full"))
	if rs, _ := stepInitRestore(t, r, c); !strings.Contains(rs.Message, errRedoLogEnabling.Error()) {
		t.Fatalf("while the first attempt runs: %+v", rs)
	}
	finish()
	events := r.Recorder.(*record.FakeRecorder)
	message := ""
	for i := range 3 {
		finish := send(fmt.Errorf("disk full, attempt %d", i))
		rs, wait := stepInitRestore(t, r, c)
		if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, reasonRedoLogNotOn) || message != "" && rs.Message != message {
			t.Fatalf("retry %d: %+v, wait %v", i, rs, wait)
		}
		message = rs.Message
		finish()
	}
	if n := drainEventsMatching(events, v1beta1.EventRestoreSettingsNotRestored); n != 1 {
		t.Fatalf("%d warnings, want one", n)
	}
	// Another session at it is no news of the failure.
	set(func() { seed.redoLogErr = mysql.ErrRedoLogSwitching })
	if rs, _ := stepInitRestore(t, r, c); rs.Message != message {
		t.Fatalf("restore = %+v", rs)
	}
	set(func() { seed.redoLogErr = nil })
	send(nil)()
	send(errors.New("i/o timeout"))
	if err := tm.EnsureRedoLogEnabled(context.Background(), "iad", time.Millisecond); !errors.Is(err, errRedoLogEnabling) {
		t.Fatalf("err = %v, want the failure forgotten after a success", err)
	}
	tm.abortRestoreWork()
	tm.joinWork()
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
	if rs := step(v1beta1.BackupPhasePending, true, 1); strings.Contains(rs.Message, "delete the restore Job") || !strings.Contains(rs.Message, "creates the restore Job by itself") {
		t.Fatalf("no Job exists: %s", rs.Message)
	}

	// The recovery: a new pod on an empty claim.
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	step(v1beta1.BackupPhasePending, false, 0)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// A kubelet that does not answer holds a reconcile up for one timeout only.
func TestLostRestoreSeedBoundsTheLogRead(t *testing.T) {
	r, c, _, _ := initSettingsFixture(t)
	var bounded atomic.Bool
	config := &rest.Config{Host: "http://kubelet.invalid", Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		deadline, ok := req.Context().Deadline()
		bounded.Store(ok && time.Until(deadline) <= lostRestoreSeedLogTimeout)
		return nil, errors.New("no route to host")
	})}
	var err error
	if r.Clientset, err = kubernetes.NewForConfig(config); err != nil {
		t.Fatal(err)
	}
	pod := primaryFencedPod("lion", "iad")
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "mysql", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}}}
	if err := c.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if lost, down := r.lostRestoreSeed(context.Background(), fetchGroup(t, c, "lion"), "iad"); lost != "" || !down || !bounded.Load() {
		t.Fatalf("lost %q, down %v, bounded %v", lost, down, bounded.Load())
	}
}

// uuidMockMySQL is a mockMySQL that also reports @@server_uuid.
type uuidMockMySQL struct {
	*mockMySQL
	uuid func() (string, error)
}

func (m *uuidMockMySQL) ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error) {
	uuid, err := m.uuid()
	return mysql.GTIDSnapshot{ServerUUID: uuid}, err
}

// The cleanup after a failed Job changes only the server that Job loaded.
func TestFailedInitRestoreLeavesAnotherServerAlone(t *testing.T) {
	for _, tc := range []struct {
		name string
		uuid string
		err  error
		asks int
	}{
		{name: "the same server", uuid: "server-a", asks: 2},
		{name: "another server", uuid: "server-b", asks: 1},
		{name: "a server that does not say", err: errors.New("i/o timeout"), asks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ended atomic.Bool
			r, c, seed, job := initSettingsFixtureWith(t, func(tm *TopologyManager, seed *mockMySQL) {
				tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) {
					if !ended.Load() {
						return "server-a", nil
					}
					return tc.uuid, tc.err
				}}
			})
			ended.Store(true)
			endRestoreJob(t, c, job, batchv1.JobFailed)
			if rs, _ := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseFailed || len(seed.settingsWanted) != tc.asks {
				t.Fatalf("restore = %+v, settings ensured %d times, want %d", rs, len(seed.settingsWanted), tc.asks)
			}
		})
	}
}

// A bootstrap restore succeeds only on the server its Job was created to
// load: one that replaced it, with the volume gone, holds nothing of the
// certified dataset.
func TestInitRestoreFailsOnAnotherServer(t *testing.T) {
	const loaded, other = "aaaaaaaa-0000-11f1-8000-000000000001", "bbbbbbbb-0000-11f1-8000-000000000002"
	for _, tc := range []struct {
		name string
		// swap says when the target is replaced: after the Job succeeded, or
		// while its settings are put back.
		swap      string
		unmarked  bool // a Job from before the server was recorded
		stripped  bool // the Job's annotation is taken off
		unread    bool
		succeeded bool
	}{
		{name: "the same server", succeeded: true},
		{name: "replaced after the load", swap: "loaded"},
		{name: "replaced while the settings are put back", swap: "settings"},
		{name: "a Job that records no server", swap: "loaded", unmarked: true, succeeded: true},
		{name: "a Job whose record names the server", swap: "loaded", stripped: true},
		{name: "a server that does not answer", unread: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var live atomic.Value
			live.Store(loaded)
			var unread atomic.Bool
			var identified *uuidMockMySQL
			r, c, seed, job := initSettingsFixtureWith(t, func(tm *TopologyManager, seed *mockMySQL) {
				identified = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) {
					seed.mu.Lock()
					settled := len(seed.settingsWanted) > 1
					seed.mu.Unlock()
					switch {
					case unread.Load():
						return "", errors.New("i/o timeout")
					case tc.swap == "settings" && settled:
						return other, nil
					}
					return live.Load().(string), nil
				}}
				tm.getSite("iad").mysql = identified
			})
			if got := job.Annotations[v1beta1.RestoreTargetServerUUIDAnnotation]; got != loaded {
				t.Fatalf("the Job records server %q, want %q", got, loaded)
			}
			if tc.unmarked || tc.stripped {
				delete(job.Annotations, v1beta1.RestoreTargetServerUUIDAnnotation)
				if err := c.Update(context.Background(), job); err != nil {
					t.Fatal(err)
				}
			}
			if tc.unmarked {
				fg := fetchGroup(t, c, "lion")
				fg.Status.Restore.TargetServerUUID = ""
				if err := c.Status().Update(context.Background(), fg); err != nil {
					t.Fatal(err)
				}
			}
			endRestoreJob(t, c, job, batchv1.JobComplete)
			if tc.swap == "loaded" {
				live.Store(other)
			}
			unread.Store(tc.unread)
			rs, wait := stepInitRestore(t, r, c)
			if tc.unread {
				if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, reasonNoAnswer) || len(seed.settingsWanted) != 1 {
					t.Fatalf("restore = %+v, wait %v", rs, wait)
				}
				unread.Store(false)
				rs, _ = stepInitRestore(t, r, c)
			}
			if tc.succeeded || tc.unread {
				if rs.Phase != v1beta1.BackupPhaseSucceeded {
					t.Fatalf("restore = %+v", rs)
				}
				return
			}
			if rs.Phase != v1beta1.BackupPhaseFailed || !strings.Contains(rs.Message, loaded) || !strings.Contains(rs.Message, other) || !restoreInFlight(fetchGroup(t, c, "lion")) {
				t.Fatalf("restore = %+v, want Failed naming both servers", rs)
			}
			if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreFailed); n != 1 {
				t.Fatalf("%d %s events", n, v1beta1.EventRestoreFailed)
			}
			// The other server is not the restore's to change: nothing is
			// asked of it once it is known, also by the failure's cleanup.
			asked := map[string]int{"loaded": 1, "settings": 2}[tc.swap]
			if len(seed.settingsWanted) != asked || len(seed.redoCapacityResets) != 1 {
				t.Fatalf("settings ensured %d times, want %d; redo capacity reset %d times, want once, before the Job", len(seed.settingsWanted), asked, len(seed.redoCapacityResets))
			}
			live.Store(loaded)
			if rs, _ = stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseFailed {
				t.Fatalf("a recorded failure changed: %+v", rs)
			}
		})
	}
}

// A restore Job is not created before the server it loads is known.
func TestInitRestoreJobWaitsForTheServerIdentity(t *testing.T) {
	r, c, jobName := initRestoreFixture(t, restoreHoldSeed())
	tm, mocks := withFenceRunner(r, c, fetchGroup(t, c, "lion"))
	tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: mocks["iad"], uuid: func() (string, error) { return "", errors.New("i/o timeout") }}
	rs, wait := stepInitRestore(t, r, c)
	if _, exists := restoreJobExists(t, c, jobName); exists || rs.Phase != v1beta1.BackupPhasePending || wait == 0 || !strings.Contains(rs.Message, reasonNoAnswer) {
		t.Fatalf("restore = %+v, wait %v, Job exists: %v", rs, wait, exists)
	}
}

// What a point-in-time Job certified is stored on the first pass that sees
// it succeed. Its pod, which holds the only other copy, may be gone when the
// settings are back.
func TestInitRestoreKeepsTheVerdictOfAPodThatIsGone(t *testing.T) {
	ctx := context.Background()
	r, c, fg, job := outcomeRestore(t, v1beta1.PointInTimeSpec{})
	r.Clientset = nil
	r.Recorder = record.NewFakeRecorder(50)
	_, mocks := withFenceRunner(r, c, fg)
	seed := mocks[fg.Spec.Sites[0].Name]
	pod := jobPodFor(job, "restore-pod", corev1.PodSucceeded, nil)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{terminated(backupJobContainerName, 0, testVerdict(verdictFields{}))}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	finishJob(t, c, job, false)
	seed.settingsErr = fmt.Errorf("%w: connection refused", mysql.ErrRestoreSettingsUnread)
	rs, wait := stepInitRestore(t, r, c)
	if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || rs.CompletionTime == nil || rs.Provenance == nil || rs.Provenance.PointInTime == nil {
		t.Fatalf("restore = %+v, want the verdict stored while it waits", rs)
	}
	certified, completed := rs.Provenance.PointInTime.DeepCopy(), *rs.CompletionTime
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	r.Recorder = record.NewFakeRecorder(50)
	seed.settingsErr = nil
	rs, wait = stepInitRestore(t, r, c)
	if rs.Phase != v1beta1.BackupPhaseSucceeded || wait != 0 || !equalResults(rs.Provenance.PointInTime, certified) || !rs.CompletionTime.Equal(&completed) {
		t.Fatalf("restore = %+v, wait %v, want Succeeded with the stored verdict", rs, wait)
	}
}

// A pass whose cached group is behind the stored record neither judges the
// Job again, whose pod is gone, nor takes the record back.
func TestInitRestoreStaleCacheKeepsTheStoredRecord(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		failed      bool // the Job
		settingsErr error
		stored      v1beta1.BackupPhase
	}{
		{name: "loaded", settingsErr: errors.New("access denied"), stored: v1beta1.BackupPhaseRunning},
		{name: "succeeded", stored: v1beta1.BackupPhaseSucceeded},
		{name: "failed", failed: true, stored: v1beta1.BackupPhaseFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, fg, job := outcomeRestore(t, v1beta1.PointInTimeSpec{})
			r.Clientset = nil
			r.Recorder = record.NewFakeRecorder(50)
			_, mocks := withFenceRunner(r, c, fg)
			pod := jobPodFor(job, "restore-pod", corev1.PodSucceeded, nil)
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{terminated(backupJobContainerName, 0, testVerdict(verdictFields{}))}
			if err := c.Create(ctx, pod); err != nil {
				t.Fatal(err)
			}
			finishJob(t, c, job, tc.failed)
			mocks[fg.Spec.Sites[0].Name].settingsErr = tc.settingsErr
			stale := fetchGroup(t, c, "lion")
			stored, _ := stepInitRestore(t, r, c)
			if stored.Phase != tc.stored || stored.CompletionTime == nil {
				t.Fatalf("restore = %+v, want a stored %s", stored, tc.stored)
			}
			if err := c.Delete(ctx, pod); err != nil {
				t.Fatal(err)
			}
			events := record.NewFakeRecorder(50)
			r.Recorder = events
			seed := mocks[fg.Spec.Sites[0].Name]
			before := len(seed.settingsWanted)
			if _, err := r.reconcileRestoreJob(ctx, stale.DeepCopy()); err != nil {
				t.Fatal(err)
			}
			// It goes on from the record.
			if went := len(seed.settingsWanted) > before; went != (tc.stored == v1beta1.BackupPhaseRunning) {
				t.Fatalf("the stale pass tried the settings: %v", went)
			}
			if got := fetchGroup(t, c, "lion").Status.Restore; !reflect.DeepEqual(got, stored) {
				t.Fatalf("a stale pass stored %+v over %+v", got, stored)
			}
			if n := drainEventsMatching(events, ""); n != 0 {
				t.Fatalf("%d events from a stale pass", n)
			}
			// The record landed after the pass read the group.
			for _, phase := range []v1beta1.BackupPhase{v1beta1.BackupPhaseRunning, v1beta1.BackupPhaseSucceeded, v1beta1.BackupPhaseFailed} {
				if r.setRestoreStatus(ctx, stale.DeepCopy(), &v1beta1.RestoreStatus{Phase: phase, JobName: job.Name, JobUID: string(job.UID), Message: "stale"}) {
					t.Fatalf("a stale %s was stored over %+v", phase, stored)
				}
			}
			// Nor does an attempt without a Job replace it.
			for _, phase := range []v1beta1.BackupPhase{v1beta1.BackupPhasePending, v1beta1.BackupPhaseFailed} {
				if stored := r.setRestoreStatus(ctx, stale.DeepCopy(), &v1beta1.RestoreStatus{Phase: phase, JobName: job.Name, Message: "stale"}); stored != (tc.stored == v1beta1.BackupPhaseFailed) {
					t.Fatalf("a %s without a Job was stored over a recorded %s: %v", phase, tc.stored, stored)
				}
			}
			// The next Job's status is not that record's business.
			if !r.setRestoreStatus(ctx, stale.DeepCopy(), &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseRunning, JobName: job.Name, JobUID: "another"}) {
				t.Fatal("the status of a new Job was refused")
			}
		})
	}
}

// A Job deleted while its recorded success waits for the settlement is not
// run again: the settlement ends without it.
func TestInitRestoreSettlesWithoutItsDeletedJob(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		server  string // what the target runs once the Job is gone
		stale   bool   // the pass reads the group from before the record
		deleted string // the stored phase when the Job goes
		want    v1beta1.BackupPhase
		retried bool
		unnamed bool // nothing recorded which server the Job loaded
	}{
		{name: "a server nobody recorded", server: "server-b", deleted: "loaded", want: v1beta1.BackupPhaseFailed, unnamed: true},
		{name: "the server it loaded", server: "server-a", deleted: "loaded", want: v1beta1.BackupPhaseSucceeded},
		{name: "the server it loaded, from a stale cache", server: "server-a", stale: true, deleted: "loaded", want: v1beta1.BackupPhaseSucceeded},
		{name: "another server", server: "server-b", deleted: "loaded", want: v1beta1.BackupPhaseFailed},
		{name: "after it succeeded, from a stale cache", server: "server-a", stale: true, deleted: "succeeded", want: v1beta1.BackupPhaseSucceeded},
		{name: "after it failed", server: "server-a", deleted: "failed", want: v1beta1.BackupPhaseRunning, retried: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var server atomic.Value
			server.Store("server-a")
			r, c, seed, job := initSettingsFixtureWith(t, func(tm *TopologyManager, seed *mockMySQL) {
				tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return server.Load().(string), nil }}
			})
			if got := fetchGroup(t, c, "lion").Status.Restore.TargetServerUUID; got != "server-a" {
				t.Fatalf("status.restore.targetServerUUID = %q", got)
			}
			if tc.unnamed {
				delete(job.Annotations, v1beta1.RestoreTargetServerUUIDAnnotation)
				if err := c.Update(ctx, job); err != nil {
					t.Fatal(err)
				}
				fg := fetchGroup(t, c, "lion")
				fg.Status.Restore.TargetServerUUID = ""
				if err := c.Status().Update(ctx, fg); err != nil {
					t.Fatal(err)
				}
			}
			stale := fetchGroup(t, c, "lion")
			end := batchv1.JobComplete
			switch tc.deleted {
			case "loaded":
				seed.settingsErr = errors.New("access denied")
			case "failed":
				end = batchv1.JobFailed
			}
			endRestoreJob(t, c, job, end)
			stored, _ := stepInitRestore(t, r, c)
			if stored.CompletionTime == nil || (stored.TargetServerUUID == "server-a") == tc.unnamed {
				t.Fatalf("stored = %+v", stored)
			}
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
			if tc.deleted == "loaded" && !tc.unnamed {
				if rs, wait := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || rs.CompletionTime == nil || rs.TargetServerUUID != "server-a" {
					t.Fatalf("while the settings are not back: %+v, wait %v", rs, wait)
				}
				if _, again := restoreJobExists(t, c, job.Name); again {
					t.Fatal("the load runs again while its record waits")
				}
			}
			seed.settingsErr = nil
			server.Store(tc.server)
			seed.redoCapacityResets = nil
			fg := fetchGroup(t, c, "lion")
			if tc.stale {
				fg = stale
			}
			if _, err := r.reconcileRestoreJob(ctx, fg); err != nil {
				t.Fatal(err)
			}
			rs := fetchGroup(t, c, "lion").Status.Restore
			if _, again := restoreJobExists(t, c, job.Name); again != tc.retried || rs.Phase != tc.want {
				t.Fatalf("Job created again: %v, restore = %+v; want %s", again, rs, tc.want)
			}
			if tc.want == v1beta1.BackupPhaseFailed {
				// No Job is left to delete, and the text says so everywhere.
				_, ready := initRestoreReadyCondition(fetchGroup(t, c, "lion"))
				events := strings.Join(drainEvents(r.Recorder.(*record.FakeRecorder)), "\n")
				if !strings.HasSuffix(rs.Message, restoreJobGone) || strings.Contains(rs.Message, "nothing recorded which MySQL server it loaded") != tc.unnamed {
					t.Fatalf("message = %s", rs.Message)
				}
				for _, text := range []string{ready, events} {
					if !strings.Contains(text, "creates a new restore Job by itself") || strings.Contains(text, "delete the restore Job") {
						t.Fatalf("text = %s", text)
					}
				}
			}
			if tc.want == v1beta1.BackupPhaseSucceeded && !rs.CompletionTime.Equal(stored.CompletionTime) {
				t.Fatalf("completionTime = %v, want the recorded %v", rs.CompletionTime, stored.CompletionTime)
			}
			if tc.deleted == "loaded" && tc.want == v1beta1.BackupPhaseSucceeded && !slices.Equal(seed.redoCapacityResets, []uint64{1 << 30}) {
				t.Fatalf("redo log capacity undone from %d, want what the Job set", seed.redoCapacityResets)
			}
		})
	}
}

func TestLoadedInitRestoreJob(t *testing.T) {
	fg := fgInitFromMysqlBackup()
	fg.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseRunning, JobName: "job", JobUID: "uid", TargetSite: "iad", CompletionTime: ptrTime(time.Now())}
	if job := loadedInitRestoreJob(fg); job == nil || !initRestoreLoaded(fg.Status.Restore, job) {
		t.Fatalf("job = %+v", job)
	}
	fg.Status.Restore.CompletionTime = nil
	if loadedInitRestoreJob(fg) != nil {
		t.Fatal("a Job that was deleted while it ran counts as loaded")
	}
}

// Without the Job nothing says whether it left the server's commit syncing
// alone. A my.cnf that became one whose value cannot be put back does not let
// a relaxed setting pass: it gets its durable value, and has to take it.
func TestInitRestoreSyncsFullyWhenItsJobIsGone(t *testing.T) {
	ctx := context.Background()
	for _, end := range []batchv1.JobConditionType{batchv1.JobComplete, batchv1.JobFailed} {
		t.Run(string(end), func(t *testing.T) {
			r, c, seed, job := initSettingsFixtureWith(t, func(tm *TopologyManager, seed *mockMySQL) {
				tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return "server-a", nil }}
			})
			if !jobTunesServer(job) {
				t.Fatal("the fixture's Job tunes nothing")
			}
			seed.settingsErr = errors.New("i/o timeout")
			endRestoreJob(t, c, job, end)
			stepInitRestore(t, r, c)
			fg := fetchGroup(t, c, "lion")
			fg.Spec.MysqlConf = mysqlConf{"sync_binlog": "5", "maximum_innodb_flush_log_at_trx_commit": "2"}
			if err := c.Update(ctx, fg); err != nil {
				t.Fatal(err)
			}
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
			rs, wait := stepInitRestore(t, r, c)
			if _, again := restoreJobExists(t, c, job.Name); again || wait == 0 || rs.Phase == v1beta1.BackupPhaseSucceeded {
				t.Fatalf("goes on without the settings: %+v, wait %v", rs, wait)
			}
			seed.settingsErr, seed.settingsWanted = nil, nil
			rs, _ = stepInitRestore(t, r, c)
			if _, again := restoreJobExists(t, c, job.Name); again != (end == batchv1.JobFailed) || !again && rs.Phase != v1beta1.BackupPhaseSucceeded {
				t.Fatalf("restore = %+v, Job created again: %v", rs, again)
			}
			if len(seed.settingsWanted) == 0 {
				t.Fatal("no settings asked for")
			}
			if got := seed.settingsWanted[0]; got.SyncBinlog == nil || *got.SyncBinlog != 5 || got.FlushLogAtTrxCommit == nil || *got.FlushLogAtTrxCommit != 1 {
				t.Fatalf("settings asked for = %+v", got)
			}
		})
	}
}

// A cleanup that is done is so for the my.cnf it read. One that changed since
// to a value that cannot be put back gets it checked again before the record
// of the attempt goes, which a target that is not ready is enough for.
func TestInitRestoreRetrySyncsFullyAfterTheConfigurationChanged(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := initSettingsFixture(t)
	configure := func(conf mysqlConf) {
		t.Helper()
		fg := fetchGroup(t, c, "lion")
		fg.Spec.MysqlConf = conf
		if err := c.Update(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	configure(mysqlConf{"innodb_flush_log_at_trx_commit": "0"})
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if got := seed.settingsWanted[len(seed.settingsWanted)-1]; *got.FlushLogAtTrxCommit != 0 || !r.initRestoreCleanupOf(fetchGroup(t, c, "lion")).done {
		t.Fatalf("the cleanup asked for %+v", got)
	}
	configure(mysqlConf{"maximum_innodb_flush_log_at_trx_commit": "2"})
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	deploy := primaryReadyDeployment("lion", "iad")
	if err := c.Get(ctx, client.ObjectKeyFromObject(deploy), deploy); err != nil {
		t.Fatal(err)
	}
	deploy.Generation, deploy.Status.ReadyReplicas = 2, 0
	if err := c.Update(ctx, deploy); err != nil {
		t.Fatal(err)
	}
	seed.settingsErr = errors.New("i/o timeout")
	if rs, wait := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseFailed || rs.JobName != job.Name || wait == 0 {
		t.Fatalf("the record is gone before the settings are set: %+v, wait %v", rs, wait)
	}
	seed.settingsErr = nil
	if rs, _ := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhasePending || rs.JobName != "" {
		t.Fatalf("restore = %+v, want it to wait for the Deployment", rs)
	}
	if got := seed.settingsWanted[len(seed.settingsWanted)-1]; got.FlushLogAtTrxCommit == nil || *got.FlushLogAtTrxCommit != 1 {
		t.Fatalf("the retry asked for %+v", got)
	}
}

// The Job is still there, but the seed's volume may not be the one it loaded.
func TestInitRestoreWithoutARecordedServerNeedsItsVolume(t *testing.T) {
	ctx := context.Background()
	created := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		name  string
		claim func(*corev1.PersistentVolumeClaim) error // changes the claim the API server has
		want  v1beta1.BackupPhase
		why   string
	}{
		{name: "older than the Job", claim: func(p *corev1.PersistentVolumeClaim) error {
			p.CreationTimestamp = metav1.NewTime(created.Add(-time.Second))
			return nil
		}, want: v1beta1.BackupPhaseSucceeded},
		{name: "from the same second", claim: func(p *corev1.PersistentVolumeClaim) error { p.CreationTimestamp = metav1.NewTime(created); return nil }, want: v1beta1.BackupPhaseSucceeded},
		{name: "newer than the Job", claim: func(p *corev1.PersistentVolumeClaim) error {
			p.CreationTimestamp = metav1.NewTime(created.Add(time.Second))
			return nil
		}, want: v1beta1.BackupPhaseFailed, why: "was created after that Job"},
		{name: "being deleted", claim: func(p *corev1.PersistentVolumeClaim) error {
			p.DeletionTimestamp = &metav1.Time{Time: created}
			return nil
		}, want: v1beta1.BackupPhaseFailed, why: "is being deleted"},
		{name: "gone", claim: func(p *corev1.PersistentVolumeClaim) error {
			return apierrors.NewNotFound(corev1.Resource("persistentvolumeclaims"), p.Name)
		}, want: v1beta1.BackupPhaseFailed, why: "is gone"},
		{name: "no answer", claim: func(*corev1.PersistentVolumeClaim) error { return errors.New("the API server is overloaded") }, want: v1beta1.BackupPhaseRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, _, job := initSettingsFixture(t)
			job.CreationTimestamp = metav1.NewTime(created)
			if err := c.Update(ctx, job); err != nil {
				t.Fatal(err)
			}
			endRestoreJob(t, c, job, batchv1.JobComplete)
			if getJob(t, c, job).CreationTimestamp.IsZero() {
				t.Fatal("the Job has no creation time")
			}
			r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := w.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if p, ok := obj.(*corev1.PersistentVolumeClaim); ok {
						return tc.claim(p)
					}
					return nil
				}})
			_, err := r.reconcileRestoreJob(ctx, fetchGroup(t, c, "lion"))
			fg := fetchGroup(t, c, "lion")
			if rs := fg.Status.Restore; (err != nil) != (tc.want == v1beta1.BackupPhaseRunning) || rs.Phase != tc.want || !strings.Contains(rs.Message, tc.why) {
				t.Fatalf("err = %v, restore = %+v, want %s", err, rs, tc.want)
			}
			if tc.want == v1beta1.BackupPhaseFailed {
				if _, ready := initRestoreReadyCondition(fg); !strings.Contains(ready, "then delete the restore Job") {
					t.Fatalf("the Job is still there to delete: %s", ready)
				}
			}
		})
	}
}

// The cache can go on showing a completed Job that is gone. Where nothing
// recorded the server it loaded, only the API server's Job certifies it.
func TestInitRestoreWithoutARecordedServerNeedsItsJob(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		live func(*batchv1.Job) error // changes the Job the API server has
		want v1beta1.BackupPhase
	}{
		{name: "still there", live: func(*batchv1.Job) error { return nil }, want: v1beta1.BackupPhaseSucceeded},
		{name: "gone", live: func(j *batchv1.Job) error { return apierrors.NewNotFound(batchv1.Resource("jobs"), j.Name) }, want: v1beta1.BackupPhaseFailed},
		{name: "another one", live: func(j *batchv1.Job) error { j.UID = "another"; return nil }, want: v1beta1.BackupPhaseFailed},
		{name: "being deleted", live: func(j *batchv1.Job) error { j.DeletionTimestamp = &metav1.Time{Time: time.Now()}; return nil }, want: v1beta1.BackupPhaseFailed},
		{name: "no answer", live: func(*batchv1.Job) error { return errors.New("the API server is overloaded") }, want: v1beta1.BackupPhaseRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// This checker cannot read a server_uuid, so none is recorded.
			r, c, seed, job := initSettingsFixture(t)
			if rs := fetchGroup(t, c, "lion").Status.Restore; restoreJobServerUUID(rs, job) != "" {
				t.Fatalf("a server is recorded: %+v", rs)
			}
			endRestoreJob(t, c, job, batchv1.JobComplete)
			settled := len(seed.settingsWanted)
			r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := w.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if j, ok := obj.(*batchv1.Job); ok {
						if len(seed.settingsWanted) == settled {
							t.Error("the Job is read before its target is settled")
						}
						return tc.live(j)
					}
					return nil
				}})
			_, err := r.reconcileRestoreJob(ctx, fetchGroup(t, c, "lion"))
			rs := fetchGroup(t, c, "lion").Status.Restore
			if (err != nil) != (tc.want == v1beta1.BackupPhaseRunning) || rs.Phase != tc.want {
				t.Fatalf("err = %v, restore = %+v, want %s", err, rs, tc.want)
			}
			if rs.Phase == v1beta1.BackupPhaseFailed && (!strings.Contains(rs.Message, "nothing recorded which MySQL server it loaded") || !strings.HasSuffix(rs.Message, restoreJobGone)) {
				t.Fatalf("message = %s", rs.Message)
			}
		})
	}
}

// An operator that knows no MySQL server yet does not certify such a restore
// either.
func TestInitRestoreWithoutItsJobOrServerIsNotCertified(t *testing.T) {
	r, c, _, job := initSettingsFixture(t)
	fg := fetchGroup(t, c, "lion")
	fg.Status.Restore.CompletionTime = ptrTime(time.Now())
	if err := c.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	r.Runner = nil
	if rs, _ := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseFailed || !strings.Contains(rs.Message, "nothing recorded which MySQL server it loaded") {
		t.Fatalf("restore = %+v", rs)
	}
}

// The Job was created moments ago and only the API server knows it: neither
// the cache's answer nor a target that is not ready takes the record back.
func TestInitRestoreKeepsTheRecordOfAJobTheCacheMisses(t *testing.T) {
	r, c, _, job := initSettingsFixture(t)
	fg := fetchGroup(t, c, "lion")
	fg.Status.Sites[0].State = v1beta1.SiteStateUnreachable
	if err := c.Status().Update(context.Background(), fg); err != nil {
		t.Fatal(err)
	}
	r.APIReader = c
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, w client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*batchv1.Job); ok {
				return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
			}
			return w.Get(ctx, key, obj, opts...)
		}})
	want := fetchGroup(t, c, "lion").Status.Restore
	if rs, wait := stepInitRestore(t, r, c); wait == 0 || !reflect.DeepEqual(rs, want) || rs.JobUID != string(job.UID) {
		t.Fatalf("restore = %+v, wait %v, was %+v", rs, wait, want)
	}
}

// No Job is created, and no setting put to a value, from a spec that the
// cache has not caught up with.
func TestInitRestoreRetryWaitsForTheCurrentSpec(t *testing.T) {
	ctx := context.Background()
	r, c, seed, job := initSettingsFixture(t)
	endRestoreJob(t, c, job, batchv1.JobFailed)
	stepInitRestore(t, r, c)
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	stale := fetchGroup(t, c, "lion")
	stale.Generation--
	was := len(seed.settingsWanted)
	wait, err := r.reconcileRestoreJob(ctx, stale)
	if _, created := restoreJobExists(t, c, job.Name); err != nil || created || wait == 0 || len(seed.settingsWanted) != was {
		t.Fatalf("Job created: %v, wait %v, err %v, settings ensured %d times, before %d", created, wait, err, len(seed.settingsWanted), was)
	}
	stepInitRestore(t, r, c)
	if _, created := restoreJobExists(t, c, job.Name); !created {
		t.Fatal("no Job from the current spec")
	}
}

// A success that could not be stored is not acted on.
func TestInitRestoreStoresTheVerdictBeforeAnythingElse(t *testing.T) {
	r, c, seed, job := initSettingsFixture(t)
	endRestoreJob(t, c, job, batchv1.JobComplete)
	r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("apiserver unavailable")
		}})
	if wait, err := r.reconcileRestoreJob(context.Background(), fetchGroup(t, c, "lion")); err != nil || wait == 0 || len(seed.settingsWanted) != 1 {
		t.Fatalf("wait %v, err %v, settings ensured %d times", wait, err, len(seed.settingsWanted))
	}
}

// The redo log capacity is no reason to hold a restore up. Only the value
// the Job set is undone.
func TestInitRestoreRedoCapacityHoldsNothingUp(t *testing.T) {
	r, c, seed, job := initSettingsFixtureWith(t, func(_ *TopologyManager, seed *mockMySQL) { seed.redoCapacityErr = errors.New("access denied") })
	events := r.Recorder.(*record.FakeRecorder)
	if n := drainEventsMatching(events, v1beta1.EventRestoreSettingsNotRestored); n != 0 {
		t.Fatal("an event before anything was restored")
	}
	endRestoreJob(t, c, job, batchv1.JobComplete)
	if rs, _ := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseSucceeded {
		t.Fatalf("restore = %+v", rs)
	}
	if n := drainEventsMatching(events, "SET GLOBAL innodb_redo_log_capacity = DEFAULT"); n != 1 {
		t.Fatalf("%d warnings with the remedy, want one", n)
	}
	if !slices.Equal(seed.redoCapacityResets, []uint64{1 << 30, 1 << 30}) {
		t.Fatalf("undone from %d, want the capacity a restore sets, before and after the Job", seed.redoCapacityResets)
	}
}

func TestRaisedRedoLogCapacity(t *testing.T) {
	job := func(doc string) *batchv1.Job {
		j := &batchv1.Job{}
		j.Spec.Template.Spec.Containers = []corev1.Container{{Env: []corev1.EnvVar{{Name: restoreSettingsEnvName, Value: doc}}}}
		return j
	}
	sized := fgWithBackup()
	sized.Spec.MysqlConf = mysqlConf{"innodb_redo_log_capacity": "2G"}
	for _, tc := range []struct {
		name string
		fg   *v1beta1.MysqlFailoverGroup
		job  *batchv1.Job
		want uint64
	}{
		{name: "the Job's own value", fg: fgWithBackup(), job: job(`{"redoCapacityBytes":2147483648}`), want: 2 << 30},
		{name: "the Job set none", fg: fgWithBackup(), job: job(`{"redoCapacityBytes":0}`)},
		{name: "an untuned Job", fg: fgWithBackup(), job: &batchv1.Job{}},
		{name: "the Job is gone", fg: fgWithBackup(), want: uint64(restoreRedoCapacity(fgWithBackup(), "iad"))},
		{name: "the my.cnf sizes the redo log", fg: sized, job: job(`{"redoCapacityBytes":2147483648}`)},
	} {
		if got := raisedRedoLogCapacity(tc.fg, "iad", tc.job); got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.want)
		}
	}
}

// Whatever Job ran, and also when the operator knows of none, the redo log
// has to read ON. A server that was not reached is not asked again on a
// second connection.
func TestInitRestoreNeedsTheRedoLogToReadOn(t *testing.T) {
	r, c, seed, job := initSettingsFixture(t)
	seed.redoLogErr = errors.New("Error 1227 (42000): access denied")
	endRestoreJob(t, c, job, batchv1.JobComplete)
	rs, wait := stepInitRestore(t, r, c)
	if rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 || !strings.Contains(rs.Message, reasonRedoLogNotOn) {
		t.Fatalf("restore = %+v, wait %v, want it to need an affirmative ON", rs, wait)
	}
	fg := fetchGroup(t, c, "lion")
	kept := job.DeepCopy()
	for i, e := range kept.Spec.Template.Spec.Containers[0].Env {
		if e.Name == restoreSettingsEnvName {
			kept.Spec.Template.Spec.Containers[0].Env[i].Value = strings.Replace(e.Value, `"disableRedoLog":true`, `"disableRedoLog":false`, 1)
		}
	}
	if !jobDisablesRedoLog(job) || jobDisablesRedoLog(kept) {
		t.Fatal("the fixture's Jobs do not differ")
	}
	for _, known := range []*batchv1.Job{kept, nil} {
		if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", "", known); err == nil {
			t.Fatalf("no error without an affirmative ON, Job known: %v", known != nil)
		}
	}
	seed.redoLogErr, seed.redoLogOff, seed.redoLogEnables = nil, true, 0
	seed.settingsErr = fmt.Errorf("%w: i/o timeout", mysql.ErrRestoreSettingsUnread)
	if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", "", job); err == nil || seed.redoLogEnables != 0 {
		t.Fatalf("err = %v, redo log statements %d on a server that was not reached", err, seed.redoLogEnables)
	}
}

// While a load without the redo log may run on the seed, its Deployment is
// not replaced, also when the strategy became Recreate meanwhile. The other
// sites follow the spec, and the seed does once the pod has stopped.
func TestRecreateDuringALoadWithoutRedoLogHoldsTheSeed(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	ctx := context.Background()
	fg := fgInitFromMysqlBackup()
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret())
	key := client.ObjectKeyFromObject(fg)
	reconcile := func() ctrl.Result {
		t.Helper()
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	image := func(site string) string {
		t.Helper()
		var d appsv1.Deployment
		if err := c.Get(ctx, client.ObjectKey{Namespace: fg.Namespace, Name: resourceName(fg.Name, site)}, &d); err != nil {
			t.Fatal(err)
		}
		return d.Spec.Template.Spec.Containers[0].Image
	}
	reconcile()
	old := image("iad")
	job, err := r.buildRestoreJob(ctx, fetchGroup(t, c, fg.Name), "iad", "creds")
	if err != nil || !jobDisablesRedoLog(job) {
		t.Fatalf("job disables the redo log: %v, %v", jobDisablesRedoLog(job), err)
	}
	if err := c.Create(ctx, job); err != nil {
		t.Fatal(err)
	}
	pod := jobPodFor(job, "restore-pod", corev1.PodRunning, job.Spec.Template.Labels)
	pod.Spec = job.Spec.Template.Spec
	if err := c.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	live := fetchGroup(t, c, fg.Name)
	live.Spec.UpdateStrategy.Type, live.Spec.Image = v1beta1.UpdateStrategyRecreate, "mysql:9.7.1"
	if err := c.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	if res := reconcile(); image("iad") != old || res.RequeueAfter == 0 {
		t.Fatalf("the seed runs %s, was %s, requeue %v; want it held during the load", image("iad"), old, res.RequeueAfter)
	}
	if image("pdx") != "mysql:9.7.1" {
		t.Fatal("the other site does not follow the spec")
	}
	// The Job is gone, its pod still loads.
	if err := c.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	if reconcile(); image("iad") != old {
		t.Fatal("the seed was replaced under a running pod of a deleted Job")
	}
	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if reconcile(); image("iad") != "mysql:9.7.1" {
		t.Fatal("the seed is still held after the load")
	}
}

// An interrupted load leaves the redo log off, and the strategy may have
// become Recreate meanwhile: the seed's Deployment is not replaced before the
// log is back on. A server that does not answer is held while its container is
// Ready.
func TestRecreateHoldsTheSeedUntilItsRedoLogIsOn(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	ctx := context.Background()
	never := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	noAnswer := func(err error) func(*TopologyManager, *mockMySQL) {
		return func(_ *TopologyManager, m *mockMySQL) { m.redoLogErr = fmt.Errorf("list the sessions: %w", err) }
	}
	for _, tc := range []struct {
		name      string
		prepare   func(*TopologyManager, *mockMySQL)
		noManager bool
		noJob     bool // no restore Job was ever created
		gone      bool // the seed's Deployment
		succeeded bool
		untouched bool   // no statement is sent
		held      string // the reason, "" for replaced
		pod       string // the seed's: "ready", "not ready", "lost", "" for none
		listErr   bool   // its pods cannot be listed
	}{
		{name: "on"},
		{name: "off, and turned on at once", prepare: func(_ *TopologyManager, m *mockMySQL) { m.redoLogOff = true }},
		{name: "off, and it does not turn on", held: "access denied",
			prepare: func(_ *TopologyManager, m *mockMySQL) {
				m.redoLogOff, m.onEnableRedoLog = true, func(context.Context) error { return errors.New("access denied") }
			}},
		{name: "being switched by another session", held: errRedoLogEnabling.Error(),
			prepare: func(_ *TopologyManager, m *mockMySQL) {
				m.redoLogOff, m.onEnableRedoLog = true, func(context.Context) error { return mysql.ErrRedoLogSwitching }
			}},
		{name: "on, but a statement that switches it still runs", held: errRedoLogEnabling.Error(),
			prepare: func(_ *TopologyManager, m *mockMySQL) { m.redoLogErr = mysql.ErrRedoLogSwitching }},
		{name: "being turned on, and the server is too busy to answer", held: "i/o timeout",
			prepare: func(tm *TopologyManager, m *mockMySQL) {
				m.onEnableRedoLog = never
				if _, err := tm.startRestoreWork(&tm.redoLogEnable, "iad", redoLogEnableTimeout, errRedoLogEnabling, mysql.ErrRedoLogSwitching, m.EnableRedoLog); err != nil {
					t.Fatal(err)
				}
				m.redoLogErr = errors.New("i/o timeout")
			}},
		{name: "the server refuses to say", held: "1040",
			prepare: func(_ *TopologyManager, m *mockMySQL) {
				m.redoLogErr = &mysqldriver.MySQLError{Number: 1040, Message: "Too many connections"}
			}},
		{name: "the server never let the operator in without TLS", prepare: func(_ *TopologyManager, m *mockMySQL) {
			m.redoLogErr = &mysqldriver.MySQLError{Number: 3159, Message: "Connections using insecure transport are prohibited while --require_secure_transport=ON."}
		}},
		{name: "another server than the one loaded", untouched: true, prepare: func(tm *TopologyManager, m *mockMySQL) {
			m.redoLogOff = true
			tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: m, uuid: func() (string, error) { return "server-b", nil }}
		}},
		{name: "a server that refuses to say which one it is", untouched: true, held: "1040", prepare: func(tm *TopologyManager, m *mockMySQL) {
			m.redoLogOff = true
			tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: m, uuid: func() (string, error) {
				return "", &mysqldriver.MySQLError{Number: 1040, Message: "Too many connections"}
			}}
		}},
		{name: "no answer", prepare: noAnswer(errors.New("connection refused"))},
		{name: "no answer from a mysqld that is not Ready", pod: "not ready", prepare: noAnswer(errors.New("connection refused"))},
		{name: "no answer from a Ready mysqld", pod: "ready", held: "i/o timeout", prepare: noAnswer(errors.New("i/o timeout"))},
		{name: "a Ready mysqld does not say which one it is", pod: "ready", held: "i/o timeout", untouched: true, prepare: func(tm *TopologyManager, m *mockMySQL) {
			tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: m, uuid: func() (string, error) { return "", errors.New("i/o timeout") }}
		}},
		{name: "no answer from a Ready mysqld before any restore Job", pod: "ready", noJob: true, prepare: noAnswer(errors.New("i/o timeout"))},
		{name: "refused by a Ready mysqld before any restore Job", pod: "ready", noJob: true, prepare: noAnswer(&mysqldriver.MySQLError{Number: 1040, Message: "Too many connections"})},
		{name: "no answer from a node that is lost", pod: "lost", prepare: noAnswer(errors.New("i/o timeout"))},
		{name: "no answer, and the pods cannot be listed", pod: "not ready", listErr: true, held: "the API server is overloaded", prepare: noAnswer(errors.New("i/o timeout"))},
		{name: "a Ready mysqld that lets nobody in without TLS", pod: "ready", prepare: noAnswer(&mysqldriver.MySQLError{Number: 3159, Message: "require_secure_transport=ON"})},
		{name: "a Ready mysqld with an expired certificate", pod: "ready", prepare: noAnswer(&tls.CertificateVerificationError{Err: errors.New("certificate has expired")})},
		{name: "a Ready mysqld that refuses the operator's certificate under TLS 1.2", pod: "ready", prepare: noAnswer(&net.OpError{Op: "remote error", Err: errors.New("tls: bad certificate")})},
		{name: "a Ready mysqld without TLS", pod: "ready", prepare: noAnswer(mysqldriver.ErrNoTLS)},
		{name: "no manager yet", noManager: true, held: errNoTopologyManager.Error()},
		{name: "a missing Deployment is created", noManager: true, gone: true},
		{name: "after the restore", noManager: true, succeeded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := fgInitFromMysqlBackup()
			r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret())
			key := client.ObjectKeyFromObject(fg)
			reconcile := func(ctx context.Context) ctrl.Result {
				t.Helper()
				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			reconcile(ctx)
			deployment := func(site string) *appsv1.Deployment {
				t.Helper()
				var d appsv1.Deployment
				if err := c.Get(ctx, client.ObjectKey{Namespace: fg.Namespace, Name: resourceName(fg.Name, site)}, &d); err != nil {
					t.Fatal(err)
				}
				return &d
			}
			if tc.gone {
				if err := c.Delete(ctx, deployment("iad")); err != nil {
					t.Fatal(err)
				}
			}
			live := fetchGroup(t, c, fg.Name)
			live.Spec.UpdateStrategy.Type, live.Spec.Image = v1beta1.UpdateStrategyRecreate, "mysql:9.7.1"
			if err := c.Update(ctx, live); err != nil {
				t.Fatal(err)
			}
			live.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseFailed, JobName: "restore", TargetSite: "iad", TargetServerUUID: "server-a"}
			if tc.succeeded {
				live.Status.Restore.Phase = v1beta1.BackupPhaseSucceeded
			}
			if tc.noJob {
				live.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhasePending, TargetSite: "iad"}
			}
			if err := c.Status().Update(ctx, live); err != nil {
				t.Fatal(err)
			}
			tm, mocks := withFenceRunner(r, c, live)
			if tc.prepare != nil {
				tc.prepare(tm, mocks["iad"])
			}
			if tc.noManager {
				delete(r.Runner.managers, key)
			}
			if tc.pod != "" {
				pod := primaryFencedPod(fg.Name, "iad")
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "sidecar", Ready: true}, {Name: "mysql", Ready: tc.pod != "not ready"}}
				if tc.pod == "lost" {
					pod.Finalizers = []string{"test/node-is-gone"}
				}
				if err := c.Create(ctx, pod); err != nil {
					t.Fatal(err)
				}
				if tc.pod == "lost" {
					if err := c.Delete(ctx, pod); err != nil {
						t.Fatal(err)
					}
				}
			}
			if tc.listErr {
				r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
					List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						listed := &client.ListOptions{}
						listed.ApplyOptions(opts)
						if _, ok := list.(*corev1.PodList); ok && listed.LabelSelector.Matches(labels.Set{labelAppName: "mysql", labelInstance: fg.Name, v1beta1.SiteLabel: "iad"}) {
							return errors.New("the API server is overloaded")
						}
						return w.List(ctx, list, opts...)
					}})
			}
			var logs bytes.Buffer
			reconcile(log.IntoContext(ctx, logr.FromSlogHandler(slog.NewTextHandler(&logs, nil))))
			tm.abortRestoreWork()
			tm.joinWork()
			if held := deployment("iad").Spec.Template.Spec.Containers[0].Image != "mysql:9.7.1"; held != (tc.held != "") {
				t.Fatalf("held: %v, want %q\n%s", held, tc.held, logs.String())
			}
			if strings.Contains(logs.String(), "redo log is not back on after its restore's load") != (tc.held != "") || !strings.Contains(logs.String(), tc.held) {
				t.Fatalf("want a hold for %q in the log:\n%s", tc.held, logs.String())
			}
			if deployment("pdx").Spec.Template.Spec.Containers[0].Image != "mysql:9.7.1" {
				t.Fatal("the other site does not follow the spec")
			}
			if tc.untouched && mocks["iad"].redoLogEnables != 0 {
				t.Fatal("the redo log was switched")
			}
		})
	}
}

// directReplicaOfSeed is a group whose initFromBackup restore has not
// succeeded and whose second site already replicates from the seed, for
// example because an administrator set it up by hand.
func directReplicaOfSeed(t *testing.T) (tm *TopologyManager, seed, peer *mockMySQL, applied func() string) {
	t.Helper()
	tm, mocks := fenceTopologyManager(fgInitFromMysqlBackup())
	seed, peer = mocks["iad"], mocks["pdx"]
	seed.gtidExecuted, peer.gtidExecuted = "a:1-9", "a:1-9"
	peer.replicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-iad"}
	tm.SetAutoBootstrapSuppressed(true)
	tm.SetInitRestoreSeed("iad")
	tm.bootstrap = NewBootstrapController(testLogger())
	tm.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	var mu sync.Mutex
	var sites []string
	tm.ApplyUpdate = func(_ context.Context, site string) error {
		mu.Lock()
		defer mu.Unlock()
		sites = append(sites, site)
		return nil
	}
	return tm, seed, peer, func() string {
		tm.joinWork()
		mu.Lock()
		defer mu.Unlock()
		return strings.Join(sites, ",")
	}
}

// With a real direct replica present, the ordered update could hand the seed
// off to it and roll the seed. Until the restore has succeeded it updates the
// follower only.
func TestInitRestoreSeedIsNotHandedOffToADirectReplica(t *testing.T) {
	tm, seed, peer, applied := directReplicaOfSeed(t)
	tm.SetFenceGateCoverageForTest(tm.clock.Now().Add(-time.Hour))
	pollN(tm, 3)
	tm.SetSpecDriftSites([]string{"iad", "pdx"})
	for range 5 {
		pollN(tm, 1)
		tm.joinWork()
	}
	if got := applied(); got != "pdx" {
		t.Fatalf("updated sites = %q, want the follower only", got)
	}
	if !peer.readOnly || seed.readOnly || seed.superReadOnlyCalls != 0 {
		t.Fatal("the seed was handed off")
	}
	tm.mu.RLock()
	drift := slices.Clone(tm.specDriftSites)
	tm.mu.RUnlock()
	if !slices.Equal(drift, []string{"iad"}) {
		t.Fatalf("drift = %v, want the seed's kept", drift)
	}

	// What held it is the unfinished restore.
	tm.SetAutoBootstrapSuppressed(false)
	if !tm.checkUpdate(context.Background()) {
		t.Fatal("the seed's update does not start after the restore")
	}
	applied()
	if peer.readOnly {
		t.Fatal("the update did not hand the seed off after the restore")
	}
}

// No clone runs in the group before the restore has succeeded, whoever asks,
// and no planned failover moves the primary off the seed.
func TestInitRestoreSeedIsNoDonor(t *testing.T) {
	ctx := context.Background()
	tm, seed, peer, _ := directReplicaOfSeed(t)
	pollN(tm, 3)
	tm.SetRecloneSite("pdx")
	pollN(tm, 3)
	for _, source := range []string{"reclone", "auto-clone", "fresh-deploy"} {
		if tm.startBootstrapByName(ctx, "iad", "pdx", source) {
			t.Fatalf("a clone (%s) started", source)
		}
	}
	if _, why := tm.claimBootstrap("pdx", "auto-clone", 0); why != bootstrapRefusedInitRestore {
		t.Fatalf("claim refused with %q", why)
	}
	tm.joinWork()
	if seed.cloneCalls+peer.cloneCalls != 0 {
		t.Fatal("a site was cloned")
	}
	tm.mu.Lock()
	d, _, decided := tm.plannedClaimRefusalLocked(PlannedClaimRequest{RunID: "r1", Target: "pdx"})
	tm.mu.Unlock()
	if !decided || d.WaitReason != v1beta1.PlannedFailoverWaitRestoreInFlight {
		t.Fatalf("planned failover claim = %+v, decided %v", d, decided)
	}
	tm.SetAutoBootstrapSuppressed(false)
	pollN(tm, 1)
	tm.joinWork()
	if peer.cloneCalls != 1 {
		t.Fatalf("%d clones after the restore, want the one asked for", peer.cloneCalls)
	}

	// The annotation is refused with a reason before it gets there.
	for phase, refused := range map[v1beta1.BackupPhase]bool{"": true, v1beta1.BackupPhaseRunning: true, v1beta1.BackupPhaseFailed: true, v1beta1.BackupPhaseSucceeded: false} {
		fg := fgInitFromMysqlBackup()
		fg.UID = "uid-lion"
		if phase != "" {
			fg.Status.Restore = &v1beta1.RestoreStatus{Phase: phase}
		}
		err := validateRecloneRequest(fg, parseRecloneAnnotation(recloneAnnotationValue(fg, "pdx")))
		if (err != nil) != refused || refused && !strings.Contains(err.Error(), "initFromBackup restore has not succeeded") {
			t.Errorf("restore %q: err = %v, refused: want %v", phase, err, refused)
		}
	}
}

// A group whose first spec was wrong stays repairable while its seed is not
// rolled: a site's Deployment that was deleted is created from the current
// spec.
func TestInitRestoreSeedDeploymentIsRecreatedFromTheCurrentSpec(t *testing.T) {
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	ctx := context.Background()
	fg := fgInitFromMysqlBackup()
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret())
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fg)}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	live := fetchGroup(t, c, fg.Name)
	live.Spec.Image = "mysql:9.7.1"
	if err := c.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	var seed appsv1.Deployment
	key := client.ObjectKey{Namespace: fg.Namespace, Name: resourceName(fg.Name, "iad")}
	if err := c.Get(ctx, key, &seed); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &seed); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	seed = appsv1.Deployment{}
	if err := c.Get(ctx, key, &seed); err != nil || seed.Spec.Template.Spec.Containers[0].Image != "mysql:9.7.1" {
		t.Fatalf("seed = %v, %v", seed.Spec.Template.Spec.Containers, err)
	}
}

// A pod of a failed or lost single-schema Job can still run and turn
// local_infile on again, so the run ends only after it stopped and the
// setting was put back once a manager is there to do it.
func TestFailedSchemaRestoreWaitsForItsPods(t *testing.T) {
	ctx := context.Background()
	for _, lost := range []bool{false, true} {
		fg := fgInPlaceRestore("orders")
		start := metav1.NewTime(time.Now().Add(-time.Minute))
		fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceRestoring, TargetSite: "iad",
			JobName: inPlaceRestoreJobName("lion", "iad"), RunConfirm: fg.Spec.RestoreInPlace.Confirm, StartTime: &start,
			Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeSchema, Schema: "orders"}}
		labels := map[string]string{labelAppName: restoreJobAppName, v1beta1.FailoverGroupLabel: fg.Name}
		job := runningInPlaceJob(fg, "iad", fg.Spec.RestoreInPlace.Confirm, time.Now())
		job.Labels = labels
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
		pod := jobPodFor(job, "restore-pod", corev1.PodRunning, labels)
		objs := []client.Object{fg, succeededSeedBackup(), operatorCredsSecret(), pod}
		if !lost {
			objs = append(objs, job)
		}
		r, c := newReconciler(objs...)
		r.Recorder = record.NewFakeRecorder(50)
		_, mocks := withFenceRunner(r, c, fg)
		manager := r.Runner.managers[client.ObjectKeyFromObject(fg)]
		mocks["iad"].settingsErr = errors.New("access denied")
		waits := func(why string) {
			t.Helper()
			wait, err := r.inPlaceRestoring(ctx, fg)
			if err != nil || wait == 0 || fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceRestoring || len(mocks["iad"].settingsWanted) != 0 {
				t.Fatalf("Job lost: %v, %s: wait %v, err %v, restore %+v, settings %v", lost, why, wait, err, fg.Status.RestoreInPlace, mocks["iad"].settingsWanted)
			}
		}
		waits("its pod runs")
		pod.Status.Phase = corev1.PodFailed
		if err := c.Status().Update(ctx, pod); err != nil {
			t.Fatal(err)
		}
		delete(r.Runner.managers, client.ObjectKeyFromObject(fg))
		waits("no manager")
		if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), v1beta1.EventRestoreSettingsNotRestored); n != 0 {
			t.Fatal("an event while waiting")
		}
		r.Runner.managers[client.ObjectKeyFromObject(fg)] = manager
		if _, err := r.inPlaceRestoring(ctx, fg); err != nil {
			t.Fatal(err)
		}
		if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceFailed || len(mocks["iad"].settingsWanted) != 1 {
			t.Fatalf("Job lost: %v: restore = %+v, settings %v", lost, fg.Status.RestoreInPlace, mocks["iad"].settingsWanted)
		}
		if n := drainEventsMatching(r.Recorder.(*record.FakeRecorder), "SET GLOBAL local_infile = OFF"); n != 1 {
			t.Fatalf("%d warnings with the remedy, want one", n)
		}
	}
}

// The run freezes failover until it is stamped, so nothing here waits for
// long: not for a pod whose node is gone, not for a Job condition, and not
// for anything past a minute.
func TestFailedSchemaRestoreNeverHoldsFailoverForLong(t *testing.T) {
	ctx := context.Background()
	past, future := metav1.NewTime(time.Now().Add(-time.Second)), metav1.NewTime(time.Now().Add(time.Hour))
	for _, tc := range []struct {
		name      string
		deletion  *metav1.Time
		noManager bool
		lateBy    time.Duration
		listErr   bool
		wait      bool
		attempts  int
		warning   string
	}{
		{name: "a pod past its deletion", deletion: &past, attempts: 1, warning: reasonPodsNotStopped},
		{name: "a pod still in its grace period", deletion: &future, wait: true},
		{name: "a running pod", wait: true},
		{name: "a running pod after a minute", lateBy: time.Minute, attempts: 1, warning: reasonPodsNotStopped},
		{name: "pods that cannot be listed", listErr: true, wait: true},
		{name: "pods that cannot be listed for a minute", listErr: true, lateBy: time.Minute, attempts: 1, warning: reasonPodsNotStopped},
		{name: "no manager", deletion: &past, noManager: true, wait: true},
		{name: "no manager for a minute", deletion: &past, noManager: true, lateBy: time.Minute, warning: reasonNoManager},
	} {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, Job lost %v", tc.name, lost), func(t *testing.T) {
				fg := fgInPlaceRestore("orders")
				start := metav1.NewTime(time.Now().Add(-time.Minute))
				fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceRestoring, TargetSite: "iad", RunID: "run-1",
					JobName: inPlaceRestoreJobName("lion", "iad"), RunConfirm: fg.Spec.RestoreInPlace.Confirm, StartTime: &start,
					Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeSchema, Schema: "orders"}}
				labels := map[string]string{labelAppName: restoreJobAppName, v1beta1.FailoverGroupLabel: fg.Name}
				job := runningInPlaceJob(fg, "iad", fg.Spec.RestoreInPlace.Confirm, time.Now())
				job.Labels = labels
				// Judged by the failed counter: no condition was written.
				job.Spec.BackoffLimit = ptr32(0)
				job.Status.Failed = 1
				pod := jobPodFor(job, "restore-pod", corev1.PodRunning, labels)
				pod.DeletionTimestamp, pod.Finalizers = tc.deletion, []string{"test/node-is-gone"}
				objs := []client.Object{fg, succeededSeedBackup(), operatorCredsSecret(), pod}
				if !lost {
					objs = append(objs, job)
				}
				r, c := newReconciler(objs...)
				r.Recorder = record.NewFakeRecorder(50)
				_, mocks := withFenceRunner(r, c, fg)
				if tc.noManager {
					delete(r.Runner.managers, client.ObjectKeyFromObject(fg))
				}
				if tc.listErr {
					r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
						List: func(ctx context.Context, w client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
							if _, ok := list.(*corev1.PodList); ok {
								return errors.New("the API server is overloaded")
							}
							return w.List(ctx, list, opts...)
						}})
				}
				if tc.lateBy > 0 {
					if wait, err := r.inPlaceRestoring(ctx, fg); err != nil || wait == 0 {
						t.Fatalf("first pass: wait %v, err %v", wait, err)
					}
					w := r.restoreSettleStart[client.ObjectKeyFromObject(fg)]
					w.since = w.since.Add(-tc.lateBy)
					r.restoreSettleStart[client.ObjectKeyFromObject(fg)] = w
				}
				wait, err := r.inPlaceRestoring(ctx, fg)
				if err != nil {
					t.Fatal(err)
				}
				if tc.wait != (wait > 0) || inPlaceRestoreFreezesTopology(fg) != tc.wait || len(mocks["iad"].settingsWanted) != tc.attempts {
					t.Fatalf("wait %v, restore %+v, %d put-backs; want waiting: %v, %d put-backs",
						wait, fg.Status.RestoreInPlace, len(mocks["iad"].settingsWanted), tc.wait, tc.attempts)
				}
				events := strings.Join(drainEvents(r.Recorder.(*record.FakeRecorder)), "\n")
				if n := strings.Count(events, v1beta1.EventRestoreSettingsNotRestored); (n == 1) != (tc.warning != "") || n > 1 ||
					!strings.Contains(events, tc.warning) || tc.warning != "" && !strings.Contains(events, "SET GLOBAL local_infile = OFF") {
					t.Fatalf("events, want warning %q:\n%s", tc.warning, events)
				}
			})
		}
	}
}

// A terminal status that could not be stored is tried again soon: failover
// stays frozen until it is.
func TestFailedSchemaRestoreRetriesItsTerminalStatus(t *testing.T) {
	for _, lost := range []bool{false, true} {
		fg := fgInPlaceRestore("orders")
		start := metav1.NewTime(time.Now().Add(-time.Minute))
		fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceRestoring, TargetSite: "iad", RunID: "run-1",
			JobName: inPlaceRestoreJobName("lion", "iad"), RunConfirm: fg.Spec.RestoreInPlace.Confirm, StartTime: &start,
			Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeSchema, Schema: "orders"}}
		objs := []client.Object{fg, succeededSeedBackup(), operatorCredsSecret()}
		if !lost {
			job := runningInPlaceJob(fg, "iad", fg.Spec.RestoreInPlace.Confirm, time.Now())
			job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
			objs = append(objs, job)
		}
		r, c := newReconciler(objs...)
		withFenceRunner(r, c, fg)
		r.Client = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
			SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
				return errors.New("etcd leader changed")
			}})
		wait, err := r.inPlaceRestoring(context.Background(), fg)
		if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceRestoring || wait == 0 && err == nil {
			t.Fatalf("Job lost %v: wait %v, err %v, restore %+v", lost, wait, err, fg.Status.RestoreInPlace)
		}
	}
}

// The fence release puts the settings back, so Resuming does not do it too
// and a failure is reported once.
func TestResumingLeavesTheSettingsToTheFenceRelease(t *testing.T) {
	ctx := context.Background()
	fg := fgInPlaceRestore("")
	off := false
	fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceResuming, TargetSite: "iad", JobName: "job",
		Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull}, ConfirmTokenUsed: fg.Spec.RestoreInPlace.Confirm}
	fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: "iad", ConfirmToken: fg.Spec.RestoreInPlace.Confirm,
		PriorOfflineMode: &off, PriorEventScheduler: "ON", SessionsEvicted: true}
	r, c := newReconciler(fg)
	r.Recorder = record.NewFakeRecorder(50)
	_, mocks := withFenceRunner(r, c, fg)
	primary := mocks["iad"]
	primary.settingsErr = fmt.Errorf("%w: i/o timeout", mysql.ErrRestoreSettingsUnread)
	if _, err := r.inPlaceResuming(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if fg.Status.RestoreInPlace.Phase != v1beta1.RestoreInPlaceSucceeded || len(primary.settingsWanted) != 0 {
		t.Fatalf("restore = %+v, settings ensured %d times", fg.Status.RestoreInPlace, len(primary.settingsWanted))
	}
	// A release that fails is retried, without another settings warning.
	primary.fenceErr = errors.New("i/o timeout")
	for range 2 {
		if _, err := r.reconcileRestoreOfflineFence(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	events := r.Recorder.(*record.FakeRecorder)
	if n := drainEventsMatching(events, v1beta1.EventRestoreSettingsNotRestored); n != 0 || fg.Status.RestoreOfflineFence == nil {
		t.Fatalf("%d settings warnings before the release", n)
	}
	primary.fenceErr = nil
	if _, err := r.reconcileRestoreOfflineFence(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if n := drainEventsMatching(events, v1beta1.EventRestoreSettingsNotRestored); n != 1 || fg.Status.RestoreOfflineFence != nil {
		t.Fatalf("%d settings warnings, fence %+v", n, fg.Status.RestoreOfflineFence)
	}
}

// A newer confirm does not start its run before the previous one's fence is
// released: the release puts back what that run changed, and only that run's
// status says that it may have changed anything.
func TestRearmingKeepsThePreviousRunsPutBack(t *testing.T) {
	fg := fgInPlaceRestore("")
	off := false
	previous := fg.Spec.RestoreInPlace.Confirm
	fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceSucceeded, TargetSite: "iad", JobName: "job", RunID: "run-1",
		Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull}, ConfirmTokenUsed: previous}
	fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: "iad", ConfirmToken: previous, RunID: "run-1",
		PriorOfflineMode: &off, PriorEventScheduler: "ON", SessionsEvicted: true}
	fg.Spec.RestoreInPlace.Confirm = "2026-04-18T14:00:00Z"
	r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret())
	events := record.NewFakeRecorder(50)
	r.Recorder = events
	_, mocks := withFenceRunner(r, c, fg)
	primary := mocks["iad"]
	primary.offlineMode, primary.settingsErr, primary.fenceErr = true, errors.New("access denied"), errors.New("i/o timeout")
	pass := func() {
		t.Helper()
		if _, err := r.reconcileInPlaceRestore(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
		if _, err := r.reconcileRestoreOfflineFence(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		pass()
	}
	if st := fg.Status.RestoreInPlace; st.RunID != "run-1" || fg.Status.RestoreOfflineFence == nil {
		t.Fatalf("restore = %+v, want the previous run's until its fence is released", st)
	}
	primary.fenceErr = nil
	drained := drainEventsMatching(events, v1beta1.EventRestoreSettingsNotRestored)
	pass()
	if fg.Status.RestoreOfflineFence != nil || len(primary.settingsWanted) == 0 || primary.settingsWanted[0].LocalInfile == nil {
		t.Fatalf("fence %+v, settings put back %+v", fg.Status.RestoreOfflineFence, primary.settingsWanted)
	}
	pass()
	if n := drainEventsMatching(events, v1beta1.EventRestoreSettingsNotRestored); drained != 0 || n != 1 {
		t.Fatalf("%d settings warnings before the release and %d after it, want one", drained, n)
	}
	if st := fg.Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlacePreflight || st.RunConfirm != fg.Spec.RestoreInPlace.Confirm {
		t.Fatalf("restore = %+v, want the new run", st)
	}
}

// A new in-place restore is refused, once and with the reason, until the
// bootstrap has succeeded, and starts by itself then.
func TestInPlaceRestoreWaitsForInitFromBackup(t *testing.T) {
	ctx := context.Background()
	fg := fgInitFromMysqlBackup()
	seedPublished(fg)
	site := fg.Spec.Sites[0].Name
	fg.Spec.RestoreInPlace = fgInPlaceRestore("orders").Spec.RestoreInPlace
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	r, c := newReconciler(fg, restoreHoldSeed(), primaryReadyDeployment("lion", site), operatorCredsSecret())
	events := record.NewFakeRecorder(200)
	r.Recorder = events
	pass := func() *v1beta1.MysqlFailoverGroup {
		t.Helper()
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fg)}); err != nil {
			t.Fatal(err)
		}
		return fetchGroup(t, c, "lion")
	}
	setRestore := func(phase v1beta1.BackupPhase) {
		t.Helper()
		live := fetchGroup(t, c, "lion")
		live.Status.Restore = &v1beta1.RestoreStatus{Phase: phase, JobName: restoreJobName("lion", site), TargetSite: site, CompletionTime: ptrTime(time.Now())}
		if err := c.Status().Update(ctx, live); err != nil {
			t.Fatal(err)
		}
	}
	refused := func(when string) {
		t.Helper()
		var live *v1beta1.MysqlFailoverGroup
		for range 3 {
			live = pass()
		}
		st := live.Status.RestoreInPlace
		if st == nil || st.Phase != v1beta1.RestoreInPlaceFailed || st.Message != inPlaceBeforeInitRestoreMessage || st.ConfirmTokenUsed != "" || st.JobName != "" {
			t.Fatalf("%s: status.restoreInPlace = %+v, want the refusal with the confirm unused", when, st)
		}
		version := live.ResourceVersion
		if live = pass(); live.ResourceVersion != version {
			t.Fatalf("%s: the refusal is written again", when)
		}
	}
	refused("while the bootstrap waits or runs")
	job, ok := restoreJobExists(t, c, restoreJobName("lion", site))
	if ok {
		endRestoreJob(t, c, job, batchv1.JobFailed)
	}
	setRestore(v1beta1.BackupPhaseFailed)
	refused("after the bootstrap failed")
	if n := drainEventsMatching(events, v1beta1.EventRestoreInPlaceRejected); n != 1 {
		t.Fatalf("%d %s events, want one", n, v1beta1.EventRestoreInPlaceRejected)
	}
	setRestore(v1beta1.BackupPhaseSucceeded)
	if st := pass().Status.RestoreInPlace; st.Phase != v1beta1.RestoreInPlacePreflight || st.RunConfirm != fg.Spec.RestoreInPlace.Confirm {
		t.Fatalf("status.restoreInPlace = %+v, want the run to start after the bootstrap", st)
	}
}

// An in-place restore that an earlier operator admitted before the bootstrap
// had succeeded ends before another bootstrap Job is created.
func TestAdmittedInPlaceRestoreGoesBeforeTheNextBootstrapJob(t *testing.T) {
	ctx := context.Background()
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	defer SetOperatorImageDefaults("", "")
	off := false
	full := &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull}
	for _, tc := range []struct {
		name    string
		set     func(*v1beta1.MysqlFailoverGroup)
		waits   bool
		repairs bool // the new confirm's run starts
	}{
		{name: "none", set: func(*v1beta1.MysqlFailoverGroup) {}},
		{name: "in Preflight", waits: true, set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlacePreflight, RunID: "run-1", RunConfirm: fg.Spec.RestoreInPlace.Confirm,
				Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeSchema, Schema: "orders"}, StartTime: ptrTime(time.Now())}
		}},
		{name: "ended, its fence not released", waits: true, set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceSucceeded, RunID: "run-1", TargetSite: "iad",
				ConfirmTokenUsed: fg.Spec.RestoreInPlace.Confirm, Scope: full}
			fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: "iad", RunID: "run-1", ConfirmToken: fg.Spec.RestoreInPlace.Confirm, PriorOfflineMode: &off}
		}},
		{name: "ended with a damaged dataset", waits: true, set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceFailed, RunID: "run-1", TargetSite: "iad",
				ConfirmTokenUsed: "2026-04-16T14:00:00Z", Scope: full, JobName: "job"}
			fg.Status.RestoreDamage = &v1beta1.RestoreDamageStatus{Site: "iad", OriginRunID: "run-1", Since: metav1.Now()}
			fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: "iad", RunID: "run-1", ConfirmToken: "2026-04-16T14:00:00Z", PriorOfflineMode: &off, PriorEventScheduler: "ON"}
			fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{Phase: v1beta1.RestoreReclonesHeld, Pending: []string{"pdx"}, ConfirmToken: "2026-04-16T14:00:00Z"}
			fg.Spec.RestoreInPlace.LoadOptions = nil // the repair
		}, repairs: true},
		{name: "ended", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceSucceeded, RunID: "run-1", TargetSite: "iad",
				ConfirmTokenUsed: fg.Spec.RestoreInPlace.Confirm, Scope: full}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := fgInitFromMysqlBackup()
			seedPublished(fg)
			fg.Spec.RestoreInPlace = fgInPlaceRestore("orders").Spec.RestoreInPlace
			// The bootstrap failed, and its Job was deleted for a retry.
			fg.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseFailed, JobName: restoreJobName("lion", "iad"), TargetSite: "iad", CompletionTime: ptrTime(time.Now())}
			tc.set(fg)
			r, c := newReconciler(fg, restoreHoldSeed(), primaryReadyDeployment("lion", "iad"), operatorCredsSecret())
			r.Recorder = record.NewFakeRecorder(200)
			_, mocks := withFenceRunner(r, c, fg)
			mocks["iad"].fenceErr = errors.New("i/o timeout")
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fg)}); err != nil {
				t.Fatal(err)
			}
			if _, created := restoreJobExists(t, c, restoreJobName("lion", "iad")); created == tc.waits {
				t.Fatalf("bootstrap Job created: %v; restore %+v, in place %+v", created, fetchGroup(t, c, "lion").Status.Restore, fetchGroup(t, c, "lion").Status.RestoreInPlace)
			}
			if st := fetchGroup(t, c, "lion").Status.RestoreInPlace; tc.repairs && (st.Phase != v1beta1.RestoreInPlacePreflight || st.RunConfirm != fg.Spec.RestoreInPlace.Confirm) {
				t.Fatalf("status.restoreInPlace = %+v, want the repair", st)
			}
		})
	}
}

// The Job of a Running bootstrap was deleted while something of an in-place
// restore is left: no new one is created beside it, the record keeps the
// identity of the server to clean, and the Job follows once that is settled.
func TestDeletedBootstrapJobIsNotReplacedBesideAnInPlaceRestore(t *testing.T) {
	ctx := context.Background()
	for name, left := range map[string]func(*v1beta1.MysqlFailoverGroup){
		"damage": func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreDamage = &v1beta1.RestoreDamageStatus{Site: "iad", OriginRunID: "run-1", Since: metav1.Now()}
		},
		"a run": func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceFencing, RunID: "run-1"}
		},
		"a fence": func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: "iad", RunID: "run-1", ConfirmToken: "2026-04-16T14:00:00Z"}
		},
		"an armed queue": func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.RestoreReclones = &v1beta1.RestoreReclonesStatus{Phase: v1beta1.RestoreReclonesArmed, Pending: []string{"pdx"}, ConfirmToken: "2026-04-16T14:00:00Z"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, c, _, job := initSettingsFixtureWith(t, func(tm *TopologyManager, seed *mockMySQL) {
				tm.getSite("iad").mysql = &uuidMockMySQL{mockMySQL: seed, uuid: func() (string, error) { return "server-a", nil }}
			})
			fg := fetchGroup(t, c, "lion")
			clean := fg.Status.DeepCopy()
			left(fg)
			if err := c.Status().Update(ctx, fg); err != nil {
				t.Fatal(err)
			}
			if rs, wait := stepInitRestore(t, r, c); rs.Phase != v1beta1.BackupPhaseRunning || wait == 0 {
				t.Fatalf("the Job that runs is not observed: %+v", rs)
			}
			if err := c.Delete(ctx, job); err != nil {
				t.Fatal(err)
			}
			rs, wait := stepInitRestore(t, r, c)
			if _, created := restoreJobExists(t, c, job.Name); created || wait == 0 || rs.Phase != v1beta1.BackupPhasePending || rs.JobName != job.Name ||
				rs.JobUID != string(job.UID) || rs.TargetSite != "iad" || rs.TargetServerUUID != "server-a" || rs.BackupRef == nil || !strings.Contains(rs.Message, "in-place restore") {
				t.Fatalf("Job created: %v, wait %v, restore = %+v", created, wait, rs)
			}
			fg = fetchGroup(t, c, "lion")
			if !inPlaceBeforeInitRestore(fg) {
				t.Fatal("the next pass does not let the in-place restore go on")
			}
			clean.Restore = fg.Status.Restore
			fg.Status = *clean
			if err := c.Status().Update(ctx, fg); err != nil {
				t.Fatal(err)
			}
			rs, _ = stepInitRestore(t, r, c)
			if next, created := restoreJobExists(t, c, job.Name); !created || rs.Phase != v1beta1.BackupPhaseRunning || rs.JobUID != string(next.UID) {
				t.Fatalf("Job created: %v, restore = %+v", created, rs)
			}
		})
	}
}

// A bootstrap Job that runs already is observed, whatever is damaged.
func TestRunningBootstrapIsObservedBesideRestoreDamage(t *testing.T) {
	fg := fgInitFromMysqlBackup()
	fg.Status.RestoreDamage = &v1beta1.RestoreDamageStatus{Site: "iad", OriginRunID: "run-1", Since: metav1.Now()}
	for phase, first := range map[v1beta1.BackupPhase]bool{v1beta1.BackupPhaseRunning: false, v1beta1.BackupPhasePending: true, v1beta1.BackupPhaseFailed: true, v1beta1.BackupPhaseSucceeded: false} {
		fg.Status.Restore = &v1beta1.RestoreStatus{Phase: phase}
		if got := inPlaceBeforeInitRestore(fg); got != first {
			t.Errorf("bootstrap %s: the in-place restore goes first: %v, want %v", phase, got, first)
		}
	}
}

// A fence on a former primary that is gone does not hold a restore of one
// schema on the new one, and its release still puts back what its run changed.
func TestRearmingElsewhereDoesNotWaitForAnUnreachableFence(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ name, schema, message string }{
		{name: "single schema", schema: "orders"},
		{name: "full instance", message: "fence"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := fgInPlaceRestore(tc.schema)
			off := false
			previous := fg.Spec.RestoreInPlace.Confirm
			fg.Status.ActiveSite = "pdx"
			fg.Status.Sites[0].State, fg.Status.Sites[1].State = v1beta1.SiteStateUnreachable, v1beta1.SiteStateWritable
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceSucceeded, TargetSite: "iad", JobName: "job", RunID: "run-1",
				Scope: &v1beta1.RestoreScope{Type: v1beta1.RestoreScopeFull}, ConfirmTokenUsed: previous}
			fg.Status.RestoreOfflineFence = &v1beta1.RestoreOfflineFenceStatus{Site: "iad", ConfirmToken: previous, RunID: "run-1",
				PriorOfflineMode: &off, PriorEventScheduler: "ON", SessionsEvicted: true}
			fg.Spec.RestoreInPlace.Confirm = "2026-04-18T14:00:00Z"
			r, c := newReconciler(fg, succeededSeedBackup(), operatorCredsSecret(), primaryReadyDeployment("lion", "pdx"))
			r.Recorder = record.NewFakeRecorder(50)
			_, mocks := withFenceRunner(r, c, fg)
			former := mocks["iad"]
			former.offlineMode, former.fenceErr = true, errors.New("i/o timeout")
			for range 3 {
				if _, err := r.reconcileInPlaceRestore(ctx, fg); err != nil {
					t.Fatal(err)
				}
				if _, err := r.reconcileRestoreOfflineFence(ctx, fg); err != nil {
					t.Fatal(err)
				}
			}
			st := fg.Status.RestoreInPlace
			if st.RunConfirm != fg.Spec.RestoreInPlace.Confirm || fg.Status.RestoreOfflineFence == nil {
				t.Fatalf("restore = %+v, fence %+v; want the new run, and the old fence", st, fg.Status.RestoreOfflineFence)
			}
			if waits := st.Phase == v1beta1.RestoreInPlacePreflight; waits != (tc.schema == "") || !strings.Contains(st.Message, tc.message) {
				t.Fatalf("restore = %+v", st)
			}
			// The former primary is back.
			former.fenceErr, former.settingsWanted = nil, nil
			if _, err := r.reconcileRestoreOfflineFence(ctx, fg); err != nil {
				t.Fatal(err)
			}
			if fg.Status.RestoreOfflineFence != nil || former.offlineMode || len(former.settingsWanted) != 1 {
				t.Fatalf("fence %+v, settings put back %d times, want once", fg.Status.RestoreOfflineFence, len(former.settingsWanted))
			}
		})
	}
}

func TestInPlaceRestoreMayHaveLoaded(t *testing.T) {
	start := metav1.NewTime(time.Now().Truncate(time.Second))
	before, after := metav1.NewTime(start.Add(-time.Hour)), metav1.NewTime(start.Add(time.Minute))
	fenced := func(status metav1.ConditionStatus, reason string, at metav1.Time) []metav1.Condition {
		return []metav1.Condition{{Type: v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced, Status: status, Reason: reason, LastTransitionTime: at}}
	}
	for _, tc := range []struct {
		name       string
		run        v1beta1.RestoreInPlaceStatus
		conditions []metav1.Condition
		want       bool
	}{
		{name: "a run with a Job", run: v1beta1.RestoreInPlaceStatus{JobName: "job"}, want: true},
		{name: "a run that was about to create one", run: v1beta1.RestoreInPlaceStatus{JobCreating: true}, want: true},
		{name: "a run without one"},
		{name: "a repair without one, still damaged", conditions: fenced(metav1.ConditionTrue, v1beta1.ReasonRestoreFailedAfterJob, before), want: true},
		{name: "a repair without one, then accepted", conditions: fenced(metav1.ConditionFalse, v1beta1.ReasonAccepted, after), want: true},
		{name: "a dataset accepted before this run", conditions: fenced(metav1.ConditionFalse, v1beta1.ReasonAccepted, before)},
		{name: "a dataset repaired earlier", conditions: fenced(metav1.ConditionFalse, v1beta1.ReasonRepaired, before)},
	} {
		tc.run.StartTime = &start
		fg := &v1beta1.MysqlFailoverGroup{Status: v1beta1.MysqlFailoverGroupStatus{RestoreInPlace: &tc.run, Conditions: tc.conditions}}
		if got := inPlaceRestoreMayHaveLoaded(fg); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
