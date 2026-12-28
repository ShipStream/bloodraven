package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

const (
	// settingsNativeTx is how many single-row transactions are replayed
	// before the gate, and again after it. A row and its events take about
	// 1.7 KB, so the whole replay rotates a 1 MiB binlog several times.
	settingsNativeTx = 2000
	// settingsNativeEvents is the size of the server's event history. The
	// replay client's socket events are recorded whatever the instruments
	// say, about 60 for each transaction.
	settingsNativeEvents = 1000000
)

// TestPITRNativeRestoreSettings is opt-in (BLOODRAVEN_PITR_NATIVE_TEST=1,
// docker; CI job test-pitr-native). It runs restore.py as the restore Job
// does, in a mysql:9.7 container under mysqlsh, with the settings and load
// options the operator renders for an initFromBackup with a replay: a real
// dump of one server is loaded into another, and a real binlog is replayed
// on it. One target server goes through, in order:
//
//   - a Job killed in the middle of its replay, which leaves the server with
//     the temporary settings: the operator's put-back, through the real
//     checker, returns every one to the configured value;
//   - a mysqld killed in the middle of the replay and started again at once:
//     the restore fails, whatever the server recovered;
//   - a mysqld killed right after the replay's client ended without an error,
//     and started again before anything is proven: it lost nothing here, so
//     only the check for a restart can fail the restore, and it does;
//   - a restore that succeeds, after which the settings are back, every write
//     to every binlog file of the relaxed window was followed by a sync of
//     that file (rotated files and the binlog index included), and the target
//     has the source's rows, indexes and constraints although the load built
//     the indexes last;
//   - the script's flush statements, which sync the redo log and add no GTID.
//
// The replay is stopped at a known transaction by a row lock the test holds
// on the target, not by timing.
func TestPITRNativeRestoreSettings(t *testing.T) {
	n := newSettingsNative(t, "--sync-binlog=1", "--innodb-flush-log-at-trx-commit=1", "--max-binlog-size=1M",
		// No background flush hides a redo log the script did not flush.
		"--innodb-flush-log-at-timeout=2700",
		// Other events would push the binlog file IO out of the history.
		"--performance-schema-instrument=wait/%=OFF", "--performance-schema-instrument=idle=OFF", "--performance-schema-instrument="+settingsNativeBinlogIO+"=ON",
		"--performance-schema-instrument="+settingsNativeIndexIO+"=ON",
		"--performance-schema-consumer-events-waits-current=ON", "--performance-schema-consumer-events-waits-history-long=ON",
		fmt.Sprintf("--performance-schema-events-waits-history-long-size=%d", settingsNativeEvents))
	docker, target := n.env.docker, n.target
	configured := settingsNativeValues{syncBinlog: "1", flush: "1", localInfile: "0", redo: fmt.Sprint(defaultRedoLogCapacity)}
	relaxed := settingsNativeValues{syncBinlog: "0", flush: "2", localInfile: "0", redo: fmt.Sprint(restoreRedoCapacity(n.fg, "iad"))}
	if got := n.values(); got != configured {
		t.Fatalf("the target starts with %+v, want %+v", got, configured)
	}

	// A Job killed mid-replay.
	lagNativeWait(t, "the server to be up long enough for a relaxed replay", settingsNativeStuck, func() bool { return n.uptime() > 4 })
	n.freshTarget()
	open := n.closeGate()
	job := n.startJob("killed")
	n.waitReplayBlocked(job)
	if got := n.values(); got != relaxed {
		t.Fatalf("during the replay the server has %+v, want %+v", got, relaxed)
	}
	job.kill()
	if got := n.values(); got != relaxed {
		t.Fatalf("after the Job was killed the server has %+v, want the temporary %+v", got, relaxed)
	}
	// What a Job killed during its load leaves besides.
	target.exec("SET GLOBAL local_infile = ON")
	for range 2 {
		if err := n.operatorPutsBack(); err != nil {
			t.Fatalf("put the settings back: %v", err)
		}
		if got := n.values(); got != configured {
			t.Fatalf("after the operator's put-back the server has %+v, want %+v", got, configured)
		}
	}
	open()

	// mysqld killed mid-replay, and back before the script can look.
	n.freshTarget()
	open = n.closeGate()
	job = n.startJob("crash")
	n.waitReplayBlocked(job)
	for _, args := range [][]string{{"kill", "-s", "KILL", target.name}, {"start", target.name}} {
		if out, err := exec.Command(docker, args...).CombinedOutput(); err != nil {
			t.Fatalf("docker %v: %v\n%s", args, err, out)
		}
	}
	open()
	out, err := job.wait()
	if err == nil || !strings.Contains(out, "BLOODRAVEN_PITR_FAILED") || strings.Contains(out, "BLOODRAVEN_RESTORE_COMPLETE") ||
		strings.Contains(out, "BLOODRAVEN_PITR_RESULT") {
		t.Fatalf("a restore whose server was killed: %v\n%s", err, out)
	}
	n.reconnect()
	if got := n.values(); got != configured {
		t.Fatalf("after its restart the server has %+v, want %+v", got, configured)
	}

	// mysqld killed once the replay's client is done, and back before the
	// script goes on.
	lagNativeWait(t, "the server to be up long enough for a relaxed replay", settingsNativeStuck, func() bool { return n.uptime() > 4 })
	n.freshTarget()
	job, replayed, goOn := n.startJobHeldAfterReplay("restart")
	replayed()
	n.dockerRun("kill", "-s", "KILL", target.name)
	n.restartTarget()
	goOn()
	if out, err := job.wait(); err == nil || !strings.Contains(out, "BLOODRAVEN_RESTORE_SYNC_RELAXED") || !strings.Contains(out, "BLOODRAVEN_PITR_COMPLETE") ||
		!strings.Contains(out, "BLOODRAVEN_PITR_FAILED: the server restarted during the replay") || strings.Contains(out, "BLOODRAVEN_RESTORE_COMPLETE") {
		t.Fatalf("a restore whose server restarted after the replay's client ended: %v\n%s", err, out)
	}

	// A restore that succeeds.
	lagNativeWait(t, "the server to be up long enough for a relaxed replay", settingsNativeStuck, func() bool { return n.uptime() > 4 })
	n.freshTarget()
	n.recordBinlogIO()
	job = n.startJob("succeeds")
	if out, err := job.wait(); err != nil || !strings.Contains(out, "BLOODRAVEN_RESTORE_SYNC_RELAXED") ||
		!strings.Contains(out, "BLOODRAVEN_RESTORE_SETTINGS_PUT_BACK") || !strings.Contains(out, "BLOODRAVEN_PITR_RESULT") {
		t.Fatalf("the restore: %v\n%s", err, out)
	}
	if got := n.values(); got != configured {
		t.Fatalf("after the restore the server has %+v, want %+v", got, configured)
	}
	n.checkBinlogSynced()
	n.checkSameContent()
	n.checkRedoFlushed()
}

// TestPITRNativeRestoreRedoLogOff is opt-in like TestPITRNativeRestoreSettings
// and runs the same rendered Job, on a target without user schemas: the load
// runs with InnoDB's redo log off. The load is held in its middle by a backup
// lock, which its DDL waits for. In order:
//
//   - a Job killed in its load leaves the redo log off, which a clean stop and
//     start of mysqld keeps; the operator turns it back on, and the server
//     then survives a SIGKILL;
//   - a restore that succeeds leaves it on: the target has the source's
//     content after a SIGKILL that follows at once, and can be cloned;
//   - a mysqld killed in the load refuses to start again, and the operator
//     recognises it from its log.
func TestPITRNativeRestoreRedoLogOff(t *testing.T) {
	n := newSettingsNative(t, "--sync-binlog=1", "--innodb-flush-log-at-trx-commit=1")
	target := n.target
	want := n.content(n.source)

	// A Job killed in its load.
	n.emptyTarget()
	release := n.holdLoad(n.startJob("load-killed"), func(j *settingsNativeJob) { j.kill() })
	release()
	n.wantRedoLog("OFF")
	n.dockerRun("stop", "-t", "120", target.name)
	n.restartTarget()
	n.wantRedoLog("OFF")
	if err := n.waitOperatorPutsBack(); err != nil {
		t.Fatalf("the operator's put-back: %v", err)
	}
	n.wantRedoLog("ON")
	n.dockerRun("kill", "-s", "KILL", target.name)
	n.restartTarget()

	// A restore that succeeds.
	n.emptyTarget()
	job := n.startJob("load-succeeds")
	// The replay writes gate.g. The schema is only created now, because the
	// script keeps the redo log on where it finds one.
	lagNativeWait(t, "the load without the redo log", settingsNativeStuck, func() bool { return n.redoLog() == "OFF" })
	target.session("SET sql_log_bin = 0", "CREATE DATABASE gate", "CREATE TABLE gate.g (id INT PRIMARY KEY)", "SET sql_log_bin = 1")
	out, err := job.wait()
	n.dockerRun("kill", "-s", "KILL", target.name)
	if err != nil || !strings.Contains(out, "BLOODRAVEN_RESTORE_REDO_LOG_DISABLED") || !strings.Contains(out, "BLOODRAVEN_RESTORE_REDO_LOG_ENABLED") ||
		!strings.Contains(out, "BLOODRAVEN_PITR_RESULT") {
		t.Fatalf("the restore: %v\n%s", err, out)
	}
	n.restartTarget()
	n.wantRedoLog("ON")
	if got := n.content(target); !slices.Equal(want, got) {
		t.Errorf("after a SIGKILL the target differs from the source.\nsource:\n%s\ntarget:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
	}
	if err := target.checker.EnsureClonePlugin(context.Background()); err != nil {
		t.Fatal(err)
	}
	clone := n.env.start("clone", 301)
	clone.waitUp()
	if err := clone.checker.EnsureClonePlugin(context.Background()); err != nil {
		t.Fatal(err)
	}
	clone.exec("SET GLOBAL clone_valid_donor_list = '" + target.alias + ":3306'")
	// Without a supervisor the clone's mysqld stops instead of restarting.
	if err := clone.checker.CloneInstance(context.Background(), "root", target.alias, lagNativePassword, false, 120); err != nil {
		t.Logf("CLONE INSTANCE returned %v", err)
	}
	_ = clone.db.Close()
	_ = clone.checker.Close()
	n.waitStopped(clone)
	n.dockerRun("start", clone.name)
	clone.waitUp()
	if got := n.content(clone); !slices.Equal(want, got) {
		t.Errorf("the clone differs from the source.\nsource:\n%s\nclone:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
	}

	// mysqld killed in the load.
	n.emptyTarget()
	job = n.startJob("load-crash")
	n.holdLoad(job, func(*settingsNativeJob) { n.dockerRun("kill", "-s", "KILL", target.name) })
	if out, err := job.wait(); err == nil || strings.Contains(out, "BLOODRAVEN_RESTORE_COMPLETE") || !strings.Contains(out, "BLOODRAVEN_RESTORE_REDO_LOG_LEFT_DISABLED") {
		t.Fatalf("a restore whose server was killed in the load: %v\n%s", err, out)
	}
	n.dockerRun("start", target.name)
	if n.waitStopped(target) == "0" {
		t.Fatal("mysqld ended without an error")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.WriteString(w, n.dockerRun("logs", "--tail", req.URL.Query().Get("tailLines"), target.name))
	}))
	defer server.Close()
	if n.r.Clientset, err = kubernetes.NewForConfig(&rest.Config{Host: server.URL}); err != nil {
		t.Fatal(err)
	}
	pod := primaryFencedPod(n.fg.Name, "iad")
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "mysql", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}}}
	if err := n.r.Create(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if msg, _ := n.r.lostRestoreSeed(context.Background(), n.fg, "iad"); !strings.Contains(msg, "never starts again") {
		t.Fatalf("the lost server is not recognised (%q):\n%s", msg, n.dockerRun("logs", "--tail", "40", target.name))
	}
}

// TestPITRNativeRestoreWithoutPerformanceSchema is opt-in like the others. It
// runs the rendered Job against a server with performance_schema=OFF: the
// load still runs without the redo log, the operator still sees that a killed
// Job left it off and turns it back on, and the next restore succeeds. An
// account without any privilege reads the same.
func TestPITRNativeRestoreWithoutPerformanceSchema(t *testing.T) {
	n := newSettingsNative(t, "--performance-schema=OFF")
	target := n.target
	if got := target.query("SELECT @@GLOBAL.performance_schema"); got != "0" {
		t.Fatalf("performance_schema = %s", got)
	}
	if on, err := target.checker.(mysql.RestoreSettingsKeeper).RedoLogEnabled(context.Background()); err != nil || !on {
		t.Fatalf("redo log enabled = %v, %v", on, err)
	}
	target.exec("CREATE USER plain IDENTIFIED BY 'plain'")
	if out := n.dockerRun("exec", target.name, "mysql", "-h127.0.0.1", "-uplain", "-pplain", "-Ne", "SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_enabled'"); !strings.Contains(out, "ON") {
		t.Fatalf("without a privilege the server reports %q", out)
	}

	n.emptyTarget()
	release := n.holdLoad(n.startJob("load-killed"), func(j *settingsNativeJob) { j.kill() })
	release()
	n.wantRedoLog("OFF")
	if err := n.waitOperatorPutsBack(); err != nil {
		t.Fatalf("the operator's put-back: %v", err)
	}
	n.wantRedoLog("ON")

	n.emptyTarget()
	job := n.startJob("load-succeeds")
	lagNativeWait(t, "the load without the redo log", settingsNativeStuck, func() bool { return n.redoLog() == "OFF" })
	target.session("SET sql_log_bin = 0", "CREATE DATABASE gate", "CREATE TABLE gate.g (id INT PRIMARY KEY)", "SET sql_log_bin = 1")
	if out, err := job.wait(); err != nil || !strings.Contains(out, "BLOODRAVEN_RESTORE_REDO_LOG_DISABLED") || !strings.Contains(out, "BLOODRAVEN_RESTORE_REDO_LOG_ENABLED") ||
		!strings.Contains(out, "BLOODRAVEN_PITR_RESULT") {
		t.Fatalf("the restore: %v\n%s", err, out)
	}
	if err := n.operatorPutsBack(); err != nil {
		t.Fatalf("the operator's put-back after the restore: %v", err)
	}
	if want, got := n.content(n.source), n.content(target); !slices.Equal(want, got) {
		t.Errorf("the target differs from the source.\nsource:\n%s\ntarget:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
	}
}

// TestPITRNativeSettingsUnderACap is opt-in like the others. A maximum- option
// bounds the value mysqld starts with, and not SET GLOBAL, which the durable
// put-back after a restore whose Job is gone rests on.
func TestPITRNativeSettingsUnderACap(t *testing.T) {
	docker, image := settingsNativeDocker(t)
	target := newLagNativeEnv(t, docker, image).start("target", 201, "--maximum-innodb-flush-log-at-trx-commit=0", "--sync-binlog=5")
	target.waitUp()
	const settings = "SELECT CONCAT(@@GLOBAL.sync_binlog, '/', @@GLOBAL.innodb_flush_log_at_trx_commit)"
	if got := target.query(settings); got != "5/0" {
		t.Fatalf("mysqld starts with %s", got)
	}
	fg := fgInitFromMysqlBackup()
	fg.Spec.MysqlConf = mysqlConf{"sync_binlog": "5", "maximum_innodb_flush_log_at_trx_commit": "0"}
	r, c := newReconciler(fg)
	tm, _ := withFenceRunner(r, c, fg)
	tm.getSite("iad").mysql = target.checker
	if err := r.ensureInitRestoreSettings(context.Background(), fg, "iad", "", nil); err != nil {
		t.Fatal(err)
	}
	if got := target.query(settings); got != "5/1" {
		t.Fatalf("after the put-back: %s", got)
	}
}

// TestPITRNativeConfiguredSettings is opt-in like the others. It compares
// what the operator reads from the my.cnf it renders, the values it puts back
// after a restore, with what mysqld makes of the same file: which of an
// option and its loose- form wins, and every way to write a boolean one.
func TestPITRNativeConfiguredSettings(t *testing.T) {
	docker, image := settingsNativeDocker(t)
	cases := []mysqlConf{
		{},
		{"loose_sync_binlog": "0"},
		{"loose_sync_binlog": "7", "sync_binlog": "3"},
		{"sync_binlog": "1K"},
		{"loose_innodb_flush_log_at_trx_commit": "0"},
		{"loose_innodb_flush_log_at_trx_commit": "0", "innodb_flush_log_at_trx_commit": "1"},
		{"innodb_redo_log_capacity": "2G"},
		{"loose_innodb_redo_log_capacity": "4G", "innodb_redo_log_capacity": "2G"},
		{"sync_binlog": "100 # every hundred"},
		{"sync_binlog": "100#every hundred"},
		{"sync_binlog": `"1K"`},
		{"sync_binlog": `'7' # "quoted"`},
		{"innodb_flush_log_at_trx_commit": `"0"# fast`},
		{"innodb_redo_log_capacity": `"2G" # two`},
		{"local_infile": "ON # on"},
		{"local_infile": `"ON"`},
		{"local_infile": "'0'#off"},
		{"local_infile": "# nothing"},
		{"local_infile": `""`},
		{"enable_local_infile": "# nothing"},
		{"skip_local_infile": "# nothing"},
		{"skip_innodb_dedicated_server": "'0' # on"},
	}
	for _, opt := range []string{"local_infile", "innodb_dedicated_server"} {
		for _, prefix := range []string{"", "enable_", "disable_", "skip_"} {
			for _, value := range []string{"", "0", "1", "2", "ON", "off", "TRUE", "false", "yes"} {
				if opt == "innodb_dedicated_server" && prefix == "" && value == "" {
					continue // mysqld requires a value here
				}
				cases = append(cases, mysqlConf{prefix + opt: v1beta1.MysqlConfValue(value)}, mysqlConf{"loose_" + prefix + opt: v1beta1.MysqlConfValue(value)})
				if prefix != "" {
					cases = append(cases, mysqlConf{prefix + opt: v1beta1.MysqlConfValue(value), opt: "1"}, mysqlConf{"loose_" + prefix + opt: v1beta1.MysqlConfValue(value), opt: "0"})
				}
			}
		}
	}
	// A cap applies to the value mysqld starts with, so there is no
	// configured value that SET GLOBAL could put back.
	uncapped := len(cases)
	cases = append(cases, mysqlConf{"maximum_innodb_flush_log_at_trx_commit": "1"}, mysqlConf{"loose_maximum_innodb_flush_log_at_trx_commit": "1"})
	dir := t.TempDir()
	groups := make([]*v1beta1.MysqlFailoverGroup, len(cases))
	for i, conf := range cases {
		groups[i] = fgWithBackup()
		groups[i].Spec.MysqlConf = conf
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%03d.cnf", i)), []byte(generateMyCnf(groups[i], false, groups[i].Spec.Sites[0])), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(docker, "run", "--rm", "-v", dir+":/cnf:ro", "--entrypoint", "bash", image, "-c",
		`for f in /cnf/*.cnf; do echo "file $f"; mysqld --defaults-file=$f --verbose --help 2>&1; done`).Output()
	if err != nil {
		t.Fatalf("mysqld --help: %v\n%s", err, out)
	}
	files := strings.Split(string(out), "file /cnf/")[1:]
	if len(files) != len(cases) {
		t.Fatalf("mysqld read %d of %d files", len(files), len(cases))
	}
	for i, fg := range groups {
		effective := map[string]string{}
		for _, line := range strings.Split(files[i], "\n") {
			if f := strings.Fields(line); len(f) == 2 {
				effective[f[0]] = f[1]
			}
		}
		cfg, err := restoreSettingsForSite(fg, fg.Spec.Sites[0].Name)
		if i >= uncapped {
			if err == nil || cfg.flushLogAtTrxCommit != nil || effective[optFlushLogAtTrxCommit] != "1" {
				t.Errorf("%v: err = %v, mysqld has %q", cases[i], err, effective[optFlushLogAtTrxCommit])
			}
			continue
		}
		if err != nil {
			t.Errorf("%v: %v", cases[i], err)
			continue
		}
		got := map[string]string{
			optSyncBinlog:          fmt.Sprint(*cfg.syncBinlog),
			optFlushLogAtTrxCommit: fmt.Sprint(*cfg.flushLogAtTrxCommit),
			optLocalInfile:         strings.ToUpper(fmt.Sprint(cfg.localInfile)),
		}
		// The redo log is sized by its capacity or by a dedicated server.
		if sized := effective[optDedicatedServer] == "TRUE" || effective[optRedoLogCapacity] != fmt.Sprint(defaultRedoLogCapacity); sized != cfg.redoLogSized {
			t.Errorf("%v: redo log sized: %v, but mysqld has %q, dedicated %q", cases[i], cfg.redoLogSized, effective[optRedoLogCapacity], effective[optDedicatedServer])
		}
		for opt, value := range got {
			if effective[opt] != value {
				t.Errorf("%v: %s is read as %s, but mysqld has %q", cases[i], opt, value, effective[opt])
			}
		}
	}
	t.Logf("%d my.cnf files", len(cases))
}

type settingsNative struct {
	t *testing.T
	// The group, its reconciler and the restore Job it renders.
	fg             *v1beta1.MysqlFailoverGroup
	r              *MysqlFailoverGroupReconciler
	job            *batchv1.Job
	env            *lagNativeEnv
	source, target *lagNativeServer
	jobEnv         map[string]string
	// work holds restore.py, the dump and the staged binlog, mounted
	// read-only into the Job's container.
	work string
}

// settingsNativeDocker skips a test that was not asked for, and returns docker
// and the MySQL image otherwise.
func settingsNativeDocker(t *testing.T) (docker, image string) {
	t.Helper()
	if os.Getenv("BLOODRAVEN_PITR_NATIVE_TEST") != "1" {
		t.Skip("opt-in native replay (BLOODRAVEN_PITR_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	if image = os.Getenv("BLOODRAVEN_PITR_NATIVE_MYSQL_IMAGE"); image == "" {
		image = "mysql:9.7"
	}
	return docker, image
}

// newSettingsNative starts the two servers, the target with flags, and stages
// the source's dump and binlog.
func newSettingsNative(t *testing.T, flags ...string) *settingsNative {
	t.Helper()
	docker, image := settingsNativeDocker(t)
	SetOperatorImageDefaults("bloodraven:test", "bloodraven")
	t.Cleanup(func() { SetOperatorImageDefaults("", "") })

	// The group: both commit-sync settings at 1, so the replay relaxes both.
	fg := fgInitFromMysqlBackup()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{"sync_binlog": "1", "innodb_flush_log_at_trx_commit": "1"}
	fg.Spec.Sites[0].Storage.Size = "3Gi"
	fg.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{StopTime: stopAt(outcomeStop), ArchiveProfileName: addSourceArchiveProfile(fg)}
	r, c := newReconciler(fg, succeededSeedBackup())
	built, err := r.buildRestoreJob(context.Background(), fg, "iad", "creds")
	if err != nil {
		t.Fatal(err)
	}
	jobEnv := envMap(built.Spec.Template.Spec.Containers[0].Env)
	if restoreRedoCapacity(fg, "iad") <= defaultRedoLogCapacity || !strings.Contains(jobEnv[restoreSettingsEnvName], `"relaxReplaySync":true`) ||
		!strings.Contains(jobEnv[restoreSettingsEnvName], `"disableRedoLog":true`) || !strings.Contains(jobEnv["BLOODRAVEN_LOAD_OPTIONS"], `"deferTableIndexes":"all"`) {
		t.Fatalf("the rendered Job does not tune everything: %s, load options %s", jobEnv[restoreSettingsEnvName], jobEnv["BLOODRAVEN_LOAD_OPTIONS"])
	}

	env := newLagNativeEnv(t, docker, image)
	source := env.start("source", 101)
	target := env.start("target", 201, flags...)
	source.waitUp()
	target.waitUp()
	tm, _ := withFenceRunner(r, c, fg)
	tm.getSite("iad").mysql = target.checker
	n := &settingsNative{t: t, fg: fg, r: r, job: built, env: env, source: source, target: target, jobEnv: jobEnv, work: t.TempDir()}
	n.stageSource()
	return n
}

// operatorPutsBack is the operator's part, through the real checker.
func (n *settingsNative) operatorPutsBack() error {
	ctx := context.Background()
	if err := n.r.ensureInitRestoreSettings(ctx, n.fg, "iad", "", n.job); err != nil {
		return err
	}
	return n.r.Runner.ResetRedoLogCapacity(ctx, client.ObjectKeyFromObject(n.fg), "iad", raisedRedoLogCapacity(n.fg, "iad", n.job))
}

// waitOperatorPutsBack is operatorPutsBack, repeated while the server turns
// its redo log back on.
func (n *settingsNative) waitOperatorPutsBack() error {
	err := n.operatorPutsBack()
	for deadline := time.Now().Add(settingsNativeStuck); errors.Is(err, errRedoLogEnabling) && time.Now().Before(deadline); err = n.operatorPutsBack() {
		time.Sleep(time.Second)
	}
	return err
}

// settingsNativeStuck ends a wait for something that takes seconds, and
// minutes at worst on a slow disk. It only tells that from what never comes, so
// it proves nothing about how long anything may take.
const settingsNativeStuck = 5 * time.Minute

type settingsNativeValues struct{ syncBinlog, flush, localInfile, redo string }

func (n *settingsNative) values() settingsNativeValues {
	n.t.Helper()
	f := strings.Split(n.target.query("SELECT CONCAT_WS(' ', @@GLOBAL.sync_binlog, @@GLOBAL.innodb_flush_log_at_trx_commit, @@GLOBAL.local_infile, @@GLOBAL.innodb_redo_log_capacity)"), " ")
	if len(f) != 4 {
		n.t.Fatalf("settings = %q", f)
	}
	return settingsNativeValues{f[0], f[1], f[2], f[3]}
}

// stageSource fills the source, dumps it, commits what the replay applies
// and stages the binlog with the plan the PITR download would write.
func (n *settingsNative) stageSource() {
	t, s := n.t, n.source
	t.Helper()
	for _, q := range []string{
		"RESET BINARY LOGS AND GTIDS",
		"SET GLOBAL sync_binlog = 0",
		"SET GLOBAL innodb_flush_log_at_trx_commit = 0",
		// Not in the dump: the target has its own, which the test locks.
		"CREATE DATABASE gate",
		"CREATE TABLE gate.g (id INT PRIMARY KEY)",
		`CREATE PROCEDURE gate.fill(i INT, last INT, customers INT) BEGIN
			WHILE i <= last DO
				INSERT INTO app.orders (customer_id, code, note, place, doc)
					VALUES (1 + i % customers, CONCAT('order-', i), REPEAT(CONCAT('word', i % 97, ' '), 150), ST_SRID(POINT(i % 90, i % 45), 4326), JSON_OBJECT('sku', i % 13));
				SET i = i + 1;
			END WHILE;
		END`,
		"CREATE DATABASE app",
		`CREATE TABLE app.customers (id INT PRIMARY KEY, email VARCHAR(64) NOT NULL, region VARCHAR(16), UNIQUE KEY email (email), KEY region_desc (region DESC))`,
		`CREATE TABLE app.orders (id INT AUTO_INCREMENT PRIMARY KEY, customer_id INT NOT NULL, code VARCHAR(32) NOT NULL, note TEXT, place POINT NOT NULL SRID 4326,
			doc JSON, sku INT GENERATED ALWAYS AS (doc->'$.sku') STORED, qty INT NOT NULL DEFAULT 1,
			UNIQUE KEY code (code), KEY customer_sku (customer_id, sku), KEY note_prefix (note(20)), KEY hidden (qty) INVISIBLE, KEY upper_code ((UPPER(code))),
			FULLTEXT KEY note_text (note), SPATIAL KEY place (place),
			CONSTRAINT orders_customer FOREIGN KEY (customer_id) REFERENCES app.customers (id) ON DELETE CASCADE,
			CONSTRAINT orders_qty CHECK (qty > 0))`,
		// The AUTO_INCREMENT column is no primary key: its index cannot wait.
		`CREATE TABLE app.log (at INT, seq INT AUTO_INCREMENT, msg VARCHAR(64), KEY seq (seq), KEY at_msg (at, msg))`,
		`INSERT INTO app.customers WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i + 1 FROM n WHERE i < 50)
			SELECT i, CONCAT('c', i, '@example.com'), CONCAT('r', i % 5) FROM n`,
		"INSERT INTO app.log (at, msg) SELECT id, email FROM app.customers",
		"CALL gate.fill(1, 500, 50)",
	} {
		s.exec(q)
	}
	gtids := func(q string) string { return strings.ReplaceAll(s.query(q), "\n", "") }
	baseline := gtids("SELECT @@global.gtid_executed")
	n.dockerRun("exec", s.name, "mkdir", "-p", "/work/pitr/iad")
	n.dockerRun("exec", s.name, "mysqlsh", "--no-defaults", "--no-wizard", "--py", "--uri", "root:"+lagNativePassword+"@127.0.0.1:3306",
		"-e", "util.dump_instance('/work/dump', {'users': False, 'excludeSchemas': ['gate']})")
	s.exec("FLUSH BINARY LOGS")
	var file string
	var pos uint64
	var skip1, skip2, skip3 any
	if err := s.db.QueryRow("SHOW BINARY LOG STATUS").Scan(&file, &pos, &skip1, &skip2, &skip3); err != nil {
		n.t.Fatal(err)
	}
	s.exec(fmt.Sprintf("CALL gate.fill(501, %d, 50)", 500+settingsNativeTx))
	s.exec("INSERT INTO gate.g VALUES (1)")
	s.exec("UPDATE app.orders SET qty = 3 WHERE id % 100 = 0")
	s.exec("DELETE FROM app.customers WHERE id = 50")
	s.exec("ALTER TABLE app.customers ADD KEY region_email (region, email)")
	s.exec(fmt.Sprintf("CALL gate.fill(%d, %d, 49)", 501+settingsNativeTx, 500+2*settingsNativeTx))
	lineage := gtids("SELECT @@global.gtid_executed")
	s.exec("FLUSH BINARY LOGS")
	replay := gtids("SELECT GTID_SUBTRACT('" + lineage + "', '" + baseline + "')")

	n.dockerRun("exec", s.name, "cp", "/var/lib/mysql/"+file, "/work/pitr/iad/")
	n.dockerRun("cp", s.name+":/work/.", n.work)
	binlog, err := os.ReadFile(filepath.Join(n.work, "pitr/iad", file))
	if err != nil {
		t.Fatal(err)
	}
	start := 4
	for start+19 <= len(binlog) && binlog[start+4] != 33 {
		start += int(binlog[start+9]) | int(binlog[start+10])<<8 | int(binlog[start+11])<<16 | int(binlog[start+12])<<24
	}
	set := testGTIDSet(t, replay)
	const uid, archive, end = "src-uid", "ar1-abcdefghijklmnopqrstuvwxyz", "2029-12-31T23:59:59.999999Z"
	sum := sha256.Sum256(binlog)
	raw, err := json.Marshal(map[string]any{
		"version": 2, "mode": "latest", "stopTime": nil, "allowPartial": false, "outcome": "ArchiveHead", "refusalReason": "",
		"archive": map[string]any{"archiveID": archive, "destination": "s3://bucket/src", "encryptionMode": "None",
			"source": map[string]any{"namespace": "ns", "name": "src", "uid": uid}},
		"dump":     map[string]any{"location": "src/nightly", "sourceUID": uid, "pitrArchiveID": archive},
		"baseline": baseline, "excluded": "", "lineage": lineage, "replay": replay, "postStop": "", "divergent": "", "onHistoryExclusions": "", "lost": "",
		"witness": nil, "newestReplayedCommitTime": end, "replayedTransactionCount": set, "sites": []string{"iad"},
		"files": []map[string]any{{"path": "iad/" + file, "site": "iad", "name": file, "id": "r1",
			"sha256": hex.EncodeToString(sum[:]), "previousGTIDs": baseline, "gtids": replay}},
		"segments": []map[string]any{{"file": 0, "startPosition": start, "gtids": replay, "startPredecessors": baseline, "transactions": set,
			"firstCommitTime": end, "lastCommitTime": end}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"pitr/coverage.json": raw, "restore.py": []byte(restoreScript)} {
		if err := os.WriteFile(filepath.Join(n.work, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// The Job's container reads the staged files as root, and without
	// CAP_DAC_OVERRIDE under a remapped docker daemon.
	if err := filepath.WalkDir(n.work, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		return os.Chmod(p, 0o644)
	}); err != nil {
		t.Fatal(err)
	}
}

// testGTIDSet counts the transactions of a GTID set.
func testGTIDSet(t *testing.T, set string) int {
	t.Helper()
	total := 0
	for _, m := range regexp.MustCompile(`:(\d+)(?:-(\d+))?`).FindAllStringSubmatch(set, -1) {
		var first, last int
		if _, err := fmt.Sscan(m[1], &first); err != nil {
			t.Fatal(err)
		}
		if last = first; m[2] != "" {
			if _, err := fmt.Sscan(m[2], &last); err != nil {
				t.Fatal(err)
			}
		}
		total += last - first + 1
	}
	if total < 2*settingsNativeTx {
		t.Fatalf("the replay is only %d transactions (%s)", total, set)
	}
	return total
}

func (n *settingsNative) dockerRun(args ...string) string {
	n.t.Helper()
	out, err := exec.Command(n.env.docker, args...).CombinedOutput()
	if err != nil {
		n.t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// freshTarget empties the target as a new datadir would be, apart from the
// gate, and without a GTID.
func (n *settingsNative) freshTarget() {
	n.t.Helper()
	n.target.session("SET sql_log_bin = 0", "DROP DATABASE IF EXISTS app", "DROP DATABASE IF EXISTS gate", "CREATE DATABASE gate",
		"CREATE TABLE gate.g (id INT PRIMARY KEY)", "CREATE TABLE gate.redo (id INT AUTO_INCREMENT PRIMARY KEY, v TEXT)", "SET sql_log_bin = 1")
	n.target.exec("RESET BINARY LOGS AND GTIDS")
}

// emptyTarget leaves the target without user schemas and GTIDs, as a new
// data directory.
func (n *settingsNative) emptyTarget() {
	n.t.Helper()
	n.target.session("SET sql_log_bin = 0", "DROP DATABASE IF EXISTS app", "DROP DATABASE IF EXISTS gate", "SET sql_log_bin = 1")
	n.target.exec("RESET BINARY LOGS AND GTIDS")
	n.wantRedoLog("ON")
}

func (n *settingsNative) redoLog() string {
	n.t.Helper()
	var name, value string
	if err := n.target.db.QueryRow("SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_enabled'").Scan(&name, &value); err != nil {
		n.t.Fatal(err)
	}
	return value
}

func (n *settingsNative) uptime() int {
	n.t.Helper()
	var name string
	var seconds int
	if err := n.target.db.QueryRow("SHOW GLOBAL STATUS LIKE 'Uptime'").Scan(&name, &seconds); err != nil {
		n.t.Fatal(err)
	}
	return seconds
}

func (n *settingsNative) wantRedoLog(want string) {
	n.t.Helper()
	if got := n.redoLog(); got != want {
		n.t.Fatalf("Innodb_redo_log_enabled = %s, want %s", got, want)
	}
}

// restartTarget starts the stopped target and connects to it again.
func (n *settingsNative) restartTarget() {
	n.t.Helper()
	n.dockerRun("start", n.target.name)
	n.reconnect()
}

// reconnect replaces the connections to a target that was started again, the
// operator's too.
func (n *settingsNative) reconnect() {
	n.t.Helper()
	_ = n.target.db.Close()
	_ = n.target.checker.Close()
	n.target.waitUp()
	tm, err := n.r.Runner.restoreFenceManager(client.ObjectKeyFromObject(n.fg))
	if err != nil {
		n.t.Fatal(err)
	}
	tm.getSite("iad").mysql = n.target.checker
}

// holdLoad runs during once the load of j waits, with the redo log off, for a
// backup lock taken when the log went off. It returns the lock's release.
func (n *settingsNative) holdLoad(j *settingsNativeJob, during func(*settingsNativeJob)) func() {
	t := n.t
	t.Helper()
	conn, err := n.target.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	locked := false
	for deadline := time.Now().Add(settingsNativeStuck); ; time.Sleep(2 * time.Millisecond) {
		select {
		case err := <-j.done:
			t.Fatalf("the restore ended before its load was held: %v\n%s", err, j.out.String())
		default:
		}
		if !locked && n.redoLog() == "OFF" {
			if _, err := conn.ExecContext(context.Background(), "LOCK INSTANCE FOR BACKUP"); err != nil {
				t.Fatal(err)
			}
			locked = true
		}
		if locked && n.target.query("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE STATE = 'Waiting for backup lock'") != "0" {
			break
		}
		if time.Now().After(deadline) {
			j.kill()
			t.Fatalf("the load was not held (lock taken: %v):\n%s", locked, j.out.String())
		}
	}
	n.wantRedoLog("OFF")
	during(j)
	return func() {
		_, _ = conn.ExecContext(context.Background(), "UNLOCK INSTANCE")
		_ = conn.Close()
	}
}

// waitStopped waits until s has ended and returns its exit code.
func (n *settingsNative) waitStopped(s *lagNativeServer) string {
	n.t.Helper()
	var state []string
	lagNativeWait(n.t, s.name+" to end", settingsNativeStuck, func() bool {
		state = strings.Fields(n.dockerRun("inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", s.name))
		return len(state) == 2 && state[0] == "false"
	})
	return state[1]
}

// closeGate makes the replay wait at the transaction that writes gate.g.
// The returned function lets it go on.
func (n *settingsNative) closeGate() func() {
	n.t.Helper()
	conn, err := n.target.db.Conn(context.Background())
	if err != nil {
		n.t.Fatal(err)
	}
	for _, q := range []string{"SET sql_log_bin = 0", "BEGIN", "INSERT INTO gate.g VALUES (1)"} {
		if _, err := conn.ExecContext(context.Background(), q); err != nil {
			n.t.Fatalf("%s: %v", q, err)
		}
	}
	return func() {
		// Fails on a server that was killed, which released it too.
		_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		_, _ = conn.ExecContext(context.Background(), "SET sql_log_bin = 1")
		_ = conn.Close()
	}
}

type settingsNativeJob struct {
	n    *settingsNative
	name string
	cmd  *exec.Cmd
	out  bytes.Buffer
	done chan error
}

// startJobHeldAfterReplay is startJob with a mysql client that, after a replay
// it finished without an error, waits before it exits. replayed returns when
// it does, and goOn ends its wait.
func (n *settingsNative) startJobHeldAfterReplay(label string) (j *settingsNativeJob, replayed, goOn func()) {
	n.t.Helper()
	dir := n.t.TempDir()
	const wrapper = `#!/bin/bash
/usr/bin/mysql "$@" || exit $?
touch /hold/replayed
for i in {1..1800}; do
  [ -e /hold/go ] && exit 0
  sleep 0.1
done
exit 97
`
	if err := os.WriteFile(filepath.Join(dir, "mysql"), []byte(wrapper), 0o755); err != nil {
		n.t.Fatal(err)
	}
	// Written to by the container's root, which a remapped docker daemon maps
	// to another user.
	hold := filepath.Join(dir, "hold")
	if err := os.Mkdir(hold, 0o777); err != nil {
		n.t.Fatal(err)
	}
	for path, mode := range map[string]os.FileMode{dir: 0o755, hold: 0o777, filepath.Join(dir, "mysql"): 0o755} {
		if err := os.Chmod(path, mode); err != nil {
			n.t.Fatal(err)
		}
	}
	j = n.startJob(label, "-v", filepath.Join(dir, "mysql")+":/usr/local/bin/mysql:ro", "-v", hold+":/hold")
	replayed = func() {
		n.t.Helper()
		for deadline := time.Now().Add(settingsNativeStuck); ; time.Sleep(100 * time.Millisecond) {
			if _, err := os.Stat(filepath.Join(hold, "replayed")); err == nil {
				return
			}
			select {
			case err := <-j.done:
				n.t.Fatalf("the restore ended before its replay was held: %v\n%s", err, j.out.String())
			default:
			}
			if time.Now().After(deadline) {
				j.kill()
				n.t.Fatalf("the replay did not end:\n%s", j.out.String())
			}
		}
	}
	goOn = func() {
		n.t.Helper()
		if err := os.WriteFile(filepath.Join(hold, "go"), nil, 0o644); err != nil {
			n.t.Fatal(err)
		}
	}
	return j, replayed, goOn
}

// startJob runs restore.py against the target in a container of its own,
// with more docker run arguments.
func (n *settingsNative) startJob(label string, more ...string) *settingsNativeJob {
	n.t.Helper()
	j := &settingsNativeJob{n: n, name: n.env.network + "-job-" + label, done: make(chan error, 1)}
	args := []string{"run", "--name", j.name, "--network", n.env.network, "-v", n.work + ":/work:ro",
		"-v", filepath.Join(n.work, "restore.py") + ":" + backupScriptsMountPath + "/restore.py:ro",
		"-e", restoreSettingsEnvName, "-e", "BLOODRAVEN_LOAD_OPTIONS", "-e", "MYSQL_USER=root", "-e", "MYSQL_PASSWORD=" + lagNativePassword,
		"-e", "BLOODRAVEN_MYSQL_HOST=" + n.target.alias + ":3306", "-e", "BLOODRAVEN_INPUT_URL=/work/dump", "-e", "BLOODRAVEN_LOAD_PROGRESS_FILE=",
		"-e", "BLOODRAVEN_PITR_MODE=latest", "-e", "BLOODRAVEN_PITR_LOCAL_DIR=/work/pitr", "-e", "BLOODRAVEN_TERMINATION_LOG=/tmp/termination-log"}
	command := mysqlshScriptCommand("restore.py")
	args = append(append(args, more...), "--entrypoint", command[0], n.env.image)
	j.cmd = exec.Command(n.env.docker, append(args, command[1:]...)...)
	j.cmd.Env = append(os.Environ(), restoreSettingsEnvName+"="+n.jobEnv[restoreSettingsEnvName], "BLOODRAVEN_LOAD_OPTIONS="+n.jobEnv["BLOODRAVEN_LOAD_OPTIONS"])
	j.cmd.Stdout, j.cmd.Stderr = &j.out, &j.out
	n.t.Cleanup(func() { _ = exec.Command(n.env.docker, "rm", "-f", "-v", j.name).Run() })
	if err := j.cmd.Start(); err != nil {
		n.t.Fatal(err)
	}
	go func() { j.done <- j.cmd.Wait() }()
	return j
}

func (j *settingsNativeJob) wait() (string, error) {
	j.n.t.Helper()
	select {
	case err := <-j.done:
		return j.out.String(), err
	case <-time.After(settingsNativeStuck):
		j.kill()
		j.n.t.Fatalf("the restore did not end:\n%s", j.out.String())
		return "", nil
	}
}

// kill ends every process of the Job at once, as a node does to a pod.
func (j *settingsNativeJob) kill() {
	j.n.t.Helper()
	j.n.dockerRun("kill", "-s", "KILL", j.name)
	<-j.done
}

func (n *settingsNative) waitReplayBlocked(j *settingsNativeJob) {
	n.t.Helper()
	for deadline := time.Now().Add(settingsNativeStuck); ; time.Sleep(100 * time.Millisecond) {
		select {
		case err := <-j.done:
			n.t.Fatalf("the restore ended before the gate: %v\n%s", err, j.out.String())
		default:
		}
		if n.target.query("SELECT COUNT(*) FROM performance_schema.data_locks WHERE OBJECT_SCHEMA = 'gate' AND LOCK_STATUS = 'WAITING'") != "0" {
			return
		}
		if time.Now().After(deadline) {
			j.kill()
			n.t.Fatalf("the replay did not reach the gate:\n%s", j.out.String())
		}
	}
}

const (
	settingsNativeBinlogIO = "wait/io/file/sql/binlog"
	settingsNativeIndexIO  = "wait/io/file/sql/binlog_index"
)

// recordBinlogIO starts an empty history of the server's binlog file IO.
func (n *settingsNative) recordBinlogIO() {
	n.t.Helper()
	n.target.exec("TRUNCATE TABLE performance_schema.events_waits_history_long")
}

// checkBinlogSynced proves the flush after the replay: no binlog file the
// server wrote since recordBinlogIO has a write its last sync did not follow.
// Its control is that the replay itself did not sync: the file that was
// active at its end had only been synced when it was created.
func (n *settingsNative) checkBinlogSynced() {
	t := n.t
	t.Helper()
	rows, err := n.target.db.Query("SELECT SUBSTRING_INDEX(OBJECT_NAME, '/', -1), OPERATION, TIMER_START, TIMER_END "+
		"FROM performance_schema.events_waits_history_long WHERE EVENT_NAME = ? ORDER BY TIMER_START", settingsNativeBinlogIO)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type fileIO struct {
		writes, syncs int
		// sinceSync counts the writes after the last sync, beforeLast
		// those between the last two.
		sinceSync, beforeLast int
		lastWriteEnd          uint64
	}
	files, total := map[string]*fileIO{}, 0
	var names []string
	for rows.Next() {
		var name, op string
		var start, end uint64
		if err := rows.Scan(&name, &op, &start, &end); err != nil {
			t.Fatal(err)
		}
		total++
		f := files[name]
		if f == nil {
			f = &fileIO{}
			files[name] = f
			names = append(names, name)
		}
		switch op {
		case "write":
			f.writes++
			f.sinceSync++
			f.lastWriteEnd = max(f.lastWriteEnd, end)
		case "sync":
			f.syncs++
			// A sync counts for the writes that ended before it began.
			if start >= f.lastWriteEnd {
				f.beforeLast, f.sinceSync = f.sinceSync, 0
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var held int
	if err := n.target.db.QueryRow("SELECT COUNT(*) FROM performance_schema.events_waits_history_long").Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held >= settingsNativeEvents*9/10 {
		t.Fatalf("the event history holds %d events, %d of them of binlog files: it may have lost the first ones", held, total)
	}
	var written []string
	writes, syncs := 0, 0
	for _, name := range names {
		f := files[name]
		if f.writes == 0 {
			continue
		}
		written = append(written, name)
		writes, syncs = writes+f.writes, syncs+f.syncs
		if f.sinceSync != 0 {
			t.Errorf("%s: %d of its %d writes were not followed by a sync (%d syncs)", name, f.sinceSync, f.writes, f.syncs)
		}
	}
	slices.Sort(written)
	logs, err := n.target.db.Query("SHOW BINARY LOGS")
	if err != nil {
		t.Fatal(err)
	}
	defer logs.Close()
	var present []string
	for logs.Next() {
		var name, encrypted string
		var size int64
		if err := logs.Scan(&name, &size, &encrypted); err != nil {
			t.Fatal(err)
		}
		present = append(present, name)
	}
	if err := logs.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(present, written) {
		t.Errorf("the server has the binlog files %v but the history has writes to %v only", present, written)
	}
	t.Logf("binlog files %v: %d writes, %d syncs", written, writes, syncs)
	// The replay's files, and the one the flush opened.
	if len(written) < 4 {
		t.Fatalf("the replay wrote only %v; it must rotate for this proof", written)
	}
	if syncs*10 > writes {
		t.Errorf("%d syncs for %d writes: the replay synced its commits", syncs, writes)
	}
	n.checkBinlogIndexSynced(len(written) - 1)
	// Rotation alone writes the rotate event and the in-use flag.
	active := written[len(written)-2]
	if f := files[active]; f.beforeLast <= 2 {
		t.Errorf("%s, active at the end of the replay, had %d writes left to sync; the control needs some of the replay's", active, f.beforeLast)
	}
}

// checkBinlogIndexSynced proves the same for the binlog index, without which
// a synced file is not found again: the server replaced the index for each of
// the created files, and synced every index it put in place, the last one
// included. It writes the new index under another name first, which the
// performance schema does not record; the sync is on the final file.
func (n *settingsNative) checkBinlogIndexSynced(created int) {
	t := n.t
	t.Helper()
	rows, err := n.target.db.Query("SELECT OPERATION FROM performance_schema.events_waits_history_long "+
		"WHERE EVENT_NAME = ? AND SUBSTRING_INDEX(OBJECT_NAME, '/', -1) = 'mysql-bin.index' ORDER BY TIMER_START", settingsNativeIndexIO)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	replaced, unsynced := 0, 0
	for rows.Next() {
		var op string
		if err := rows.Scan(&op); err != nil {
			t.Fatal(err)
		}
		switch op {
		case "delete":
			replaced++
			unsynced++
		case "write":
			unsynced++
		case "sync":
			unsynced = 0
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if replaced < created || created < 1 {
		t.Errorf("the binlog index was replaced %d times for %d new files", replaced, created)
	}
	if unsynced != 0 {
		t.Errorf("the binlog index was not synced after its last change")
	}
	t.Logf("the binlog index was replaced %d times for %d new files", replaced, created)
}

// content is what s holds in app: definitions, indexes, constraints and rows.
func (n *settingsNative) content(s *lagNativeServer) []string {
	t := n.t
	t.Helper()
	list := func(s *lagNativeServer, q string) []string {
		rows, err := s.db.Query(q)
		if err != nil {
			t.Fatalf("%s: %s: %v", s.name, q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	autoIncrement := regexp.MustCompile(` AUTO_INCREMENT=\d+`)
	var out []string
	for _, table := range []string{"customers", "log", "orders"} {
		var name, ddl, sum string
		if err := s.db.QueryRow("SHOW CREATE TABLE app."+table).Scan(&name, &ddl); err != nil {
			t.Fatal(err)
		}
		// Indexes built after the load are listed in another order.
		lines := strings.Split(autoIncrement.ReplaceAllString(ddl, ""), "\n")
		for i := range lines {
			lines[i] = table + " " + strings.TrimSuffix(strings.TrimSpace(lines[i]), ",")
		}
		slices.Sort(lines)
		out = append(out, lines...)
		if table == "orders" {
			// CHECKSUM TABLE covers the hidden column of a functional
			// index, which differs between servers with equal rows.
			continue
		}
		if err := s.db.QueryRow("CHECKSUM TABLE app."+table+" EXTENDED").Scan(&name, &sum); err != nil {
			t.Fatal(err)
		}
		out = append(out, "checksum "+name+" "+sum)
	}
	digest := sha256.New()
	orders := list(s, `SELECT JSON_ARRAY(id, customer_id, code, note, ST_AsText(place), doc, sku, qty) FROM app.orders FORCE INDEX (PRIMARY) ORDER BY id`)
	for _, row := range orders {
		digest.Write([]byte(row + "\n"))
	}
	out = append(out, fmt.Sprintf("orders: %d rows, sha256 %x", len(orders), digest.Sum(nil)))
	for _, q := range []string{
		`SELECT CONCAT_WS(' ', 'index', TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX, NON_UNIQUE, INDEX_TYPE, IS_VISIBLE, IFNULL(COLLATION, '-'), IFNULL(SUB_PART, '-'), IFNULL(COLUMN_NAME, EXPRESSION))
			FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'app' ORDER BY 1`,
		`SELECT CONCAT_WS(' ', 'constraint', TABLE_NAME, CONSTRAINT_NAME, CONSTRAINT_TYPE, ENFORCED) FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA = 'app' ORDER BY 1`,
		`SELECT CONCAT_WS(' ', 'reference', TABLE_NAME, CONSTRAINT_NAME, UNIQUE_CONSTRAINT_NAME, UPDATE_RULE, DELETE_RULE, REFERENCED_TABLE_NAME) FROM information_schema.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA = 'app' ORDER BY 1`,
		`SELECT CONCAT_WS(' ', 'found', COUNT(*)) FROM app.orders FORCE INDEX (note_text) WHERE MATCH (note) AGAINST ('word42')`,
		`SELECT CONCAT_WS(' ', 'near', COUNT(*)) FROM app.orders FORCE INDEX (place) WHERE MBRContains(ST_SRID(ST_GeomFromText('POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))'), 4326), place)`,
	} {
		out = append(out, list(s, q)...)
	}
	return out
}

// checkSameContent compares the target with the source, and proves that the
// constraints are enforced.
func (n *settingsNative) checkSameContent() {
	t := n.t
	t.Helper()
	want, got := n.content(n.source), n.content(n.target)
	if !slices.Equal(want, got) {
		t.Errorf("the target differs from the source.\nsource:\n%s\ntarget:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
	}
	// Every row has a doc: with a NULL in another column of the foreign key's
	// index (customer_sku), MySQL 9.7.4 does not check the key at all, on the
	// source either.
	for q, code := range map[string]string{
		"INSERT INTO app.orders (customer_id, code, place, doc) VALUES (999, 'orphan', ST_SRID(POINT(1, 1), 4326), JSON_OBJECT('sku', 1))":     "1452",
		"INSERT INTO app.orders (customer_id, code, place, doc) VALUES (1, 'order-1', ST_SRID(POINT(1, 1), 4326), JSON_OBJECT('sku', 1))":      "1062",
		"INSERT INTO app.orders (customer_id, code, place, doc, qty) VALUES (1, 'none', ST_SRID(POINT(1, 1), 4326), JSON_OBJECT('sku', 1), 0)": "3819",
		"INSERT INTO app.customers (id, email) VALUES (1000, 'c1@example.com')":                                                                "1062",
	} {
		if _, err := n.target.db.Exec(q); err == nil || !strings.Contains(err.Error(), "Error "+code) {
			t.Errorf("%s: %v, want error %s", q, err, code)
		}
	}
}

// checkRedoFlushed runs the script's own flush statements against commits
// that only reached the page cache, and reads InnoDB's flushed position.
func (n *settingsNative) checkRedoFlushed() {
	t, s := n.t, n.target
	t.Helper()
	var flushes []string
	for _, m := range regexp.MustCompile(`session\.run_sql\("(FLUSH [^"]+)"\)`).FindAllStringSubmatch(restoreScript, -1) {
		flushes = append(flushes, m[1])
	}
	if len(flushes) != 2 || !strings.HasSuffix(flushes[0], "ENGINE LOGS") || !strings.HasSuffix(flushes[1], "BINARY LOGS") {
		t.Fatalf("the script's flush statements are %q", flushes)
	}
	// The Innodb_redo_log_*_lsn status variables are copies that lag behind;
	// the monitor reads the log itself.
	positions := regexp.MustCompile(`(?s)Log sequence number\s+(\d+).*Log flushed up to\s+(\d+)`)
	lsn := func() (current, flushed uint64) {
		var kind, name, status string
		if err := s.db.QueryRow("SHOW ENGINE INNODB STATUS").Scan(&kind, &name, &status); err != nil {
			t.Fatal(err)
		}
		m := positions.FindStringSubmatch(status)
		if m == nil {
			t.Fatalf("no log positions in the InnoDB status:\n%s", status)
		}
		if _, err := fmt.Sscan(m[1]+" "+m[2], &current, &flushed); err != nil {
			t.Fatal(err)
		}
		return current, flushed
	}
	s.exec("SET GLOBAL innodb_flush_log_at_trx_commit = 2")
	defer s.exec("SET GLOBAL innodb_flush_log_at_trx_commit = 1")
	// The server may flush the log for a reason of its own between two
	// statements: look until a commit is seen unflushed.
	var current, flushed uint64
	for range 50 {
		s.session("SET sql_log_bin = 0", "INSERT INTO gate.redo (v) VALUES (REPEAT('x', 4000))", "SET sql_log_bin = 1")
		current, flushed = lsn()
		if flushed < current {
			break
		}
	}
	if flushed >= current {
		t.Fatalf("control: the redo log is flushed to %d of %d without a flush", flushed, current)
	}
	before := s.query("SELECT @@global.gtid_executed")
	s.exec(flushes[0])
	if _, got := lsn(); got < current {
		t.Errorf("after %s the redo log is flushed to %d, want at least %d", flushes[0], got, current)
	}
	s.exec(flushes[1])
	if after := s.query("SELECT @@global.gtid_executed"); after != before {
		t.Errorf("the flush statements changed gtid_executed from %s to %s", before, after)
	}
}
