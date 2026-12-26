package controller

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// TestPITRNativeReplayChannelRemoval is opt-in (BLOODRAVEN_PITR_NATIVE_TEST=1,
// docker; CI job test-pitr-native). It proves, on a mysql:9.7 server and with
// the operator's real checker, what the cleanup after a killed restore Job
// rests on:
//
//   - SHOW REPLICA STATUS FOR CHANNEL answers a server without the channel
//     with error 3074, so replication can be started there, and not where
//     the channel is;
//   - the channel's source was lost inside a transaction, so STOP REPLICA
//     waits for a minute: the operator's status reads go on answering, and do
//     not take the channel for the site's replication;
//   - an operator that goes away during that STOP leaves it running on the
//     server; the next one sees that, sends nothing beside it, and finishes
//     the removal;
//   - only then do the relaxed settings go back;
//   - a removal that finds nothing to remove succeeds.
func TestPITRNativeReplayChannelRemoval(t *testing.T) {
	docker, image := settingsNativeDocker(t)
	ctx := context.Background()
	env := newLagNativeEnv(t, docker, image)
	source := env.start("source", 101)
	target := env.start("target", 201, "--sync-binlog=1", "--innodb-flush-log-at-trx-commit=1", "--replica-parallel-workers=4")
	source.waitUp()
	target.waitUp()

	fg := fgInitFromMysqlBackup()
	fg.Spec.MysqlConf = map[string]v1beta1.MysqlConfValue{"sync_binlog": "1", "innodb_flush_log_at_trx_commit": "1"}
	fg.Spec.InitFromBackup.PointInTime = &v1beta1.PointInTimeSpec{StopTime: stopAt(outcomeStop)}
	fg.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseFailed, JobName: "restore", JobUID: "job", TargetSite: "iad",
		TargetServerUUID: target.query("SELECT @@server_uuid"), CompletionTime: ptrTime(time.Now())}
	r, c := newReconciler(fg)
	tm, _ := withFenceRunner(r, c, fg)
	tm.getSite("iad").mysql = target.checker

	// Without the channel.
	var refused *mysqldriver.MySQLError
	if _, err := target.db.ExecContext(ctx, "SHOW REPLICA STATUS FOR CHANNEL '"+mysql.ReplayChannelName+"'"); !errors.As(err, &refused) || refused.Number != 3074 {
		t.Fatalf("a server without the channel answers %v, want error 3074", err)
	}
	if err := target.checker.StopReplica(ctx); err != nil {
		t.Fatalf("STOP REPLICA on a server without the channel: %v", err)
	}
	if err := tm.EnsureReplayChannelRemoved(ctx, "iad", "", time.Second); err != nil {
		t.Fatalf("remove an absent channel: %v", err)
	}

	// The source is lost inside one large transaction.
	source.exec("CREATE USER repl IDENTIFIED BY '" + lagNativePassword + "'")
	source.exec("GRANT REPLICATION SLAVE ON *.* TO repl")
	source.exec("CREATE DATABASE d")
	source.exec("CREATE TABLE d.t (id INT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(8000))")
	source.exec("INSERT INTO d.t (v) SELECT REPEAT('x', 8000) FROM information_schema.COLLATIONS LIMIT 250")
	source.exec("SET GLOBAL binlog_cache_size = 1073741824")
	source.session("SET cte_max_recursion_depth = 1000", "BEGIN",
		"INSERT INTO d.t (v) SELECT a.v FROM d.t a JOIN (WITH RECURSIVE n AS (SELECT 1 i UNION ALL SELECT i + 1 FROM n WHERE i < 200) SELECT i FROM n) b", "COMMIT")
	target.exec(fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s', SOURCE_USER='repl', SOURCE_PASSWORD='%s', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1, SOURCE_CONNECT_RETRY=60 FOR CHANNEL '%s'",
		source.alias, lagNativePassword, mysql.ReplayChannelName))
	target.exec("SET GLOBAL sync_binlog = 0")
	target.exec("SET GLOBAL innodb_flush_log_at_trx_commit = 2")
	target.exec("START REPLICA FOR CHANNEL '" + mysql.ReplayChannelName + "'")
	total := source.query("SELECT SUM(DATA_LENGTH) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'd'")
	large := source.query("SELECT CONCAT(@@server_uuid, ':', SUBSTRING_INDEX(@@GLOBAL.gtid_executed, '-', -1))")
	partly := "SELECT COUNT(*) FROM performance_schema.replication_connection_status WHERE CHANNEL_NAME = '" + mysql.ReplayChannelName + "' " +
		"AND QUEUEING_TRANSACTION = '" + large + "' AND QUEUEING_TRANSACTION_START_QUEUE_TIMESTAMP < NOW(6) - INTERVAL 100000 MICROSECOND"
	for deadline := time.Now().Add(settingsNativeStuck); target.query(partly) == "0"; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("transaction %s was not seen half received (%s bytes on the source)", large, total)
		}
	}
	if out, err := exec.Command(docker, "kill", "-s", "KILL", source.name).CombinedOutput(); err != nil {
		t.Fatalf("docker kill: %v\n%s", err, out)
	}
	lagNativeWait(t, "the receiver to notice", settingsNativeStuck, func() bool {
		return target.query("SELECT SERVICE_STATE FROM performance_schema.replication_connection_status WHERE CHANNEL_NAME = '"+mysql.ReplayChannelName+"'") != "ON"
	})
	lagNativeWait(t, "the replay to apply what came before", settingsNativeStuck, func() bool {
		return target.query("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'd'") == "1"
	})

	// Nothing starts the channel by accident, and no read takes it for the
	// site's replication.
	for name, statement := range map[string]func(context.Context) error{
		"START REPLICA": target.checker.StartReplica,
		"CHANGE REPLICATION SOURCE": func(ctx context.Context) error {
			return target.checker.ChangeReplicationSource(ctx, mysql.ReplicationSourceOpts{Host: source.alias, User: "repl", Password: lagNativePassword})
		},
	} {
		if err := statement(ctx); !errors.Is(err, mysql.ErrReplayChannelPresent) {
			t.Fatalf("%s beside the channel: %v", name, err)
		}
	}
	// STOP REPLICA waits a minute here, which the end of the test checks. What
	// does not wait for it is done long before, also on a slow disk. A read
	// that the disk made miss its own socket deadline is asked again.
	const (
		stopWaits  = 30 * time.Second // at least
		notForStop = stopWaits / 2
	)
	reads := func() {
		t.Helper()
		start := time.Now()
		for {
			rs, err := target.checker.ShowReplicaStatus(ctx)
			if rs != nil {
				t.Fatalf("replica status = %+v", rs)
			}
			if err == nil {
				_, err = target.checker.CheckReadOnly(ctx)
			}
			if took := time.Since(start); took > notForStop {
				t.Fatalf("the status reads took %v: %v", took, err)
			}
			if err == nil {
				return
			}
			t.Logf("a status read: %v", err)
		}
	}

	// The first operator starts the removal and goes away.
	start := time.Now()
	attempt := func(r *MysqlFailoverGroupReconciler) time.Duration {
		t.Helper()
		began := time.Now()
		wait := r.cleanUpFailedInitRestore(ctx, fg)
		if took := time.Since(began); took > notForStop {
			t.Fatalf("one attempt held the reconcile for %v", took)
		}
		reads()
		return wait
	}
	if attempt(r) == 0 {
		t.Fatalf("the channel was gone after %v: its relay log did not end inside a transaction", time.Since(start))
	}
	stopping := func() bool {
		return target.query("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE INFO LIKE 'STOP REPLICA%'") == "1"
	}
	if !stopping() {
		t.Fatal("no STOP REPLICA runs: the reconcile or the reads waited for it")
	}
	tm.retire()
	tm.abortRestoreWork()
	tm.joinWork()
	if !stopping() {
		t.Fatal("the server gave up STOP REPLICA with its client")
	}

	// The next operator.
	checker, err := mysql.NewChecker(fmt.Sprintf("root:%s@tcp(%s)/", lagNativePassword, strings.TrimSpace(strings.SplitN(dockerPort(t, docker, target.name), "\n", 2)[0])))
	if err != nil {
		t.Fatal(err)
	}
	defer checker.Close()
	next := restartedGroupReconciler(c)
	tm2, _ := withFenceRunner(next, c, fg)
	tm2.getSite("iad").mysql = checker
	if _, err := checker.(mysql.ReplayChannelKeeper).ReplayChannelPresent(ctx, fg.Status.Restore.TargetServerUUID); !errors.Is(err, mysql.ErrReplayChannelBusy) {
		t.Fatalf("beside the running STOP: %v, want busy", err)
	}
	var stopped time.Duration // how long STOP REPLICA was seen to run
	for stops := true; attempt(next) != 0; {
		if stops = stops && stopping(); stops {
			stopped = time.Since(start)
		}
		if time.Since(start) > replayChannelRemoveTimeout {
			t.Fatal("the channel was not removed")
		}
		if got := target.query("SELECT @@GLOBAL.sync_binlog"); got != "0" && target.query(channelRows) != "0" {
			t.Fatal("the settings went back beside the channel")
		}
		time.Sleep(time.Second)
		retryCleanup(next, fg)
	}
	if stopped < stopWaits {
		t.Fatalf("STOP REPLICA was seen to run for %v only, and the test proves nothing", stopped)
	}
	t.Logf("STOP REPLICA ran for %v or more; the channel was gone and the settings back after %v", stopped.Round(time.Second), time.Since(start).Round(time.Second))
	if got := target.query(channelRows); got != "0" {
		t.Fatalf("%s channels left", got)
	}
	if got := target.query("SELECT CONCAT(@@GLOBAL.sync_binlog, @@GLOBAL.innodb_flush_log_at_trx_commit)"); got != "11" {
		t.Fatalf("the settings read %s", got)
	}
	if err := checker.StopReplica(ctx); err != nil {
		t.Fatalf("STOP REPLICA after the removal: %v", err)
	}
	if err := checker.(mysql.ReplayChannelKeeper).RemoveReplayChannel(ctx, fg.Status.Restore.TargetServerUUID); err != nil {
		t.Fatalf("remove it again: %v", err)
	}
}

// TestPITRNativePromotionBesideReplayChannel is opt-in as the test above. A
// promotion's STOP REPLICA and RESET REPLICA ALL name no channel, and so end
// and remove one a restore left, stopped or running: an orphan never keeps a
// replica from becoming the primary. And a promotion that fails after its
// STOP gives the replica its replication back, through the guard that START
// REPLICA has.
func TestPITRNativePromotionBesideReplayChannel(t *testing.T) {
	docker, image := settingsNativeDocker(t)
	ctx := context.Background()
	env := newLagNativeEnv(t, docker, image)
	primary, restored, replica := env.start("app", 101), env.start("loaded", 102), env.start("replica", 201, "--replica-parallel-workers=4")
	for i, s := range []*lagNativeServer{primary, restored, replica} {
		s.waitUp()
		if i < 2 {
			s.session("SET sql_log_bin = 0", "CREATE USER repl IDENTIFIED BY '"+lagNativePassword+"'", "GRANT REPLICATION SLAVE ON *.* TO repl", "SET sql_log_bin = 1")
			s.exec("CREATE DATABASE " + s.alias[len("ownloss-"):])
		}
	}
	databases := func(names string) func() bool {
		return func() bool {
			return replica.query("SELECT GROUP_CONCAT(SCHEMA_NAME ORDER BY SCHEMA_NAME) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME IN ('app', 'loaded')") == names
		}
	}
	running := func() bool {
		rs, err := replica.checker.ShowReplicaStatus(ctx)
		return err == nil && rs != nil && rs.IORunning && rs.SQLRunning
	}
	f := NewFailoverController(testLogger())

	replica.replicateFrom(primary, 0)
	replica.exec("SET GLOBAL super_read_only = ON")
	lagNativeWait(t, "the replica to replicate", settingsNativeStuck, func() bool { return databases("app")() && running() })
	unknown, err := mysql.ParseGTIDSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.promote(ctx, replica.checker, "iad", promoteOptions{required: unknown}); err == nil {
		t.Fatal("promoted without a required transaction")
	}
	lagNativeWait(t, "the failed promotion's replication to run again", settingsNativeStuck, running)

	const channel = " FOR CHANNEL '" + mysql.ReplayChannelName + "'"
	for i, orphanRuns := range []bool{false, true} {
		if i > 0 {
			replica.replicateFrom(primary, 0)
			replica.exec("SET GLOBAL super_read_only = ON")
			lagNativeWait(t, "the replica to replicate again", settingsNativeStuck, running)
		}
		replica.exec(fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s', SOURCE_USER='repl', SOURCE_PASSWORD='%s', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1%s", restored.alias, lagNativePassword, channel))
		replica.exec("START REPLICA" + channel)
		lagNativeWait(t, "the orphan to apply", settingsNativeStuck, databases("app,loaded"))
		if !orphanRuns {
			replica.exec("STOP REPLICA" + channel)
		}
		if err := replica.checker.StartReplica(ctx); !errors.Is(err, mysql.ErrReplayChannelPresent) {
			t.Fatalf("START REPLICA beside the orphan: %v", err)
		}
		start := time.Now()
		if _, err := f.Execute(ctx, replica.checker, nil, "iad"); err != nil {
			t.Fatalf("orphan running %v: promotion: %v", orphanRuns, err)
		}
		t.Logf("orphan running %v: promoted in %v", orphanRuns, time.Since(start).Round(time.Millisecond))
		if got := replica.query("SELECT CONCAT(@@GLOBAL.read_only, @@GLOBAL.super_read_only)"); got != "00" {
			t.Fatalf("orphan running %v: read_only and super_read_only are %s", orphanRuns, got)
		}
		if got := replica.query("SELECT COUNT(*) FROM performance_schema.replication_connection_configuration"); got != "0" {
			t.Fatalf("orphan running %v: %s channels left", orphanRuns, got)
		}
		if err := replica.checker.StartReplica(ctx); err == nil || errors.Is(err, mysql.ErrReplayChannelPresent) {
			t.Fatalf("orphan running %v: START REPLICA on the new primary: %v, want the server's refusal", orphanRuns, err)
		}
	}
}

const channelRows = "SELECT COUNT(*) FROM performance_schema.replication_connection_configuration WHERE CHANNEL_NAME = '" + mysql.ReplayChannelName + "'"

func dockerPort(t *testing.T, docker, name string) string {
	t.Helper()
	out, err := exec.Command(docker, "port", name, "3306/tcp").Output()
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}
