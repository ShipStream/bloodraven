package mysql_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql"
)

const drainNativePassword = "drain-native-root"

// TestAppSessionDrainNative is opt-in (BLOODRAVEN_MYSQL_NATIVE_TEST=1,
// docker; CI job test-pitr-native). It runs the post-fence cohort drain
// (mysql.AppSessionDrainer on the production checker's pinned session)
// against a real server of the default MySQL image. The unit tests model
// the server; what the drain rests on is what a real one does:
//
//   - connection attributes set by go-sql-driver (connectionAttributes)
//     show up in performance_schema.session_connect_attrs under the
//     session's PROCESSLIST_ID, which is information_schema.PROCESSLIST's
//     ID, so tagged sessions can be left out;
//   - processlist ids increase for the life of the server process, so a
//     client that reconnects after the first pass never joins the cohort;
//   - KILL ends a session asynchronously, and the session is gone from the
//     list soon after;
//   - NOW() - Uptime moves when mysqld restarts, while server_uuid and
//     hostname stay, so a restart is told from the same server.
//
// It checks that the operator's checker and a sidecar-tagged pool keep
// their connections (same CONNECTION_ID()) through the drain, that the
// untagged session that predates the drain (holding a row lock in an open
// transaction) is killed, that a client reconnecting in a loop is ignored,
// that the drain completes in at most two passes, and that a restart
// between passes ends a drain as serverRestarted.
func TestAppSessionDrainNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native cohort drain test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = "mysql:9.7"
	}
	name := fmt.Sprintf("bloodraven-drain-native-%d", time.Now().UnixNano())
	out, err := exec.Command(docker, "run", "-d", "--name", name, "-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD="+drainNativePassword, "-e", "MYSQL_ROOT_HOST=%", image).CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := exec.Command(docker, "logs", "--tail", "40", name).CombinedOutput(); err == nil {
				t.Logf("%s log:\n%s", name, logs)
			}
		}
		_ = exec.Command(docker, "rm", "-f", "-v", name).Run()
	})
	ctx := context.Background()
	dsn := drainNativeWaitUp(t, docker, name)

	admin := drainNativeOpen(t, dsn, "")
	drainNativeExec(t, admin, "CREATE DATABASE d")
	drainNativeExec(t, admin, "CREATE TABLE d.t (id INT PRIMARY KEY, v INT)")
	drainNativeExec(t, admin, "INSERT INTO d.t VALUES (1, 0)")

	// The operator's checker: its pool is tagged bloodraven-operator by
	// the checker itself. A pinned session holds one of its connections.
	checker, err := mysql.NewChecker(dsn)
	if err != nil {
		t.Fatalf("checker: %v", err)
	}
	defer checker.Close()
	if _, err := checker.CheckReadOnly(ctx); err != nil {
		t.Fatalf("checker probe: %v", err)
	}
	opSess, err := checker.PinSession(ctx)
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	defer opSess.Close()
	if _, err := opSess.CheckReadOnly(ctx); err != nil {
		t.Fatalf("operator session: %v", err)
	}

	// The sidecar's pool, tagged as the sidecar tags it.
	sidecarDB := drainNativeOpen(t, dsn, mysql.ProgramNameSidecar)
	sidecarConn, sidecarID := drainNativeConn(t, sidecarDB)
	// An untagged application session from before the drain, in an open
	// transaction that holds a row lock.
	appDB := drainNativeOpen(t, dsn, "")
	appConn, appID := drainNativeConn(t, appDB)
	if _, err := appConn.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	if _, err := appConn.ExecContext(ctx, "UPDATE d.t SET v = v + 1 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}

	// The tags are visible to the server.
	programs := map[string]int{}
	rows, err := admin.QueryContext(ctx, "SELECT ATTR_VALUE, COUNT(*) FROM performance_schema.session_connect_attrs WHERE ATTR_NAME = 'program_name' GROUP BY ATTR_VALUE")
	if err != nil {
		t.Fatalf("read connection attributes: %v", err)
	}
	for rows.Next() {
		var v string
		var n int
		if err := rows.Scan(&v, &n); err != nil {
			t.Fatal(err)
		}
		programs[v] = n
	}
	_ = rows.Close()
	if programs[mysql.ProgramNameOperator] < 1 || programs[mysql.ProgramNameSidecar] < 1 {
		t.Fatalf("program_name attributes on the server = %v; want the operator's and the sidecar's tags", programs)
	}
	var appTagged int
	if err := admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = ? AND ATTR_NAME = 'program_name'", appID).Scan(&appTagged); err != nil || appTagged != 0 {
		t.Fatalf("the application session has %d program_name attributes (%v), want none", appTagged, err)
	}

	// A client that reconnects in a loop, untagged, from before the first
	// pass to the end.
	loopCtx, stopLoop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var loopConnects atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		for loopCtx.Err() == nil {
			db, err := sql.Open("mysql", dsn)
			if err == nil {
				var one int
				if db.QueryRowContext(loopCtx, "SELECT 1").Scan(&one) == nil {
					loopConnects.Add(1)
				}
				_ = db.Close()
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	defer func() { stopLoop(); wg.Wait() }()
	time.Sleep(300 * time.Millisecond)

	var cohort mysql.DrainCohort
	var pass mysql.DrainPass
	passes := 0
	for passes < 4 {
		passes++
		pass = drainNativePass(t, checker, &cohort)
		t.Logf("pass %d: %+v cohort=%v", passes, pass, cohort.IDs)
		if passes == 1 {
			if _, ok := cohort.IDs[uint64(appID)]; !ok {
				t.Fatalf("the cohort %v lacks the application session %d", cohort.IDs, appID)
			}
			if _, ok := cohort.IDs[uint64(sidecarID)]; ok {
				t.Fatalf("the cohort %v holds the sidecar's session %d", cohort.IDs, sidecarID)
			}
			if pass.ConnectAttrsUnavailable {
				t.Fatal("the server's connection attributes were unreadable")
			}
			if pass.Killed < 1 {
				t.Fatalf("pass 1 killed nothing: %+v", pass)
			}
		}
		if pass.Complete {
			break
		}
		time.Sleep(time.Second)
	}
	if !pass.Complete || pass.Reason != mysql.DrainCohortGone || passes > 2 {
		t.Fatalf("after %d passes: %+v; want complete (cohortGone) in at most 2", passes, pass)
	}
	if loopConnects.Load() < 5 {
		t.Fatalf("the reconnect loop connected only %d times", loopConnects.Load())
	}

	// The tagged sessions are the same connections; the application's is
	// gone, and its lock with it.
	var id int64
	if err := sidecarConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil || id != sidecarID {
		t.Fatalf("the sidecar's session after the drain: id %d, %v; want %d", id, err, sidecarID)
	}
	if _, err := opSess.CheckReadOnly(ctx); err != nil {
		t.Fatalf("the operator's pinned session after the drain: %v", err)
	}
	if err := appConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err == nil {
		t.Fatalf("the application session %d survived the drain", appID)
	}
	lockCtx, cancelLock := context.WithTimeout(ctx, 5*time.Second)
	defer cancelLock()
	if _, err := admin.ExecContext(lockCtx, "UPDATE d.t SET v = v + 1 WHERE id = 1"); err != nil {
		t.Fatalf("the killed session's row lock is still held: %v", err)
	}

	// A restart between passes ends a drain: the server's boot time moved.
	stopLoop()
	wg.Wait()
	app2DB := drainNativeOpen(t, dsn, "")
	app2Conn, _ := drainNativeConn(t, app2DB)
	defer app2Conn.Close()
	var restartCohort mysql.DrainCohort
	first := drainNativePass(t, checker, &restartCohort)
	if first.Complete || first.Killed < 1 {
		t.Fatalf("first pass before the restart = %+v; want a kill", first)
	}
	_ = opSess.Close()
	if out, err := exec.Command(docker, "restart", name).CombinedOutput(); err != nil {
		t.Fatalf("docker restart: %v\n%s", err, out)
	}
	// The host port can change across a restart; drain on a new checker.
	dsn = drainNativeWaitUp(t, docker, name)
	checker2, err := mysql.NewChecker(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer checker2.Close()
	after := drainNativePass(t, checker2, &restartCohort)
	if !after.Complete || after.Reason != mysql.DrainServerRestarted {
		t.Fatalf("pass after the restart = %+v; want complete (serverRestarted)", after)
	}
}

func drainNativePass(t *testing.T, c mysql.Checker, cohort *mysql.DrainCohort) mysql.DrainPass {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sess, err := c.PinSession(ctx)
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	defer sess.Close()
	d, ok := sess.(mysql.AppSessionDrainer)
	if !ok {
		t.Fatal("the production checker's pinned session does not implement AppSessionDrainer")
	}
	pass, err := d.DrainAppSessions(ctx, cohort)
	if err != nil {
		t.Fatalf("drain pass: %v", err)
	}
	return pass
}

// drainNativeWaitUp waits for the server the image starts after its
// initialization (the temporary one does not listen on TCP) and returns
// the DSN of its published port.
func drainNativeWaitUp(t *testing.T, docker, name string) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Minute)
	for time.Now().Before(deadline) {
		out, err := exec.Command(docker, "port", name, "3306/tcp").Output()
		addr := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
		if err == nil && addr != "" {
			dsn := fmt.Sprintf("root:%s@tcp(%s)/", drainNativePassword, addr)
			if db, err := sql.Open("mysql", dsn); err == nil {
				pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				var one int
				err := db.QueryRowContext(pingCtx, "SELECT 1").Scan(&one)
				cancel()
				_ = db.Close()
				if err == nil {
					return dsn
				}
			}
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s did not accept connections", name)
	return ""
}

// drainNativeOpen opens a pool, tagged with program_name when program is
// set.
func drainNativeOpen(t *testing.T, dsn, program string) *sql.DB {
	t.Helper()
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if program != "" {
		cfg.ConnectionAttributes = mysql.WithProgramName(cfg.ConnectionAttributes, program)
	}
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// drainNativeConn holds one connection of db and returns its id.
func drainNativeConn(t *testing.T, db *sql.DB) (*sql.Conn, int64) {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	var id int64
	if err := conn.QueryRowContext(context.Background(), "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		t.Fatal(err)
	}
	return conn, id
}

func drainNativeExec(t *testing.T, db *sql.DB, q string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}
