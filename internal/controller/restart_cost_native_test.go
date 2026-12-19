package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// TestRestartCostNative is opt-in (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker;
// CI job test-pitr-native). It runs the planned pre-flush and the mysql
// container's preStop against one server of the default MySQL image,
// through the production checker. The unit tests model the server; what
// they rest on is what a real server does:
//
//   - a site whose spec.mysqlConf sets none of the three settings is
//     restored to the server's own compiled-in values, whatever they are
//     (on 9.7: 90, 10 and 10000), and innodb_io_capacity_max (20000 on
//     9.7) is the boost;
//   - the pre-flush's SET GLOBALs land, flush a fenced server, and the
//     restore on the same pinned session puts back exactly the configured
//     values, also when the update is cancelled mid-flush;
//   - a server that is not fenced is not touched;
//   - the preStop's bounds: it fences a healthy server at once, gives up
//     within lock_wait_timeout behind a table lock, and within
//     --connect-timeout (or coreutils timeout, which the image ships) on a
//     stopped mysqld, and always exits 0;
//   - the container exit codes the operator's shutdown observer reads: 0
//     for a clean shutdown after SIGTERM, 137 for SIGKILL.
func TestRestartCostNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native restart cost test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = defaultMySQLImage
	}
	s := startRestartCostServer(t, docker, image, fmt.Sprintf("bloodraven-restart-cost-native-%d", time.Now().UnixNano()),
		[]string{"--memory=1g"}, "--innodb-buffer-pool-size=256M", "--disable-log-bin")
	s.waitUp(t, 3*time.Minute)
	s.exec(t, "CREATE DATABASE rc")
	s.exec(t, "CREATE TABLE rc.t (id BIGINT AUTO_INCREMENT PRIMARY KEY, c INT NOT NULL DEFAULT 0, pad VARBINARY(4000) NOT NULL)")
	s.exec(t, "INSERT INTO rc.t (pad) VALUES (REPEAT('x', 4000))")
	// 2^14 rows of about 4 KB, three to a 16 KiB page: about 85 MiB of
	// pages, a third of the pool, all of which one UPDATE dirties.
	for range 14 {
		s.exec(t, "INSERT INTO rc.t (c, pad) SELECT c, pad FROM rc.t")
	}

	u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
	// The test's dirty set is about 85 MiB; the production floor (64 MiB)
	// would end the pre-flush after one read.
	u.preflushCleanBytes = 1 << 20
	// target pre-flushes the server with the restore target the operator
	// derives for site dc1 of fg (configuredDirtyPageSettings).
	target := func(t *testing.T, fg *v1beta1.MysqlFailoverGroup) UpdateTarget {
		t.Helper()
		return UpdateTarget{Name: "dc1", Checker: s.checker, PreflushRestore: restartCostRestore(configuredDirtyPageSettings(fg, "dc1"))}
	}
	_, ioCapacityMax := s.dirtyPageVars(t)
	boosted := restartCostSettings{IOCapacity: ioCapacityMax}
	// The compiled-in values of a fresh server.
	fresh, _ := s.dirtyPageVars(t)

	t.Run("defaults", func(t *testing.T) {
		// An observation the docs and the pre-flush budget rest on, not a
		// value the operator uses: a site that does not configure a
		// setting is restored to the server's own default.
		want := restartCostSettings{Pct: 90, Lwm: 10, IOCapacity: 10000}
		if fresh != want || ioCapacityMax != restartCostIOCapacityMax {
			t.Errorf("compiled-in %+v and innodb_io_capacity_max %d, the docs say %+v and %d", fresh, ioCapacityMax, want, restartCostIOCapacityMax)
		}
	})

	t.Run("restore without spec.mysqlConf", func(t *testing.T) {
		s.dirty(t)
		s.fence(t, true)
		defer s.fence(t, false)
		seen := s.watchSettings(func(restartCostSettings) bool { return false })
		res := u.preflushSite(context.Background(), target(t, &v1beta1.MysqlFailoverGroup{
			Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "dc1"}}}}))
		flushing := seen.stop()
		t.Logf("pre-flush: %+v", res)
		if res.Outcome != PreflushClean || res.RestoreErr != nil {
			t.Fatalf("outcome %q (%s), restore error %v; want clean", res.Outcome, res.Reason, res.RestoreErr)
		}
		if !flushing[boosted] {
			t.Fatalf("the live settings during the pre-flush were %v, never %+v", flushing.list(), boosted)
		}
		if got, _ := s.dirtyPageVars(t); got != fresh {
			t.Fatalf("settings after the pre-flush %+v, want the server's compiled-in %+v", got, fresh)
		}
	})

	// The values a site's spec.mysqlConf configures, set live, as the
	// pod's my.cnf would at start, and the group that configures them.
	configured := restartCostSettings{Pct: 75, Lwm: 5, IOCapacity: 300}
	s.exec(t, "SET GLOBAL innodb_max_dirty_pages_pct = 75")
	s.exec(t, "SET GLOBAL innodb_max_dirty_pages_pct_lwm = 5")
	s.exec(t, "SET GLOBAL innodb_io_capacity = 300")
	configuredGroup := &v1beta1.MysqlFailoverGroup{Spec: v1beta1.MysqlFailoverGroupSpec{
		MysqlConf: map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": "75", "innodb_io_capacity": "300"},
		Sites:     []v1beta1.SiteSpec{{Name: "dc1", MysqlConf: map[string]v1beta1.MysqlConfValue{"loose-innodb-max-dirty-pages-pct-lwm": "5"}}},
	}}

	t.Run("planned pre-flush of a fenced server", func(t *testing.T) {
		s.dirty(t)
		s.fence(t, true)
		seen := s.watchSettings(func(restartCostSettings) bool { return false })
		res := u.preflushSite(context.Background(), target(t, configuredGroup))
		flushing := seen.stop()
		t.Logf("pre-flush: %+v", res)
		if res.Outcome != PreflushClean || res.RestoreErr != nil {
			t.Fatalf("outcome %q (%s), restore error %v; want clean", res.Outcome, res.Reason, res.RestoreErr)
		}
		if res.DirtyBytesStart <= u.preflushCleanBytes {
			t.Fatalf("the pre-flush started with %d dirty bytes, under its floor: the test did not dirty the pool", res.DirtyBytesStart)
		}
		if !flushing[boosted] {
			t.Fatalf("the live settings during the pre-flush were %v, never %+v", flushing.list(), boosted)
		}
		if got, _ := s.dirtyPageVars(t); got != configured {
			t.Fatalf("settings after the pre-flush %+v, want the configured %+v", got, configured)
		}
		if dirty := s.flushStatus(t).DirtyBytes; dirty > u.preflushCleanBytes {
			t.Fatalf("%d dirty bytes left after a clean pre-flush", dirty)
		}
	})

	t.Run("cancelled mid-flush", func(t *testing.T) {
		s.fence(t, false)
		s.dirty(t)
		s.fence(t, true)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Cancel once all three SETs landed: the I/O capacity is the last.
		seen := s.watchSettings(func(v restartCostSettings) bool {
			if v == boosted {
				cancel()
				return true
			}
			return false
		})
		start := time.Now()
		res := u.preflushSite(ctx, target(t, configuredGroup))
		took := time.Since(start)
		seen.stop()
		t.Logf("pre-flush: %+v (returned after %s)", res, took)
		if res.Outcome != PreflushAborted || res.RestoreErr != nil {
			t.Fatalf("outcome %q (%s), restore error %v; want aborted", res.Outcome, res.Reason, res.RestoreErr)
		}
		if took > mysqlSafetyProbeTimeout+preflushRestoreTimeout+2*time.Second {
			t.Fatalf("a cancelled pre-flush returned after %s", took)
		}
		if got, _ := s.dirtyPageVars(t); got != configured {
			t.Fatalf("settings after the cancelled pre-flush %+v, want the configured %+v", got, configured)
		}
	})

	t.Run("not fenced", func(t *testing.T) {
		s.fence(t, false)
		s.dirty(t)
		seen := s.watchSettings(func(restartCostSettings) bool { return false })
		res := u.preflushSite(context.Background(), target(t, configuredGroup))
		live := seen.stop()
		if res.Outcome != PreflushSkipped {
			t.Fatalf("outcome %q (%s) on a writable server, want skipped", res.Outcome, res.Reason)
		}
		if len(live) != 1 || !live[configured] {
			t.Fatalf("the settings of a server that is not fenced changed: %v", live.list())
		}
	})

	t.Run("preStop", func(t *testing.T) {
		cmd := mysqlPreStopCommand()
		s.fence(t, false)

		took, err := s.dockerExec(30*time.Second, cmd...)
		if err != nil || took > 2*time.Second {
			t.Fatalf("preStop on a healthy server: %v after %s, want exit 0 within 2s", err, took)
		}
		if got := s.query(t, "SELECT @@global.super_read_only"); got != "1" {
			t.Fatalf("super_read_only after the preStop = %s, want 1", got)
		}

		// Behind a table lock: SET GLOBAL super_read_only waits for it,
		// for lock_wait_timeout at most.
		s.fence(t, false)
		lock, err := s.db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lock.ExecContext(context.Background(), "LOCK TABLES rc.t WRITE"); err != nil {
			t.Fatal(err)
		}
		took, err = s.dockerExec(60*time.Second, cmd...)
		_, _ = lock.ExecContext(context.Background(), "UNLOCK TABLES")
		_ = lock.Close()
		if err != nil || took >= 8*time.Second {
			t.Fatalf("preStop behind a table lock: %v after %s, want exit 0 within 8s", err, took)
		}
		// The fence did not land: kubelet sends SIGTERM after the hook
		// anyway, and mysqld then closes its listeners.
		if got := s.query(t, "SELECT @@global.super_read_only"); got != "0" {
			t.Fatalf("super_read_only after a preStop behind a table lock = %s, want 0", got)
		}
		t.Logf("preStop behind a table lock returned after %s without the fence", took)

		// A stopped mysqld: the socket accepts, the handshake never
		// comes.
		s.dockerRun(t, "kill", "-s", "STOP", s.name)
		cont := sync.OnceValue(func() error { return exec.Command(s.docker, "kill", "-s", "CONT", s.name).Run() })
		t.Cleanup(func() { _ = cont() })
		took, err = s.dockerExec(60*time.Second, cmd...)
		if cerr := cont(); cerr != nil {
			t.Fatalf("docker kill -s CONT: %v", cerr)
		}
		if err != nil || took >= 17*time.Second {
			t.Fatalf("preStop on a stopped mysqld: %v after %s, want exit 0 within 17s", err, took)
		}
		t.Logf("preStop on a stopped mysqld returned after %s", took)

		if _, err := s.dockerExec(30*time.Second, "timeout", "--version"); err != nil {
			t.Fatalf("coreutils timeout is not in %s: %v", image, err)
		}
	})

	t.Run("exit codes", func(t *testing.T) {
		s.fence(t, false)
		s.dockerRun(t, "stop", "-t", "120", s.name)
		if code := s.exitCode(t); code != 0 {
			t.Fatalf("exit code after SIGTERM = %d, want 0", code)
		}
		s.dockerRun(t, "start", s.name)
		s.waitUp(t, 3*time.Minute)
		s.dockerRun(t, "kill", "-s", "KILL", s.name)
		if code := s.exitCode(t); code != 137 {
			t.Fatalf("exit code after SIGKILL = %d, want 137", code)
		}
	})
}

// restartCostRestore makes a PreflushRestore that returns the restore
// target the operator derived (configuredDirtyPageSettings), whatever its
// type.
func restartCostRestore[T any](want T, err error) func(context.Context) (T, error) {
	return func(context.Context) (T, error) { return want, err }
}

// restartCostIOCapacityMax is mysql:9.7's compiled-in
// innodb_io_capacity_max: the I/O capacity a pre-flush raises to on a site
// that does not configure it.
const restartCostIOCapacityMax = 20000

const (
	restartCostRootPassword     = "restart-cost-native-root"
	restartCostOperatorUser     = "operator"
	restartCostOperatorPassword = "restart-cost-native-operator"
)

// restartCostServer is one mysqld in a container, its port published on
// the loopback interface. db is root's pool; checker is the production
// checker, as the operator's user, whose credentials are also in the files
// the preStop reads.
type restartCostServer struct {
	docker  string
	name    string
	db      *sql.DB
	checker mysql.Checker
	addr    string
}

// startRestartCostServer runs image as a new container. runArgs go to
// docker run, mysqldArgs to the server. The container and its anonymous
// datadir volume are removed when the test ends, also when it fails.
func startRestartCostServer(t *testing.T, docker, image, name string, runArgs []string, mysqldArgs ...string) *restartCostServer {
	t.Helper()
	s := &restartCostServer{docker: docker, name: name}
	args := []string{"run", "-d", "--name", name, "-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD=" + restartCostRootPassword, "-e", "MYSQL_ROOT_HOST=%"}
	args = append(args, runArgs...)
	args = append(args, image)
	args = append(args, mysqldArgs...)
	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := exec.Command(docker, "logs", "--tail", "60", name).CombinedOutput(); err == nil {
				t.Logf("%s log:\n%s", name, logs)
			}
		}
		s.closeClients()
		_ = exec.Command(docker, "kill", "-s", "CONT", name).Run()
		_ = exec.Command(docker, "rm", "-f", "-v", name).Run()
	})
	if out, err := exec.Command(docker, args...).CombinedOutput(); err != nil {
		t.Fatalf("docker run %s: %v\n%s", name, err, out)
	}
	return s
}

func (s *restartCostServer) closeClients() {
	if s.db != nil {
		_ = s.db.Close()
		s.db = nil
	}
	if s.checker != nil {
		_ = s.checker.Close()
		s.checker = nil
	}
}

// publishedAddr is the loopback address docker published 3306 on; it can
// change when the container starts again.
func (s *restartCostServer) publishedAddr() string {
	out, err := exec.Command(s.docker, "port", s.name, "3306/tcp").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
}

// waitListening waits until the server accepts TCP connections, which it
// does once crash recovery is over, and returns how long that took.
func (s *restartCostServer) waitListening(t *testing.T, timeout time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	for deadline := start.Add(timeout); ; time.Sleep(50 * time.Millisecond) {
		if addr := s.publishedAddr(); addr != "" {
			if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
				// docker-proxy accepts before mysqld does: a greeting
				// byte means mysqld answered.
				_ = c.SetReadDeadline(time.Now().Add(time.Second))
				b := make([]byte, 1)
				_, rerr := c.Read(b)
				_ = c.Close()
				if rerr == nil {
					return time.Since(start)
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to listen", s.name)
		}
	}
}

// waitUp waits for the server (after the image's initialization, whose
// temporary server does not listen on TCP), opens root's pool, creates the
// operator's user as the operator does (init_users.go), writes its
// credential files where the preStop reads them, and opens the checker.
// It returns how long SELECT 1 took to answer.
func (s *restartCostServer) waitUp(t *testing.T, timeout time.Duration) time.Duration {
	t.Helper()
	s.closeClients()
	start := time.Now()
	for deadline := start.Add(timeout); ; time.Sleep(50 * time.Millisecond) {
		if s.tryConnect() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to answer", s.name)
		}
	}
	ready := time.Since(start)
	s.exec(t, "CREATE USER IF NOT EXISTS '"+restartCostOperatorUser+"'@'%' IDENTIFIED BY '"+restartCostOperatorPassword+"'")
	s.exec(t, "GRANT ALL PRIVILEGES ON *.* TO '"+restartCostOperatorUser+"'@'%' WITH GRANT OPTION")
	s.writeCredential(t, "username", restartCostOperatorUser)
	s.writeCredential(t, "password", restartCostOperatorPassword)
	checker, err := mysql.NewChecker(fmt.Sprintf("%s:%s@tcp(%s)/", restartCostOperatorUser, restartCostOperatorPassword, s.addr))
	if err != nil {
		t.Fatalf("checker for %s: %v", s.name, err)
	}
	s.checker = checker
	return ready
}

func (s *restartCostServer) tryConnect() bool {
	addr := s.publishedAddr()
	if addr == "" {
		return false
	}
	db, err := sql.Open("mysql", fmt.Sprintf("root:%s@tcp(%s)/", restartCostRootPassword, addr))
	if err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return false
	}
	if _, err := db.ExecContext(ctx, "SELECT 1"); err != nil {
		_ = db.Close()
		return false
	}
	s.db, s.addr = db, addr
	return true
}

// writeCredential writes one of the operator's credential files through
// stdin, so the value is never on a command line.
func (s *restartCostServer) writeCredential(t *testing.T, name, value string) {
	t.Helper()
	cmd := exec.Command(s.docker, "exec", "-i", s.name, "sh", "-c",
		"mkdir -p /etc/mysql/creds/operator && cat > /etc/mysql/creds/operator/"+name)
	cmd.Stdin = strings.NewReader(value)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("write the operator's %s: %v\n%s", name, err, out)
	}
}

func (s *restartCostServer) exec(t *testing.T, q string) {
	t.Helper()
	if _, err := s.db.ExecContext(context.Background(), q); err != nil {
		t.Fatalf("%s: %s: %v", s.name, q, err)
	}
}

func (s *restartCostServer) query(t *testing.T, q string) string {
	t.Helper()
	var out sql.NullString
	if err := s.db.QueryRowContext(context.Background(), q).Scan(&out); err != nil {
		t.Fatalf("%s: %s: %v", s.name, q, err)
	}
	return out.String
}

func (s *restartCostServer) dockerRun(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command(s.docker, args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// dockerExec runs a command in the container as kubelet runs a preStop
// exec hook, and returns how long it took. bound only keeps a broken test
// from hanging.
func (s *restartCostServer) dockerExec(bound time.Duration, command ...string) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), bound)
	defer cancel()
	start := time.Now()
	out, err := exec.CommandContext(ctx, s.docker, append([]string{"exec", s.name}, command...)...).CombinedOutput()
	took := time.Since(start)
	if err != nil {
		return took, fmt.Errorf("%w: %s", err, out)
	}
	return took, nil
}

func (s *restartCostServer) exitCode(t *testing.T) int {
	t.Helper()
	out, err := exec.Command(s.docker, "inspect", "--format", "{{.State.ExitCode}}", s.name).Output()
	if err != nil {
		t.Fatalf("docker inspect %s: %v", s.name, err)
	}
	code, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("exit code %q: %v", out, err)
	}
	return code
}

// fence sets or clears super_read_only and read_only, as root.
func (s *restartCostServer) fence(t *testing.T, on bool) {
	t.Helper()
	if on {
		s.exec(t, "SET GLOBAL super_read_only = ON")
		return
	}
	s.exec(t, "SET GLOBAL super_read_only = OFF")
	s.exec(t, "SET GLOBAL read_only = OFF")
}

// dirty changes one row of every page of rc.t: every page of the table
// is dirty, with little redo.
func (s *restartCostServer) dirty(t *testing.T) {
	t.Helper()
	s.exec(t, "UPDATE rc.t SET c = c + 1")
}

// restartCostSettings are the three settings a pre-flush changes, as the
// test reads them from the server: its own type, so what it observes does
// not depend on the operator's.
type restartCostSettings struct {
	Pct        float64 // innodb_max_dirty_pages_pct
	Lwm        float64 // innodb_max_dirty_pages_pct_lwm
	IOCapacity uint64  // innodb_io_capacity
}

// dirtyPageVars reads the three settings and innodb_io_capacity_max.
func (s *restartCostServer) dirtyPageVars(t *testing.T) (restartCostSettings, uint64) {
	t.Helper()
	v, ioMax, err := readRestartCostSettings(context.Background(), s.db)
	if err != nil {
		t.Fatalf("%s: %v", s.name, err)
	}
	return v, ioMax
}

func readRestartCostSettings(ctx context.Context, db *sql.DB) (restartCostSettings, uint64, error) {
	var v restartCostSettings
	var ioMax uint64
	err := db.QueryRowContext(ctx, "SELECT @@global.innodb_max_dirty_pages_pct, @@global.innodb_max_dirty_pages_pct_lwm, "+
		"@@global.innodb_io_capacity, @@global.innodb_io_capacity_max").Scan(&v.Pct, &v.Lwm, &v.IOCapacity, &ioMax)
	return v, ioMax, err
}

func (s *restartCostServer) flushStatus(t *testing.T) mysql.BufferPoolFlushStatus {
	t.Helper()
	st, err := readRestartCostFlushStatus(context.Background(), s.db)
	if err != nil {
		t.Fatalf("%s: %v", s.name, err)
	}
	return st
}

func readRestartCostFlushStatus(ctx context.Context, db *sql.DB) (mysql.BufferPoolFlushStatus, error) {
	rows, err := db.QueryContext(ctx, "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME IN "+
		"('Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_bytes_dirty','Innodb_buffer_pool_pages_flushed','Innodb_buffer_pool_pages_total')")
	if err != nil {
		return mysql.BufferPoolFlushStatus{}, err
	}
	defer rows.Close()
	var st mysql.BufferPoolFlushStatus
	fields := map[string]*uint64{
		"Innodb_buffer_pool_pages_dirty":   &st.DirtyPages,
		"Innodb_buffer_pool_bytes_dirty":   &st.DirtyBytes,
		"Innodb_buffer_pool_pages_flushed": &st.PagesFlushed,
		"Innodb_buffer_pool_pages_total":   &st.TotalPages,
	}
	n := 0
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return st, err
		}
		v, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return st, fmt.Errorf("%s = %q: %w", name, value, err)
		}
		*fields[name] = v
		n++
	}
	if err := rows.Err(); err != nil {
		return st, err
	}
	if n != len(fields) {
		return st, errors.New("the server does not report every buffer pool flush status variable")
	}
	return st, nil
}

// restartCostSettingsSeen is every distinct value of the three settings a
// watchSettings saw.
type restartCostSettingsSeen map[restartCostSettings]bool

func (m restartCostSettingsSeen) list() []restartCostSettings {
	out := make([]restartCostSettings, 0, len(m))
	for v := range m {
		out = append(out, v)
	}
	return out
}

type restartCostWatch struct {
	stopOnce func()
	done     chan struct{}
	seen     restartCostSettingsSeen
}

// stop ends the watch and returns what it saw, with one last read.
func (w *restartCostWatch) stop() restartCostSettingsSeen {
	w.stopOnce()
	<-w.done
	return w.seen
}

// watchSettings reads the three settings from root's pool every 20ms until
// stop, and calls onValue with each read until it returns true.
func (s *restartCostServer) watchSettings(onValue func(restartCostSettings) bool) *restartCostWatch {
	ctx, cancel := context.WithCancel(context.Background())
	w := &restartCostWatch{stopOnce: cancel, done: make(chan struct{}), seen: restartCostSettingsSeen{}}
	called := false
	read := func() {
		v, _, err := readRestartCostSettings(context.Background(), s.db)
		if err != nil {
			return
		}
		w.seen[v] = true
		if !called {
			called = onValue(v)
		}
	}
	go func() {
		defer close(w.done)
		for {
			read()
			select {
			case <-ctx.Done():
				read()
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	return w
}
