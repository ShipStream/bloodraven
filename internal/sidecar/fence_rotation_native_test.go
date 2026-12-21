package sidecar

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// TestSidecarFenceRotationNative pins, against real mysql:9.7 servers,
// what the sidecar's fence rests on while an InnoDB master key rotation
// runs (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker; test/NATIVE_TESTS.md, InnoDB
// master key section, r7 and r8).
//
// r7: a replica at read_only=ON whose super_read_only was lifted for a
// rotation (as every rotation of a follower lifts it). The sidecar's real
// FencingMonitor with its safety net armed, the operator naming another
// site active, ticks through the rotation: no session ever waits in
// "Waiting for global read lock", the replica's applier keeps applying
// the primary's writes while the rotation is listed, a direct required
// fence reports DeferredRotation and sends nothing, and the first tick
// after the rotation ends raises super_read_only.
//
// r8: a writable server that rotates is still sent the required fence: the
// write gives up at the session's 2s lock_wait_timeout, the outcome is
// TimedOutBehindRotation (the watchdog then kills mysqld), no waiter is
// left queued, and the server is unchanged. Once the rotation ends the
// same fence is raised.
func TestSidecarFenceRotationNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("set BLOODRAVEN_MYSQL_NATIVE_TEST=1 (needs docker and the mysql:9.7 image)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()

	network := fmt.Sprintf("bloodraven-fence-native-%d", time.Now().UnixNano())
	if out, err := exec.Command(docker, "network", "create", network).CombinedOutput(); err != nil {
		t.Fatalf("docker network create: %v %s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(docker, "network", "rm", network).Run() })

	p := startFenceNativeServer(t, docker, network, "p", 101)
	r := startFenceNativeServer(t, docker, network, "r", 102)

	p.exec(t, "CREATE USER 'repl'@'%' IDENTIFIED BY 'fence-native-repl'",
		"GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'",
		"CREATE DATABASE app",
		"CREATE TABLE app.w (id BIGINT AUTO_INCREMENT PRIMARY KEY, v INT)")
	r.exec(t, "SET SESSION sql_log_bin = 0",
		// The sidecar's account, as the operator's init gives it.
		"CREATE USER 'sidecar'@'%' IDENTIFIED BY 'fence-native-sidecar'",
		"GRANT ALL PRIVILEGES ON *.* TO 'sidecar'@'%' WITH GRANT OPTION",
		fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST = '%s', SOURCE_PORT = 3306, SOURCE_USER = 'repl', SOURCE_PASSWORD = 'fence-native-repl', SOURCE_AUTO_POSITION = 1, GET_SOURCE_PUBLIC_KEY = 1, SOURCE_CONNECT_RETRY = 1", p.name),
		"START REPLICA")
	r.waitApplied(t, p)

	live, err := NewLiveMysqlFromDSN(strings.Replace(r.rootDSN, "root:"+fenceNativeRootPassword, "sidecar:fence-native-sidecar", 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.db.Close() })

	// A rotation long enough to tick through: innodb_open_files at its
	// minimum and enough encrypted tablespaces for one of several seconds.
	r.exec(t, "SET GLOBAL innodb_flush_log_at_trx_commit = 0, sync_binlog = 0", "CREATE DATABASE rot")
	r.exec(t, "SELECT innodb_set_open_files_limit(10)")
	n, have := 4000, 0
	if os.Getenv("BLOODRAVEN_ROTATION_SCALE_TEST") == "1" {
		n = 10000
	}
	for {
		start := time.Now()
		r.encryptedTables(t, have, n)
		t.Logf("created %d encrypted tables in %v", n-have, time.Since(start).Round(time.Millisecond))
		have = n
		took := r.rotate(t, ctx)
		t.Logf("rotation at %d encrypted tablespaces (innodb_open_files=10): %v", n, took.Round(time.Millisecond))
		if took >= 4*time.Second || n >= 32000 {
			if took < 3*time.Second {
				t.Fatalf("the longest rotation took %v; r7 and r8 need one of several seconds", took)
			}
			break
		}
		n *= 2
	}

	t.Run("r7", func(t *testing.T) {
		r.exec(t, "SET GLOBAL read_only = 1, super_read_only = 1")
		waiters := r.watchGlobalReadLockWaiters(t, ctx)
		stopLoad := p.load(t, ctx)
		defer stopLoad()

		// The rotation lifts super_read_only, read_only stays ON.
		r.exec(t, "SET GLOBAL super_read_only = 0")
		done := r.startRotation(t, ctx)
		sessions := r.waitRotationListed(t, ctx, done)
		startGTID := r.query(t, "SELECT @@GLOBAL.gtid_executed")

		out, err := live.FenceSuperReadOnly(ctx, internalmysql.FenceRequired)
		if err != nil || out.Kind != internalmysql.FenceDeferredRotation || out.Sent || !out.ReadOnly {
			t.Fatalf("required fence during the rotation: %+v, %v; want deferred, nothing sent", out, err)
		}
		if !sameSessions(out.RotationSessions, sessions) {
			t.Errorf("fence saw rotations %v, PROCESSLIST lists %v", out.RotationSessions, sessions)
		}

		clk := clock.NewFakeClock(time.Now())
		fm := newTopologyFencingMonitor(live, clk, &TopologyCache{}, []routingRoute{
			{"/active-site", jsonResponse(http.StatusOK, *activeIs("pdx"))},
			{"/peer/ping", jsonResponse(http.StatusOK, PeerPing{Protocol: FenceProtocol, Site: "pdx", OperatorReachable: true})},
			{"/peer/active-site", jsonResponse(http.StatusNoContent, nil)},
		}).WithSafetyNet(live)
		fm.SeedStartupGrace(clk.Now())
		fm.ArmSafetyNet()

		// Tick until the rotation ends. The rotation can leave PROCESSLIST
		// between a check of done and the tick's own listing: that tick
		// then fences, correctly, before done is closed. So a fence seen
		// after a tick is a failure only while the rotation is still
		// listed; otherwise it is the first tick after the rotation, and
		// the loop ends there.
		ticks, applied, settled := 0, false, false
	loop:
		for {
			select {
			case <-done:
				break loop
			default:
			}
			clk.Advance(time.Second)
			fm.Check(ctx)
			ticks++
			if r.query(t, "SELECT @@GLOBAL.super_read_only") != "0" {
				if r.rotationListed(t, ctx) {
					t.Fatal("super_read_only was raised while the rotation was listed")
				}
				settled = true
				<-done
				break loop
			}
			if !applied && r.query(t, fmt.Sprintf("SELECT GTID_SUBSET(@@GLOBAL.gtid_executed, '%s')", startGTID)) == "0" && r.rotationListed(t, ctx) {
				applied = true
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Logf("r7: %d monitor ticks during the rotation (fenced on the tick the rotation ended: %v)", ticks, settled)
		if ticks < 3 {
			t.Fatalf("only %d ticks ran during the rotation; it is too short to show the deferral", ticks)
		}
		if !applied {
			t.Fatalf("the replica applied nothing while the rotation was listed (%s)", r.applierState(t))
		}
		if !settled {
			// Every tick found the rotation listed: the net is still owed,
			// and the first tick after the rotation raises the fence.
			if !fm.SafetyNetPending() {
				t.Fatal("the safety net settled during the rotation without a fence")
			}
			clk.Advance(time.Second)
			fm.Check(ctx)
		}
		if got := r.query(t, "SELECT @@GLOBAL.super_read_only"); got != "1" {
			t.Fatalf("super_read_only = %s on the first tick after the rotation, want 1", got)
		}
		if fm.SafetyNetPending() || fm.RotationInFlight() {
			t.Errorf("pending=%v rotationInFlight=%v after the fence", fm.SafetyNetPending(), fm.RotationInFlight())
		}
		if got := waiters(); got != "" {
			t.Fatalf("a session waited for the global read lock during r7: %s", got)
		}
		stopLoad()
		r.waitApplied(t, p)
	})

	t.Run("r8", func(t *testing.T) {
		r.exec(t, "STOP REPLICA", "SET GLOBAL super_read_only = 0, read_only = 0")
		done := r.startRotation(t, ctx)
		r.waitRotationListed(t, ctx, done)

		start := time.Now()
		out, err := live.FenceSuperReadOnly(ctx, internalmysql.FenceRequired)
		took := time.Since(start)
		t.Logf("r8: required fence of a writable rotating server: %s after %v (%v)", out.Kind, took.Round(time.Millisecond), err)
		if err == nil || out.Kind != internalmysql.FenceTimedOutBehindRotation || !out.Sent || out.Fenced() {
			t.Fatalf("required fence of a writable rotating server: %+v, %v; want timed out behind the rotation", out, err)
		}
		if took < time.Duration(internalmysql.FenceLockWaitSeconds)*time.Second-500*time.Millisecond || took > 6*time.Second {
			t.Errorf("the fence took %v, want about lock_wait_timeout (%ds)", took, internalmysql.FenceLockWaitSeconds)
		}
		if got := r.query(t, "SELECT COUNT(*) FROM performance_schema.processlist WHERE STATE = 'Waiting for global read lock'"); got != "0" {
			t.Fatalf("%s sessions still wait for the global read lock after the fence gave up", got)
		}
		if got := r.query(t, "SELECT CONCAT(@@GLOBAL.read_only, @@GLOBAL.super_read_only)"); got != "00" {
			t.Fatalf("read_only,super_read_only = %s after the timed-out fence, want the server unchanged", got)
		}
		select {
		case <-done:
			t.Fatal("the rotation ended before the fence gave up; r8 did not test a write behind it")
		default:
		}
		<-done

		out, err = live.FenceSuperReadOnly(ctx, internalmysql.FenceRequired)
		if err != nil || out.Kind != internalmysql.FenceRaised {
			t.Fatalf("required fence after the rotation: %+v, %v; want raised", out, err)
		}
		if got := r.query(t, "SELECT @@GLOBAL.super_read_only"); got != "1" {
			t.Fatalf("super_read_only = %s after the fence", got)
		}
	})
}

const fenceNativeRootPassword = "fence-native-root"

// fenceNativeServer is a mysql:9.7 server on the test's docker network,
// with component_keyring_file, reached as root on its published port.
type fenceNativeServer struct {
	name    string
	rootDSN string
	db      *sql.DB
}

func startFenceNativeServer(t *testing.T, docker, network, role string, serverID int) *fenceNativeServer {
	t.Helper()
	dataDir, keyringDir, conf := t.TempDir(), t.TempDir(), t.TempDir()
	manifest := filepath.Join(conf, "mysqld.my")
	component := filepath.Join(conf, "component_keyring_file.cnf")
	for path, body := range map[string]string{
		manifest:  "{\n  \"components\": \"file://component_keyring_file\"\n}\n",
		component: "{\n  \"read_local_config\": false,\n  \"path\": \"/run/mysql-keyring/keyring\",\n  \"read_only\": false\n}\n",
	} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil { //nolint:gosec // read by the container's user
			t.Fatal(err)
		}
	}
	for _, dir := range []string{dataDir, keyringDir, conf} {
		if err := os.Chmod(dir, 0o755); err != nil { //nolint:gosec // bind-mounted into the container
			t.Fatal(err)
		}
	}
	s := &fenceNativeServer{name: fmt.Sprintf("bloodraven-fence-native-%s-%d", role, time.Now().UnixNano())}
	out, err := exec.Command(docker, "run", "-d", "--name", s.name, "--network", network,
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-e", "MYSQL_ROOT_PASSWORD="+fenceNativeRootPassword,
		"-p", "127.0.0.1::3306",
		"-v", dataDir+":/var/lib/mysql",
		"-v", keyringDir+":/run/mysql-keyring",
		"-v", manifest+":/usr/sbin/mysqld.my:ro",
		"-v", component+":/usr/lib64/mysql/plugin/component_keyring_file.cnf:ro",
		"mysql:9.7", "mysqld",
		fmt.Sprintf("--server-id=%d", serverID), "--log-bin=mysql-bin", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v %s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			logs, _ := exec.Command(docker, "logs", "--tail", "40", s.name).CombinedOutput()
			t.Logf("%s log:\n%s", s.name, logs)
		}
		_ = exec.Command(docker, "rm", "-f", "-v", s.name).Run()
	})
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not accept connections within 3 minutes", s.name)
		}
		time.Sleep(time.Second)
		port, err := exec.Command(docker, "port", s.name, "3306/tcp").Output()
		if err != nil {
			continue
		}
		addr := strings.TrimSpace(strings.SplitN(string(port), "\n", 2)[0])
		s.rootDSN = fmt.Sprintf("root:%s@tcp(%s)/", fenceNativeRootPassword, addr)
		db, err := sql.Open("mysql", s.rootDSN)
		if err != nil {
			t.Fatal(err)
		}
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = db.PingContext(pingCtx)
		cancel()
		if err == nil {
			s.db = db
			t.Cleanup(func() { _ = db.Close() })
			return s
		}
		_ = db.Close()
	}
}

// exec runs statements in order on one root session.
func (s *fenceNativeServer) exec(t *testing.T, statements ...string) {
	t.Helper()
	conn, err := s.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range statements {
		if _, err := conn.ExecContext(t.Context(), stmt); err != nil {
			t.Fatalf("%s: %s: %v", s.name, stmt, err)
		}
	}
}

func (s *fenceNativeServer) query(t *testing.T, q string) string {
	t.Helper()
	var v sql.NullString
	if err := s.db.QueryRowContext(t.Context(), q).Scan(&v); err != nil {
		t.Fatalf("%s: %s: %v", s.name, q, err)
	}
	return v.String
}

// encryptedTables creates rot.t<from>..rot.t<to-1>, encrypted, without
// binary logging; super_read_only is lowered for it and left as it was.
func (s *fenceNativeServer) encryptedTables(t *testing.T, from, to int) {
	t.Helper()
	conn, err := s.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var sro string
	if err := conn.QueryRowContext(t.Context(), "SELECT @@GLOBAL.super_read_only").Scan(&sro); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"SET SESSION sql_log_bin = 0", "SET GLOBAL super_read_only = 0"} {
		if _, err := conn.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	for i := from; i < to; i++ {
		if _, err := conn.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE IF NOT EXISTS rot.t%d (id INT PRIMARY KEY) ENCRYPTION='Y'", i)); err != nil {
			t.Fatalf("create rot.t%d: %v", i, err)
		}
	}
	if _, err := conn.ExecContext(t.Context(), "SET GLOBAL super_read_only = "+sro); err != nil {
		t.Fatal(err)
	}
}

// rotationSession is a root session with binary logging off, ready to
// rotate.
func (s *fenceNativeServer) rotationSession(t *testing.T, ctx context.Context) *sql.Conn {
	t.Helper()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION sql_log_bin = 0"); err != nil {
		t.Fatal(err)
	}
	return conn
}

// rotate runs one rotation with super_read_only lowered for it and
// restored, and returns how long the statement took.
func (s *fenceNativeServer) rotate(t *testing.T, ctx context.Context) time.Duration {
	t.Helper()
	sro := s.query(t, "SELECT @@GLOBAL.super_read_only")
	s.exec(t, "SET GLOBAL super_read_only = 0")
	conn := s.rotationSession(t, ctx)
	defer conn.Close()
	start := time.Now()
	if _, err := conn.ExecContext(ctx, "ALTER INSTANCE ROTATE INNODB MASTER KEY"); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	took := time.Since(start)
	s.exec(t, "SET GLOBAL super_read_only = "+sro)
	return took
}

// startRotation starts a rotation on a session of its own, as an
// administrator or the operator runs one; done closes when it returns.
func (s *fenceNativeServer) startRotation(t *testing.T, ctx context.Context) <-chan struct{} {
	t.Helper()
	conn := s.rotationSession(t, ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer conn.Close()
		if _, err := conn.ExecContext(context.WithoutCancel(ctx), "alter instance rotate innodb master key"); err != nil {
			t.Errorf("rotation: %v", err)
		}
	}()
	return done
}

func (s *fenceNativeServer) rotationListed(t *testing.T, ctx context.Context) bool {
	t.Helper()
	ids, err := internalmysql.RunningKeyRotations(ctx, s.db)
	if err != nil {
		t.Fatal(err)
	}
	return len(ids) > 0
}

// waitRotationListed waits until PROCESSLIST lists a rotation and returns
// its sessions.
func (s *fenceNativeServer) waitRotationListed(t *testing.T, ctx context.Context, done <-chan struct{}) []uint64 {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ids, err := internalmysql.RunningKeyRotations(ctx, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if len(ids) > 0 {
			return ids
		}
		select {
		case <-done:
			t.Fatal("the rotation ended before PROCESSLIST listed it")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("no rotation listed within 30s")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// watchGlobalReadLockWaiters samples PROCESSLIST every 2ms for a session
// waiting for the global read lock, until the test ends; the returned
// function reports the first one seen ("" for none).
func (s *fenceNativeServer) watchGlobalReadLockWaiters(t *testing.T, ctx context.Context) func() string {
	t.Helper()
	var (
		mu    sync.Mutex
		first string
		stop  atomic.Bool
		wg    sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() && ctx.Err() == nil {
			var id sql.NullInt64
			var info sql.NullString
			err := s.db.QueryRowContext(ctx, "SELECT ID, INFO FROM performance_schema.processlist WHERE STATE = 'Waiting for global read lock' LIMIT 1").Scan(&id, &info)
			if err == nil {
				mu.Lock()
				if first == "" {
					first = fmt.Sprintf("session %d: %s", id.Int64, info.String)
				}
				mu.Unlock()
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	t.Cleanup(func() { stop.Store(true); wg.Wait() })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return first
	}
}

// load writes to app.w on s every few milliseconds until the returned
// function is called.
func (s *fenceNativeServer) load(t *testing.T, ctx context.Context) func() {
	t.Helper()
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() && ctx.Err() == nil {
			if _, err := s.db.ExecContext(ctx, "INSERT INTO app.w (v) VALUES (1)"); err != nil && ctx.Err() == nil {
				t.Errorf("primary write: %v", err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { stop.Store(true); wg.Wait() }) }
}

// waitApplied waits until s has applied everything p executed.
func (s *fenceNativeServer) waitApplied(t *testing.T, p *fenceNativeServer) {
	t.Helper()
	gtid := p.query(t, "SELECT @@GLOBAL.gtid_executed")
	if got := s.query(t, fmt.Sprintf("SELECT WAIT_FOR_EXECUTED_GTID_SET('%s', 120)", gtid)); got != "0" {
		t.Fatalf("%s did not apply %s: %s", s.name, gtid, s.applierState(t))
	}
}

func (s *fenceNativeServer) applierState(t *testing.T) string {
	t.Helper()
	io := s.query(t, "SELECT CONCAT(SERVICE_STATE, ' ', LAST_ERROR_NUMBER, ' ', LAST_ERROR_MESSAGE) FROM performance_schema.replication_connection_status")
	applier := s.query(t, "SELECT GROUP_CONCAT(CONCAT(SERVICE_STATE, ' ', LAST_ERROR_NUMBER, ' ', LAST_ERROR_MESSAGE)) FROM performance_schema.replication_applier_status_by_worker")
	return "io=[" + io + "] applier=[" + applier + "]"
}
