package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Cases of TestInnoDBMasterKeyNative for issue #393: an admin rotation of
// a replica's keyring, run by the operator (the checker's
// RotateFollowerInnoDBMasterKey) instead of the replica's sidecar.

// r1. The failure #393 reports, kept as a regression note: the sidecar's
// rotation statement (sidecar.LiveMysql.RotateInnoDBMasterKey, what a
// rotating sidecar runs) on a replica its safety net has fenced
// (read_only=ON, super_read_only=ON) is ERROR 1290 and stores no key.
// Before #393 a rotation succeeded only when the sidecar's tick reached
// MySQL before the safety net fenced it.
func mkNativeSidecarRotationRefused(t *testing.T, e *launcherNativeEnv) {
	_, r := mkNativePair(e)
	keys := r.keyringKeys()
	gtid := r.gtidExecuted()
	if got := r.sql("SELECT CONCAT(@@global.read_only, @@global.super_read_only)"); got != "11" {
		t.Fatalf("replica read_only, super_read_only = %s, want 11 (fenced)", got)
	}
	live, err := sidecar.NewLiveMysqlFromDSN(r.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	err = live.RotateInnoDBMasterKey(ctx)
	t.Logf("sidecar RotateInnoDBMasterKey on the fenced replica: %v", err)
	if err == nil || !strings.Contains(err.Error(), "1290") || !strings.Contains(err.Error(), "super-read-only") {
		t.Fatalf("sidecar RotateInnoDBMasterKey on the fenced replica = %v, want ERROR 1290 (--super-read-only)", err)
	}
	if got := r.keyringKeys(); got != keys {
		t.Fatalf("a refused rotation changed the keyring: [%s] -> [%s]", keys, got)
	}
	if got := r.gtidExecuted(); got != gtid {
		t.Fatalf("a refused rotation wrote a GTID: %s -> %s", gtid, got)
	}
}

// mkNativeRotator is the production checker's rotation over a real
// connection.
func mkNativeRotator(t *testing.T, s *launcherNativeServer) (interface {
	RotateFollowerInnoDBMasterKey(context.Context, []string) (mysql.FollowerKeyRotationResult, error)
	FenceReadOnlyFollower(context.Context) (mysql.FollowerFenceResult, error)
	CheckReadOnlyFlags(context.Context) (bool, bool, error)
}, func()) {
	t.Helper()
	c, err := mysql.NewChecker(s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	rot, ok := c.(interface {
		RotateFollowerInnoDBMasterKey(context.Context, []string) (mysql.FollowerKeyRotationResult, error)
		FenceReadOnlyFollower(context.Context) (mysql.FollowerFenceResult, error)
		CheckReadOnlyFlags(context.Context) (bool, bool, error)
	})
	if !ok {
		t.Fatal("the checker does not implement the rotation, the fence and the flag probe")
	}
	return rot, func() { c.Close() }
}

// mkNativeOwnKeys lists the server's own InnoDB master keys.
func mkNativeOwnKeys(s *launcherNativeServer) []string {
	s.env.t.Helper()
	out := s.sql("SELECT GROUP_CONCAT(KEY_ID ORDER BY KEY_ID) FROM performance_schema.keyring_keys WHERE KEY_ID LIKE CONCAT('INNODBKey-', @@server_uuid, '-%')")
	if out == "" || out == "NULL" {
		return nil
	}
	return strings.Split(out, ",")
}

// r2 and r5. The operator rotates a fenced replica that holds encrypted
// tenant tables: exactly one new key of its own identity, not in the
// baseline; super_read_only back ON; gtid_executed unchanged; replication
// keeps applying encrypted tables. A second call finds the rotation done
// and lifts nothing. The proof holds over the real keyring document the
// sidecar escrows (r5).
func mkNativeOperatorRotation(t *testing.T, e *launcherNativeEnv) {
	p, r := mkNativePair(e)
	if res, err := mkNativeEnsureFollowerKey(r); err != nil || !res.Created {
		t.Fatalf("setup: the replica's first key: %+v, %v", res, err)
	}
	var ddl strings.Builder
	ddl.WriteString("CREATE DATABASE tenant;")
	for i := range 50 {
		fmt.Fprintf(&ddl, "CREATE TABLE tenant.t%d (id INT PRIMARY KEY) ENCRYPTION='Y'; INSERT INTO tenant.t%d VALUES (1);", i, i)
	}
	p.sql(ddl.String())
	mkNativeWaitApplied(r, p)
	if got := r.sql("SELECT COUNT(*) FROM information_schema.INNODB_TABLESPACES WHERE NAME LIKE 'tenant/%' AND ENCRYPTION = 'Y'"); got != "50" {
		t.Fatalf("replica encrypted tenant tablespaces = %s, want 50", got)
	}
	baselineDoc := mkNativeKeyringFile(r)
	baseline, ok := mysql.KeyringDocumentInnoDBKeys(baselineDoc)
	if !ok || len(baseline) == 0 {
		t.Fatalf("baseline keyring document: %v %q", ok, baseline)
	}
	uuid := r.sql("SELECT @@server_uuid")
	gtid := r.gtidExecuted()
	before := mkNativeOwnKeys(r)

	rot, done := mkNativeRotator(t, r)
	defer done()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	res, err := rot.RotateFollowerInnoDBMasterKey(ctx, baseline)
	t.Logf("RotateFollowerInnoDBMasterKey = %+v, %v", res, err)
	if err != nil || !res.Rotated || !res.FenceLifted || !res.FenceRestored || res.Settled || len(res.NewKeys) != 1 {
		t.Fatalf("rotation = %+v, %v; want one new key under a lifted and restored fence", res, err)
	}
	after := mkNativeOwnKeys(r)
	if len(after) != len(before)+1 || !slices.Contains(after, res.NewKeys[0]) || slices.Contains(baseline, res.NewKeys[0]) ||
		!strings.HasPrefix(res.NewKeys[0], mysql.InnoDBMasterKeyPrefix+uuid+"-") {
		t.Fatalf("own keys %v -> %v, new %v: want exactly one new key of %s outside the baseline", before, after, res.NewKeys, uuid)
	}
	if got := r.sql("SELECT CONCAT(@@global.read_only, @@global.super_read_only)"); got != "11" {
		t.Fatalf("read_only, super_read_only = %s after the rotation, want 11", got)
	}
	if got := r.gtidExecuted(); got != gtid {
		t.Fatalf("the rotation wrote a GTID: %s -> %s", gtid, got)
	}

	// r5: the proof over the keyring document the sidecar escrows.
	if proof := rotationProof(mkNativeKeyringFile(r), uuid, &v1beta1.KeyringRotationBaseline{InnoDBKeys: baseline}); !slices.Equal(proof, res.NewKeys) {
		t.Fatalf("proof over the keyring file = %v, want %v", proof, res.NewKeys)
	}
	if proof := rotationProof(baselineDoc, uuid, &v1beta1.KeyringRotationBaseline{InnoDBKeys: baseline}); len(proof) != 0 {
		t.Fatalf("the baseline document proves %v", proof)
	}

	again, err := rot.RotateFollowerInnoDBMasterKey(ctx, baseline)
	if err != nil || !again.AlreadyRotated || !again.Settled || again.FenceLifted || again.Rotated || !slices.Equal(again.NewKeys, res.NewKeys) {
		t.Fatalf("second call = %+v, %v; want already rotated and settled without a lift", again, err)
	}
	if got := mkNativeOwnKeys(r); !slices.Equal(got, after) {
		t.Fatalf("the second call changed the keys: %v -> %v", after, got)
	}
	ro, sro, err := rot.CheckReadOnlyFlags(ctx)
	if err != nil || !ro || !sro {
		t.Fatalf("CheckReadOnlyFlags = %v, %v, %v; want both ON", ro, sro, err)
	}

	// Replication keeps applying encrypted tables.
	p.sql("CREATE TABLE tenant.after (id INT PRIMARY KEY) ENCRYPTION='Y'; INSERT INTO tenant.after VALUES (1)")
	mkNativeWaitApplied(r, p)
	if got := r.sql("SELECT COUNT(*) FROM tenant.after"); got != "1" {
		t.Fatalf("replica tenant.after rows = %s after the rotation", got)
	}
}

// mkNativeEncryptedTables creates tables db.t<from>..db.t<to-1>, encrypted,
// on s without binary logging, in batches that fit one mysql argument.
func mkNativeEncryptedTables(s *launcherNativeServer, from, to int) {
	s.env.t.Helper()
	for lo := from; lo < to; lo += 500 {
		var b strings.Builder
		b.WriteString("SET SESSION sql_log_bin = 0;")
		for i := lo; i < min(lo+500, to); i++ {
			fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS rot.t%d (id INT PRIMARY KEY) ENCRYPTION='Y';", i)
		}
		s.sql(b.String())
	}
}

// mkNativeAllTablesReadable reads every rot.t<i> table, and fails on the
// first that cannot be read.
func mkNativeAllTablesReadable(s *launcherNativeServer, n int) {
	s.env.t.Helper()
	for lo := 0; lo < n; lo += 500 {
		var parts []string
		for i := lo; i < min(lo+500, n); i++ {
			parts = append(parts, fmt.Sprintf("SELECT COUNT(*) FROM rot.t%d", i))
		}
		if out, err := s.trySQL(strings.Join(parts, " UNION ALL ") + ";"); err != nil {
			s.env.t.Fatalf("reading rot.t%d..: %v %s", lo, err, out)
		}
	}
}

// mkNativeListed counts the PROCESSLIST rows of session id, over db (a
// round trip far shorter than a docker exec).
func mkNativeListed(t *testing.T, db *sql.DB, id uint64) int {
	t.Helper()
	var n int
	if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?", id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// mkNativeLongRotationTables is how many encrypted tablespaces r3, r4 and
// r6 start from: with innodb_open_files at its minimum, enough for a
// rotation of about a second (about 0.3 ms per tablespace beyond
// innodb_open_files on mysql:9.7); mkNativeLongRotation doubles it while a
// rotation is shorter. BLOODRAVEN_ROTATION_SCALE_TEST=1 starts at 10,000.
func mkNativeLongRotationTables() int {
	if os.Getenv("BLOODRAVEN_ROTATION_SCALE_TEST") == "1" {
		return 10000
	}
	return 4000
}

// mkNativeRotationListed waits until s's PROCESSLIST lists a rotation, as
// the operator's running-rotation check sees it, and returns its ids.
func mkNativeRotationListed(t *testing.T, rot interface {
	FenceReadOnlyFollower(context.Context) (mysql.FollowerFenceResult, error)
}, done <-chan struct{}) []uint64 {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		res, err := rot.FenceReadOnlyFollower(ctx)
		cancel()
		if err == nil && res.RotationRunning {
			return res.RunningSessions
		}
		select {
		case <-done:
			t.Fatal("the rotation ended before the running-rotation check saw it; it is too short to observe")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("no rotation listed: %+v, %v", res, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// r3, r4 and r6, on one server with many encrypted tablespaces.
//
// r3: the operator's rotation time at 1,000 tablespaces and at
// mkNativeLongRotationTables, with innodb_open_files below the count, so
// the slow regime is exercised. Logged.
//
// r4: what the design rests on, as the probe found it: during a rotation
// the new key is already stored, the running-rotation check sees the
// statement, a SET GLOBAL super_read_only=ON waits for the global read
// lock (and gives up at the session's lock_wait_timeout), and a KILL of
// the rotating session leaves it listed until the rotation completes.
//
// r6: the operator's rotation aborted mid-statement (its ctx cancelled)
// sends nothing, reports RotationRunning and owes the fence; a later
// check reports RotationRunning until the rotation ends, then raises the
// fence. A mysqld crash mid-rotation leaves every encrypted table
// readable.
func mkNativeLongRotation(t *testing.T, e *launcherNativeEnv) {
	s := e.start("s", 1)
	s.waitUp()
	n := mkNativeLongRotationTables()
	s.sql("SET GLOBAL read_only = 0, super_read_only = 0; SET GLOBAL innodb_flush_log_at_trx_commit = 0, sync_binlog = 0; CREATE DATABASE rot")
	start := time.Now()
	mkNativeEncryptedTables(s, 0, 1000)
	t.Logf("created 1000 encrypted tables in %v", time.Since(start).Round(time.Millisecond))
	// innodb_open_files is read-only as a variable; this function sets
	// it at run time (8.0.28 and later).
	s.sql("SELECT innodb_set_open_files_limit(10); SET GLOBAL super_read_only = 1")
	rot, done := mkNativeRotator(t, s)
	defer done()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	timed := func(tables int) mysql.FollowerKeyRotationResult {
		t.Helper()
		res, err := rot.RotateFollowerInnoDBMasterKey(ctx, mkNativeOwnKeys(s))
		if err != nil || !res.Rotated || !res.FenceRestored {
			t.Fatalf("rotation at %d tablespaces = %+v, %v", tables, res, err)
		}
		t.Logf("r3: operator rotation at %d encrypted tablespaces (innodb_open_files=10): %v", tables, res.Duration.Round(time.Millisecond))
		return res
	}
	timed(1000)
	// r4 and r6 need a rotation long enough to observe from another
	// session: grow the table count until one takes a second (a faster
	// disk rotates faster).
	for have := 1000; ; {
		s.sql("SET GLOBAL super_read_only = 0")
		start = time.Now()
		mkNativeEncryptedTables(s, have, n)
		t.Logf("created %d encrypted tables in %v", n-have, time.Since(start).Round(time.Millisecond))
		s.sql("SET GLOBAL super_read_only = 1")
		have = n
		if res := timed(n); res.Duration >= time.Second || n >= 16000 {
			break
		}
		n *= 2
	}

	// r4. A rotation by another actor, on a session of its own, with the
	// fence lifted for it as an administrator would.
	db, err := sql.Open("mysql", s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	keysBefore := len(mkNativeOwnKeys(s))
	rotConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var rotID uint64
	if err := rotConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&rotID); err != nil {
		t.Fatal(err)
	}
	if _, err := rotConn.ExecContext(ctx, "SET SESSION sql_log_bin = 0"); err != nil {
		t.Fatal(err)
	}
	s.sql("SET GLOBAL super_read_only = 0")
	rotDone := make(chan struct{})
	var rotErr error
	go func() {
		defer close(rotDone)
		_, rotErr = rotConn.ExecContext(context.WithoutCancel(ctx), "alter instance rotate innodb master key")
	}()
	listed := mkNativeRotationListed(t, rot, rotDone)
	if !slices.Contains(listed, rotID) {
		t.Fatalf("listed rotations %v, want the rotating session %d (a lower-case statement)", listed, rotID)
	}
	if got := len(mkNativeOwnKeys(s)); got != keysBefore+1 {
		t.Fatalf("own keys during the rotation = %d, want %d: the new key is stored when the rotation starts", got, keysBefore+1)
	}
	// KILL does not interrupt the rotation: the session stays listed.
	s.sql(fmt.Sprintf("KILL %d", rotID))
	if got := mkNativeListed(t, db, rotID); got != 1 {
		t.Fatalf("the killed rotating session is gone from PROCESSLIST while its rotation runs (rows %d)", got)
	}
	// A fence write queues behind the rotation for the global read lock,
	// and gives up at its session's lock_wait_timeout.
	fenceConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var fenceID uint64
	if err := fenceConn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&fenceID); err != nil {
		t.Fatal(err)
	}
	if _, err := fenceConn.ExecContext(ctx, "SET SESSION lock_wait_timeout = 1"); err != nil {
		t.Fatal(err)
	}
	var fenceWG sync.WaitGroup
	var fenceErr error
	var fenceTook time.Duration
	fenceWG.Add(1)
	go func() {
		defer fenceWG.Done()
		t0 := time.Now()
		_, fenceErr = fenceConn.ExecContext(ctx, "SET GLOBAL super_read_only = ON")
		fenceTook = time.Since(t0)
	}()
	waited := false
	for deadline := time.Now().Add(5 * time.Second); !waited && time.Now().Before(deadline); {
		var st sql.NullString
		if err := db.QueryRowContext(ctx, "SELECT STATE FROM information_schema.PROCESSLIST WHERE ID = ?", fenceID).Scan(&st); err == nil && st.String == "Waiting for global read lock" {
			waited = true
		}
		time.Sleep(2 * time.Millisecond)
	}
	<-rotDone
	fenceWG.Wait()
	t.Logf("r4: rotation client error after KILL: %v; queued fence write took %v, err %v", rotErr, fenceTook.Round(time.Millisecond), fenceErr)
	if !waited {
		t.Fatal("the fence write was never seen waiting for the global read lock behind the rotation")
	}
	if fenceErr != nil && !strings.Contains(fenceErr.Error(), "1205") {
		t.Fatalf("the queued fence write failed with %v, want success or a lock wait timeout (1205)", fenceErr)
	}
	_ = fenceConn.Close()
	_ = rotConn.Close()
	for deadline := time.Now().Add(time.Minute); ; {
		if mkNativeListed(t, db, rotID) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the killed rotation never left PROCESSLIST")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := len(mkNativeOwnKeys(s)); got != keysBefore+1 {
		t.Fatalf("own keys after the killed rotation = %d, want %d (it completed)", got, keysBefore+1)
	}
	s.sql("SET GLOBAL super_read_only = 1")

	// r6. The operator's own rotation, aborted while the server rotates.
	baseline := mkNativeOwnKeys(s)
	abortCtx, abort := context.WithCancel(ctx)
	opDone := make(chan struct{})
	var opRes mysql.FollowerKeyRotationResult
	var opErr error
	go func() {
		defer close(opDone)
		opRes, opErr = rot.RotateFollowerInnoDBMasterKey(abortCtx, baseline)
	}()
	watcher, watchDone := mkNativeRotator(t, s)
	defer watchDone()
	mkNativeRotationListed(t, watcher, opDone)
	abort()
	<-opDone
	t.Logf("r6: aborted operator rotation = %+v, %v", opRes, opErr)
	if !errors.Is(opErr, mysql.ErrFenceNotRestored) || !opRes.RotationRunning || opRes.FenceRestored {
		t.Fatalf("aborted rotation = %+v, %v; want RotationRunning with the fence owed", opRes, opErr)
	}
	stillRunning := s.sql("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE INFO LIKE '%bloodraven:follower-key-rotation%' AND INFO NOT LIKE '%PROCESSLIST%'") != "0"
	if sro := s.sql("SELECT @@global.super_read_only"); stillRunning && sro != "0" {
		t.Fatalf("super_read_only = %s while the aborted rotation runs: a restore was sent", sro)
	}
	// A pod replacement asks the server before it replaces a replica
	// whose aborted rotation owes its fence (rotationOwedRefusal): not
	// quiet while the rotation runs, quiet once it ended and the
	// operator's session is gone.
	quiesceChecker, err := mysql.NewChecker(s.hostDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer quiesceChecker.Close()
	quiescer, ok := quiesceChecker.(interface {
		KeyRotationQuiescence(context.Context, string, uint64) (mysql.KeyRotationQuiescence, error)
	})
	if !ok {
		t.Fatal("the checker does not implement KeyRotationQuiescence")
	}
	if stillRunning {
		q, err := quiescer.KeyRotationQuiescence(ctx, opRes.ServerUUID, opRes.SessionID)
		if err != nil || q.Quiet() || !slices.Contains(q.RunningSessions, opRes.SessionID) {
			t.Fatalf("quiescence while the aborted rotation runs = %+v, %v; want its session %d listed as rotating", q, err, opRes.SessionID)
		}
	}
	sawRunning := false
	for deadline := time.Now().Add(5 * time.Minute); ; {
		res, err := rot.RotateFollowerInnoDBMasterKey(ctx, baseline)
		if err != nil {
			t.Fatalf("check after the abort: %+v, %v", res, err)
		}
		if res.RotationRunning {
			sawRunning = true
			if sro := s.sql("SELECT @@global.super_read_only"); sro != "0" {
				t.Fatalf("a check wrote super_read_only (%s) while the rotation runs", sro)
			}
			if time.Now().After(deadline) {
				t.Fatal("the aborted rotation never ended")
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if !res.AlreadyRotated || !res.Settled || !res.FenceRestored {
			t.Fatalf("check after the rotation ended = %+v, want settled with the fence raised", res)
		}
		break
	}
	t.Logf("r6: a check saw the aborted rotation still running: %v", sawRunning)
	for deadline := time.Now().Add(30 * time.Second); ; {
		q, err := quiescer.KeyRotationQuiescence(ctx, opRes.ServerUUID, opRes.SessionID)
		if err == nil && q.Quiet() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("quiescence after the rotation ended = %+v, %v; want quiet once the operator's session is gone", q, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := s.sql("SELECT CONCAT(@@global.read_only, @@global.super_read_only)"); got != "11" {
		t.Fatalf("read_only, super_read_only = %s after the settled check, want 11", got)
	}

	// r6: mysqld crashes mid-rotation; every encrypted table stays
	// readable after it starts again.
	crashConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s.sql("SET GLOBAL super_read_only = 0")
	crashDone := make(chan struct{})
	go func() {
		defer close(crashDone)
		_, _ = crashConn.ExecContext(context.WithoutCancel(ctx), "SET SESSION sql_log_bin = 0")
		_, _ = crashConn.ExecContext(context.WithoutCancel(ctx), "ALTER INSTANCE ROTATE INNODB MASTER KEY")
	}()
	mkNativeRotationListed(t, watcher, crashDone)
	if out, err := exec.Command(e.docker, "kill", s.name).CombinedOutput(); err != nil {
		t.Fatalf("kill %s: %v %s", s.name, err, out)
	}
	<-crashDone
	_ = crashConn.Close()
	s.waitExited()
	s.startAgain()
	if got := s.sql("SELECT COUNT(*) FROM information_schema.INNODB_TABLESPACES WHERE NAME LIKE 'rot/%' AND ENCRYPTION = 'Y'"); got != strconv.Itoa(n) {
		t.Fatalf("encrypted rot tablespaces after the crash = %s, want %d", got, n)
	}
	mkNativeAllTablesReadable(s, n)
	t.Logf("r6: all %d encrypted tables readable after a crash mid-rotation; own keys %d", n, len(mkNativeOwnKeys(s)))
}
