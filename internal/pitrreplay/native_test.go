package pitrreplay

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/pitrreplay/replaytest"
)

// The TestPITRNative tests are opt-in (BLOODRAVEN_PITR_NATIVE_TEST=1, docker;
// CI job test-pitr-native). They pin what mysqld makes of the stream, which no
// model of a replica proves. TestPITRNativeParallelReplay in cmd/bloodraven
// compares the result with the serial replay and the source.

type nativeRun struct {
	t        *testing.T
	target   *replaytest.Server
	coverage string
	budget   int64
	hooks    hooks
	change   func(*Options)
	log      logLines
}

func (n *nativeRun) options() Options {
	n.t.Helper()
	port, budget := replaytest.FreePort(n.t), n.budget
	if budget == 0 {
		budget = 256 << 20
	}
	o := Options{CoverageFile: n.coverage, Dir: filepath.Dir(n.coverage), TargetHost: "127.0.0.1", TargetPort: n.target.Port,
		User: "root", Password: replaytest.Password, ServerUUID: n.target.Value("SELECT @@server_uuid"), Base: n.target.Executed(),
		AdvertiseHost: "127.0.0.1", ListenPort: port, RelayBudget: budget, AvoidServerIDs: []uint32{101, 102}, Logf: n.log.logf, hooks: n.hooks}
	if n.change != nil {
		n.change(&o)
	}
	return o
}

func (n *nativeRun) run(ctx context.Context) (Outcome, error) {
	n.t.Helper()
	outcome, err := Run(ctx, n.options())
	if strings.Contains(n.log.String(), "no answer to") {
		n.t.Errorf("mysqld asked something new:\n%s", n.log.String())
	}
	return outcome, err
}

// want runs the replay and requires the outcome, and the channel to be gone.
func (n *nativeRun) want(ctx context.Context, want Outcome, message string) {
	n.t.Helper()
	outcome, err := n.run(ctx)
	if outcome != want || (err == nil) != (want == Replayed) || err != nil && !strings.Contains(err.Error(), message) {
		n.t.Fatalf("outcome %d, %v; want %d with %q\n%s", outcome, err, want, message, n.log.String())
	}
	n.gone()
}

func (n *nativeRun) gone() {
	n.t.Helper()
	if rows := n.target.Query("SHOW REPLICA STATUS"); len(rows) != 0 {
		n.t.Fatalf("a channel is left: %v", rows)
	}
}

// unlogged runs statements that no binlog has, on several servers.
func unlogged(servers []*replaytest.Server, statements ...string) {
	for _, s := range servers {
		s.Exec(append([]string{"SET SESSION sql_log_bin = 0"}, statements...)...)
	}
}

// reset empties a server for the next case.
func reset(s *replaytest.Server) {
	s.Exec("SET SESSION sql_log_bin = 0", "DROP DATABASE IF EXISTS f")
	s.Exec("RESET BINARY LOGS AND GTIDS")
}

// binlogs reads the closed binlog files of s.
func binlogs(t *testing.T, s *replaytest.Server) [][]byte {
	t.Helper()
	dir := t.TempDir()
	var out [][]byte
	for _, name := range s.Binlogs(dir) {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, data)
	}
	return out
}

func coverageOf(t *testing.T, excluded string, files ...[]byte) string {
	t.Helper()
	path, _ := stage(t, excluded, files...)
	return path
}

// continueClock makes the logical clock of a file go on from base, and its
// first transaction depend on nothing recent: what the start of a segment in
// the middle of a file can look like.
func continueClock(data []byte, base uint64) {
	first := true
	for at := 4; at < len(data); {
		size := int(binary.LittleEndian.Uint32(data[at+sizeOffset:]))
		if raw := data[at : at+size]; replication.EventType(raw[kindOffset]) == replication.GTID_EVENT {
			last, sequence := raw[headerSize+26:], raw[headerSize+34:]
			committed := binary.LittleEndian.Uint64(last) + base
			if first {
				committed, first = base-5, false
			}
			binary.LittleEndian.PutUint64(last, committed)
			binary.LittleEndian.PutUint64(sequence, binary.LittleEndian.Uint64(sequence)+base)
			setChecksum(raw)
		}
		at += size
	}
}

// lockRow holds a row of the target so that the applier stops at the first
// transaction that changes it. The function returned releases it.
func lockRow(t *testing.T, s *replaytest.Server, query string) (release func()) {
	t.Helper()
	tx, err := s.DB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(query); err != nil {
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// cutBefore ends the connection the first times that transaction index is due.
func cutBefore(index, times int64) func(int64) error {
	var done atomic.Int64
	return func(i int64) error {
		if i == index && done.Add(1) <= times {
			return errors.New("cut by the test")
		}
		return nil
	}
}

// cutInside ends the connection the first time the stream is inside
// transaction index, after its row events. done tells whether it did.
func cutInside(index int64) (cut func(int64, []byte) error, done *atomic.Bool) {
	done = new(atomic.Bool)
	return func(i int64, raw []byte) error {
		if i == index && replication.EventType(raw[kindOffset]) == replication.XID_EVENT && done.CompareAndSwap(false, true) {
			return errors.New("cut by the test")
		}
		return nil
	}, done
}

// TestPITRNativeReplayBoundary: the clock of one binlog file means nothing in
// the next. A lock on the target holds the last transaction of the first file,
// and the first one of the second file depends on it. replica_preserve_commit_order
// is off, which production refuses, because it repairs an overtaking.
func TestPITRNativeReplayBoundary(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	target := replaytest.Start(t, 102, nil, "--replica-parallel-workers=8", "--replica-preserve-commit-order=OFF")
	source.WaitUp()
	target.WaitUp()
	both := []*replaytest.Server{source, target}
	base := []string{"CREATE DATABASE f", "CREATE TABLE f.big (id INT PRIMARY KEY, v BIGINT)", "INSERT INTO f.big VALUES (1,1),(2,1),(3,1),(4,1),(5,1)",
		"CREATE TABLE f.o (id INT AUTO_INCREMENT PRIMARY KEY, v INT)"}
	var inserts []string
	for i := range 20 {
		inserts = append(inserts, fmt.Sprintf("INSERT INTO f.o (v) VALUES (%d)", i))
	}

	unlogged(both[:1], base...)
	source.Exec(append(inserts, "UPDATE f.big SET v = v + 1", "FLUSH BINARY LOGS",
		"UPDATE f.big SET v = v * 10 WHERE id = 5", "INSERT INTO f.o (v) VALUES (100)", "INSERT INTO f.o (v) VALUES (200)")...)
	files := binlogs(t, source)
	continueClock(files[1], 21)
	twoFiles := coverageOf(t, "", files...)

	reset(source)
	unlogged(both[:1], base...)
	// The one left out is what the last update declares to depend on.
	source.Exec(append(inserts, "UPDATE f.big SET v = v + 1", "INSERT INTO f.o VALUES (900, 1)", "UPDATE f.big SET v = v * 10 WHERE id = 5", "INSERT INTO f.o (v) VALUES (200)")...)
	hole := coverageOf(t, source.Value("SELECT @@server_uuid")+":22", binlogs(t, source)...)

	const values = "SELECT GROUP_CONCAT(v ORDER BY id) FROM f.big"
	for _, c := range []struct {
		name, coverage string
		hooks          hooks
		wrong          bool
	}{
		{name: "two files", coverage: twoFiles, hooks: hooks{tolerate: true}},
		{name: "two files without the boundary", coverage: twoFiles, hooks: hooks{tolerate: true, noBoundary: true}, wrong: true},
		{name: "a hole", coverage: hole, hooks: hooks{tolerate: true}},
		{name: "reconnect at the boundary", coverage: twoFiles, hooks: hooks{tolerate: true, before: cutBefore(22, 2)}},
		{name: "reconnect in a file", coverage: twoFiles, hooks: hooks{tolerate: true, before: cutBefore(23, 1)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			reset(target)
			unlogged(both[1:], base...)
			release := lockRow(t, target, "SELECT * FROM f.big WHERE id = 1 FOR UPDATE")
			timer := time.AfterFunc(4*time.Second, release)
			defer timer.Stop()
			n := &nativeRun{t: t, target: target, coverage: c.coverage, hooks: c.hooks}
			n.want(context.Background(), Replayed, "")
			if c.hooks.before != nil && strings.Count(n.log.String(), "the target asks for the replay") < 2 {
				t.Fatalf("the target did not reconnect:\n%s", n.log.String())
			}
			// Without the rule the replay reports success all the same.
			if got := target.Value(values); (got != "2,2,2,2,20") != c.wrong {
				t.Fatalf("the rows are %s (want them wrong: %v)\n%s", got, c.wrong, n.log.String())
			}
		})
	}
}

// TestPITRNativeReplayServerID: a target drops events with its own server_id,
// and a restored group often has the ids of its source.
func TestPITRNativeReplayServerID(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	target := replaytest.Start(t, 101, nil)
	source.WaitUp()
	target.WaitUp()
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.t (id INT PRIMARY KEY, v VARCHAR(200))", "INSERT INTO f.t VALUES (1, 'plain')",
		"SET SESSION binlog_transaction_compression = ON", "INSERT INTO f.t VALUES (2, REPEAT('compressed', 20))")
	files := binlogs(t, source)
	if !bytes.Contains(bytes.Join(files, nil), []byte("plain")) || bytes.Contains(bytes.Join(files, nil), []byte("compressedcompressed")) {
		t.Fatal("the fixture is not one plain and one compressed transaction")
	}
	n := &nativeRun{t: t, target: target, coverage: coverageOf(t, "", files...)}
	n.want(context.Background(), Replayed, "")
	if diff := replaytest.Diff(source.Snapshot(), target.Snapshot()); diff != "" {
		t.Fatal(diff)
	}
	if !strings.Contains(n.log.String(), "sourceServerID=4294967294") {
		t.Errorf("log:\n%s", n.log.String())
	}

	// The control: with their own ids nothing arrives, and nothing says so.
	reset(target)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	(&nativeRun{t: t, target: target, coverage: n.coverage, hooks: hooks{keepServerID: true}}).want(ctx, Failed, "told to stop")
	if got := target.Value("SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = 'f'"); got != "0" {
		t.Fatal("events with the target's own server_id were applied")
	}
}

// TestPITRNativeReplayFilter: a filter drops rows and keeps the GTIDs, so
// nothing after the replay would notice. A filter of the target's own binlog
// lifts the promise of replica_preserve_commit_order.
func TestPITRNativeReplayFilter(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	target := replaytest.Start(t, 102, nil, "--replicate-ignore-table=f.quiet")
	source.WaitUp()
	target.WaitUp()
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.quiet (id INT PRIMARY KEY)", "CREATE TABLE f.t (id INT PRIMARY KEY)", "INSERT INTO f.quiet VALUES (1)", "INSERT INTO f.t VALUES (1)")
	coverage := coverageOf(t, "", binlogs(t, source)...)
	(&nativeRun{t: t, target: target, coverage: coverage}).want(context.Background(), Serial, "replication filters")
	if !target.Executed().IsEmpty() {
		t.Fatalf("gtid_executed is %s", target.Executed())
	}
	(&nativeRun{t: t, target: target, coverage: coverage, hooks: hooks{tolerate: true}}).want(context.Background(), Replayed, "")
	if got := target.Value("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'f'"); got != "1" {
		t.Fatalf("the filter had no effect (%s tables), so this test shows nothing", got)
	}
	for _, flag := range []string{"--binlog-ignore-db=scratch", "--binlog-do-db=f"} {
		target := replaytest.Start(t, 103, nil, flag).WaitUp()
		(&nativeRun{t: t, target: target, coverage: coverage}).want(context.Background(), Serial, "binlog-do-db or binlog-ignore-db")
		if !target.Executed().IsEmpty() {
			t.Fatalf("%s: gtid_executed is %s", flag, target.Executed())
		}
	}
}

// TestPITRNativeReplayEngines: a table without transactions, found by its
// engine, because a transaction that changes InnoDB too ends with an XID.
func TestPITRNativeReplayEngines(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	target := replaytest.Start(t, 102, nil)
	source.WaitUp()
	target.WaitUp()
	ctx := context.Background()
	tables := []string{"CREATE DATABASE f", "CREATE TABLE f.t (id INT PRIMARY KEY)", "CREATE TABLE f.flat (id INT PRIMARY KEY) ENGINE=MyISAM"}

	unlogged([]*replaytest.Server{source}, tables...)
	_, err := source.DB.Exec("BEGIN; INSERT INTO f.t VALUES (1); INSERT INTO f.flat VALUES (1); COMMIT")
	source.DB.SetMaxIdleConns(0) // the transaction is still open
	t.Logf("a mixed transaction on a server with GTIDs: %v", err)
	if err == nil {
		t.Error("the server accepted it")
	}

	// InnoDB where the plan was written, MyISAM on the target.
	reset(source)
	unlogged([]*replaytest.Server{source}, tables[0], tables[1], "CREATE TABLE f.flat (id INT PRIMARY KEY)")
	source.Exec("BEGIN", "INSERT INTO f.t VALUES (1)", "INSERT INTO f.flat VALUES (1)", "COMMIT")
	mixed := coverageOf(t, "", binlogs(t, source)...)
	reset(source)
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.a (id INT PRIMARY KEY)", "RENAME TABLE f.a TO f.b")
	rename := coverageOf(t, "", binlogs(t, source)...)
	reset(source)
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.a (id INT PRIMARY KEY)", "TRUNCATE TABLE f.a")
	truncate := coverageOf(t, "", binlogs(t, source)...)

	serial := func(coverage, message string) {
		t.Helper()
		(&nativeRun{t: t, target: target, coverage: coverage}).want(ctx, Serial, message)
		if !target.Executed().IsEmpty() {
			t.Fatalf("gtid_executed is %s", target.Executed())
		}
	}
	reset(target)
	unlogged([]*replaytest.Server{target}, tables...)
	serial(mixed, "f.flat, which has MyISAM")
	n := &nativeRun{t: t, target: target, coverage: mixed, hooks: hooks{tolerate: true}}
	outcome, err := n.run(ctx)
	t.Logf("without the check: outcome %d, %v; rows in f.t %s, in f.flat %s", outcome, err, target.Value("SELECT COUNT(*) FROM f.t"), target.Value("SELECT COUNT(*) FROM f.flat"))
	n.gone()

	unlogged([]*replaytest.Server{target}, "DROP DATABASE f", "CREATE DATABASE old", "CREATE TABLE old.flat (id INT) ENGINE=MyISAM")
	reset(target)
	serial(rename, "renames, copies, alters or drops tables, and old.flat has MyISAM")
	serial(truncate, "renames, copies, alters or drops tables, and old.flat has MyISAM")
	unlogged([]*replaytest.Server{target}, "DROP DATABASE old")
	target.Exec("SET GLOBAL default_storage_engine = MyISAM")
	serial(rename, "default_storage_engine is")
	target.Exec("SET GLOBAL default_storage_engine = InnoDB")
	(&nativeRun{t: t, target: target, coverage: rename}).want(ctx, Replayed, "")
}

// TestPITRNativeReplayRelayLog: the relay log is on a file system hardly
// larger than the budget, with two large transactions next to each other, an
// applier that is held, and connections that are lost inside a transaction. A
// full file system would stop the receiver for good.
func TestPITRNativeReplayRelayLog(t *testing.T) {
	const budget, size = 64 << 20, 68
	source := replaytest.Start(t, 101, nil, "--max-binlog-size=1G")
	source.WaitUp()
	base := []string{"CREATE DATABASE f", "CREATE TABLE f.lk (id INT PRIMARY KEY, v INT)", "INSERT INTO f.lk VALUES (1, 0)",
		"CREATE TABLE f.b (id INT AUTO_INCREMENT PRIMARY KEY, b LONGBLOB)",
		`CREATE PROCEDURE f.fill(transactions INT, megabytes INT) BEGIN
			DECLARE i, j INT DEFAULT 0;
			WHILE i < transactions DO
				START TRANSACTION;
				SET j = 0;
				WHILE j < megabytes DO INSERT INTO f.b (b) VALUES (REPEAT(RANDOM_BYTES(1024), 1024)); SET j = j + 1; END WHILE;
				COMMIT;
				SET i = i + 1;
			END WHILE;
		END`,
		"UPDATE f.lk SET v = 1"}
	source.Exec(append(slices.Clone(base), "CALL f.fill(20, 1)")...)
	small := coverageOf(t, "", binlogs(t, source)...)
	wantSmall := source.Snapshot()
	reset(source)
	source.Exec(append(base, "CALL f.fill(40, 1)", "CALL f.fill(1, 30)", "CALL f.fill(1, 28)", "CALL f.fill(60, 1)", "CALL f.fill(1, 30)", "CALL f.fill(1, 30)", "UPDATE f.lk SET v = 2")...)
	files := binlogs(t, source)
	coverage := coverageOf(t, "", files...)
	want := source.Snapshot()

	keyring := t.TempDir()
	if err := os.Chmod(keyring, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"mysqld.my": `{"components":"file://component_keyring_file"}`, "keyring.cnf": `{"path":"/var/lib/mysql-files/keyring","read_only":false}`} {
		if err := os.WriteFile(filepath.Join(keyring, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	insideLarge, _ := cutInside(47)
	// Transactions 7 to 46 have 1 MB, 47 has 30 and 48 has 28.
	for _, c := range []struct {
		name      string
		encrypted bool
		hooks     hooks
		streams   int
		failure   string
		hold      time.Duration // of the applier, 10 s when 0
		beats     int64         // connections lost after a heartbeat while it is held
		small     bool          // the whole plan fits, so everything is received by then
	}{
		{name: "one connection", streams: 1},
		{name: "encrypted", encrypted: true, hooks: hooks{before: cutBefore(48, 2)}, streams: 3},
		{name: "lost twice before a large transaction", hooks: hooks{before: cutBefore(48, 2)}, streams: 3},
		{name: "lost twice before the first large transaction", hooks: hooks{before: cutBefore(47, 2)}, streams: 3},
		{name: "lost before a long wait", hooks: hooks{before: cutBefore(47, 1)}, streams: 2, hold: 45 * time.Second},
		{name: "lost six times in a long wait", streams: 7, hold: 45 * time.Second, beats: 6},
		{name: "lost six times with everything received", streams: 7, hold: 45 * time.Second, beats: 6, small: true},
		{name: "lost inside a large transaction", hooks: hooks{event: insideLarge}, streams: 1, failure: "lost inside a transaction"},
	} {
		t.Run(c.name, func(t *testing.T) {
			docker := []string{"--tmpfs", fmt.Sprintf("/relay:rw,size=%dm,mode=1777", size)}
			flags := []string{"--relay-log=/relay/relay", "--relay-log-index=/relay/relay.index", "--max-binlog-size=1G", "--max-relay-log-size=0"}
			if c.encrypted {
				docker = append(docker, "-v", keyring+"/mysqld.my:/usr/sbin/mysqld.my:ro", "-v", keyring+"/keyring.cnf:/usr/lib64/mysql/plugin/component_keyring_file.cnf:ro")
				flags = append(flags, "--binlog-encryption=ON")
			}
			coverage, want, least := coverage, want, int64(30<<20)
			if c.small {
				coverage, want, least = small, wantSmall, 15<<20
			}
			target := replaytest.Start(t, 102, docker, flags...).WaitUp()
			if got := target.Value("SELECT @@GLOBAL.binlog_encryption"); (got == "1") != c.encrypted {
				t.Fatalf("binlog_encryption is %s", got)
			}
			if !c.small {
				// More than what the largest neighbours need goes to the serial replay.
				(&nativeRun{t: t, target: target, coverage: coverage, budget: 56 << 20}).want(context.Background(), Serial, "relay log would need")
			}

			peak := peakUsage(t, target, "/relay")
			n := &nativeRun{t: t, target: target, coverage: coverage, budget: budget, hooks: c.hooks}
			hold := c.hold
			if hold == 0 {
				hold = 10 * time.Second
			} else {
				was := stalledAfter
				stalledAfter = 15 * time.Second
				defer func() { stalledAfter = was }()
			}
			files := make(chan string, 2)
			countFiles := func() {
				out, err := exec.Command("docker", "exec", target.Name, "sh", "-c", "ls /relay | grep -vc index").CombinedOutput()
				files <- fmt.Sprintf("%s%v", out, err)
			}
			var lost atomic.Int64
			if c.beats != 0 {
				n.hooks.beat = func() error {
					if lost.Load() == c.beats {
						return nil
					}
					if lost.Add(1) == 1 {
						countFiles()
					}
					return errors.New("cut by the test")
				}
			}
			var held atomic.Bool
			n.hooks.event = func(i int64, raw []byte) error {
				// The table is there once the first rows are due.
				if i == 8 && held.CompareAndSwap(false, true) {
					replaytest.Wait(t, "the table", time.Minute, func() bool {
						return target.Value("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_NAME = 'b'") == "1"
					})
					release := lockRow(t, target, "SELECT * FROM f.b FOR UPDATE")
					if c.beats == 0 {
						time.AfterFunc(hold*2/3, countFiles)
					}
					time.AfterFunc(hold, func() {
						if got := lost.Load(); got != c.beats {
							t.Errorf("%d connections were lost during the wait, not %d", got, c.beats)
						}
						countFiles()
						release()
					})
				}
				if c.hooks.event != nil {
					return c.hooks.event(i, raw)
				}
				return nil
			}
			if c.failure == "" {
				n.want(context.Background(), Replayed, "")
				if diff := replaytest.Diff(want, target.Snapshot()); diff != "" {
					t.Error(diff)
				}
			} else {
				n.want(context.Background(), Failed, c.failure)
			}
			if got := strings.Count(n.log.String(), "the target asks for the replay"); got != c.streams {
				t.Errorf("the target was served %d times:\n%s", got, n.log.String())
			}
			if c.hold != 0 {
				// While nothing is executed no relay log file goes away, so
				// a stream that waits must not begin any.
				before, after := <-files, <-files
				t.Logf("relay log files during the wait: %q, %q", before, after)
				if before != after || !strings.HasSuffix(after, "<nil>") {
					t.Error("their number grew")
				}
				if log := n.log.String(); !strings.Contains(log, "BLOODRAVEN_PITR_PARALLEL_STALLED executed=") || !strings.Contains(log, "Workers: 1 ") {
					t.Errorf("no word of the standstill:\n%s", log)
				}
			}
			survived(t, target)
			used := peak()
			t.Logf("at most %d of %d bytes", used, budget)
			// Less than this would show that the budget was never needed.
			if used > budget || used < least {
				t.Errorf("the relay log took up to %d bytes, with a budget of %d", used, budget)
			}
		})
	}
}

// peakUsage watches a file system of the server until the function returned
// is called, which returns the most it held.
func peakUsage(t *testing.T, s *replaytest.Server, path string) func() int64 {
	t.Helper()
	const loop = `while :; do set -- $(stat -f -c '%b %f %S' "$0"); u=$((($1-$2)*$3)); [ $u -gt ${m:-0} ] && m=$u && echo $m; sleep 0.02; done`
	var out lockedBuffer
	cmd := exec.Command("docker", "exec", s.Name, "bash", "-c", loop, path)
	cmd.Stdout = &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	stop := func() { once.Do(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }) }
	t.Cleanup(stop)
	return func() int64 {
		stop()
		fields := strings.Fields(out.String())
		if len(fields) == 0 {
			t.Fatal("no reading of the file system")
		}
		most, err := strconv.ParseInt(fields[len(fields)-1], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return most
	}
}

// survived fails when mysqld crashed or its relay log ran out of space.
func survived(t *testing.T, s *replaytest.Server) {
	t.Helper()
	log := s.Docker("logs", s.Name)
	for _, bad := range []string{"got signal", "Disk is full"} {
		if strings.Contains(log, bad) {
			t.Errorf("mysqld: %s", bad)
		}
	}
}

// TestPITRNativeReplayCutInside is why a connection that is lost inside a
// transaction ends the replay. mysqld must survive the removal of the channel
// with a part of the transaction in the relay log and in a worker. The control
// goes on instead, which MySQL 9.7.4 did not survive. Once it does, the rule
// and this test can go.
func TestPITRNativeReplayCutInside(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	source.WaitUp()
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.t (id INT AUTO_INCREMENT PRIMARY KEY, b LONGBLOB)",
		"CREATE PROCEDURE f.fill(n INT) BEGIN DECLARE i INT DEFAULT 0; WHILE i < n DO INSERT INTO f.t (b) VALUES (REPEAT(RANDOM_BYTES(1024), 1024)); SET i = i + 1; END WHILE; END", "CALL f.fill(60)")
	coverage := coverageOf(t, "", binlogs(t, source)...)
	for _, resume := range []bool{false, true} {
		t.Run(fmt.Sprintf("resume=%v", resume), func(t *testing.T) {
			target := replaytest.Start(t, 102, nil).WaitUp()
			cut, done := cutInside(40)
			n := &nativeRun{t: t, target: target, coverage: coverage, hooks: hooks{resumeInside: resume, event: cut}}
			if !resume {
				n.want(context.Background(), Failed, "lost inside a transaction")
				survived(t, target)
				return
			}
			crashed := func() bool {
				out, _ := exec.Command("docker", "logs", target.Name).CombinedOutput()
				return bytes.Contains(out, []byte("got signal 6"))
			}
			// Without a crash it can also commit a later transaction first and
			// then hang, with every worker waiting for one before it.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			go func() {
				// Do not wait for a server that does not come back.
				for ctx.Err() == nil && !crashed() {
					time.Sleep(200 * time.Millisecond)
				}
				cancel()
			}()
			began := time.Now()
			outcome, err := n.run(ctx)
			// Any other failure would say nothing about the rule.
			if log := n.log.String(); !done.Load() || strings.Count(log, "the target asks for the replay") < 2 {
				t.Fatalf("the target did not come back for the rest: outcome %d, %v\n%s", outcome, err, log)
			}
			for wait := time.Now().Add(5 * time.Second); !crashed() && outcome != Replayed && time.Now().Before(wait); {
				time.Sleep(200 * time.Millisecond) // for the log
			}
			if crashed() {
				t.Log("mysqld crashed")
				return
			}
			if outcome != Replayed {
				if err == nil || time.Since(began) < 2*time.Minute && !strings.Contains(err.Error(), "the applier stopped") {
					t.Fatalf("neither a crash nor a standstill: outcome %d, %v\n%s", outcome, err, n.log.String())
				}
				// A standstill counts only as what it is known to be: a later
				// transaction committed first, or workers that wait for one
				// that never commits.
				executed := target.Executed()
				waiting := target.Value("SELECT COUNT(*) FROM performance_schema.threads WHERE NAME='thread/sql/replica_worker' AND PROCESSLIST_STATE='Waiting for preceding transaction to commit'")
				t.Logf("the replay did not end: outcome %d, %v; executed %s, %s workers wait for a commit", outcome, err, executed, waiting)
				if gap := len(executed[source.Value("SELECT @@server_uuid")]) > 1; !gap && waiting == "0" && !strings.Contains(err.Error(), "the applier stopped") {
					t.Fatalf("it stood still for another reason:\n%s", n.log.String())
				}
				return
			}
			t.Skipf("this mysqld went on after half a transaction (outcome %d, %v)", outcome, err)
		})
	}
}

// TestPITRNativeReplayFailures: whatever goes wrong, the outcome says truly
// what is left on the target.
func TestPITRNativeReplayFailures(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	target := replaytest.Start(t, 102, nil)
	source.WaitUp()
	target.WaitUp()
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.t (id INT PRIMARY KEY, v VARCHAR(100))",
		"CREATE PROCEDURE f.fill(n INT) BEGIN DECLARE i INT DEFAULT 0; WHILE i < n DO INSERT INTO f.t VALUES (i, 'x'); SET i = i + 1; END WHILE; END", "CALL f.fill(500)")
	coverage := coverageOf(t, "", binlogs(t, source)...)
	uuid := source.Value("SELECT @@server_uuid")
	want := source.Snapshot()
	// The target would count its own replay channel.
	const counting = "CREATE TABLE f.counted SELECT COUNT(*) AS n FROM performance_schema.replication_connection_configuration"
	reset(source)
	source.Exec("CREATE DATABASE f", counting)
	rowTable := coverageOf(t, "", binlogs(t, source)...)
	reset(source)
	source.Exec("SET SESSION binlog_format = 'STATEMENT'", "CREATE DATABASE f", counting)
	statementTable := coverageOf(t, "", binlogs(t, source)...)
	ctx := context.Background()
	count := func() int64 { return target.Executed().Count() }
	run := func(name string, body func(t *testing.T)) {
		reset(target)
		if !t.Run(name, body) {
			// Whatever is left must not fail the others.
			_, _ = target.DB.Exec("SET GLOBAL super_read_only = OFF; SET GLOBAL read_only = OFF; STOP REPLICA; RESET REPLICA ALL")
		}
	}
	certificate, ca := signedCertificate(t)
	target.Docker("cp", ca, target.Name+":/tmp/ca.pem")
	run("verified certificate", func(t *testing.T) {
		n := &nativeRun{t: t, target: target, coverage: coverage, change: func(o *Options) { o.Certificate, o.SourceCA = &certificate, "/tmp/ca.pem" }}
		n.want(ctx, Replayed, "")
		if diff := replaytest.Diff(want, target.Snapshot()); diff != "" {
			t.Fatal(diff)
		}
	})
	run("certificate of another CA", func(t *testing.T) {
		n := &nativeRun{t: t, target: target, coverage: coverage, change: func(o *Options) { o.SourceCA = "/tmp/ca.pem" }}
		began := time.Now()
		n.want(ctx, Serial, "did not connect")
		if took := time.Since(began); took > startTimeout+10*time.Second || count() != 0 {
			t.Fatalf("after %s the target has %d transactions", took, count())
		}
	})
	run("another server", func(t *testing.T) {
		(&nativeRun{t: t, target: target, coverage: coverage, change: func(o *Options) { o.ServerUUID = uuid }}).want(ctx, Serial, "is the server")
	})
	run("another gtid_executed", func(t *testing.T) {
		(&nativeRun{t: t, target: target, coverage: coverage, change: func(o *Options) { o.Base = pitrplan.MustParseSet(sidA + ":1") }}).want(ctx, Serial, "gtid_executed is")
	})
	run("table from a query", func(t *testing.T) {
		(&nativeRun{t: t, target: target, coverage: statementTable}).want(ctx, Serial, "table from a query")
		(&nativeRun{t: t, target: target, coverage: rowTable}).want(ctx, Replayed, "")
		if got := target.Value("SELECT n FROM f.counted"); got != "0" {
			t.Errorf("the target counted %s channels", got)
		}
	})
	run("small relay log files", func(t *testing.T) {
		defer target.Exec("SET GLOBAL max_binlog_size = 1073741824", "SET GLOBAL max_relay_log_size = 0")
		for _, setting := range []string{"max_binlog_size = 33554432", "max_relay_log_size = 1048576"} {
			target.Exec("SET GLOBAL " + setting)
			(&nativeRun{t: t, target: target, coverage: coverage}).want(ctx, Serial, "max_relay_log_size, or max_binlog_size")
			target.Exec("SET GLOBAL max_binlog_size = 1073741824")
		}
	})
	run("fenced before", func(t *testing.T) {
		target.Exec("SET GLOBAL super_read_only = ON")
		defer target.Exec("SET GLOBAL read_only = OFF")
		(&nativeRun{t: t, target: target, coverage: coverage}).want(ctx, Serial, "super_read_only")
	})
	run("a channel before", func(t *testing.T) {
		defer target.Exec("RESET REPLICA ALL")
		target.Exec("CHANGE REPLICATION SOURCE TO SOURCE_HOST = 'x' FOR CHANNEL 'other'")
		if outcome, err := (&nativeRun{t: t, target: target, coverage: coverage}).run(ctx); outcome != Serial || !strings.Contains(err.Error(), "has a replication channel") {
			t.Fatalf("another channel: %d, %v", outcome, err)
		}
		target.Exec("CHANGE REPLICATION SOURCE TO SOURCE_HOST = 'x' FOR CHANNEL '" + channel + "'")
		if outcome, err := (&nativeRun{t: t, target: target, coverage: coverage}).run(ctx); outcome != Unknown || !strings.Contains(err.Error(), "already has") {
			t.Fatalf("its own channel: %d, %v", outcome, err)
		}
	})
	run("applier error", func(t *testing.T) {
		unlogged([]*replaytest.Server{target}, "CREATE DATABASE f", "CREATE TABLE f.t (id INT PRIMARY KEY)")
		(&nativeRun{t: t, target: target, coverage: coverage}).want(ctx, Failed, "the applier stopped: ")
	})
	slowly := func(int64, []byte) error { time.Sleep(2 * time.Millisecond); return nil }
	run("fenced during the replay", func(t *testing.T) {
		n := &nativeRun{t: t, target: target, coverage: coverage, hooks: hooks{event: slowly}}
		go func() {
			replaytest.Wait(t, "some transactions", time.Minute, func() bool { return count() > 50 })
			target.Exec("SET GLOBAL super_read_only = ON")
		}()
		n.want(ctx, Failed, "super_read_only was turned on")
		target.Exec("SET GLOBAL read_only = OFF")
	})
	run("told to stop", func(t *testing.T) {
		stopped, stop := context.WithCancel(ctx)
		defer stop()
		var at time.Time
		n := &nativeRun{t: t, target: target, coverage: coverage, hooks: hooks{event: slowly}}
		go func() {
			replaytest.Wait(t, "some transactions", time.Minute, func() bool { return count() > 50 })
			at = time.Now()
			stop()
		}()
		n.want(stopped, Failed, "told to stop")
		if took := time.Since(at); took > stopTimeout {
			t.Errorf("the teardown took %s", took)
		}
		if n := count(); n < 50 || n >= 503 {
			t.Errorf("%d transactions were executed", n)
		}
	})
	run("told to stop before", func(t *testing.T) {
		stopped, stop := context.WithCancel(ctx)
		n := &nativeRun{t: t, target: target, coverage: coverage, hooks: hooks{step: func(string) { stop() }}}
		n.want(stopped, Failed, "")
	})
	run("mysqld killed", func(t *testing.T) {
		n := &nativeRun{t: t, target: target, coverage: coverage, hooks: hooks{event: slowly}}
		go func() {
			replaytest.Wait(t, "some transactions", time.Minute, func() bool { return count() > 50 })
			_ = exec.Command("docker", "kill", "-s", "KILL", target.Name).Run()
			_ = exec.Command("docker", "start", target.Name).Run()
		}()
		n.want(ctx, Failed, "")
		if n := count(); n >= 503 {
			t.Errorf("%d transactions were executed", n)
		}
	})
}

func signedCertificate(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	make := func(serial int64, isCA bool, parent *x509.Certificate, signer *ecdsa.PrivateKey) (*x509.Certificate, []byte, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		c := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: fmt.Sprint("test ", serial)}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			IsCA: isCA, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign}
		if signer == nil {
			parent, signer = c, key
		}
		der, err := x509.CreateCertificate(rand.Reader, c, parent, &key.PublicKey, signer)
		if err != nil {
			t.Fatal(err)
		}
		return c, der, key
	}
	ca, caDER, caKey := make(1, true, nil, nil)
	_, der, key := make(2, false, ca, caKey)
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, path
}

const killStepEnv = "BLOODRAVEN_TEST_REPLAY_KILL_STEP"

// TestReplayUntilKilled is the process that TestPITRNativeReplayKilled kills.
// It stops at the step it is told and says so.
func TestReplayUntilKilled(t *testing.T) {
	step := os.Getenv(killStepEnv)
	if step == "" {
		t.Skip("run by TestPITRNativeReplayKilled")
	}
	port, err := strconv.Atoi(os.Getenv("REPLAY_TARGET_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	wait := func() {
		fmt.Println("REACHED " + step)
		select {}
	}
	outcome, err := Run(context.Background(), Options{CoverageFile: os.Getenv("REPLAY_COVERAGE"), Dir: filepath.Dir(os.Getenv("REPLAY_COVERAGE")),
		TargetHost: "127.0.0.1", TargetPort: port, User: "root", Password: replaytest.Password, ServerUUID: os.Getenv("REPLAY_UUID"), Base: pitrplan.Set{},
		AdvertiseHost: "127.0.0.1", ListenPort: replaytest.FreePort(t), RelayBudget: 256 << 20, Logf: t.Logf,
		hooks: hooks{
			step: func(name string) {
				if name == step {
					wait()
				}
			},
			event: func(index int64, raw []byte) error {
				if step == "inside a transaction" && index == 50 && replication.EventType(raw[kindOffset]) == replication.XID_EVENT {
					wait()
				}
				return nil
			},
		}})
	t.Fatalf("not killed at %q: %d, %v", step, outcome, err)
}

// TestPITRNativeReplayKilled kills the driver at every step. What is left is
// for the operator, whose real checker has to remove it; its other reads go on
// meanwhile. STOP REPLICA waits a minute for the rest of a transaction.
func TestPITRNativeReplayKilled(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	target := replaytest.Start(t, 102, nil)
	source.WaitUp()
	target.WaitUp()
	source.Exec("CREATE DATABASE f", "CREATE TABLE f.t (id INT PRIMARY KEY, v VARCHAR(100))",
		"CREATE PROCEDURE f.fill(n INT) BEGIN DECLARE i INT DEFAULT 0; WHILE i < n DO INSERT INTO f.t VALUES (i, 'x'); SET i = i + 1; END WHILE; END", "CALL f.fill(200)")
	coverage := coverageOf(t, "", binlogs(t, source)...)
	checker, err := internalmysql.NewChecker(fmt.Sprintf("root:%s@tcp(127.0.0.1:%d)/", replaytest.Password, target.Port))
	if err != nil {
		t.Fatal(err)
	}
	defer checker.Close()
	keeper := checker.(internalmysql.ReplayChannelKeeper)
	for _, step := range []string{"created", "started", "inside a transaction", "executed", "stopped"} {
		t.Run(step, func(t *testing.T) {
			reset(target)
			cmd := exec.Command(os.Args[0], "-test.run=^TestReplayUntilKilled$", "-test.v")
			cmd.Env = append(os.Environ(), killStepEnv+"="+step, fmt.Sprintf("REPLAY_TARGET_PORT=%d", target.Port), "REPLAY_COVERAGE="+coverage,
				"REPLAY_UUID="+target.Value("SELECT @@server_uuid"))
			var out lockedBuffer
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			exited := make(chan struct{})
			go func() { defer close(exited); _ = cmd.Wait() }()
			replaytest.Wait(t, "the driver to reach the step", time.Minute, func() bool {
				select {
				case <-exited:
					t.Fatalf("the driver ended:\n%s", out.String())
				default:
				}
				return strings.Contains(out.String(), "REACHED "+step)
			})
			if step == "inside a transaction" {
				replaytest.Wait(t, "everything before it", time.Minute, func() bool { return target.Executed().Count() == 49 })
			}
			_ = cmd.Process.Kill()
			<-exited
			uuid := target.Value("SELECT @@server_uuid")
			if present, err := keeper.ReplayChannelPresent(context.Background(), uuid); err != nil || !present {
				t.Fatalf("the channel is there: %v, %v", present, err)
			}
			removed := make(chan error, 1)
			began := time.Now()
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				removed <- keeper.RemoveReplayChannel(ctx, uuid)
			}()
			for running := true; running; {
				select {
				case err := <-removed:
					if err != nil {
						t.Fatal(err)
					}
					running = false
				case <-time.After(500 * time.Millisecond):
					asked := time.Now()
					if status, err := checker.ShowReplicaStatus(context.Background()); err != nil || status != nil {
						t.Fatalf("replica status %+v, %v", status, err)
					}
					if took := time.Since(asked); took > 3*time.Second {
						t.Fatalf("a status read took %s", took)
					}
				}
			}
			t.Logf("removed after %s", time.Since(began).Round(time.Millisecond))
			// The next restore finds a clean server.
			reset(target)
			(&nativeRun{t: t, target: target, coverage: coverage}).want(context.Background(), Replayed, "")
		})
	}
}

type lockedBuffer struct {
	logLines
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.logf("%s", p)
	return len(p), nil
}
