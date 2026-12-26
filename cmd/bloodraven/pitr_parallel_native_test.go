package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/pitrplan"
	"github.com/shipstream/bloodraven/internal/pitrreplay"
	"github.com/shipstream/bloodraven/internal/pitrreplay/replaytest"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// TestPITRNativeParallelReplay (BLOODRAVEN_PITR_NATIVE_TEST=1, docker) plans
// the binlogs of a real server and replays the plan into two copies of its
// backup: through restore.py's serial replay and through pitr-replay. Both
// must be what the source is. The new group then lives on: its own binlogs,
// which the workers of the channel wrote, are archived and planned with a
// backup taken on it, and replayed once more.
//
// The rules that make the parallel replay right, each with a control that
// shows what goes wrong without it, are tested in internal/pitrreplay.

// nativeDump is a backup of s, and what a dump's meta says about it.
type nativeDump struct {
	path     string
	executed pitrplan.Set
	end      time.Time
}

func dumpServer(t *testing.T, s *replaytest.Server) nativeDump {
	t.Helper()
	d := nativeDump{path: filepath.Join(t.TempDir(), "dump.sql"), executed: s.Executed()}
	s.Docker("exec", "-e", "MYSQL_PWD="+replaytest.Password, s.Name, "mysqldump", "-h127.0.0.1", "-P"+strconv.Itoa(s.Port), "-uroot",
		"--all-databases", "--routines", "--events", "--triggers", "--single-transaction", "--set-gtid-purged=ON", "--result-file=/tmp/dump.sql")
	s.Docker("cp", s.Name+":/tmp/dump.sql", d.path)
	d.end = time.Now().UTC()
	// Nothing after the dump has its time.
	time.Sleep(10 * time.Millisecond)
	return d
}

func (d nativeDump) load(t *testing.T, s *replaytest.Server) {
	t.Helper()
	s.Docker("cp", d.path, s.Name+":/tmp/load.sql")
	s.Docker("exec", "-e", "MYSQL_PWD="+replaytest.Password, s.Name, "sh", "-c", fmt.Sprintf("exec mysql -h127.0.0.1 -P%d -uroot </tmp/load.sql", s.Port))
	s.Exec("FLUSH NO_WRITE_TO_BINLOG PRIVILEGES")
	if got := s.Executed(); !got.Equal(d.executed) {
		t.Fatalf("the loaded backup has %s, not %s", got, d.executed)
	}
}

// planServer archives binlog files of s, which has serverID, and stages the
// plan from the backup to the head of that archive.
func planServer(t *testing.T, s *replaytest.Server, serverID uint32, d nativeDump, dir string, names []string) (stage string, res *planResult) {
	t.Helper()
	a := &dlArchive{store: stampTestStore(t), dest: downloadDest(t), manifests: map[string]*sidecar.Manifest{}}
	a.desc = putDescriptor(t, a.store, a.dest)
	purged := s.Value("SELECT @@GLOBAL.gtid_purged")
	manifest := &sidecar.Manifest{Version: 2, ArchiveID: a.desc.ArchiveID, Site: "s"}
	a.manifests["s"] = manifest
	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		ev, err := sidecar.InspectBinlog(bytes.NewReader(data), time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if !ev.Metadata.GTIDCoverage.Complete {
			t.Fatalf("%s: coverage incomplete", name)
		}
		cov := *ev.Metadata.GTIDCoverage
		cov.ContentID = ev.Digest
		e := sidecar.ManifestEntry{Name: name, ID: ev.Digest, BaseGTIDs: purged, PreviousGTIDs: ev.Metadata.PreviousGTIDs, GTIDCoverage: &cov, Size: int64(len(data))}
		key, err := sidecar.ArchiveEntryKey(downloadPrefix, "s", e)
		if err != nil {
			t.Fatal(err)
		}
		putObject(t, a.store, key, data)
		manifest.Files = append(manifest.Files, e)
	}
	a.save(t)
	end := backupmeta.NewMicroTime(d.end)
	clock := backupmeta.ServerClock{Start: end, End: end}
	metaDir := t.TempDir()
	if err := writeDumpMeta(metaDir, backupmeta.DumpMeta{Version: 1, Location: "dumps/parallel", GTIDExecuted: d.executed.String(), End: end, ServerClock: clock,
		Stamp: backupmeta.Stamp{Kind: backupmeta.StampKind, Version: backupmeta.StampVersion,
			Backup: backupmeta.ObjectRef{Namespace: "ns", Name: "parallel", UID: "backup-uid"}, Source: backupmeta.ObjectRef{Namespace: "ns", Name: "orders", UID: a.desc.Source.UID},
			PITRArchiveID: a.desc.ArchiveID, Site: "s", ServerID: serverID, ServerClock: clock, CreatedAt: end}}); err != nil {
		t.Fatal(err)
	}
	stage = t.TempDir()
	res, err := planAndStage(context.Background(), a.store, pitrDownloadRequest{
		archive: pitrArchiveRequest{prefix: downloadPrefix, expect: pitrarchive.Expectation{Role: pitrarchive.RoleReader, Destination: a.dest,
			Encryption: pitrarchive.EncryptionIdentity{Mode: pitrarchive.EncryptionNone}}},
		mode: pitrplan.ModeLatest, exclude: pitrplan.Set{}, outDir: stage, delta: 5 * time.Second, memory: 64 << 20,
		dumpMetaPath: filepath.Join(metaDir, dumpMetaJSONName),
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return stage, res
}

// replayParallel runs the command as restore.py does. Exit code 0 means that
// the replay went through the channel.
func replayParallel(t *testing.T, s *replaytest.Server, stage string, want pitrreplay.Outcome) {
	t.Helper()
	t.Setenv("MYSQL_USER", "root")
	t.Setenv("MYSQL_PWD", replaytest.Password)
	base := filepath.Join(t.TempDir(), "base-gtids")
	if err := os.WriteFile(base, []byte(s.Executed().String()), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := runPITRReplay([]string{"--coverage", filepath.Join(stage, "coverage.json"), "--dir", stage,
		"--target-host", "127.0.0.1", "--target-port", strconv.Itoa(s.Port), "--advertise-host", "127.0.0.1", "--listen-port", strconv.Itoa(replaytest.FreePort(t)),
		"--server-uuid", s.Value("SELECT @@server_uuid"), "--base-gtids", base, "--relay-budget", strconv.Itoa(256 << 20), "--avoid-server-ids", "101,102"}); code != int(want) {
		t.Fatalf("pitr-replay: exit code %d, want %d", code, want)
	}
	if rows := s.Query("SHOW REPLICA STATUS"); len(rows) != 0 {
		t.Fatalf("a channel is left: %v", rows)
	}
}

func parallelBaseline(s *replaytest.Server) {
	s.Exec("CREATE DATABASE app", "CREATE DATABASE other COLLATE utf8mb4_bin", "USE app",
		"CREATE TABLE customer (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(100), doc JSON, total DECIMAL(12,2) DEFAULT 0, name_length INT AS (CHAR_LENGTH(name)) STORED)",
		"CREATE TABLE orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, customer INT NOT NULL, amount DECIMAL(10,2), at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6), note TEXT, FOREIGN KEY (customer) REFERENCES customer (id) ON DELETE CASCADE)",
		"CREATE TABLE audit (id BIGINT AUTO_INCREMENT PRIMARY KEY, what VARCHAR(200))",
		"CREATE TABLE no_key (a INT, b VARCHAR(20))", "CREATE TABLE flat (id INT PRIMARY KEY, v INT)",
		"INSERT INTO customer (name, doc) VALUES ('a', '{\"n\": 1}'), ('b', '{\"n\": 2}'), ('ü', '{\"n\": 3}'), ('d', NULL), ('e', NULL), ('f', NULL)",
		"CREATE TRIGGER orders_ai AFTER INSERT ON orders FOR EACH ROW INSERT INTO audit (what) VALUES (CONCAT('order of ', NEW.customer))",
		"CREATE VIEW totals AS SELECT customer, SUM(amount) AS amount FROM orders GROUP BY customer",
		"CREATE PROCEDURE old_proc() SELECT 1",
		"CREATE EVENT yearly ON SCHEDULE EVERY 1 YEAR STARTS '2099-01-01 00:00:00' DO DELETE FROM audit",
		"CREATE USER 'kept'@'%' IDENTIFIED BY 'kept-1'", "GRANT SELECT ON app.* TO 'kept'@'%'", "CREATE USER 'leaves'@'10.%' IDENTIFIED BY 'x'")
}

// parallelWorkload writes on several connections at once and changes every
// kind of definition meanwhile.
func parallelWorkload(t *testing.T, s *replaytest.Server) {
	t.Helper()
	const clients, each = 6, 120
	var wg sync.WaitGroup
	for c := 1; c <= clients; c++ {
		wg.Go(func() {
			statements := []string{"USE app"}
			switch c {
			case 1:
				statements = append(statements, "SET SESSION binlog_transaction_compression = ON")
			case 2:
				statements = append(statements, "SET SESSION gtid_next = 'AUTOMATIC:import'")
			case 3:
				statements = append(statements, "SET SESSION binlog_row_image = MINIMAL, SESSION binlog_row_value_options = PARTIAL_JSON")
			case 4:
				statements = append(statements, "SET SESSION time_zone = '+05:30', SESSION sql_mode = 'ANSI_QUOTES'")
			}
			for i := range each {
				statements = append(statements, fmt.Sprintf("INSERT INTO orders (customer, amount, note) VALUES (%d, %d.25, REPEAT('n%d ', 50)), (%d, 1, NULL)", c, i, i, c),
					fmt.Sprintf("UPDATE customer SET total = total + %d, doc = JSON_SET(COALESCE(doc, '{}'), '$.n', %d) WHERE id = %d", i, i, c))
				switch i % 10 {
				case 3:
					statements = append(statements, "START TRANSACTION", fmt.Sprintf("DELETE FROM orders WHERE customer = %d ORDER BY id LIMIT 3", c),
						fmt.Sprintf("INSERT INTO no_key VALUES (%d, 'x'), (%d, 'x')", c, c), "COMMIT")
				case 6:
					statements = append(statements, fmt.Sprintf("REPLACE INTO flat VALUES (%d, %d)", c, i))
				case 9:
					statements = append(statements, fmt.Sprintf("UPDATE no_key SET b = 'y%d' WHERE a = %d LIMIT 1", i, c))
				}
			}
			s.Exec(statements...)
		})
	}
	wg.Go(func() {
		for _, group := range [][]string{
			{"USE app", "CREATE TABLE event (event INT PRIMARY KEY, v INT)", "INSERT INTO event VALUES (1, 1)", "ALTER TABLE event ADD COLUMN w VARCHAR(10) DEFAULT 'w', ADD INDEX (v)",
				"CREATE TABLE copy_of SELECT id, what FROM audit ORDER BY id LIMIT 20"},
			{"FLUSH BINARY LOGS"},
			{"USE app", "DROP TRIGGER orders_ai", "CREATE TRIGGER orders_ai AFTER INSERT ON orders FOR EACH ROW BEGIN INSERT INTO audit (what) VALUES (CONCAT('v2 ', NEW.customer)); END",
				"CREATE OR REPLACE VIEW totals AS SELECT customer, COUNT(*) AS orders FROM orders GROUP BY customer",
				"DROP PROCEDURE old_proc", "CREATE DEFINER = 'kept'@'%' PROCEDURE fresh(IN n INT) COMMENT 'c' BEGIN SELECT n; END", "CREATE FUNCTION twice(n INT) RETURNS INT DETERMINISTIC RETURN n * 2"},
			{"CREATE USER 'app'@'%' IDENTIFIED BY 'secret-1' COMMENT 'made by the workload'", "CREATE ROLE reader", "GRANT SELECT, SHOW VIEW ON app.* TO reader", "GRANT reader TO 'app'@'%'",
				"SET DEFAULT ROLE reader TO 'app'@'%'", "GRANT INSERT (id), UPDATE ON app.orders TO 'app'@'%'", "REVOKE UPDATE ON app.orders FROM 'app'@'%'",
				"ALTER USER 'kept'@'%' IDENTIFIED BY 'kept-2' ACCOUNT LOCK", "GRANT BACKUP_ADMIN ON *.* TO 'kept'@'%' WITH GRANT OPTION", "RENAME USER 'leaves'@'10.%' TO 'left'@'10.%'", "DROP USER 'left'@'10.%'"},
			{"FLUSH BINARY LOGS"},
			{"USE other", "CREATE TABLE parts (id INT, y INT, PRIMARY KEY (id, y)) PARTITION BY RANGE (y) (PARTITION a VALUES LESS THAN (10), PARTITION b VALUES LESS THAN MAXVALUE)",
				"INSERT INTO parts VALUES (1, 1), (2, 20)", "ALTER TABLE parts TRUNCATE PARTITION a", "RENAME TABLE parts TO renamed", "CREATE TABLE gone (id INT)", "INSERT INTO gone VALUES (1)", "DROP TABLE gone",
				"TRUNCATE TABLE app.copy_of", "CREATE DATABASE brief", "DROP DATABASE brief", "ALTER DATABASE other COLLATE utf8mb4_0900_ai_ci",
				"INSERT INTO app.event (event, v) VALUES (2, 2)"},
			// What an application does every day must not cost the parallel
			// replay. Temporary tables are not in a binlog in row format.
			{"USE app", "CREATE TEMPORARY TABLE scratch SELECT id, amount FROM orders LIMIT 50", "INSERT INTO scratch VALUES (0, 1)",
				"INSERT INTO audit (what) SELECT CONCAT('scratch ', id) FROM scratch", "DROP TEMPORARY TABLE scratch", "DROP TEMPORARY TABLE IF EXISTS scratch, never",
				"CREATE TEMPORARY TABLE left_over (id INT) ENGINE=MEMORY", "START TRANSACTION", "INSERT INTO left_over VALUES (1)", "INSERT INTO audit (what) SELECT id FROM left_over",
				"DROP TEMPORARY TABLE IF EXISTS never", "COMMIT"},
			{"USE app", "/* migration=42 */ CREATE TABLE commented (id INT)", "-- a line\nALTER TABLE commented /* inside */ ADD COLUMN v INT", "ANALYZE TABLE orders", "OPTIMIZE TABLE flat",
				"SET PASSWORD FOR 'app'@'%' = 'secret-2'", "GRANT CREATE TEMPORARY TABLES ON app.* TO 'app'@'%'", "FLUSH TABLES"},
		} {
			s.Exec(group...)
			time.Sleep(300 * time.Millisecond)
		}
	})
	wg.Wait()
}

func TestPITRNativeParallelReplay(t *testing.T) {
	source := replaytest.Start(t, 101, nil)
	serial, parallel, second := replaytest.Start(t, 201, nil), replaytest.Start(t, 101, nil, "--replica-parallel-workers=8"), replaytest.Start(t, 301, nil)
	for _, s := range []*replaytest.Server{source, serial, parallel, second} {
		s.WaitUp()
	}
	parallelBaseline(source)
	backup := dumpServer(t, source)
	backup.load(t, serial)
	backup.load(t, parallel)
	parallelWorkload(t, source)
	want, executed := source.Snapshot(), source.Executed()
	if !slices.ContainsFunc(want, func(line string) bool {
		return strings.HasPrefix(line, "event app\tyearly\t") && strings.Contains(line, "\tENABLED\t")
	}) {
		t.Fatalf("the source lacks its event:\n%s", strings.Join(want, "\n"))
	}
	dir := t.TempDir()
	names := source.Binlogs(dir)
	stage, res := planServer(t, source, 101, backup, dir, names)
	if len(res.coverage.Files) < 3 || !strings.Contains(res.plan.Lineage.String(), ":import:") {
		t.Fatalf("the plan has %d files and %s", len(res.coverage.Files), res.plan.Lineage)
	}
	var order []string
	for _, gtid := range replaytest.Order(t, dir, names) {
		if !backup.executed.Overlaps(pitrplan.MustParseSet(gtid)) {
			order = append(order, gtid)
		}
	}

	check := func(name string, s *replaytest.Server, want []string, executed pitrplan.Set, order []string) (string, []string) {
		t.Helper()
		if diff := replaytest.Diff(want, s.Snapshot()); diff != "" {
			t.Errorf("%s: the data differs (- wanted):\n%s", name, diff)
		}
		if got := s.Executed(); !got.Equal(executed) {
			t.Errorf("%s: gtid_executed is %s, want %s", name, got, executed)
		}
		dir := t.TempDir()
		names := s.Binlogs(dir)
		if diff := replaytest.Diff(order, replaytest.Order(t, dir, names)); diff != "" {
			t.Errorf("%s: the order of the transactions differs (- wanted):\n%s", name, diff)
		}
		return dir, names
	}
	serial.SerialReplay(stage)
	check("serial", serial, want, executed, order)
	replayParallel(t, parallel, stage, pitrreplay.Replayed)
	check("parallel", parallel, want, executed, order)
	if t.Failed() {
		return
	}

	// The life of the restored group.
	backup = dumpServer(t, parallel)
	backup.load(t, second)
	parallel.Exec("USE app", "INSERT INTO orders (customer, amount) VALUES (1, 5), (2, 6)", "UPDATE customer SET name = 'after' WHERE id = 1")
	dir = t.TempDir()
	names = parallel.Binlogs(dir)
	stage, res = planServer(t, parallel, 101, backup, dir, names)
	if got := res.plan.Lineage.Subtract(res.plan.Baseline).Count(); got != 2 {
		t.Fatalf("the second plan has %d transactions, want 2", got)
	}
	replayParallel(t, second, stage, pitrreplay.Replayed)
	if diff := replaytest.Diff(parallel.Snapshot(), second.Snapshot()); diff != "" {
		t.Errorf("the second restore differs (- the group):\n%s", diff)
	}
	if got, want := second.Executed(), parallel.Executed(); !got.Equal(want) {
		t.Errorf("the second restore has %s, want %s", got, want)
	}

	// Tables without transactions: the channel would replay them in another
	// order.
	backup = dumpServer(t, parallel)
	parallel.Exec("USE app", "CREATE TABLE old (id INT PRIMARY KEY) ENGINE=MyISAM", "INSERT INTO old VALUES (1)", "INSERT INTO event (event, v) VALUES (9, 9)")
	dir = t.TempDir()
	stage, _ = planServer(t, parallel, 101, backup, dir, parallel.Binlogs(dir))
	replayParallel(t, second, stage, pitrreplay.Serial)
	second.SerialReplay(stage)
	if diff := replaytest.Diff(parallel.Snapshot(), second.Snapshot()); diff != "" {
		t.Errorf("after the serial replay (- the group):\n%s", diff)
	}
}
