package controller

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"text/tabwriter"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// TestRestartCostBenchmarkNative is an opt-in benchmark
// (BLOODRAVEN_RESTART_BENCH=1, docker; never in CI). It measures what a
// restart of a large buffer pool costs, with and without the planned
// pre-flush, on the host it runs on, and prints one table. It produces the
// numbers behind preflushBudget, the 600s terminationGracePeriodSeconds
// default and the startup probe's 10 minutes. It is heavy: run it alone,
// under the heavy-work lock (test/NATIVE_TESTS.md).
//
// Knobs:
//   - BLOODRAVEN_RESTART_BENCH_POOL: innodb_buffer_pool_size (default 8G;
//     the container's memory is capped at the pool plus 4G);
//   - BLOODRAVEN_RESTART_BENCH_REDO: innodb_redo_log_capacity, a comma
//     list, one configuration each (default "100M,4G": MySQL's default,
//     which the fleet runs, and one large enough for a mostly dirty pool);
//   - BLOODRAVEN_RESTART_BENCH_IMAGE: the image (default the operator's);
//   - BLOODRAVEN_RESTART_BENCH_CASES: the cases to run (default
//     "a,b,b120,c,d", below);
//   - BLOODRAVEN_RESTART_BENCH_PRESTOP_CAP: how long case c waits for the
//     pool to be clean (default 10m);
//   - BLOODRAVEN_RESTART_BENCH_OUT: a file to write the table to as well.
//
// The data set is one table of about 4 KB rows, three to a 16 KiB page,
// filling 85% of the pool. Each case starts from a pool dirtied by
// updating one row in three, about one row per page, until the dirty
// pages stop growing, which the redo capacity bounds:
//
//	a     plain shutdown: docker stop -t 3600, then start
//	b     the planned pre-flush (preflushSite, production settings, the
//	      budget raised to 30 minutes to see the whole curve), then shutdown
//	b120  the same with the production budget
//	c     a preStop-style flush: fenced, innodb_max_dirty_pages_pct=0 with
//	      no I/O capacity boost, wait until clean, then shutdown
//	d     a short grace: docker stop -t 5 (SIGKILL), then crash recovery,
//	      with log_error_verbosity=3 to read MY-012551/MY-012552 and the
//	      recovery's timing from the error log
//
// e, the shutdown flush rate against the pre-flush's, is in the table's
// pages/s column.
func TestRestartCostBenchmarkNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_RESTART_BENCH") != "1" {
		t.Skip("opt-in restart cost benchmark (BLOODRAVEN_RESTART_BENCH=1, docker; run it under the heavy-work lock)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	pool := restartBenchEnv("BLOODRAVEN_RESTART_BENCH_POOL", "8G")
	poolBytes, err := restartBenchSize(pool)
	if err != nil {
		t.Fatalf("BLOODRAVEN_RESTART_BENCH_POOL: %v", err)
	}
	redos := strings.Split(restartBenchEnv("BLOODRAVEN_RESTART_BENCH_REDO", "100M,4G"), ",")
	for _, r := range redos {
		if _, err := restartBenchSize(r); err != nil {
			t.Fatalf("BLOODRAVEN_RESTART_BENCH_REDO: %v", err)
		}
	}
	image := restartBenchEnv("BLOODRAVEN_RESTART_BENCH_IMAGE", defaultMySQLImage)
	cases := strings.Split(restartBenchEnv("BLOODRAVEN_RESTART_BENCH_CASES", "a,b,b120,c,d"), ",")
	prestopCap, err := time.ParseDuration(restartBenchEnv("BLOODRAVEN_RESTART_BENCH_PRESTOP_CAP", "10m"))
	if err != nil {
		t.Fatalf("BLOODRAVEN_RESTART_BENCH_PRESTOP_CAP: %v", err)
	}
	restartBenchLogHost(t, docker)

	volume := fmt.Sprintf("bloodraven-restart-bench-%d", time.Now().UnixNano())
	if out, err := exec.Command(docker, "volume", "create", volume).CombinedOutput(); err != nil {
		t.Fatalf("docker volume create: %v\n%s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(docker, "volume", "rm", "-f", volume).Run() })

	var rows []restartBenchRow
	defer func() { restartBenchReport(t, pool, rows) }()
	for i, redo := range redos {
		name := fmt.Sprintf("%s-redo-%s", volume, strings.ToLower(redo))
		s := startRestartCostServer(t, docker, image, name,
			[]string{fmt.Sprintf("--memory=%d", poolBytes+4<<30), "-v", volume + ":/var/lib/mysql"},
			"--innodb-buffer-pool-size="+pool, "--innodb-redo-log-capacity="+redo, "--disable-log-bin")
		s.waitUp(t, 30*time.Minute)
		b := &restartBench{s: s, redo: redo, poolBytes: poolBytes}
		if i == 0 {
			b.fill(t)
		}
		b.settle(t)
		s.exec(t, "ANALYZE TABLE rc.t")
		_, ioMax := s.dirtyPageVars(t)
		t.Logf("redo %s: settings %+v, innodb_io_capacity_max=%d, innodb_redo_log_capacity=%s, data %s MiB", redo,
			b.defaults, ioMax,
			s.query(t, "SELECT @@global.innodb_redo_log_capacity"),
			s.query(t, "SELECT ROUND((DATA_LENGTH + INDEX_LENGTH) / 1048576) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'rc' AND TABLE_NAME = 't'"))
		for _, c := range cases {
			row := b.run(t, strings.TrimSpace(c), prestopCap)
			t.Logf("%+v", row)
			rows = append(rows, row)
		}
		// The next configuration's container takes over the datadir.
		s.dockerRun(t, "stop", "-t", "3600", s.name)
		s.closeClients()
		s.dockerRun(t, "rm", "-f", s.name)
	}
}

// restartBenchRow is one measured case.
type restartBenchRow struct {
	Redo string
	Case string
	// DirtyBytes is the dirty size the dirtying reached, which the case
	// started from.
	DirtyBytes uint64
	// Before is the pre-flush (b) or the preStop-style wait (c).
	Before          time.Duration
	PreflushOutcome string
	PreflushRate    float64
	// AtSIGTERM is the dirty size when the container got SIGTERM.
	AtSIGTERM    uint64
	Shutdown     time.Duration
	ShutdownRate float64 // dirty pages at SIGTERM per second of shutdown
	ExitCode     int
	Listening    time.Duration // start to accepting connections
	Ready        time.Duration // start to SELECT 1
	Note         string
}

type restartBench struct {
	s         *restartCostServer
	redo      string
	poolBytes uint64
	// defaults are the server's own settings, read before the benchmark
	// changes any: what settle puts back.
	defaults restartCostSettings
}

const (
	restartBenchRowBytes = 4000
	restartBenchChunk    = 50000
)

// fill creates rc.t and fills it to about 85% of the pool by doubling it
// with INSERT ... SELECT, at most restartBenchChunk rows a statement. The
// redo capacity is raised to at least 4G while it fills, so the fill is
// not throttled by checkpoints, and set back after.
func (b *restartBench) fill(t *testing.T) {
	t.Helper()
	s := b.s
	start := time.Now()
	s.exec(t, fmt.Sprintf("SET GLOBAL innodb_redo_log_capacity = %d", max(b.redoBytes(t), 4<<30)))
	s.exec(t, "CREATE DATABASE rc")
	s.exec(t, "CREATE TABLE rc.t (id BIGINT AUTO_INCREMENT PRIMARY KEY, c INT NOT NULL DEFAULT 0, pad VARBINARY(4000) NOT NULL)")
	s.exec(t, fmt.Sprintf("INSERT INTO rc.t (pad) VALUES (REPEAT('x', %d))", restartBenchRowBytes))
	// Three rows to a 16 KiB page.
	target := int64(float64(b.poolBytes) * 0.85 / (16384.0 / 3))
	have := int64(1)
	for have < target {
		maxID, err := strconv.ParseInt(s.query(t, "SELECT MAX(id) FROM rc.t"), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		for lo := int64(1); lo <= maxID && have < target; lo += restartBenchChunk {
			res, err := s.db.ExecContext(context.Background(),
				"INSERT INTO rc.t (c, pad) SELECT c, pad FROM rc.t WHERE id BETWEEN ? AND ? LIMIT ?",
				lo, min(lo+restartBenchChunk-1, maxID), target-have)
			if err != nil {
				t.Fatalf("fill: %v", err)
			}
			n, _ := res.RowsAffected()
			have += n
		}
	}
	s.exec(t, fmt.Sprintf("SET GLOBAL innodb_redo_log_capacity = %d", b.redoBytes(t)))
	t.Logf("filled %d rows in %s", have, time.Since(start).Round(time.Second))
}

func (b *restartBench) redoBytes(t *testing.T) uint64 {
	t.Helper()
	n, err := restartBenchSize(b.redo)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// settle flushes the pool (innodb_max_dirty_pages_pct=0 with the I/O
// capacity raised to its maximum), puts the defaults back and reads the
// whole table into the pool.
func (b *restartBench) settle(t *testing.T) {
	t.Helper()
	s := b.s
	start := time.Now()
	b.defaults, _ = s.dirtyPageVars(t)
	s.exec(t, "SET GLOBAL innodb_max_dirty_pages_pct_lwm = 0")
	s.exec(t, "SET GLOBAL innodb_max_dirty_pages_pct = 0")
	s.exec(t, "SET GLOBAL innodb_io_capacity = @@global.innodb_io_capacity_max")
	b.waitDirtyAtMost(t, 16<<20, time.Hour)
	b.restoreDefaults(t)
	s.query(t, "SELECT COUNT(*) FROM rc.t")
	st := s.flushStatus(t)
	t.Logf("settled and warmed in %s (%d of %d pages dirty)", time.Since(start).Round(time.Second), st.DirtyPages, st.TotalPages)
}

func (b *restartBench) restoreDefaults(t *testing.T) {
	t.Helper()
	b.s.exec(t, fmt.Sprintf("SET GLOBAL innodb_max_dirty_pages_pct = %s", strconv.FormatFloat(b.defaults.Pct, 'f', -1, 64)))
	b.s.exec(t, fmt.Sprintf("SET GLOBAL innodb_max_dirty_pages_pct_lwm = %s", strconv.FormatFloat(b.defaults.Lwm, 'f', -1, 64)))
	b.s.exec(t, fmt.Sprintf("SET GLOBAL innodb_io_capacity = %d", b.defaults.IOCapacity))
}

// waitDirtyAtMost waits until the pool holds at most limit dirty bytes, or
// bound passes; it returns how long it waited and whether it got there.
func (b *restartBench) waitDirtyAtMost(t *testing.T, limit uint64, bound time.Duration) (time.Duration, bool) {
	t.Helper()
	start := time.Now()
	for {
		if b.s.flushStatus(t).DirtyBytes <= limit {
			return time.Since(start), true
		}
		if time.Since(start) >= bound {
			return time.Since(start), false
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// dirty updates one row in three, about one row a page, in chunks of
// restartBenchChunk ids, pass after pass, until a whole pass no longer
// grows the dirty size by 2% (the redo capacity's checkpoints flush as
// fast as it dirties) or after three passes. It returns the dirty size.
func (b *restartBench) dirty(t *testing.T) uint64 {
	t.Helper()
	s := b.s
	maxID, err := strconv.ParseInt(s.query(t, "SELECT MAX(id) FROM rc.t"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var last uint64
	for pass := 1; pass <= 3; pass++ {
		for lo := int64(1); lo <= maxID; lo += restartBenchChunk {
			if _, err := s.db.ExecContext(context.Background(),
				"UPDATE rc.t SET c = c + 1 WHERE id BETWEEN ? AND ? AND id % 3 = 0", lo, lo+restartBenchChunk-1); err != nil {
				t.Fatalf("dirty: %v", err)
			}
		}
		cur := s.flushStatus(t).DirtyBytes
		t.Logf("dirty pass %d: %d MiB dirty after %s", pass, cur>>20, time.Since(start).Round(time.Second))
		if pass > 1 && float64(cur) < float64(last)*1.02 {
			return cur
		}
		last = cur
	}
	return last
}

// stopAndStart stops the container with grace seconds, then starts it
// again, and fills row's shutdown and start columns.
func (b *restartBench) stopAndStart(t *testing.T, row *restartBenchRow, grace int) {
	t.Helper()
	s := b.s
	st := s.flushStatus(t)
	row.AtSIGTERM = st.DirtyBytes
	// mysqld waits up to 2 seconds for client threads to end before it
	// closes them: the benchmark's own connections must not add that.
	s.closeClients()
	start := time.Now()
	s.dockerRun(t, "stop", "-t", strconv.Itoa(grace), s.name)
	row.Shutdown = time.Since(start)
	if secs := row.Shutdown.Seconds(); secs > 0 {
		row.ShutdownRate = float64(st.DirtyPages) / secs
	}
	row.ExitCode = s.exitCode(t)
	start = time.Now()
	s.dockerRun(t, "start", s.name)
	s.waitListening(t, 2*time.Hour)
	row.Listening = time.Since(start)
	s.waitUp(t, 2*time.Hour)
	row.Ready = time.Since(start)
	// The next case starts from a warm pool.
	s.query(t, "SELECT COUNT(*) FROM rc.t")
}

func (b *restartBench) run(t *testing.T, c string, prestopCap time.Duration) restartBenchRow {
	t.Helper()
	s := b.s
	row := restartBenchRow{Redo: b.redo, Case: c}
	row.DirtyBytes = b.dirty(t)
	switch c {
	case "a":
		b.stopAndStart(t, &row, 3600)
	case "b", "b120":
		s.fence(t, true)
		u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
		if c == "b" {
			u.preflushBudget = 30 * time.Minute
		}
		// The restore target of a site whose spec.mysqlConf sets none of
		// the three, as the operator derives it.
		fg := &v1beta1.MysqlFailoverGroup{Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{{Name: "bench"}}}}
		res := u.preflushSite(context.Background(), UpdateTarget{Name: "bench", Checker: s.checker,
			PreflushRestore: restartCostRestore(configuredDirtyPageSettings(fg, "bench"))})
		row.Before, row.PreflushOutcome, row.PreflushRate = res.Duration, res.Outcome, res.PagesPerSecond
		if res.RestoreErr != nil {
			t.Fatalf("pre-flush restore: %v", res.RestoreErr)
		}
		if res.Reason != "" {
			row.Note = res.Reason
		}
		b.stopAndStart(t, &row, 3600)
	case "c":
		s.fence(t, true)
		before := s.flushStatus(t)
		s.exec(t, "SET GLOBAL innodb_max_dirty_pages_pct_lwm = 0")
		s.exec(t, "SET GLOBAL innodb_max_dirty_pages_pct = 0")
		waited, clean := b.waitDirtyAtMost(t, defaultPreflushCleanBytes, prestopCap)
		after := s.flushStatus(t)
		row.Before = waited
		if secs := waited.Seconds(); secs > 0 {
			row.PreflushRate = float64(after.PagesFlushed-before.PagesFlushed) / secs
		}
		if !clean {
			row.Note = fmt.Sprintf("not clean after the %s cap", prestopCap)
		}
		b.stopAndStart(t, &row, 3600)
	case "d":
		s.exec(t, "SET PERSIST log_error_verbosity = 3")
		since := time.Now().UTC()
		b.stopAndStart(t, &row, 5)
		row.Note = b.recoveryEvidence(t, since)
		s.exec(t, "RESET PERSIST log_error_verbosity")
		s.exec(t, "SET GLOBAL log_error_verbosity = 2")
	default:
		t.Fatalf("unknown case %q", c)
	}
	s.fence(t, false)
	return row
}

// recoveryEvidence reads the error log written since: whether the start
// logged MY-012551/MY-012552 (Note rows, logged only at
// log_error_verbosity=3) and how long the start took from its first row to
// "ready for connections" (MY-010931).
func (b *restartBench) recoveryEvidence(t *testing.T, since time.Time) string {
	t.Helper()
	out, err := exec.Command(b.s.docker, "logs", "--since", since.Format(time.RFC3339Nano), b.s.name).CombinedOutput()
	if err != nil {
		return fmt.Sprintf("docker logs: %v", err)
	}
	var first, ready time.Time
	var codes []string
	for line := range strings.SplitSeq(string(out), "\n") {
		ts, rest, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			continue
		}
		if strings.Contains(rest, "[MY-010116]") && first.IsZero() {
			first = at
		}
		for _, code := range []string{"MY-012551", "MY-012552"} {
			if strings.Contains(rest, "["+code+"]") && !slices.Contains(codes, code) {
				codes = append(codes, code)
				t.Logf("error log: %s", line)
			}
		}
		if strings.Contains(rest, "[MY-010931]") && !first.IsZero() {
			ready = at
		}
	}
	note := "recovery rows: " + strings.Join(codes, ",")
	if len(codes) == 0 {
		note = "no MY-012551/MY-012552 in the log"
	}
	if !first.IsZero() && !ready.IsZero() {
		note += fmt.Sprintf("; log start to ready %s", ready.Sub(first).Round(time.Millisecond))
	}
	return note
}

func restartBenchReport(t *testing.T, pool string, rows []restartBenchRow) {
	t.Helper()
	if len(rows) == 0 {
		return
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "innodb_buffer_pool_size=%s\n", pool)
	w := tabwriter.NewWriter(&sb, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "redo\tcase\tdirty MiB\tpre-flush/wait\toutcome\tpages/s\tat SIGTERM MiB\tshutdown\tshutdown pages/s\texit\tlistening\tSELECT 1\ttotal down+before\tnote")
	for _, r := range rows {
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s\t%s\t%d\t%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
			r.Redo, r.Case, r.DirtyBytes>>20, restartBenchDur(r.Before), r.PreflushOutcome, restartBenchRate(r.PreflushRate),
			r.AtSIGTERM>>20, restartBenchDur(r.Shutdown), restartBenchRate(r.ShutdownRate), r.ExitCode,
			restartBenchDur(r.Listening), restartBenchDur(r.Ready), restartBenchDur(r.Before+r.Shutdown), r.Note)
	}
	_ = w.Flush()
	t.Logf("restart cost benchmark:\n%s", sb.String())
	if path := os.Getenv("BLOODRAVEN_RESTART_BENCH_OUT"); path != "" {
		if err := os.WriteFile(path, []byte(sb.String()), 0o644); err != nil {
			t.Errorf("write %s: %v", path, err)
		}
	}
}

func restartBenchDur(d time.Duration) string {
	if d == 0 {
		return "-"
	}
	return d.Round(100 * time.Millisecond).String()
}

func restartBenchRate(r float64) string {
	if r == 0 || math.IsNaN(r) {
		return "-"
	}
	return strconv.FormatFloat(r, 'f', 0, 64)
}

// restartBenchLogHost logs what the numbers depend on: the CPU, the memory
// and the disk under docker's data root.
func restartBenchLogHost(t *testing.T, docker string) {
	t.Helper()
	run := func(name string, args ...string) string {
		out, err := exec.Command(name, args...).CombinedOutput()
		if err != nil {
			return fmt.Sprintf("(%s: %v)", name, err)
		}
		return strings.TrimSpace(string(out))
	}
	model := ""
	if raw, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for line := range strings.SplitSeq(string(raw), "\n") {
			if k, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(k) == "model name" {
				model = strings.TrimSpace(v)
				break
			}
		}
	}
	root := run(docker, "info", "--format", "{{.DockerRootDir}}")
	t.Logf("host: %s cores (%s)\n%s\ndocker root %s:\n%s\n%s\nload: %s",
		run("nproc"), model, run("free", "-g"), root, run("df", "-h", root),
		run("lsblk", "-d", "-o", "NAME,ROTA,SIZE,MODEL"), run("cat", "/proc/loadavg"))
}

func restartBenchEnv(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

// restartBenchSize parses a size as mysqld does: a number with an optional
// K, M or G suffix, powers of 1024.
func restartBenchSize(v string) (uint64, error) {
	v = strings.TrimSpace(v)
	mult := uint64(1)
	if v != "" {
		switch strings.ToUpper(v[len(v)-1:]) {
		case "K":
			mult = 1 << 10
		case "M":
			mult = 1 << 20
		case "G":
			mult = 1 << 30
		}
		if mult != 1 {
			v = v[:len(v)-1]
		}
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("size %q: want a number with an optional K, M or G suffix", v)
	}
	return n * mult, nil
}
