package pitrreplay

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar/binlogtest"
)

// answers is a server that answers every query with the same rows, and then
// err.
type answers struct {
	rows [][]driver.Value
	err  error
	fail error // instead of the rows
	// respond answers instead of all of them.
	respond func(ctx context.Context, query string) (columns []string, rows [][]driver.Value, err error)
}

func (a *answers) Connect(context.Context) (driver.Conn, error) { return a, nil }
func (a *answers) Driver() driver.Driver                        { return nil }
func (a *answers) Prepare(string) (driver.Stmt, error)          { return nil, errors.New("not used") }
func (a *answers) Close() error                                 { return nil }
func (a *answers) Begin() (driver.Tx, error)                    { return nil, errors.New("not used") }
func (a *answers) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if a.respond != nil {
		columns, rows, err := a.respond(ctx, query)
		if err != nil {
			return nil, err
		}
		return &answerRows{&answers{rows: rows}, columns, 0}, nil
	}
	if a.fail != nil {
		return nil, a.fail
	}
	return &answerRows{a, []string{"a", "b", "c"}, 0}, nil
}

type answerRows struct {
	*answers
	columns []string
	next    int
}

func (r *answerRows) Columns() []string { return r.columns }
func (r *answerRows) Next(into []driver.Value) error {
	if r.next < len(r.rows) {
		copy(into, r.rows[r.next])
		r.next++
		return nil
	}
	if r.err != nil {
		return r.err
	}
	return io.EOF
}

func TestOtherEngines(t *testing.T) {
	broken := errors.New("broken")
	row := []driver.Value{"app", "flat", "MyISAM"}
	for name, c := range map[string]struct {
		server answers
		want   []tableEngine
		err    string
	}{
		"none":              {answers{}, nil, ""},
		"some":              {answers{rows: [][]driver.Value{row, {"app", "odd", ""}}}, []tableEngine{{"app", "flat", "MyISAM"}, {"app", "odd", ""}}, ""},
		"query fails":       {answers{fail: broken}, nil, "broken"},
		"fails in the rows": {answers{rows: [][]driver.Value{row}, err: broken}, nil, "broken"},
		"NULL":              {answers{rows: [][]driver.Value{{"app", "flat", nil}}}, nil, "converting NULL"},
	} {
		t.Run(name, func(t *testing.T) {
			db := sql.OpenDB(&c.server)
			defer db.Close()
			conn, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			got, err := (&target{conn: conn}).otherEngines(context.Background())
			if (err == nil) != (c.err == "") || err != nil && !strings.Contains(err.Error(), c.err) || !slices.Equal(got, c.want) {
				t.Fatalf("%v, %v; want %v, %q", got, err, c.want, c.err)
			}
		})
	}
}

// scripted is a replay of the transactions A:1-10 whose target gives these
// answers.
func scripted(t *testing.T, ctx context.Context, respond func(ctx context.Context, query string) ([]string, [][]driver.Value, error)) (*replay, *logLines) {
	t.Helper()
	db := sql.OpenDB(&answers{respond: respond})
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	log := &logLines{}
	s := testSource(scanned(t, "", binlogtest.File{ServerID: 101, Txns: rowTxns(sidA, 1, 10, 101, 10)}.MustBytes()), 16<<20)
	// Nothing listens there, so a lost connection stays lost.
	target := newTarget("127.0.0.1", 1, "", "", "", nil)
	target.db, target.conn = db, conn
	return &replay{Options: Options{Base: s.base, Logf: log.logf}, ctx: ctx, target: target, source: s, plan: s.plan, want: s.base.Union(s.plan.gtids)}, log
}

func statusRow(executed string) ([]string, [][]driver.Value, error) {
	row := map[string]string{"Replica_IO_Running": "Yes", "Replica_SQL_Running": "Yes", "Source_Log_File": "", "Relay_Log_Space": "0", "Read_Source_Log_Pos": "4",
		"Executed_Gtid_Set": executed, "Retrieved_Gtid_Set": "", "Last_IO_Errno": "0", "Last_IO_Error": "", "Last_SQL_Errno": "0", "Last_SQL_Error": ""}
	var columns []string
	var values []driver.Value
	for k, v := range row {
		columns, values = append(columns, k), append(values, v)
	}
	return columns, [][]driver.Value{values}, nil
}

// TestWatchReportsAStandstill: once each time, and it goes on.
func TestWatchReportsAStandstill(t *testing.T) {
	was := stalledAfter
	stalledAfter = 300 * time.Millisecond
	defer func() { stalledAfter = was }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var executed atomic.Int64
	executed.Store(1)
	r, log := scripted(t, ctx, func(_ context.Context, query string) ([]string, [][]driver.Value, error) {
		switch {
		case strings.HasPrefix(query, "SHOW REPLICA STATUS"):
			return statusRow(fmt.Sprintf("cccccccc-0000-0000-0000-000000000003:1-9,%s:1-%d", sidA, executed.Load()))
		case strings.Contains(query, "replication_applier_status_by_worker"):
			return []string{"w"}, [][]driver.Value{{"1 x:2 (altering table)"}}, nil
		}
		return []string{"v"}, [][]driver.Value{{"0"}}, nil
	})
	defer r.outlast()()
	result := make(chan error, 1)
	go func() { result <- r.watch() }()
	warnings := func() int { return strings.Count(log.String(), "BLOODRAVEN_PITR_PARALLEL_STALLED") }
	waitFor(t, "the warning", func() bool { return warnings() == 1 })
	time.Sleep(3 * stalledAfter)
	if warnings() != 1 || !strings.Contains(log.String(), "executed=1 of 10") || !strings.Contains(log.String(), "1 x:2 (altering table)") {
		t.Errorf("log:\n%s", log)
	}
	executed.Store(2)
	waitFor(t, "a second standstill", func() bool { return warnings() == 2 })
	cancel()
	if err := <-result; !errors.Is(err, errStopped) {
		t.Fatal(err)
	}
}

// TestStopBoundsWhatIsUnderWay: a server that has stopped to answer. The time
// counts from the signal, and what is on the server is unknown.
func TestStopBoundsWhatIsUnderWay(t *testing.T) {
	timeout, read := stopTimeout, stopRead
	stopTimeout, stopRead = 1500*time.Millisecond, 500*time.Millisecond
	defer func() { stopTimeout, stopRead = timeout, read }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	asked := make(chan struct{}, 100)
	r, _ := scripted(t, ctx, func(ctx context.Context, _ string) ([]string, [][]driver.Value, error) {
		asked <- struct{}{}
		<-ctx.Done()
		return nil, nil, ctx.Err()
	})
	defer r.outlast()()
	result := make(chan error, 1)
	go func() { result <- r.watch() }()
	<-asked
	cancel()
	began := time.Now()
	var err error
	select {
	case err = <-result:
	case <-time.After(10 * time.Second):
		t.Fatal("the reading was not cut off")
	}
	if took := time.Since(began); !errors.Is(err, errStopped) || took < stopRead || took > stopTimeout {
		t.Errorf("after %s: %v", took, err)
	}
	outcome, err := r.fail(err)
	if took := time.Since(began); outcome != Unknown || !errors.Is(err, errStopped) || took > stopTimeout+time.Second {
		t.Errorf("after %s: %d, %v", took, outcome, err)
	}
}

// TestBinlogFilters: replica_preserve_commit_order does not hold on a server
// with filters of its own binlog.
func TestBinlogFilters(t *testing.T) {
	columns := []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}
	for name, c := range map[string]struct {
		columns []string
		rows    [][]driver.Value
		err     error
		want    string
	}{
		"none":       {columns, [][]driver.Value{{"b.1", "4", "", "", ""}}, nil, ""},
		"do":         {columns, [][]driver.Value{{"b.1", "4", "app", "", ""}}, nil, "binlog-do-db"},
		"ignore":     {columns, [][]driver.Value{{"b.1", "4", "", "tmp,log", ""}}, nil, "binlog-do-db"},
		"no binlog":  {columns, nil, nil, "not readable"},
		"no columns": {[]string{"File", "Position"}, [][]driver.Value{{"b.1", "4"}}, nil, "not readable"},
		"refused":    {columns, nil, errors.New("Access denied; you need (at least one of) the REPLICATION CLIENT"), "REPLICATION CLIENT"},
	} {
		r, _ := scripted(t, context.Background(), func(context.Context, string) ([]string, [][]driver.Value, error) {
			return c.columns, c.rows, c.err
		})
		if err := r.target.checkBinlogFilters(context.Background()); (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestExamineParallelType: 8.4 still has replica_parallel_type, and DATABASE
// there lets transactions overtake what they depend on. 9.7 has no such row.
func TestExamineParallelType(t *testing.T) {
	for wrong, want := range map[string]string{"0": "", "1": "replica_parallel_type is not LOGICAL_CLOCK"} {
		r, _ := scripted(t, context.Background(), func(_ context.Context, query string) ([]string, [][]driver.Value, error) {
			for _, q := range requirements {
				if query == "SELECT @@GLOBAL."+q.variable {
					return []string{"v"}, [][]driver.Value{{q.want}}, nil
				}
			}
			if strings.HasPrefix(query, "SHOW REPLICA STATUS") {
				return []string{"Channel_Name"}, nil, nil
			}
			if query == "SHOW BINARY LOG STATUS" {
				return []string{"File", "Binlog_Do_DB", "Binlog_Ignore_DB"}, [][]driver.Value{{"b.1", "", ""}}, nil
			}
			if !strings.Contains(query, "VARIABLE_NAME='replica_parallel_type' AND VARIABLE_VALUE<>'LOGICAL_CLOCK'") {
				return nil, nil, fmt.Errorf("unexpected: %s", query)
			}
			return strings.Split("abcdefghi", ""), [][]driver.Value{{"102", "8.4.0", "8", "1073741824", "60", "0", "0", "104857600", wrong}}, nil
		})
		f, err := r.target.examine(context.Background(), false)
		if (err == nil) != (want == "") || err != nil && !strings.Contains(err.Error(), want) {
			t.Errorf("%s rows: %v", wrong, err)
		}
		if err == nil && f.relayFile != 104857600 {
			t.Errorf("relay log files of %d bytes", f.relayFile)
		}
	}
}
