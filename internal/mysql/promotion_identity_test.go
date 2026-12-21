package mysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The statements promotion_identity.go sends, copied: the tests pin the
// exact text, so a change to it is a deliberate edit here too.
const (
	pidServerTime  = "CAST(UNIX_TIMESTAMP() AS SIGNED) * 1000000 + MICROSECOND(NOW(6))"
	pidSnapshotSQL = "SELECT @@server_uuid, @@global.gtid_executed, CONNECTION_ID(), @@hostname, " + pidServerTime + ", " +
		"(SELECT CAST(UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS UNSIGNED) AS SIGNED) " +
		"FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime')"
	pidSnapshotFallbackSQL = "SELECT @@server_uuid, @@global.gtid_executed, CONNECTION_ID(), @@hostname, " + pidServerTime
	pidIdentitySQL         = "SELECT @@server_uuid, @@hostname, CONNECTION_ID(), " + pidServerTime + ", " +
		"(SELECT CAST(UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS UNSIGNED) AS SIGNED) " +
		"FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime')"
	pidIdentityFallbackSQL = "SELECT @@server_uuid, @@hostname, CONNECTION_ID(), " + pidServerTime
	pidListedSQL           = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?"
)

// pidResult is one scripted answer: an error, or rows (an Exec ignores
// them).
type pidResult struct {
	cols []string
	rows [][]driver.Value
	err  error
}

// pidCall is one statement a pidConn received.
type pidCall struct {
	conn  int
	query string
	args  []any
}

// pidConnector is a scripted database/sql driver.Connector. Its
// connections are numbered from 1 in dial order; every statement goes to
// handle with the connection's number, and the connector records the
// statements, the dials and the closes.
type pidConnector struct {
	mu     sync.Mutex
	handle func(conn int, query string, args []any) pidResult
	calls  []pidCall
	opened int
	closed []int
}

func (c *pidConnector) Connect(context.Context) (driver.Conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opened++
	return &pidConn{c: c, id: c.opened}, nil
}

func (c *pidConnector) Driver() driver.Driver { return pidDriver{} }

func (c *pidConnector) queries() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.calls))
	for _, call := range c.calls {
		out = append(out, call.query)
	}
	return out
}

func (c *pidConnector) snapshotCalls() []pidCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]pidCall(nil), c.calls...)
}

func (c *pidConnector) dialsAndCloses() (int, []int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opened, append([]int(nil), c.closed...)
}

type pidDriver struct{}

func (pidDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use the connector") }

type pidConn struct {
	c  *pidConnector
	id int
}

func (p *pidConn) Prepare(q string) (driver.Stmt, error) {
	return nil, fmt.Errorf("unexpected Prepare %q", q)
}

func (p *pidConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected Begin") }

func (p *pidConn) Close() error {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	p.c.closed = append(p.c.closed, p.id)
	return nil
}

func (p *pidConn) run(q string, args []driver.NamedValue) pidResult {
	vals := make([]any, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	p.c.mu.Lock()
	p.c.calls = append(p.c.calls, pidCall{conn: p.id, query: q, args: vals})
	h := p.c.handle
	p.c.mu.Unlock()
	if h == nil {
		return pidResult{err: fmt.Errorf("unscripted statement %q", q)}
	}
	return h(p.id, q, vals)
}

func (p *pidConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	r := p.run(q, args)
	if r.err != nil {
		return nil, r.err
	}
	return driver.RowsAffected(0), nil
}

func (p *pidConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	r := p.run(q, args)
	if r.err != nil {
		return nil, r.err
	}
	return &pidRows{cols: r.cols, rows: r.rows}, nil
}

type pidRows struct {
	cols []string
	rows [][]driver.Value
	i    int
}

func (r *pidRows) Columns() []string { return r.cols }
func (r *pidRows) Close() error      { return nil }
func (r *pidRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

// pidScript answers each statement by its exact text; any other statement
// fails, so a changed statement fails the test.
func pidScript(m map[string]pidResult) func(int, string, []any) pidResult {
	return func(_ int, q string, _ []any) pidResult {
		if r, ok := m[q]; ok {
			return r
		}
		return pidResult{err: fmt.Errorf("unscripted statement %q", q)}
	}
}

func pidRow(vals ...driver.Value) pidResult {
	cols := make([]string, len(vals))
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d", i)
	}
	return pidResult{cols: cols, rows: [][]driver.Value{vals}}
}

func pidMySQLErr(n uint16) error {
	return &mysqldriver.MySQLError{Number: n, Message: fmt.Sprintf("scripted error %d", n)}
}

// newPIDChecker returns a production checker over a pidConnector.
func newPIDChecker(t *testing.T, handle func(int, string, []any) pidResult) (*pidConnector, mysql.Checker) {
	t.Helper()
	conn := &pidConnector{handle: handle}
	c := mysql.NewCheckerFromPools(sql.OpenDB(conn), sql.OpenDB(conn), conn)
	t.Cleanup(func() { _ = c.Close() })
	return conn, c
}

func pidPin(t *testing.T, c mysql.Checker) mysql.Session {
	t.Helper()
	s, err := c.PinSession(context.Background())
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	return s
}

// performance_schema-unavailable codes the reads fall back on
// (performanceSchemaUnavailable in app_session_drain.go).
var pidPerfSchemaCodes = []uint16{1142, 1146, 1109, 1049, 1044, 1683, 1227}

func TestReadPromotionSnapshot(t *testing.T) {
	full := pidRow(" uuid-a\n", " uuid-a:1-5,\nuuid-b:1-3 \n", int64(42), " host-a\n", int64(1_700_000_123_456_789), int64(1_700_000_000))
	fallback := pidRow(" uuid-a\n", " uuid-a:1-5 ", int64(42), " host-a ", int64(1_700_000_123_000_001))
	type tc struct {
		name    string
		script  map[string]pidResult
		want    mysql.GTIDSnapshot
		wantErr bool
		errNum  uint16
		queries []string
	}
	cases := []tc{
		{
			name:   "one statement",
			script: map[string]pidResult{pidSnapshotSQL: full},
			want: mysql.GTIDSnapshot{ServerUUID: "uuid-a", GtidExecuted: "uuid-a:1-5,\nuuid-b:1-3", ConnectionID: 42, Hostname: "host-a",
				BootTime: 1_700_000_000, ServerTimeMicros: 1_700_000_123_456_789},
			queries: []string{pidSnapshotSQL},
		},
		{
			name:    "boot time NULL",
			script:  map[string]pidResult{pidSnapshotSQL: pidRow("uuid-a", "", int64(7), "host-a", int64(5), nil)},
			want:    mysql.GTIDSnapshot{ServerUUID: "uuid-a", ConnectionID: 7, Hostname: "host-a", ServerTimeMicros: 5},
			queries: []string{pidSnapshotSQL},
		},
		{
			name:    "boot time not positive",
			script:  map[string]pidResult{pidSnapshotSQL: pidRow("uuid-a", "", int64(7), "host-a", int64(5), int64(-3))},
			want:    mysql.GTIDSnapshot{ServerUUID: "uuid-a", ConnectionID: 7, Hostname: "host-a", ServerTimeMicros: 5},
			queries: []string{pidSnapshotSQL},
		},
		{
			name:    "other MySQL error is returned",
			script:  map[string]pidResult{pidSnapshotSQL: {err: pidMySQLErr(1317)}, pidSnapshotFallbackSQL: fallback},
			wantErr: true,
			errNum:  1317,
			queries: []string{pidSnapshotSQL},
		},
		{
			name:    "driver error is returned",
			script:  map[string]pidResult{pidSnapshotSQL: {err: errors.New("connection refused")}, pidSnapshotFallbackSQL: fallback},
			wantErr: true,
			queries: []string{pidSnapshotSQL},
		},
		{
			name:    "fallback fails",
			script:  map[string]pidResult{pidSnapshotSQL: {err: pidMySQLErr(1142)}, pidSnapshotFallbackSQL: {err: pidMySQLErr(2013)}},
			wantErr: true,
			errNum:  2013,
			queries: []string{pidSnapshotSQL, pidSnapshotFallbackSQL},
		},
	}
	for _, n := range pidPerfSchemaCodes {
		cases = append(cases, tc{
			name:    fmt.Sprintf("falls back on %d", n),
			script:  map[string]pidResult{pidSnapshotSQL: {err: pidMySQLErr(n)}, pidSnapshotFallbackSQL: fallback},
			want:    mysql.GTIDSnapshot{ServerUUID: "uuid-a", GtidExecuted: "uuid-a:1-5", ConnectionID: 42, Hostname: "host-a", ServerTimeMicros: 1_700_000_123_000_001},
			queries: []string{pidSnapshotSQL, pidSnapshotFallbackSQL},
		})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, chk := newPIDChecker(t, pidScript(c.script))
			sess := pidPin(t, chk)
			defer sess.Close()
			r, ok := sess.(mysql.PromotionSnapshotReader)
			if !ok {
				t.Fatal("the pinned session does not implement PromotionSnapshotReader")
			}
			got, err := r.ReadPromotionSnapshot(context.Background())
			if c.wantErr {
				if err == nil {
					t.Fatalf("got %+v, want an error", got)
				}
				if c.errNum != 0 {
					var me *mysqldriver.MySQLError
					if !errors.As(err, &me) || me.Number != c.errNum {
						t.Fatalf("error %v does not wrap MySQL error %d", err, c.errNum)
					}
				}
				if got != (mysql.GTIDSnapshot{}) {
					t.Fatalf("snapshot on error = %+v, want zero", got)
				}
			} else {
				if err != nil {
					t.Fatalf("read: %v", err)
				}
				if got != c.want {
					t.Fatalf("snapshot = %+v, want %+v", got, c.want)
				}
			}
			if q := conn.queries(); !reflect.DeepEqual(q, c.queries) {
				t.Fatalf("statements = %q, want %q", q, c.queries)
			}
		})
	}
}

func TestReadSessionIdentity(t *testing.T) {
	full := pidRow(" uuid-a\n", " host-a ", int64(42), int64(1_700_000_123_456_789), int64(1_700_000_000))
	fallback := pidRow(" uuid-a ", "host-a\n", int64(42), int64(1_700_000_123_000_001))
	type tc struct {
		name    string
		script  map[string]pidResult
		want    mysql.SessionIdentity
		wantErr bool
		errNum  uint16
		queries []string
	}
	cases := []tc{
		{
			name:   "one statement",
			script: map[string]pidResult{pidIdentitySQL: full},
			want: mysql.SessionIdentity{ServerUUID: "uuid-a", Hostname: "host-a", ConnectionID: 42, BootTime: 1_700_000_000,
				ServerTimeMicros: 1_700_000_123_456_789},
			queries: []string{pidIdentitySQL},
		},
		{
			name:    "boot time NULL",
			script:  map[string]pidResult{pidIdentitySQL: pidRow("uuid-a", "host-a", int64(9), int64(5), nil)},
			want:    mysql.SessionIdentity{ServerUUID: "uuid-a", Hostname: "host-a", ConnectionID: 9, ServerTimeMicros: 5},
			queries: []string{pidIdentitySQL},
		},
		{
			name:    "other MySQL error is returned",
			script:  map[string]pidResult{pidIdentitySQL: {err: pidMySQLErr(1317)}, pidIdentityFallbackSQL: fallback},
			wantErr: true,
			errNum:  1317,
			queries: []string{pidIdentitySQL},
		},
		{
			name:    "driver error is returned",
			script:  map[string]pidResult{pidIdentitySQL: {err: errors.New("broken pipe")}, pidIdentityFallbackSQL: fallback},
			wantErr: true,
			queries: []string{pidIdentitySQL},
		},
		{
			name:    "fallback fails",
			script:  map[string]pidResult{pidIdentitySQL: {err: pidMySQLErr(1146)}, pidIdentityFallbackSQL: {err: pidMySQLErr(2006)}},
			wantErr: true,
			errNum:  2006,
			queries: []string{pidIdentitySQL, pidIdentityFallbackSQL},
		},
	}
	for _, n := range pidPerfSchemaCodes {
		cases = append(cases, tc{
			name:    fmt.Sprintf("falls back on %d", n),
			script:  map[string]pidResult{pidIdentitySQL: {err: pidMySQLErr(n)}, pidIdentityFallbackSQL: fallback},
			want:    mysql.SessionIdentity{ServerUUID: "uuid-a", Hostname: "host-a", ConnectionID: 42, ServerTimeMicros: 1_700_000_123_000_001},
			queries: []string{pidIdentitySQL, pidIdentityFallbackSQL},
		})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, chk := newPIDChecker(t, pidScript(c.script))
			sess := pidPin(t, chk)
			defer sess.Close()
			r, ok := sess.(mysql.SessionIdentityReader)
			if !ok {
				t.Fatal("the pinned session does not implement SessionIdentityReader")
			}
			got, err := r.ReadSessionIdentity(context.Background())
			if c.wantErr {
				if err == nil {
					t.Fatalf("got %+v, want an error", got)
				}
				if c.errNum != 0 {
					var me *mysqldriver.MySQLError
					if !errors.As(err, &me) || me.Number != c.errNum {
						t.Fatalf("error %v does not wrap MySQL error %d", err, c.errNum)
					}
				}
				if got != (mysql.SessionIdentity{}) {
					t.Fatalf("identity on error = %+v, want zero", got)
				}
			} else {
				if err != nil {
					t.Fatalf("read: %v", err)
				}
				if got != c.want {
					t.Fatalf("identity = %+v, want %+v", got, c.want)
				}
			}
			if q := conn.queries(); !reflect.DeepEqual(q, c.queries) {
				t.Fatalf("statements = %q, want %q", q, c.queries)
			}
		})
	}
}

// TestPromotionSnapshotAndIdentityShareTheSession proves both reads run on
// the pinned connection: the ids they report are the connection's.
func TestPromotionSnapshotAndIdentityShareTheSession(t *testing.T) {
	conn, chk := newPIDChecker(t, func(id int, q string, _ []any) pidResult {
		switch q {
		case pidSnapshotSQL:
			return pidRow("uuid-a", "uuid-a:1", int64(id), "host-a", int64(7), int64(100))
		case pidIdentitySQL:
			return pidRow("uuid-a", "host-a", int64(id), int64(7), int64(100))
		}
		return pidResult{err: fmt.Errorf("unscripted %q", q)}
	})
	other := pidPin(t, chk) // holds connection 1
	defer other.Close()
	sess := pidPin(t, chk)
	defer sess.Close()
	snap, err := sess.(mysql.PromotionSnapshotReader).ReadPromotionSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	id, err := sess.(mysql.SessionIdentityReader).ReadSessionIdentity(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if snap.ConnectionID != 2 || id.ConnectionID != 2 {
		t.Fatalf("snapshot id %d, identity id %d; want both on connection 2", snap.ConnectionID, id.ConnectionID)
	}
	for _, call := range conn.snapshotCalls() {
		if call.conn != 2 {
			t.Fatalf("statement %q ran on connection %d, want the pinned 2", call.query, call.conn)
		}
	}
}

func TestKillConnection(t *testing.T) {
	cases := []struct {
		name    string
		id      uint64
		result  error
		wantErr bool
		errNum  uint16
		sent    []string
	}{
		{name: "killed", id: 42, sent: []string{"KILL 42"}},
		{name: "already gone (ER_NO_SUCH_THREAD)", id: 42, result: pidMySQLErr(1094), sent: []string{"KILL 42"}},
		{name: "large id", id: 1<<63 - 1, sent: []string{"KILL 9223372036854775807"}},
		{name: "access denied", id: 42, result: pidMySQLErr(1095), wantErr: true, errNum: 1095, sent: []string{"KILL 42"}},
		{name: "privilege", id: 42, result: pidMySQLErr(1227), wantErr: true, errNum: 1227, sent: []string{"KILL 42"}},
		{name: "driver error", id: 42, result: errors.New("broken pipe"), wantErr: true, sent: []string{"KILL 42"}},
		{name: "no id", id: 0, wantErr: true},
	}
	for _, c := range cases {
		for _, via := range []string{"session", "checker"} {
			t.Run(c.name+"/"+via, func(t *testing.T) {
				conn, chk := newPIDChecker(t, func(_ int, _ string, _ []any) pidResult { return pidResult{err: c.result} })
				var k mysql.ConnectionKiller
				if via == "session" {
					sess := pidPin(t, chk)
					defer sess.Close()
					var ok bool
					if k, ok = sess.(mysql.ConnectionKiller); !ok {
						t.Fatal("the pinned session does not implement ConnectionKiller")
					}
				} else {
					var ok bool
					if k, ok = chk.(mysql.ConnectionKiller); !ok {
						t.Fatal("the checker does not implement ConnectionKiller")
					}
				}
				err := k.KillConnection(context.Background(), c.id)
				if c.wantErr != (err != nil) {
					t.Fatalf("KillConnection(%d) = %v, want error %v", c.id, err, c.wantErr)
				}
				if c.errNum != 0 {
					var me *mysqldriver.MySQLError
					if !errors.As(err, &me) || me.Number != c.errNum {
						t.Fatalf("error %v does not wrap MySQL error %d", err, c.errNum)
					}
				}
				if q := conn.queries(); !reflect.DeepEqual(q, c.sent) && (len(q) != 0 || len(c.sent) != 0) {
					t.Fatalf("statements = %q, want %q", q, c.sent)
				}
			})
		}
	}
}

func TestConnectionListed(t *testing.T) {
	cases := []struct {
		name    string
		result  pidResult
		want    bool
		wantErr bool
	}{
		{name: "listed", result: pidRow(int64(1)), want: true},
		{name: "not listed", result: pidRow(int64(0))},
		{name: "query fails", result: pidResult{err: pidMySQLErr(1142)}, wantErr: true},
	}
	for _, c := range cases {
		for _, via := range []string{"session", "checker"} {
			t.Run(c.name+"/"+via, func(t *testing.T) {
				conn, chk := newPIDChecker(t, pidScript(map[string]pidResult{pidListedSQL: c.result}))
				var l mysql.ConnectionLister
				if via == "session" {
					sess := pidPin(t, chk)
					defer sess.Close()
					var ok bool
					if l, ok = sess.(mysql.ConnectionLister); !ok {
						t.Fatal("the pinned session does not implement ConnectionLister")
					}
				} else {
					var ok bool
					if l, ok = chk.(mysql.ConnectionLister); !ok {
						t.Fatal("the checker does not implement ConnectionLister")
					}
				}
				got, err := l.ConnectionListed(context.Background(), 77)
				if c.wantErr != (err != nil) {
					t.Fatalf("ConnectionListed = %v, %v; want error %v", got, err, c.wantErr)
				}
				if got != c.want {
					t.Fatalf("ConnectionListed = %v, want %v", got, c.want)
				}
				calls := conn.snapshotCalls()
				if len(calls) != 1 || calls[0].query != pidListedSQL || !reflect.DeepEqual(calls[0].args, []any{int64(77)}) {
					t.Fatalf("statements = %+v, want one %q with id 77", calls, pidListedSQL)
				}
			})
		}
	}
}

// TestDiscardOnClose proves a discarded session's connection is closed,
// not pooled: the server ends its thread, so the session id the attempt
// marker records is never reused by a pooled read. A plain Close pools it.
func TestDiscardOnClose(t *testing.T) {
	idOf := func(t *testing.T, s mysql.Session) uint64 {
		t.Helper()
		id, err := s.(mysql.SessionIdentityReader).ReadSessionIdentity(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return id.ConnectionID
	}
	handle := func(id int, q string, _ []any) pidResult {
		if q == pidIdentitySQL {
			return pidRow("uuid-a", "host-a", int64(id), int64(7), int64(100))
		}
		return pidResult{err: fmt.Errorf("unscripted %q", q)}
	}

	t.Run("plain close pools the connection", func(t *testing.T) {
		conn, chk := newPIDChecker(t, handle)
		s1 := pidPin(t, chk)
		first := idOf(t, s1)
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}
		if _, closed := conn.dialsAndCloses(); len(closed) != 0 {
			t.Fatalf("plain Close closed driver connections %v", closed)
		}
		s2 := pidPin(t, chk)
		defer s2.Close()
		if second := idOf(t, s2); second != first {
			t.Fatalf("the next pin is on connection %d, want the pooled %d", second, first)
		}
		if opened, _ := conn.dialsAndCloses(); opened != 1 {
			t.Fatalf("dials = %d, want 1", opened)
		}
	})

	t.Run("discard closes the connection", func(t *testing.T) {
		conn, chk := newPIDChecker(t, handle)
		s1 := pidPin(t, chk)
		first := idOf(t, s1)
		d, ok := s1.(mysql.SessionDiscarder)
		if !ok {
			t.Fatal("the pinned session does not implement SessionDiscarder")
		}
		d.DiscardOnClose()
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}
		if _, closed := conn.dialsAndCloses(); !reflect.DeepEqual(closed, []int{int(first)}) {
			t.Fatalf("closed driver connections = %v, want [%d]", closed, first)
		}
		s2 := pidPin(t, chk)
		defer s2.Close()
		if second := idOf(t, s2); second == first {
			t.Fatalf("the next pin reused the discarded connection %d", first)
		}
		if opened, _ := conn.dialsAndCloses(); opened != 2 {
			t.Fatalf("dials = %d, want 2", opened)
		}
	})

	t.Run("discard before use", func(t *testing.T) {
		conn, chk := newPIDChecker(t, handle)
		s1 := pidPin(t, chk)
		s1.(mysql.SessionDiscarder).DiscardOnClose()
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}
		if opened, closed := conn.dialsAndCloses(); opened != 1 || len(closed) != 1 {
			t.Fatalf("dials %d, closes %v; want the one dialed connection closed", opened, closed)
		}
	})
}

func TestSameBoot(t *testing.T) {
	cases := []struct {
		a, b int64
		want bool
	}{
		{0, 0, false},
		{0, 100, false},
		{100, 0, false},
		{100, 100, true},
		{100, 101, true},
		{101, 100, true},
		{100, 102, true},
		{102, 100, true},
		{100, 103, false},
		{103, 100, false},
		{100, 5000, false},
	}
	for _, c := range cases {
		if got := mysql.SameBoot(c.a, c.b); got != c.want {
			t.Errorf("SameBoot(%d, %d) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// pidBareChecker has only the Checker interface's methods.
type pidBareChecker struct{ mysql.Checker }

func TestCheckerSessionPromotionIdentity(t *testing.T) {
	ctx := context.Background()

	t.Run("checker without the methods", func(t *testing.T) {
		s := mysql.CheckerSession(pidBareChecker{})
		if _, err := s.(mysql.PromotionSnapshotReader).ReadPromotionSnapshot(ctx); !errors.Is(err, mysql.ErrSessionUnsupported) {
			t.Errorf("ReadPromotionSnapshot = %v, want ErrSessionUnsupported", err)
		}
		if _, err := s.(mysql.SessionIdentityReader).ReadSessionIdentity(ctx); !errors.Is(err, mysql.ErrSessionUnsupported) {
			t.Errorf("ReadSessionIdentity = %v, want ErrSessionUnsupported", err)
		}
		if err := s.(mysql.ConnectionKiller).KillConnection(ctx, 42); !errors.Is(err, mysql.ErrSessionUnsupported) {
			t.Errorf("KillConnection = %v, want ErrSessionUnsupported", err)
		}
		if listed, err := s.(mysql.ConnectionLister).ConnectionListed(ctx, 42); !errors.Is(err, mysql.ErrSessionUnsupported) || listed {
			t.Errorf("ConnectionListed = %v, %v; want false, ErrSessionUnsupported", listed, err)
		}
		if _, ok := s.(mysql.SessionDiscarder); ok {
			t.Error("a CheckerSession pins nothing, so it should not offer DiscardOnClose")
		}
	})

	t.Run("production checker delegates kill and list", func(t *testing.T) {
		conn, chk := newPIDChecker(t, func(_ int, q string, _ []any) pidResult {
			switch q {
			case "KILL 42":
				return pidResult{}
			case pidListedSQL:
				return pidRow(int64(1))
			}
			return pidResult{err: fmt.Errorf("unscripted %q", q)}
		})
		s := mysql.CheckerSession(chk)
		if err := s.(mysql.ConnectionKiller).KillConnection(ctx, 42); err != nil {
			t.Fatalf("KillConnection: %v", err)
		}
		if listed, err := s.(mysql.ConnectionLister).ConnectionListed(ctx, 42); err != nil || !listed {
			t.Fatalf("ConnectionListed = %v, %v; want true", listed, err)
		}
		if q := conn.queries(); !reflect.DeepEqual(q, []string{"KILL 42", pidListedSQL}) {
			t.Fatalf("statements = %q", q)
		}
		// The checker reads no session identity of its own: only a pinned
		// session has one.
		if _, err := s.(mysql.PromotionSnapshotReader).ReadPromotionSnapshot(ctx); !errors.Is(err, mysql.ErrSessionUnsupported) {
			t.Errorf("ReadPromotionSnapshot = %v, want ErrSessionUnsupported", err)
		}
	})
}

// TestRaiseSuperReadOnly proves the pinned session's FenceSession raise
// bounds the session's lock wait to FenceLockWaitSeconds before it sends
// the SET, stops when the bound cannot be set, and leaves a connection
// whose session variables changed out of the pool.
func TestRaiseSuperReadOnly(t *testing.T) {
	const raise = "SET GLOBAL super_read_only = ON"
	bound := fmt.Sprintf("SET SESSION lock_wait_timeout = %d", mysql.FenceLockWaitSeconds)
	cases := []struct {
		name     string
		failOn   string
		wantErr  bool
		errNum   uint16
		wantSent []string
	}{
		{name: "bounded then raised", wantSent: []string{bound, raise}},
		{name: "bound fails: no raise", failOn: bound, wantErr: true, errNum: 1227, wantSent: []string{bound}},
		{name: "raise fails (lock wait timeout)", failOn: raise, wantErr: true, errNum: 1205, wantSent: []string{bound, raise}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			conn, chk := newPIDChecker(t, func(_ int, q string, _ []any) pidResult {
				if q == c.failOn {
					return pidResult{err: pidMySQLErr(c.errNum)}
				}
				return pidResult{}
			})
			sess := pidPin(t, chk)
			r, ok := sess.(mysql.FenceSession)
			if !ok {
				t.Fatal("the pinned session does not implement FenceSession")
			}
			err := r.RaiseSuperReadOnly(context.Background())
			if c.wantErr != (err != nil) {
				t.Fatalf("RaiseSuperReadOnly = %v, want error %v", err, c.wantErr)
			}
			if c.errNum != 0 {
				var me *mysqldriver.MySQLError
				if !errors.As(err, &me) || me.Number != c.errNum {
					t.Fatalf("error %v does not wrap MySQL error %d", err, c.errNum)
				}
			}
			calls := conn.snapshotCalls()
			if q := conn.queries(); !reflect.DeepEqual(q, c.wantSent) {
				t.Fatalf("statements = %q, want %q", q, c.wantSent)
			}
			for _, call := range calls {
				if call.conn != calls[0].conn {
					t.Fatalf("statements ran on connections %+v, want one", calls)
				}
			}
			// Discarded at Close, failed or not: the next pin dials anew.
			if err := sess.Close(); err != nil {
				t.Fatal(err)
			}
			if _, closed := conn.dialsAndCloses(); !reflect.DeepEqual(closed, []int{calls[0].conn}) {
				t.Fatalf("closed driver connections = %v, want [%d]", closed, calls[0].conn)
			}
			s2 := pidPin(t, chk)
			defer s2.Close()
			// Any statement shows which connection the next pin holds.
			if _, err := s2.(mysql.SessionIdentityReader).ReadSessionIdentity(context.Background()); err == nil {
				t.Fatal("an identity read of an empty answer succeeded")
			}
			if last := conn.snapshotCalls(); last[len(last)-1].conn == calls[0].conn {
				t.Fatalf("the next pin reused the raised session's connection %d", calls[0].conn)
			}
		})
	}
}

// TestGuardedClears pins the statements of the promotion's clears: each
// computes its value from the server's clock against the deadline when the
// server starts to run it, keeps the flag as it is past the deadline, and
// refuses to send anything without a deadline.
func TestGuardedClears(t *testing.T) {
	conn, chk := newPIDChecker(t, func(int, string, []any) pidResult { return pidResult{} })
	sess := pidPin(t, chk)
	defer sess.Close()
	g, ok := sess.(mysql.GuardedClearer)
	if !ok {
		t.Fatal("the pinned session does not implement GuardedClearer")
	}
	ctx := context.Background()
	if err := g.ClearSuperReadOnlyBefore(ctx, 1_700_000_002_000_000); err != nil {
		t.Fatal(err)
	}
	if err := g.ClearReadOnlyBefore(ctx, 1_700_000_002_000_000); err != nil {
		t.Fatal(err)
	}
	if err := g.ClearReadOnlyBefore(ctx, 0); err == nil {
		t.Fatal("a clear without a deadline was sent")
	}
	want := []string{
		"SET GLOBAL super_read_only = IF(" + pidServerTime + " < 1700000002000000, 0, @@global.super_read_only)",
		"SET GLOBAL read_only = IF(" + pidServerTime + " < 1700000002000000, 0, @@global.read_only)",
	}
	if q := conn.queries(); !reflect.DeepEqual(q, want) {
		t.Fatalf("statements = %q, want %q", q, want)
	}
}
