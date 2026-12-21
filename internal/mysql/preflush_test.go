package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// pfServer is the state the pre-flush statements read and change, served
// through a database/sql driver so connSession runs its real statements.
type pfServer struct {
	mu sync.Mutex

	uuid              string
	readOnly, superRO bool
	pct, lwm          float64
	ioCap, ioCapMax   uint64
	status            map[string]string
	fail              func(stmt string) error
	readBackOverride  *DirtyPageSettings
	log               []string
	openedConns       int
}

func newPFServer() *pfServer {
	return &pfServer{
		uuid: "11111111-1111-1111-1111-111111111111", readOnly: true, superRO: true,
		pct: 90, lwm: 10, ioCap: 10000, ioCapMax: 20000,
		status: map[string]string{
			"Innodb_buffer_pool_pages_dirty":   "4096",
			"Innodb_buffer_pool_bytes_dirty":   "67108864",
			"Innodb_buffer_pool_pages_flushed": "123456",
			"Innodb_buffer_pool_pages_total":   "65536",
		},
	}
}

func (s *pfServer) statements() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *pfServer) writes() []string {
	var out []string
	for _, st := range s.statements() {
		if strings.HasPrefix(st, "SET") {
			out = append(out, st)
		}
	}
	return out
}

// session pins one connection, as Checker.PinSession does.
func (s *pfServer) session(t *testing.T) *connSession {
	t.Helper()
	db := sql.OpenDB(pfConnector{s})
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	sess := &connSession{conn: conn}
	t.Cleanup(func() { sess.Close() })
	return sess
}

type pfConnector struct{ s *pfServer }

func (c pfConnector) Connect(context.Context) (driver.Conn, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.openedConns++
	return &pfConn{s: c.s}, nil
}
func (c pfConnector) Driver() driver.Driver { return pfDriver{} }

type pfDriver struct{}

func (pfDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use the connector") }

type pfConn struct{ s *pfServer }

func (c *pfConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unexpected Prepare") }
func (c *pfConn) Begin() (driver.Tx, error)           { return nil, errors.New("unexpected Begin") }
func (c *pfConn) Close() error                        { return nil }

func (c *pfConn) begin(ctx context.Context, stmt string) error {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.log = append(c.s.log, stmt)
	if c.s.fail != nil {
		if err := c.s.fail(stmt); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *pfConn) ExecContext(ctx context.Context, stmt string, _ []driver.NamedValue) (driver.Result, error) {
	if err := c.begin(ctx, stmt); err != nil {
		return nil, err
	}
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	name, value, ok := strings.Cut(strings.TrimPrefix(stmt, "SET GLOBAL "), " = ")
	if !ok || !strings.HasPrefix(stmt, "SET GLOBAL ") {
		return nil, fmt.Errorf("unexpected statement %q", stmt)
	}
	if strings.ContainsAny(value, "'\"") {
		return nil, fmt.Errorf("value of %q is not a numeric literal", stmt)
	}
	if value == "DEFAULT" {
		// The compiled-in defaults of mysql:9.7.
		value = map[string]string{"innodb_max_dirty_pages_pct": "90", "innodb_max_dirty_pages_pct_lwm": "10",
			"innodb_io_capacity": "10000"}[name]
	}
	switch name {
	case "innodb_max_dirty_pages_pct":
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, err
		}
		s.pct = v
	case "innodb_max_dirty_pages_pct_lwm":
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, err
		}
		// MySQL clamps it to the live innodb_max_dirty_pages_pct, with a
		// warning.
		s.lwm = min(v, s.pct)
	case "innodb_io_capacity":
		v, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return nil, err
		}
		// MySQL clamps it to the live innodb_io_capacity_max, with a
		// warning.
		s.ioCap = min(v, s.ioCapMax)
	default:
		return nil, fmt.Errorf("unexpected variable %q", name)
	}
	return driver.RowsAffected(0), nil
}

func (c *pfConn) QueryContext(ctx context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := c.begin(ctx, q); err != nil {
		return nil, err
	}
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	b := func(v bool) int64 {
		if v {
			return 1
		}
		return 0
	}
	switch q {
	case dirtyPageStateQuery:
		return &pfRows{cols: 7, rows: [][]driver.Value{{s.uuid, b(s.readOnly), b(s.superRO), s.pct, s.lwm, int64(s.ioCap), int64(s.ioCapMax)}}}, nil
	case dirtyPageSettingsQuery:
		got := DirtyPageSettings{MaxDirtyPagesPct: s.pct, MaxDirtyPagesPctLwm: s.lwm, IOCapacity: s.ioCap}
		if s.readBackOverride != nil {
			got = *s.readBackOverride
		}
		return &pfRows{cols: 4, rows: [][]driver.Value{{got.MaxDirtyPagesPct, got.MaxDirtyPagesPctLwm, int64(got.IOCapacity), int64(s.ioCapMax)}}}, nil
	case bufferPoolFlushStatusQuery:
		rows := &pfRows{cols: 2}
		for _, name := range []string{"Innodb_buffer_pool_pages_dirty", "Innodb_buffer_pool_bytes_dirty",
			"Innodb_buffer_pool_pages_flushed", "Innodb_buffer_pool_pages_total"} {
			if v, ok := s.status[name]; ok {
				rows.rows = append(rows.rows, []driver.Value{name, v})
			}
		}
		return rows, nil
	}
	return nil, fmt.Errorf("unexpected query %q", q)
}

type pfRows struct {
	cols int
	rows [][]driver.Value
}

func (r *pfRows) Columns() []string { return make([]string, r.cols) }
func (r *pfRows) Close() error      { return nil }
func (r *pfRows) Next(dst []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dst, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

func TestReadDirtyPageState(t *testing.T) {
	s := newPFServer()
	s.superRO = false
	st, err := s.session(t).ReadDirtyPageState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := DirtyPageState{ServerUUID: s.uuid, ReadOnly: true, SuperReadOnly: false,
		Settings: DirtyPageSettings{MaxDirtyPagesPct: 90, MaxDirtyPagesPctLwm: 10, IOCapacity: 10000}, IOCapacityMax: 20000}
	if st != want {
		t.Fatalf("state = %+v, want %+v", st, want)
	}
}

func TestReadBufferPoolFlushStatus(t *testing.T) {
	s := newPFServer()
	st, err := s.session(t).ReadBufferPoolFlushStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := BufferPoolFlushStatus{DirtyPages: 4096, DirtyBytes: 64 << 20, PagesFlushed: 123456, TotalPages: 65536}
	if st != want {
		t.Fatalf("status = %+v, want %+v", st, want)
	}

	t.Run("a missing variable is an error", func(t *testing.T) {
		s := newPFServer()
		delete(s.status, "Innodb_buffer_pool_bytes_dirty")
		_, err := s.session(t).ReadBufferPoolFlushStatus(context.Background())
		if err == nil || !strings.Contains(err.Error(), "Innodb_buffer_pool_bytes_dirty") {
			t.Fatalf("err = %v, want it to name the missing variable", err)
		}
	})
	t.Run("a value that is not a number is an error", func(t *testing.T) {
		s := newPFServer()
		s.status["Innodb_buffer_pool_pages_dirty"] = "lots"
		if _, err := s.session(t).ReadBufferPoolFlushStatus(context.Background()); err == nil {
			t.Fatal("no error for a value that is not a number")
		}
	})
}

func TestStartDirtyPageFlushOrder(t *testing.T) {
	t.Run("with an io_capacity boost", func(t *testing.T) {
		s := newPFServer()
		if err := s.session(t).StartDirtyPageFlush(context.Background(), 2000); err != nil {
			t.Fatal(err)
		}
		want := []string{
			"SET GLOBAL innodb_max_dirty_pages_pct_lwm = 0",
			"SET GLOBAL innodb_max_dirty_pages_pct = 0",
			"SET GLOBAL innodb_io_capacity = 2000",
		}
		if got := s.writes(); !slices.Equal(got, want) {
			t.Fatalf("statements = %q, want %q", got, want)
		}
		if s.pct != 0 || s.lwm != 0 || s.ioCap != 2000 {
			t.Fatalf("server pct=%v lwm=%v io=%d", s.pct, s.lwm, s.ioCap)
		}
	})
	t.Run("without a boost", func(t *testing.T) {
		s := newPFServer()
		if err := s.session(t).StartDirtyPageFlush(context.Background(), 0); err != nil {
			t.Fatal(err)
		}
		want := []string{
			"SET GLOBAL innodb_max_dirty_pages_pct_lwm = 0",
			"SET GLOBAL innodb_max_dirty_pages_pct = 0",
		}
		if got := s.writes(); !slices.Equal(got, want) {
			t.Fatalf("statements = %q, want %q", got, want)
		}
	})
	t.Run("stops at the first error", func(t *testing.T) {
		s := newPFServer()
		s.fail = func(stmt string) error {
			if strings.Contains(stmt, "innodb_max_dirty_pages_pct = 0") {
				return errors.New("boom")
			}
			return nil
		}
		err := s.session(t).StartDirtyPageFlush(context.Background(), 2000)
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("err = %v", err)
		}
		if got := s.writes(); len(got) != 2 {
			t.Fatalf("statements after the failure = %q, want the boost not sent", got)
		}
	})
}

func TestRestoreDirtyPageSettings(t *testing.T) {
	pct, lwm, io := 75.5, 5.0, uint64(300)
	want := DirtyPageRestore{MaxDirtyPagesPct: &pct, MaxDirtyPagesPctLwm: &lwm, IOCapacity: &io}
	t.Run("order and read-back", func(t *testing.T) {
		s := newPFServer()
		s.pct, s.lwm, s.ioCap = 0, 0, 2000
		if err := s.session(t).RestoreDirtyPageSettings(context.Background(), want); err != nil {
			t.Fatal(err)
		}
		wantStmts := []string{
			"SET GLOBAL innodb_max_dirty_pages_pct = 75.5",
			"SET GLOBAL innodb_max_dirty_pages_pct_lwm = 5",
			"SET GLOBAL innodb_io_capacity = 300",
		}
		if got := s.writes(); !slices.Equal(got, wantStmts) {
			t.Fatalf("statements = %q, want %q", got, wantStmts)
		}
		if stmts := s.statements(); stmts[len(stmts)-1] != dirtyPageSettingsQuery {
			t.Fatalf("last statement = %q, want the read-back", stmts[len(stmts)-1])
		}
	})
	t.Run("every statement is attempted after a failure", func(t *testing.T) {
		s := newPFServer()
		s.pct, s.lwm, s.ioCap = 0, 0, 2000
		s.fail = func(stmt string) error {
			if strings.HasPrefix(stmt, "SET GLOBAL innodb_max_dirty_pages_pct = ") {
				return errors.New("pct refused")
			}
			return nil
		}
		err := s.session(t).RestoreDirtyPageSettings(context.Background(), want)
		if err == nil || !strings.Contains(err.Error(), "pct refused") {
			t.Fatalf("err = %v, want the pct failure", err)
		}
		if got := s.writes(); len(got) != 3 {
			t.Fatalf("statements = %q, want all three attempted", got)
		}
		// The failed one reads back different and is named too.
		if !strings.Contains(err.Error(), "innodb_max_dirty_pages_pct=0 (want 75.5)") {
			t.Fatalf("err = %v, want the read-back mismatch named", err)
		}
		// The later statements ran: the low-water mark is clamped to the
		// percentage the failed statement left at 0, as MySQL does.
		if s.lwm != 0 || s.ioCap != 300 {
			t.Fatalf("lwm=%v io=%d, want the later statements applied", s.lwm, s.ioCap)
		}
	})
	t.Run("a read-back mismatch is an error", func(t *testing.T) {
		s := newPFServer()
		s.readBackOverride = &DirtyPageSettings{MaxDirtyPagesPct: 75.5, MaxDirtyPagesPctLwm: 0, IOCapacity: 300}
		err := s.session(t).RestoreDirtyPageSettings(context.Background(), want)
		if err == nil || !strings.Contains(err.Error(), "innodb_max_dirty_pages_pct_lwm=0 (want 5)") {
			t.Fatalf("err = %v, want the lwm mismatch named", err)
		}
		if strings.Contains(err.Error(), "innodb_io_capacity=") {
			t.Fatalf("err = %v names a setting that matched", err)
		}
	})
	t.Run("unconfigured variables are restored to DEFAULT", func(t *testing.T) {
		s := newPFServer()
		s.pct, s.lwm, s.ioCap = 0, 0, 20000
		partial := DirtyPageRestore{MaxDirtyPagesPct: &pct}
		if got := partial.String(); got != "75.5/DEFAULT/DEFAULT" {
			t.Fatalf("String() = %q", got)
		}
		if err := s.session(t).RestoreDirtyPageSettings(context.Background(), partial); err != nil {
			t.Fatal(err)
		}
		wantStmts := []string{
			"SET GLOBAL innodb_max_dirty_pages_pct = 75.5",
			"SET GLOBAL innodb_max_dirty_pages_pct_lwm = DEFAULT",
			"SET GLOBAL innodb_io_capacity = DEFAULT",
		}
		if got := s.writes(); !slices.Equal(got, wantStmts) {
			t.Fatalf("statements = %q, want %q", got, wantStmts)
		}
		if s.lwm != 10 || s.ioCap != 10000 {
			t.Fatalf("lwm=%v io=%d, want the server's compiled defaults", s.lwm, s.ioCap)
		}
	})
	t.Run("a DEFAULT variable is not compared on read-back", func(t *testing.T) {
		s := newPFServer()
		s.readBackOverride = &DirtyPageSettings{MaxDirtyPagesPct: 75.5, MaxDirtyPagesPctLwm: 3, IOCapacity: 1}
		if err := s.session(t).RestoreDirtyPageSettings(context.Background(), DirtyPageRestore{MaxDirtyPagesPct: &pct}); err != nil {
			t.Fatalf("err = %v, want no mismatch for DEFAULT variables", err)
		}
	})
	// A roll that raises a setting together with its cap restores onto a
	// server still running the old cap: MySQL clamps the value, and the
	// clamped value is what that server is configured to run with.
	t.Run("a value the server clamps to its live cap is restored", func(t *testing.T) {
		s := newPFServer()
		s.pct, s.lwm, s.ioCap, s.ioCapMax = 0, 0, 4000, 4000
		raisedPct, raisedLwm, raisedIO := 50.0, 60.0, uint64(6000)
		raised := DirtyPageRestore{MaxDirtyPagesPct: &raisedPct, MaxDirtyPagesPctLwm: &raisedLwm, IOCapacity: &raisedIO}
		if err := s.session(t).RestoreDirtyPageSettings(context.Background(), raised); err != nil {
			t.Fatalf("err = %v, want the clamped values accepted", err)
		}
		if s.lwm != 50 || s.ioCap != 4000 {
			t.Fatalf("lwm=%v io=%d, want the server's clamps (50, 4000)", s.lwm, s.ioCap)
		}
	})
	t.Run("a value under the cap that reads back different is still an error", func(t *testing.T) {
		s := newPFServer()
		s.ioCapMax = 4000
		s.readBackOverride = &DirtyPageSettings{MaxDirtyPagesPct: 75.5, MaxDirtyPagesPctLwm: 5, IOCapacity: 200}
		err := s.session(t).RestoreDirtyPageSettings(context.Background(), want)
		if err == nil || !strings.Contains(err.Error(), "innodb_io_capacity=200 (want 300)") {
			t.Fatalf("err = %v, want the io_capacity mismatch named", err)
		}
	})
	t.Run("a failed read-back is an error", func(t *testing.T) {
		s := newPFServer()
		s.fail = func(stmt string) error {
			if stmt == dirtyPageSettingsQuery {
				return errors.New("gone")
			}
			return nil
		}
		err := s.session(t).RestoreDirtyPageSettings(context.Background(), want)
		if err == nil || !strings.Contains(err.Error(), "read back") {
			t.Fatalf("err = %v, want the read-back failure", err)
		}
	})
}

func TestIsBrokenConnection(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{driver.ErrBadConn, true},
		{fmt.Errorf("SET GLOBAL innodb_io_capacity = 300: %w", driver.ErrBadConn), true},
		{sql.ErrConnDone, true},
		{fmt.Errorf("read back: %w", mysqldriver.ErrInvalidConn), true},
		{errors.Join(errors.New("pct refused"), fmt.Errorf("x: %w", driver.ErrBadConn)), true},
		{errors.New("dirty page settings read back as innodb_io_capacity=200 (want 300)"), false},
		{&mysqldriver.MySQLError{Number: 1227, Message: "Access denied"}, false},
		{nil, false},
	} {
		if got := IsBrokenConnection(tc.err); got != tc.want {
			t.Errorf("IsBrokenConnection(%v) = %t, want %t", tc.err, got, tc.want)
		}
	}
}
