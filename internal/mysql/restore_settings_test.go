package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// rsServer is a server's restore settings, served through a
// database/sql driver so the checker runs its real statements.
type rsServer struct {
	values map[string]int64
	// ignored variables accept a SET and keep their value.
	ignored []string
	fail    func(stmt string) error
	writes  []string
	// redoLog is Innodb_redo_log_enabled, switching how many other sessions
	// run a statement that changes it.
	redoLog   string
	switching int64
}

func newRSServer(syncBinlog, flush, localInfile, redo int64) *rsServer {
	return &rsServer{values: map[string]int64{"sync_binlog": syncBinlog, "innodb_flush_log_at_trx_commit": flush,
		"local_infile": localInfile, "innodb_redo_log_capacity": redo}}
}

func (s *rsServer) checker(t *testing.T) *checker {
	t.Helper()
	db := sql.OpenDB(rsConnector{s})
	t.Cleanup(func() { db.Close() })
	return &checker{db: db, cloneDB: db}
}

type rsConnector struct{ s *rsServer }

func (c rsConnector) Connect(context.Context) (driver.Conn, error) {
	return &rsConn{pfConn{}, c.s}, nil
}
func (c rsConnector) Driver() driver.Driver { return pfDriver{} }

type rsConn struct {
	pfConn
	s *rsServer
}

func (c *rsConn) ExecContext(_ context.Context, stmt string, _ []driver.NamedValue) (driver.Result, error) {
	c.s.writes = append(c.s.writes, stmt)
	if c.s.fail != nil {
		if err := c.s.fail(stmt); err != nil {
			return nil, err
		}
	}
	if stmt == enableRedoLogStatement {
		if !slices.Contains(c.s.ignored, stmt) {
			c.s.redoLog = "ON"
		}
		return driver.RowsAffected(0), nil
	}
	name, value, ok := strings.Cut(strings.TrimPrefix(stmt, "SET GLOBAL "), " = ")
	if _, known := c.s.values[name]; !ok || !known {
		return nil, fmt.Errorf("unexpected statement %q", stmt)
	}
	n, err := int64(0), error(nil)
	switch value {
	case "ON":
		n = 1
	case "OFF":
	case "DEFAULT":
		n = 100 << 20
	default:
		n, err = strconv.ParseInt(value, 10, 64)
	}
	if err == nil && !slices.Contains(c.s.ignored, name) {
		c.s.values[name] = n
	}
	return driver.RowsAffected(0), err
}

func (c *rsConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if c.s.fail != nil {
		if err := c.s.fail(q); err != nil {
			return nil, err
		}
	}
	switch q {
	case redoLogEnabledQuery:
		if c.s.redoLog == "" {
			return &pfRows{cols: 2}, nil
		}
		return &pfRows{cols: 2, rows: [][]driver.Value{{"Innodb_redo_log_enabled", c.s.redoLog}}}, nil
	case redoLogCapacityQuery:
		return &pfRows{cols: 1, rows: [][]driver.Value{{c.s.values["innodb_redo_log_capacity"]}}}, nil
	case redoLogSwitchQuery:
		return &pfRows{cols: 1, rows: [][]driver.Value{{c.s.switching}}}, nil
	case restoreSettingsQuery:
	default:
		return nil, fmt.Errorf("unexpected query %q", q)
	}
	v := c.s.values
	return &pfRows{cols: 3, rows: [][]driver.Value{{v["sync_binlog"], v["innodb_flush_log_at_trx_commit"], v["local_infile"]}}}, nil
}

func TestEnsureRestoreSettings(t *testing.T) {
	const gib = 1 << 30
	syncBinlog, flush, off := uint32(1), uint8(2), false
	all := RestoreSettings{SyncBinlog: &syncBinlog, FlushLogAtTrxCommit: &flush, LocalInfile: &off}
	refuse := func(part string) func(string) error {
		return func(stmt string) error {
			if strings.HasPrefix(stmt, part) {
				return errors.New("refused")
			}
			return nil
		}
	}
	for _, tc := range []struct {
		name    string
		server  *rsServer
		want    RestoreSettings
		writes  []string
		changed []string
		errs    []string
	}{
		{name: "everything left changed", server: newRSServer(0, 1, 1, 4*gib), want: all,
			writes: []string{"SET GLOBAL sync_binlog = 1", "SET GLOBAL innodb_flush_log_at_trx_commit = 2",
				"SET GLOBAL local_infile = OFF"},
			changed: []string{"sync_binlog 0 to 1", "innodb_flush_log_at_trx_commit 1 to 2", "local_infile ON to OFF"}},
		{name: "nothing changed", server: newRSServer(1, 2, 0, 100<<20), want: all},
		{name: "unnamed settings are left alone", server: newRSServer(0, 1, 1, 4*gib), want: RestoreSettings{LocalInfile: &off},
			writes: []string{"SET GLOBAL local_infile = OFF"}, changed: []string{"local_infile ON to OFF"}},
		{name: "nothing named", server: newRSServer(0, 1, 1, 4*gib)},
		{name: "a refused statement does not stop the others",
			server: &rsServer{values: newRSServer(0, 1, 1, 4*gib).values, fail: refuse("SET GLOBAL sync_binlog")}, want: all,
			writes: []string{"SET GLOBAL sync_binlog = 1", "SET GLOBAL innodb_flush_log_at_trx_commit = 2",
				"SET GLOBAL local_infile = OFF"},
			changed: []string{"innodb_flush_log_at_trx_commit 1 to 2", "local_infile ON to OFF"},
			errs:    []string{"SET GLOBAL sync_binlog = 1: refused", "sync_binlog=0 (want 1)"}},
		{name: "a value that does not take is an error",
			server: &rsServer{values: newRSServer(0, 1, 1, 100<<20).values, ignored: []string{"sync_binlog", "innodb_flush_log_at_trx_commit", "local_infile"}}, want: all,
			writes: []string{"SET GLOBAL sync_binlog = 1", "SET GLOBAL innodb_flush_log_at_trx_commit = 2",
				"SET GLOBAL local_infile = OFF"},
			errs: []string{"sync_binlog=0 (want 1)", "innodb_flush_log_at_trx_commit=1 (want 2)", "local_infile=ON (want OFF)"}},
		{name: "an unreadable server is not written",
			server: &rsServer{values: newRSServer(0, 1, 1, 4*gib).values, fail: refuse("SELECT")}, want: all, errs: []string{"read the restore settings: refused"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed, err := tc.server.checker(t).EnsureRestoreSettings(context.Background(), tc.want)
			if (err != nil) != (len(tc.errs) > 0) {
				t.Fatalf("err = %v, want %q", err, tc.errs)
			}
			for _, want := range tc.errs {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want it to say %q", err, want)
				}
			}
			if !slices.Equal(tc.server.writes, tc.writes) {
				t.Errorf("statements = %q, want %q", tc.server.writes, tc.writes)
			}
			if !slices.Equal(changed, tc.changed) {
				t.Errorf("changed = %q, want %q", changed, tc.changed)
			}
			if unread := strings.HasPrefix(tc.name, "an unreadable"); errors.Is(err, ErrRestoreSettingsUnread) != unread {
				t.Errorf("err = %v, unread: want %v", err, unread)
			}
		})
	}
}

// Only the capacity a restore set is put back to the default.
func TestResetRedoLogCapacity(t *testing.T) {
	const gib = 1 << 30
	refused := errors.New("refused")
	for _, tc := range []struct {
		name         string
		live, raised uint64
		fail         string
		reset        bool
	}{
		{name: "the value the restore set", live: 4 * gib, raised: 4 * gib, reset: true},
		{name: "an administrator's smaller value", live: 2 * gib, raised: 4 * gib},
		{name: "an administrator's larger value", live: 8 * gib, raised: 4 * gib},
		{name: "the restore set none", live: 4 * gib},
		{name: "refused", live: 4 * gib, raised: 4 * gib, fail: "SET GLOBAL innodb_redo_log_capacity"},
		{name: "unread", live: 4 * gib, raised: 4 * gib, fail: "SELECT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newRSServer(1, 2, 0, int64(tc.live))
			s.fail = func(stmt string) error {
				if tc.fail != "" && strings.HasPrefix(stmt, tc.fail) {
					return refused
				}
				return nil
			}
			reset, err := s.checker(t).ResetRedoLogCapacity(context.Background(), tc.raised)
			if reset != tc.reset || errors.Is(err, refused) != (tc.fail != "") || err != nil && tc.fail == "" {
				t.Fatalf("reset = %v, %v; want %v", reset, err, tc.reset)
			}
			if live := uint64(s.values["innodb_redo_log_capacity"]); (live != tc.live) != tc.reset {
				t.Fatalf("capacity = %d, was %d", live, tc.live)
			}
		})
	}
}

func TestEnableRedoLog(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server *rsServer
		writes int
		err    string
	}{
		{name: "turned on", server: &rsServer{redoLog: "OFF"}, writes: 1},
		{name: "a statement another client gave up on still runs", server: &rsServer{redoLog: "OFF", switching: 1}, err: ErrRedoLogSwitching.Error()},
		{name: "a statement that does not take", server: &rsServer{redoLog: "OFF", ignored: []string{enableRedoLogStatement}}, writes: 1, err: "still disabled"},
		{name: "refused", server: &rsServer{redoLog: "OFF", fail: func(stmt string) error {
			if strings.HasPrefix(stmt, "ALTER") {
				return errors.New("access denied")
			}
			return nil
		}}, writes: 1, err: "access denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.server.checker(t)
			err := c.EnableRedoLog(context.Background())
			if (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) || len(tc.server.writes) != tc.writes {
				t.Fatalf("err = %v, want %q; statements %q", err, tc.err, tc.server.writes)
			}
			tc.server.switching = 0
			if on, err := c.RedoLogEnabled(context.Background()); err != nil || on != (tc.err == "") {
				t.Fatalf("enabled = %v, %v", on, err)
			}
		})
	}
	// Only a server that has no such variable, and so no way to turn the log
	// off, counts as ON without saying so.
	refuse := func(err error) func(string) error { return func(string) error { return err } }
	for _, tc := range []struct {
		name   string
		server *rsServer
		on     bool
	}{
		{name: "no such status variable", server: &rsServer{}, on: true},
		{name: "an unknown value", server: &rsServer{redoLog: "maybe"}},
		{name: "a refused statement", server: &rsServer{redoLog: "ON", fail: refuse(&mysqldriver.MySQLError{Number: 1227})}},
		{name: "a lost connection", server: &rsServer{redoLog: "ON", fail: refuse(errors.New("i/o timeout"))}},
		{name: "ON while a statement that switches it runs", server: &rsServer{redoLog: "ON", switching: 1}},
	} {
		if on, err := tc.server.checker(t).RedoLogEnabled(context.Background()); on != tc.on || (err == nil) != tc.on {
			t.Errorf("%s: enabled = %v, err = %v; want enabled: %v", tc.name, on, err, tc.on)
		} else if errors.Is(err, ErrRedoLogSwitching) != (tc.server.switching > 0) {
			t.Errorf("%s: err = %v", tc.name, err)
		}
	}
}
