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
)

// rsServer is a server's four restore settings, served through a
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
		return &pfRows{cols: 1, rows: [][]driver.Value{{c.s.redoLog}}}, nil
	case redoLogSwitchQuery:
		return &pfRows{cols: 1, rows: [][]driver.Value{{c.s.switching}}}, nil
	case restoreSettingsQuery:
	default:
		return nil, fmt.Errorf("unexpected query %q", q)
	}
	v := c.s.values
	return &pfRows{cols: 4, rows: [][]driver.Value{{v["sync_binlog"], v["innodb_flush_log_at_trx_commit"],
		v["local_infile"], v["innodb_redo_log_capacity"]}}}, nil
}

func TestEnsureRestoreSettings(t *testing.T) {
	const gib = 1 << 30
	syncBinlog, flush, off := uint32(1), uint8(2), false
	all := RestoreSettings{SyncBinlog: &syncBinlog, FlushLogAtTrxCommit: &flush, LocalInfile: &off, ResetRedoLogCapacity: 4 * gib}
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
				"SET GLOBAL local_infile = OFF", "SET GLOBAL innodb_redo_log_capacity = DEFAULT"},
			changed: []string{"sync_binlog 0 to 1", "innodb_flush_log_at_trx_commit 1 to 2", "local_infile ON to OFF",
				"innodb_redo_log_capacity 4294967296 to 104857600"}},
		{name: "nothing changed", server: newRSServer(1, 2, 0, 100<<20), want: all,
			writes: []string{"SET GLOBAL innodb_redo_log_capacity = DEFAULT"}},
		{name: "a redo log larger than any restore sets is kept", server: newRSServer(1, 2, 0, 8*gib), want: all},
		{name: "unnamed settings are left alone", server: newRSServer(0, 1, 1, 4*gib), want: RestoreSettings{LocalInfile: &off},
			writes: []string{"SET GLOBAL local_infile = OFF"}, changed: []string{"local_infile ON to OFF"}},
		{name: "nothing named", server: newRSServer(0, 1, 1, 4*gib)},
		{name: "a refused statement does not stop the others",
			server: &rsServer{values: newRSServer(0, 1, 1, 4*gib).values, fail: refuse("SET GLOBAL sync_binlog")}, want: all,
			writes: []string{"SET GLOBAL sync_binlog = 1", "SET GLOBAL innodb_flush_log_at_trx_commit = 2",
				"SET GLOBAL local_infile = OFF", "SET GLOBAL innodb_redo_log_capacity = DEFAULT"},
			changed: []string{"innodb_flush_log_at_trx_commit 1 to 2", "local_infile ON to OFF", "innodb_redo_log_capacity 4294967296 to 104857600"},
			errs:    []string{"SET GLOBAL sync_binlog = 1: refused", "sync_binlog=0 (want 1)"}},
		{name: "a value that does not take is an error",
			server: &rsServer{values: newRSServer(0, 1, 1, 100<<20).values, ignored: []string{"sync_binlog", "innodb_flush_log_at_trx_commit", "local_infile"}}, want: all,
			writes: []string{"SET GLOBAL sync_binlog = 1", "SET GLOBAL innodb_flush_log_at_trx_commit = 2",
				"SET GLOBAL local_infile = OFF", "SET GLOBAL innodb_redo_log_capacity = DEFAULT"},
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
			if on, err := c.RedoLogEnabled(context.Background()); err != nil || on != (tc.err == "") {
				t.Fatalf("enabled = %v, %v", on, err)
			}
		})
	}
	for _, value := range []string{"", "maybe"} {
		if _, err := (&rsServer{redoLog: value}).checker(t).RedoLogEnabled(context.Background()); err == nil {
			t.Errorf("no error for the value %q", value)
		}
	}
}
