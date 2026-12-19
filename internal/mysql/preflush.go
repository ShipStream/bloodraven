package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// DirtyPageSettings are the live values of the three dynamic variables a
// pre-flush changes.
type DirtyPageSettings struct {
	MaxDirtyPagesPct    float64 // innodb_max_dirty_pages_pct
	MaxDirtyPagesPctLwm float64 // innodb_max_dirty_pages_pct_lwm
	IOCapacity          uint64  // innodb_io_capacity
}

// DirtyPageRestore is what a pre-flush restores the three variables to:
// the value a site's my.cnf configures, or, where it configures none (nil),
// the server's compiled-in default (SET GLOBAL ... = DEFAULT). The defaults
// are not constants here because they differ between MySQL versions
// (innodb_io_capacity is 200 on 8.x and 10000 on 9.x), and an unconfigured
// my.cnf means exactly the server's own default.
type DirtyPageRestore struct {
	MaxDirtyPagesPct    *float64 // innodb_max_dirty_pages_pct
	MaxDirtyPagesPctLwm *float64 // innodb_max_dirty_pages_pct_lwm
	IOCapacity          *uint64  // innodb_io_capacity
}

// String renders r as pct/lwm/io_capacity, DEFAULT for a nil field.
func (r DirtyPageRestore) String() string {
	return restoreLiteral(r.MaxDirtyPagesPct, formatPct) + "/" + restoreLiteral(r.MaxDirtyPagesPctLwm, formatPct) + "/" +
		restoreLiteral(r.IOCapacity, func(v uint64) string { return strconv.FormatUint(v, 10) })
}

// restoreLiteral is the SET GLOBAL right-hand side of v: its numeric
// literal, or DEFAULT for nil.
func restoreLiteral[T any](v *T, format func(T) string) string {
	if v == nil {
		return "DEFAULT"
	}
	return format(*v)
}

// DirtyPageState is what one read of the server returns.
type DirtyPageState struct {
	ServerUUID    string
	ReadOnly      bool // @@global.read_only
	SuperReadOnly bool // @@global.super_read_only
	Settings      DirtyPageSettings
	IOCapacityMax uint64 // @@global.innodb_io_capacity_max
}

// BufferPoolFlushStatus is one read of performance_schema.global_status.
type BufferPoolFlushStatus struct {
	DirtyPages   uint64 // Innodb_buffer_pool_pages_dirty
	DirtyBytes   uint64 // Innodb_buffer_pool_bytes_dirty
	PagesFlushed uint64 // Innodb_buffer_pool_pages_flushed
	TotalPages   uint64 // Innodb_buffer_pool_pages_total
}

// DirtyPageFlusher is implemented by the pinned session (*connSession)
// only. A Session that does not implement it is not pre-flushed. It is a
// separate interface, not part of Session, so the many Session fakes keep
// compiling unchanged.
//
// Every statement is a SET GLOBAL of a dynamic variable or a read: none is
// binary logged, none is persisted (never SET PERSIST), and none changes
// the session, so the connection goes back to the pool at Close. Values
// are numeric literals, or DEFAULT where a restore has no configured value.
type DirtyPageFlusher interface {
	ReadDirtyPageState(ctx context.Context) (DirtyPageState, error)
	ReadBufferPoolFlushStatus(ctx context.Context) (BufferPoolFlushStatus, error)
	// StartDirtyPageFlush sets innodb_max_dirty_pages_pct_lwm = 0, then
	// innodb_max_dirty_pages_pct = 0, then (ioCapacity > 0)
	// innodb_io_capacity = ioCapacity. It stops at the first error; the
	// caller restores whatever happened.
	StartDirtyPageFlush(ctx context.Context, ioCapacity uint64) error
	// RestoreDirtyPageSettings sets innodb_max_dirty_pages_pct, then
	// innodb_max_dirty_pages_pct_lwm, then innodb_io_capacity to r (a nil
	// field to DEFAULT), each attempted even if an earlier one failed
	// (errors.Join), then reads the three back and returns an error naming
	// any configured one that differs from what the server makes of it
	// (see dirtyPageSettingsMismatch).
	RestoreDirtyPageSettings(ctx context.Context, r DirtyPageRestore) error
}

var _ DirtyPageFlusher = (*connSession)(nil)

const (
	dirtyPageStateQuery = "SELECT @@server_uuid, @@global.read_only, @@global.super_read_only, " +
		"@@global.innodb_max_dirty_pages_pct, @@global.innodb_max_dirty_pages_pct_lwm, " +
		"@@global.innodb_io_capacity, @@global.innodb_io_capacity_max"
	dirtyPageSettingsQuery = "SELECT @@global.innodb_max_dirty_pages_pct, @@global.innodb_max_dirty_pages_pct_lwm, " +
		"@@global.innodb_io_capacity, @@global.innodb_io_capacity_max"
	bufferPoolFlushStatusQuery = "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME IN (" +
		"'Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_bytes_dirty'," +
		"'Innodb_buffer_pool_pages_flushed','Innodb_buffer_pool_pages_total')"
)

// formatPct renders a percentage as a numeric literal (never a string, never
// DEFAULT).
func formatPct(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// ReadDirtyPageState reads the server's identity, its fence and its three
// dirty-page settings with innodb_io_capacity_max in one statement.
func (s *connSession) ReadDirtyPageState(ctx context.Context) (DirtyPageState, error) {
	var st DirtyPageState
	var ro, sro int
	if err := s.conn.QueryRowContext(ctx, dirtyPageStateQuery).Scan(&st.ServerUUID, &ro, &sro,
		&st.Settings.MaxDirtyPagesPct, &st.Settings.MaxDirtyPagesPctLwm, &st.Settings.IOCapacity, &st.IOCapacityMax); err != nil {
		return DirtyPageState{}, fmt.Errorf("read dirty page settings: %w", err)
	}
	st.ServerUUID = strings.TrimSpace(st.ServerUUID)
	st.ReadOnly, st.SuperReadOnly = ro == 1, sro == 1
	return st, nil
}

// ReadBufferPoolFlushStatus reads the buffer pool's dirty and flushed page
// counters. A variable the server does not report is an error.
func (s *connSession) ReadBufferPoolFlushStatus(ctx context.Context) (BufferPoolFlushStatus, error) {
	rows, err := s.conn.QueryContext(ctx, bufferPoolFlushStatusQuery)
	if err != nil {
		return BufferPoolFlushStatus{}, fmt.Errorf("read buffer pool flush status: %w", err)
	}
	defer rows.Close()
	var st BufferPoolFlushStatus
	fields := map[string]*uint64{
		"Innodb_buffer_pool_pages_dirty":   &st.DirtyPages,
		"Innodb_buffer_pool_bytes_dirty":   &st.DirtyBytes,
		"Innodb_buffer_pool_pages_flushed": &st.PagesFlushed,
		"Innodb_buffer_pool_pages_total":   &st.TotalPages,
	}
	seen := map[string]bool{}
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return BufferPoolFlushStatus{}, fmt.Errorf("read buffer pool flush status: %w", err)
		}
		dst, ok := fields[name]
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return BufferPoolFlushStatus{}, fmt.Errorf("read buffer pool flush status: %s=%q: %w", name, value, err)
		}
		*dst = n
		seen[name] = true
	}
	if err := rows.Err(); err != nil {
		return BufferPoolFlushStatus{}, fmt.Errorf("read buffer pool flush status: %w", err)
	}
	var missing []string
	for _, name := range []string{"Innodb_buffer_pool_pages_dirty", "Innodb_buffer_pool_bytes_dirty",
		"Innodb_buffer_pool_pages_flushed", "Innodb_buffer_pool_pages_total"} {
		if !seen[name] {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return BufferPoolFlushStatus{}, fmt.Errorf("read buffer pool flush status: the server does not report %s", strings.Join(missing, ", "))
	}
	return st, nil
}

// StartDirtyPageFlush lowers the low-water mark before the percentage:
// MySQL warns about, and adjusts, a low-water mark above the percentage.
func (s *connSession) StartDirtyPageFlush(ctx context.Context, ioCapacity uint64) error {
	stmts := []string{
		"SET GLOBAL innodb_max_dirty_pages_pct_lwm = 0",
		"SET GLOBAL innodb_max_dirty_pages_pct = 0",
	}
	if ioCapacity > 0 {
		stmts = append(stmts, "SET GLOBAL innodb_io_capacity = "+strconv.FormatUint(ioCapacity, 10))
	}
	for _, stmt := range stmts {
		if _, err := s.conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
	}
	return nil
}

// RestoreDirtyPageSettings restores the percentage before the low-water
// mark, the reverse of StartDirtyPageFlush, so the low-water mark never
// exceeds the percentage on the way back either. A variable restored to
// DEFAULT is not compared on read-back: the server's default is not known
// here.
func (s *connSession) RestoreDirtyPageSettings(ctx context.Context, want DirtyPageRestore) error {
	var errs []error
	for _, stmt := range []string{
		"SET GLOBAL innodb_max_dirty_pages_pct = " + restoreLiteral(want.MaxDirtyPagesPct, formatPct),
		"SET GLOBAL innodb_max_dirty_pages_pct_lwm = " + restoreLiteral(want.MaxDirtyPagesPctLwm, formatPct),
		"SET GLOBAL innodb_io_capacity = " + restoreLiteral(want.IOCapacity, func(v uint64) string { return strconv.FormatUint(v, 10) }),
	} {
		if _, err := s.conn.ExecContext(ctx, stmt); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", stmt, err))
		}
	}
	var got DirtyPageSettings
	var ioCapacityMax uint64
	if err := s.conn.QueryRowContext(ctx, dirtyPageSettingsQuery).Scan(
		&got.MaxDirtyPagesPct, &got.MaxDirtyPagesPctLwm, &got.IOCapacity, &ioCapacityMax); err != nil {
		errs = append(errs, fmt.Errorf("read back dirty page settings: %w", err))
		return errors.Join(errs...)
	}
	if err := dirtyPageSettingsMismatch(got, ioCapacityMax, want); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// dirtyPageSettingsMismatch names every configured setting that reads back
// different from what the server makes of the restored value. MySQL clamps
// two of them, with a warning and no error: innodb_io_capacity to the live
// innodb_io_capacity_max, and innodb_max_dirty_pages_pct_lwm to the live
// innodb_max_dirty_pages_pct. A roll that raises them together with their
// caps in spec.mysqlConf restores onto a server still running the old caps,
// and the clamped value is what that server is configured to run with, so
// it is not a mismatch.
func dirtyPageSettingsMismatch(got DirtyPageSettings, ioCapacityMax uint64, want DirtyPageRestore) error {
	var diffs []string
	if want.MaxDirtyPagesPct != nil && got.MaxDirtyPagesPct != *want.MaxDirtyPagesPct {
		diffs = append(diffs, fmt.Sprintf("innodb_max_dirty_pages_pct=%s (want %s)", formatPct(got.MaxDirtyPagesPct), formatPct(*want.MaxDirtyPagesPct)))
	}
	if want.MaxDirtyPagesPctLwm != nil {
		if expect := min(*want.MaxDirtyPagesPctLwm, got.MaxDirtyPagesPct); got.MaxDirtyPagesPctLwm != expect {
			diffs = append(diffs, fmt.Sprintf("innodb_max_dirty_pages_pct_lwm=%s (want %s)", formatPct(got.MaxDirtyPagesPctLwm), formatPct(expect)))
		}
	}
	if want.IOCapacity != nil {
		if expect := min(*want.IOCapacity, ioCapacityMax); got.IOCapacity != expect {
			diffs = append(diffs, fmt.Sprintf("innodb_io_capacity=%d (want %d)", got.IOCapacity, expect))
		}
	}
	if len(diffs) == 0 {
		return nil
	}
	return fmt.Errorf("dirty page settings read back as %s", strings.Join(diffs, ", "))
}

// IsBrokenConnection reports whether err says the connection a statement
// ran on is closed or unusable, rather than that the server refused the
// statement. go-sql-driver closes a connection whose query's context ended
// mid-read, and every later statement on that pinned connection then fails
// this way without reaching the server.
func IsBrokenConnection(err error) bool {
	return errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) ||
		errors.Is(err, mysqldriver.ErrInvalidConn)
}
