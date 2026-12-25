package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// RestoreSettings are the server settings a restore Job changes for its own
// run, with the values the site's configuration gives them. A nil field is
// left alone.
type RestoreSettings struct {
	SyncBinlog          *uint32 // sync_binlog
	FlushLogAtTrxCommit *uint8  // innodb_flush_log_at_trx_commit: 0, 1 or 2
	LocalInfile         *bool   // local_infile
}

// IsZero reports whether s names no setting.
func (s RestoreSettings) IsZero() bool { return s == RestoreSettings{} }

// RestoreSettingsKeeper puts the settings a restore Job changes back to the
// configured values. A Job killed part-way never runs its own cleanup, so
// the operator does it. The production checker implements it; the topology
// manager type-asserts and refuses a checker that does not.
type RestoreSettingsKeeper interface {
	// EnsureRestoreSettings sets every setting of want that differs, reads
	// them back, and returns an error naming the ones that did not take.
	// changed describes the settings that had other values before. Nothing
	// is persisted (never SET PERSIST) or binary logged.
	EnsureRestoreSettings(ctx context.Context, want RestoreSettings) (changed []string, err error)
	// ResetRedoLogCapacity puts innodb_redo_log_capacity back to the server's
	// compiled-in default, which is what a my.cnf that does not size the redo
	// log gives mysqld, and reports whether it did. It does so only where the
	// capacity is raised, the value a restore set: any other one is not the
	// restore's doing. InnoDB shrinks the log in the background.
	ResetRedoLogCapacity(ctx context.Context, raised uint64) (bool, error)
	// RedoLogEnabled reports whether InnoDB writes its redo log. A restore
	// Job turns it off for the load of a new server. A server without the
	// status variable cannot turn it off, and counts as enabled. While a
	// session switches it, whoever sent the statement, the answer would not
	// last, and the error is ErrRedoLogSwitching.
	RedoLogEnabled(ctx context.Context) (bool, error)
	// EnableRedoLog turns InnoDB's redo log back on and reads it back. The
	// server first writes out what it holds in memory, which can take
	// minutes, so ctx is the only bound. The server goes on with a statement
	// whose client gave up; while one runs, whoever sent it, EnableRedoLog
	// sends none and returns ErrRedoLogSwitching.
	EnableRedoLog(ctx context.Context) error
}

var _ RestoreSettingsKeeper = (*checker)(nil)

// ErrRedoLogSwitching means a session on the server is turning InnoDB's redo
// log on or off.
var ErrRedoLogSwitching = errors.New("another session is switching the InnoDB redo log")

// ErrRestoreSettingsUnread means the settings could not be read, so the
// server was not reached or answers nothing.
var ErrRestoreSettingsUnread = errors.New("read the restore settings")

const (
	// SHOW needs no privilege on performance_schema, and answers with
	// performance_schema=OFF.
	redoLogEnabledQuery = "SHOW GLOBAL STATUS LIKE 'Innodb_redo_log_enabled'"
	redoLogSwitchQuery  = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() " +
		"AND REGEXP_LIKE(INFO, '^[[:space:]]*ALTER[[:space:]]+INSTANCE[[:space:]]+(ENABLE|DISABLE)[[:space:]]+INNODB[[:space:]]+REDO_LOG', 'i')"
	enableRedoLogStatement = "ALTER INSTANCE ENABLE INNODB REDO_LOG"
)

const restoreSettingsQuery = "SELECT @@GLOBAL.sync_binlog, @@GLOBAL.innodb_flush_log_at_trx_commit, " +
	"@@GLOBAL.local_infile"

const (
	redoLogCapacityQuery          = "SELECT @@GLOBAL.innodb_redo_log_capacity"
	resetRedoLogCapacityStatement = "SET GLOBAL innodb_redo_log_capacity = DEFAULT"
)

type liveRestoreSettings struct {
	syncBinlog          uint32
	flushLogAtTrxCommit uint8
	localInfile         bool
}

func (m *checker) readRestoreSettings(ctx context.Context) (liveRestoreSettings, error) {
	var got liveRestoreSettings
	if err := m.db.QueryRowContext(ctx, restoreSettingsQuery).Scan(
		&got.syncBinlog, &got.flushLogAtTrxCommit, &got.localInfile); err != nil {
		return liveRestoreSettings{}, fmt.Errorf("%w: %w", ErrRestoreSettingsUnread, err)
	}
	return got, nil
}

func (m *checker) EnsureRestoreSettings(ctx context.Context, want RestoreSettings) ([]string, error) {
	if want.IsZero() {
		return nil, nil
	}
	before, err := m.readRestoreSettings(ctx)
	if err != nil {
		return nil, err
	}
	var errs []error
	for _, stmt := range restoreSettingsStatements(before, want) {
		if _, err := m.db.ExecContext(ctx, stmt); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", stmt, err))
		}
	}
	after, err := m.readRestoreSettings(ctx)
	if err != nil {
		return nil, errors.Join(append(errs, err)...)
	}
	if err := restoreSettingsMismatch(after, want); err != nil {
		errs = append(errs, err)
	}
	return restoreSettingsChanges(before, after), errors.Join(errs...)
}

func (m *checker) ResetRedoLogCapacity(ctx context.Context, raised uint64) (bool, error) {
	if raised == 0 {
		return false, nil
	}
	var got uint64
	if err := m.db.QueryRowContext(ctx, redoLogCapacityQuery).Scan(&got); err != nil {
		return false, fmt.Errorf("read the redo log capacity: %w", err)
	}
	if got != raised {
		return false, nil
	}
	if _, err := m.db.ExecContext(ctx, resetRedoLogCapacityStatement); err != nil {
		return false, fmt.Errorf("%s: %w", resetRedoLogCapacityStatement, err)
	}
	return true, nil
}

// restoreSettingsStatements are the SET GLOBALs that take got to want.
func restoreSettingsStatements(got liveRestoreSettings, want RestoreSettings) []string {
	var out []string
	if want.SyncBinlog != nil && got.syncBinlog != *want.SyncBinlog {
		out = append(out, "SET GLOBAL sync_binlog = "+strconv.FormatUint(uint64(*want.SyncBinlog), 10))
	}
	if want.FlushLogAtTrxCommit != nil && got.flushLogAtTrxCommit != *want.FlushLogAtTrxCommit {
		out = append(out, "SET GLOBAL innodb_flush_log_at_trx_commit = "+strconv.FormatUint(uint64(*want.FlushLogAtTrxCommit), 10))
	}
	if want.LocalInfile != nil && got.localInfile != *want.LocalInfile {
		out = append(out, "SET GLOBAL local_infile = "+onOff(*want.LocalInfile))
	}
	return out
}

// restoreSettingsMismatch names every setting of want that reads back
// different.
func restoreSettingsMismatch(got liveRestoreSettings, want RestoreSettings) error {
	var diffs []string
	if want.SyncBinlog != nil && got.syncBinlog != *want.SyncBinlog {
		diffs = append(diffs, fmt.Sprintf("sync_binlog=%d (want %d)", got.syncBinlog, *want.SyncBinlog))
	}
	if want.FlushLogAtTrxCommit != nil && got.flushLogAtTrxCommit != *want.FlushLogAtTrxCommit {
		diffs = append(diffs, fmt.Sprintf("innodb_flush_log_at_trx_commit=%d (want %d)", got.flushLogAtTrxCommit, *want.FlushLogAtTrxCommit))
	}
	if want.LocalInfile != nil && got.localInfile != *want.LocalInfile {
		diffs = append(diffs, fmt.Sprintf("local_infile=%s (want %s)", onOff(got.localInfile), onOff(*want.LocalInfile)))
	}
	if len(diffs) == 0 {
		return nil
	}
	return fmt.Errorf("restore settings read back as %s", strings.Join(diffs, ", "))
}

func restoreSettingsChanges(before, after liveRestoreSettings) []string {
	var out []string
	if before.syncBinlog != after.syncBinlog {
		out = append(out, fmt.Sprintf("sync_binlog %d to %d", before.syncBinlog, after.syncBinlog))
	}
	if before.flushLogAtTrxCommit != after.flushLogAtTrxCommit {
		out = append(out, fmt.Sprintf("innodb_flush_log_at_trx_commit %d to %d", before.flushLogAtTrxCommit, after.flushLogAtTrxCommit))
	}
	if before.localInfile != after.localInfile {
		out = append(out, fmt.Sprintf("local_infile %s to %s", onOff(before.localInfile), onOff(after.localInfile)))
	}
	return out
}

func (m *checker) RedoLogEnabled(ctx context.Context) (bool, error) {
	// Before the state is read: a statement that ends in between has taken
	// effect by then.
	if err := redoLogNotSwitching(ctx, m.db); err != nil {
		return false, err
	}
	return redoLogEnabled(ctx, m.db)
}

func redoLogNotSwitching(ctx context.Context, db *sql.DB) error {
	var switching int
	if err := db.QueryRowContext(ctx, redoLogSwitchQuery).Scan(&switching); err != nil {
		return fmt.Errorf("list the sessions switching the InnoDB redo log: %w", err)
	}
	if switching > 0 {
		return ErrRedoLogSwitching
	}
	return nil
}

func redoLogEnabled(ctx context.Context, db *sql.DB) (bool, error) {
	var name, value string
	if err := db.QueryRowContext(ctx, redoLogEnabledQuery).Scan(&name, &value); err != nil {
		// The server predates the variable, and with it the statement
		// that turns the log off (both MySQL 8.0.21).
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		return false, fmt.Errorf("read whether the InnoDB redo log is enabled: %w", err)
	}
	switch value {
	case "ON":
		return true, nil
	case "OFF":
		return false, nil
	}
	return false, fmt.Errorf("read whether the InnoDB redo log is enabled: Innodb_redo_log_enabled is %q", value)
}

// EnableRedoLog runs on the clone pool, which has no read deadline. The
// statement is never binary logged, and super_read_only does not refuse it.
func (m *checker) EnableRedoLog(ctx context.Context) error {
	if err := redoLogNotSwitching(ctx, m.cloneDB); err != nil {
		return err
	}
	if _, err := m.cloneDB.ExecContext(ctx, enableRedoLogStatement); err != nil {
		return fmt.Errorf("%s: %w", enableRedoLogStatement, err)
	}
	on, err := redoLogEnabled(ctx, m.cloneDB)
	if err == nil && !on {
		err = errors.New("the InnoDB redo log is still disabled after " + enableRedoLogStatement)
	}
	return err
}
