package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// SessionSQLModeExpr is the session sql_mode every operator statement that
// renders a string literal runs under: the server's own mode without
// NO_BACKSLASH_ESCAPES, so escapeSingleQuotes' doubled backslashes mean one
// backslash.
//
// A password containing a backslash has no literal that means the same
// under both modes: IDENTIFIED BY takes only a quoted string (a hex
// literal is ERROR 1064 on MySQL 9.7), and with NO_BACKSLASH_ESCAPES in the
// session's sql_mode a doubled backslash is stored as two. Before this pin,
// a server whose global sql_mode held the flag stored every operator-set
// password with its backslashes doubled. The expression removes exactly
// that flag and keeps everything else the administrator configured
// (MySQL normalises the empty list element REPLACE can leave), so it never
// names a mode a later server could drop. The operator's statements use
// single-quoted literals and backtick identifiers only, so ANSI_QUOTES or
// PIPES_AS_CONCAT in the remaining mode do not change their meaning.
//
// It is applied where a statement renders a literal: the controller's
// admin sessions (DSN parameter, PinSQLModeParam), CHANGE REPLICATION
// SOURCE and CLONE INSTANCE (a SET SESSION on the connection that runs
// them), and the first-boot init script. The topology probe pool is not
// pinned: a connect-time SET that failed there would read as an
// unreachable site to the failure detector.
const SessionSQLModeExpr = "REPLACE(@@SESSION.sql_mode, 'NO_BACKSLASH_ESCAPES', '')"

// SetSessionSQLModeStatement pins the current session's sql_mode to
// SessionSQLModeExpr.
const SetSessionSQLModeStatement = "SET SESSION sql_mode = " + SessionSQLModeExpr

// sqlModeParam is the DSN parameter PinSQLModeParam sets. go-sql-driver
// sends every Params entry as a raw `SET <name> = <value>` on each new
// connection and fails the connection when it errors; ResetSession does
// not undo it, so every connection of the pool carries the pin.
const sqlModeParam = "sql_mode"

// PinSQLModeParam makes every connection opened with cfg run under
// SessionSQLModeExpr.
func PinSQLModeParam(cfg *mysqldriver.Config) {
	if cfg.Params == nil {
		cfg.Params = make(map[string]string, 1)
	}
	cfg.Params[sqlModeParam] = SessionSQLModeExpr
}

// SQLModePinned reports whether cfg carries PinSQLModeParam's parameter.
func SQLModePinned(cfg *mysqldriver.Config) bool {
	return cfg != nil && cfg.Params[sqlModeParam] == SessionSQLModeExpr
}

// pinSessionSQLMode pins the session r runs on, which must be one
// connection (a *sql.Conn), to SessionSQLModeExpr.
func pinSessionSQLMode(ctx context.Context, r sqlRunner) error {
	if _, err := r.ExecContext(ctx, SetSessionSQLModeStatement); err != nil {
		return fmt.Errorf("pin session sql_mode: %w", err)
	}
	return nil
}

// discardConn closes conn without returning it to its pool: a session
// whose state was changed for one statement must not serve a later one.
func discardConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}
