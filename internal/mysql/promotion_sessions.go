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
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// An emergency promotion's guarded clears (GuardedClearer) are bounded by
// a deadline on the candidate's clock, but the bound is the moment MySQL
// evaluates the statement's value, not the moment it installs it: SET
// GLOBAL checks every expression first (set_var::check), then takes
// LOCK_global_system_variables and installs the values it computed
// (set_var::update). A thread that evaluated the clear before the deadline
// and then stalled (descheduled, or waiting for that lock) installs 0 after
// the deadline, and clearing read_only clears super_read_only with it. No
// deadline the operator waits out proves such a statement will not land.
//
// What does prove it is the session's end: a session that is no longer
// listed runs no statement. Every emergency promotion therefore runs on a
// connection of its own whose program_name connection attribute is
// ProgramNamePromotion (PinPromotionSession), and the sidecar of a site
// that must fence (it is demoted, or it self-fences) ends every such
// session, and every session whose running statement is a guarded clear
// (EndPromotionSessions), and reads its flags only once none is listed.
// The statement text finds a clear the server evaluated and has not
// installed whatever the session's attributes: the server keeps no more of
// them than performance_schema_session_connect_attrs_size allows, and none
// with performance_schema off. The attribute finds a promotion session
// between its statements, whose next clear the server has not evaluated. A session KILLed while it evaluates its statement never installs
// it; one KILLed while it installs finishes the install first, and the
// read that follows sees it. The fence the sidecar then reports to the
// operator holds against every promotion session that existed when it
// began.

// PromotionSessionPinner is the optional part of a Checker that pins a
// session on a connection of its own tagged program_name=
// ProgramNamePromotion, for an emergency promotion. The connection is
// discarded at Close. A Checker without it (a test fake, a checker over
// pools the caller opened) pins with PinSession, whose sessions a sidecar
// cannot tell from the operator's other sessions.
type PromotionSessionPinner interface {
	PinPromotionSession(ctx context.Context) (Session, error)
}

// promotionConnector returns the connector of the promotion's connections:
// the primary pool's DSN (statusNetTimeout's deadlines) tagged with
// ProgramNamePromotion.
func promotionConnector(dsn string) (driver.Connector, error) {
	pdsn, err := primaryDSN(dsn)
	if err != nil {
		return nil, err
	}
	cfg, err := ParseDSN(pdsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.ConnectionAttributes = WithProgramName(cfg.ConnectionAttributes, ProgramNamePromotion)
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("open mysql connector: %w", err)
	}
	return connector, nil
}

// PinPromotionSession dials a connection of its own, tagged
// ProgramNamePromotion, and pins a Session on it. It returns
// ErrSessionUnsupported for a checker without the connector.
func (m *checker) PinPromotionSession(ctx context.Context) (Session, error) {
	if m.promotion == nil {
		return nil, ErrSessionUnsupported
	}
	db := sql.OpenDB(m.promotion)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("pin promotion connection: %w", err)
	}
	return &promotionSession{connSession: &connSession{conn: conn, discard: true}, db: db}, nil
}

// promotionSession is a connSession on a connection of its own: Close
// discards the connection, so the server ends the session's thread, and
// closes the one-connection pool.
type promotionSession struct {
	*connSession
	db *sql.DB
}

func (s *promotionSession) Close() error {
	err := s.connSession.Close()
	if cerr := s.db.Close(); err == nil {
		err = cerr
	}
	return err
}

// ErrPromotionSessionsListed is EndPromotionSessions' error when a session
// it KILLed is still listed when its context ends.
var ErrPromotionSessionsListed = errors.New("promotion sessions still listed after KILL")

// PromotionSessionsEnded is what EndPromotionSessions did.
type PromotionSessionsEnded struct {
	// IDs are the sessions it KILLed.
	IDs []uint64
	// AttributesUnavailable: the server does not keep every session's
	// connection attributes, so a promotion session may lack its tag and
	// was found by the statement it runs alone (guardedClearSessionsSQL):
	// performance_schema is off (its tables answer empty) or cannot be
	// read, performance_schema_session_connect_attrs_size is 0, or the
	// server truncated a session's attributes since it started
	// (Performance_schema_session_connect_attrs_lost), or the settings
	// could not be read. Read only when a session was ended.
	AttributesUnavailable bool
}

// connectAttrsSettingsSQL reads whether the server keeps connection
// attributes at all.
const connectAttrsSettingsSQL = "SELECT @@global.performance_schema, @@global.performance_schema_session_connect_attrs_size"

// connectAttrsLostSQL reads how many sessions' attributes the server
// truncated since it started.
const connectAttrsLostSQL = "SHOW GLOBAL STATUS LIKE 'Performance_schema_session_connect_attrs_lost'"

// connectAttrsUnavailable reports whether the server may have kept a
// session without its connection attributes (AttributesUnavailable). A
// read that fails counts as unavailable: nothing says they are kept.
func connectAttrsUnavailable(ctx context.Context, db *sql.DB) bool {
	var enabled, size int64
	if err := db.QueryRowContext(ctx, connectAttrsSettingsSQL).Scan(&enabled, &size); err != nil || enabled == 0 || size == 0 {
		return true
	}
	var name, lost string
	switch err := db.QueryRowContext(ctx, connectAttrsLostSQL).Scan(&name, &lost); {
	case errors.Is(err, sql.ErrNoRows):
		return false
	case err != nil:
		return true
	}
	n, err := strconv.ParseUint(lost, 10, 64)
	return err != nil || n > 0
}

// promotionSessionsSQL lists the promotion sessions by their attribute.
const promotionSessionsSQL = "SELECT PROCESSLIST_ID FROM performance_schema.session_connect_attrs " +
	"WHERE ATTR_NAME = '" + programNameAttr + "' AND ATTR_VALUE = '" + ProgramNamePromotion + "' AND PROCESSLIST_ID <> CONNECTION_ID()"

// guardedClearSessionsSQL lists the sessions that run a guarded clear
// (guardedClearSQL), by the statement's text: information_schema.PROCESSLIST
// is always there, whatever performance_schema collects. A guarded clear
// the server evaluated but did not install yet is still running, so its
// text is listed; its session may lack the promotion's attribute when the
// server truncated or dropped the connection attributes
// (performance_schema_session_connect_attrs_size), or when
// performance_schema is off.
var guardedClearSessionsSQL = "SELECT ID FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() AND (" +
	guardedClearInfoMatch("super_read_only") + " OR " + guardedClearInfoMatch("read_only") + ")"

// guardedClearInfoMatch is the condition on PROCESSLIST.INFO of a running
// guarded clear of variable: its text starts with guardedClearPrefix. The
// prefix holds no quote, so it is a plain literal.
func guardedClearInfoMatch(variable string) string {
	prefix := guardedClearPrefix(variable)
	return fmt.Sprintf("LEFT(INFO, %d) = '%s'", len(prefix), prefix)
}

// promotionSessionPoll is how often EndPromotionSessions looks whether the
// sessions it KILLed are gone.
const promotionSessionPoll = 25 * time.Millisecond

// EndPromotionSessions KILLs every session of db's server that carries
// program_name=ProgramNamePromotion or runs a guarded clear (by its
// statement text, whatever its attributes), then waits until none of them
// is listed, or ctx ends (ErrPromotionSessionsListed). When the server
// keeps no attributes, or not all of them, it ends the sessions that run a
// guarded clear alone (AttributesUnavailable says so); it never
// ends any other session, so the operator's own sessions (a planned
// failover's, the catch-up's) and the applications' survive it.
//
// The caller reads its server's flags after it returns nil: no clear of a
// promotion session it ended can change them any more, and no clear the
// server evaluated before is still pending (promotion_sessions.go). A
// session whose clear was not sent yet is found only by its attribute: the
// operator's promotion verifies its own session carries it.
func EndPromotionSessions(ctx context.Context, db *sql.DB) (PromotionSessionsEnded, error) {
	var out PromotionSessionsEnded
	tagged, err := listSessionIDs(ctx, db, promotionSessionsSQL, "list promotion sessions")
	if err != nil {
		if !performanceSchemaUnavailable(err) {
			return out, err
		}
		out.AttributesUnavailable = true
	}
	clearing, err := listSessionIDs(ctx, db, guardedClearSessionsSQL, "list guarded clears")
	if err != nil {
		return out, err
	}
	ids := append(tagged, clearing...)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	for _, id := range ids {
		if err := killConnection(ctx, db, id); err != nil {
			return out, err
		}
		out.IDs = append(out.IDs, id)
	}
	if len(ids) == 0 {
		return out, nil
	}
	if !out.AttributesUnavailable {
		// After the KILLs, so the read delays no end.
		out.AttributesUnavailable = connectAttrsUnavailable(ctx, db)
	}
	ticker := time.NewTicker(promotionSessionPoll)
	defer ticker.Stop()
	listed := ids
	for {
		now, err := listedSessions(ctx, db, ids)
		if err != nil {
			if ctx.Err() != nil {
				// The bound ended during a listing: the sessions last
				// seen are not known gone.
				return out, fmt.Errorf("%w: %v (%v)", ErrPromotionSessionsListed, listed, err)
			}
			return out, err
		}
		listed = now
		if len(listed) == 0 {
			return out, nil
		}
		select {
		case <-ctx.Done():
			return out, fmt.Errorf("%w: %v (%v)", ErrPromotionSessionsListed, listed, ctx.Err())
		case <-ticker.C:
		}
	}
}

// listSessionIDs runs query, which lists one session id per row.
func listSessionIDs(ctx context.Context, db *sql.DB, query, what string) ([]uint64, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer rows.Close()
	var ids []uint64
	for rows.Next() {
		var id sql.NullInt64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		if id.Valid && id.Int64 > 0 {
			ids = append(ids, uint64(id.Int64))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return ids, nil
}

// listedSessions returns which of ids are still in the process list.
func listedSessions(ctx context.Context, db *sql.DB, ids []uint64) ([]uint64, error) {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatUint(id, 10)
	}
	rows, err := db.QueryContext(ctx, "SELECT ID FROM information_schema.PROCESSLIST WHERE ID IN ("+strings.Join(parts, ",")+")")
	if err != nil {
		return nil, fmt.Errorf("list ended sessions: %w", err)
	}
	defer rows.Close()
	var listed []uint64
	for rows.Next() {
		var id uint64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list ended sessions: %w", err)
		}
		listed = append(listed, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list ended sessions: %w", err)
	}
	slices.Sort(listed)
	return listed, nil
}
