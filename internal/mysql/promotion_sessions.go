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
// session (EndPromotionSessions) and reads its flags only once none is
// listed. A session KILLed while it evaluates its statement never installs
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
	// Fallback: the connection attributes could not be read, so every
	// session but the server's own threads, the replication feeds and
	// the caller's was KILLed.
	Fallback bool
}

// promotionSessionsSQL lists the promotion sessions by their attribute.
const promotionSessionsSQL = "SELECT PROCESSLIST_ID FROM performance_schema.session_connect_attrs " +
	"WHERE ATTR_NAME = '" + programNameAttr + "' AND ATTR_VALUE = '" + ProgramNamePromotion + "' AND PROCESSLIST_ID <> CONNECTION_ID()"

// promotionFallbackSQL lists every session a fence may end when the
// attributes cannot be read.
const promotionFallbackSQL = "SELECT ID, COALESCE(USER, ''), COALESCE(COMMAND, '') FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID()"

// promotionSessionPoll is how often EndPromotionSessions looks whether the
// sessions it KILLed are gone.
const promotionSessionPoll = 25 * time.Millisecond

// EndPromotionSessions KILLs every session of db's server that carries
// program_name=ProgramNamePromotion, then waits until none of them is
// listed, or ctx ends (ErrPromotionSessionsListed). When the attributes
// cannot be read (performance_schema off, no privilege) it KILLs every
// session but the server's own threads, the replication feeds and its own,
// and waits for those: a promotion session cannot be told apart then.
//
// The caller reads its server's flags after it returns nil: no statement
// of a session it ended can change them any more (promotion_sessions.go).
func EndPromotionSessions(ctx context.Context, db *sql.DB) (PromotionSessionsEnded, error) {
	var out PromotionSessionsEnded
	ids, err := listPromotionSessions(ctx, db)
	if err != nil {
		if !performanceSchemaUnavailable(err) {
			return out, err
		}
		out.Fallback = true
		if ids, err = listFenceableSessions(ctx, db); err != nil {
			return out, err
		}
	}
	for _, id := range ids {
		if err := killConnection(ctx, db, id); err != nil {
			return out, err
		}
		out.IDs = append(out.IDs, id)
	}
	if len(ids) == 0 {
		return out, nil
	}
	ticker := time.NewTicker(promotionSessionPoll)
	defer ticker.Stop()
	for {
		listed, err := listedSessions(ctx, db, ids)
		if err != nil {
			return out, err
		}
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

func listPromotionSessions(ctx context.Context, db *sql.DB) ([]uint64, error) {
	rows, err := db.QueryContext(ctx, promotionSessionsSQL)
	if err != nil {
		return nil, fmt.Errorf("list promotion sessions: %w", err)
	}
	defer rows.Close()
	var ids []uint64
	for rows.Next() {
		var id sql.NullInt64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list promotion sessions: %w", err)
		}
		if id.Valid && id.Int64 > 0 {
			ids = append(ids, uint64(id.Int64))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list promotion sessions: %w", err)
	}
	return ids, nil
}

func listFenceableSessions(ctx context.Context, db *sql.DB) ([]uint64, error) {
	rows, err := db.QueryContext(ctx, promotionFallbackSQL)
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	defer rows.Close()
	var ids []uint64
	for rows.Next() {
		var s ProcessSession
		if err := rows.Scan(&s.ID, &s.User, &s.Command); err != nil {
			return nil, fmt.Errorf("list sessions: %w", err)
		}
		switch {
		case s.User == "", s.User == "system user", s.User == "event_scheduler":
		case s.Command == "Daemon", s.Command == "Binlog Dump", s.Command == "Binlog Dump GTID":
		default:
			ids = append(ids, s.ID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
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
