package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// The cohort drain (#392).
//
// After a site is fenced, the operator evicts the application sessions that
// were connected when it began, so a stale reader or an open transaction
// cannot hold row locks the site's applier will need once it replicates. It
// must not wait for sessions that connected afterwards: clients reconnect to
// a fenced server within the operator's poll interval, and so do the
// operator's own pool and the sidecar's. The old recovery drain ended only
// on a pass that found nothing to kill, which in practice never happened,
// so it always spent its whole budget.
//
// The drain therefore works on a cohort, the sessions present at its first
// pass, and ends once every one of them is gone. Processlist ids are
// assigned in increasing order for the life of a server process, so a
// session that connects later never takes a cohort id; a server that
// restarted has ended every cohort session, which the drain detects from
// the server's identity (server_uuid, hostname and boot time).
//
// Sessions the drain never evicts, at any pass: its own connection, server
// threads ('system user', event_scheduler, Daemon), replication feeds
// (Binlog Dump), and Bloodraven's own sessions, which carry the connection
// attribute program_name=bloodraven-operator or bloodraven-sidecar
// (ProgramNameOperator, ProgramNameSidecar; set by the operator's checker
// and the sidecar's pool). A client that sets that attribute itself escapes
// the drain, which is harmless: super_read_only already stops its writes,
// and the drain is about locks, not write safety.
//
// Checker.KillAppConnections is unchanged and is not this primitive: the
// bootstrap path kills every session before CLONE.

// Connection attribute values that mark Bloodraven's own sessions. The
// attribute name is program_name, the one MySQL clients use for it.
const (
	ProgramNameOperator = "bloodraven-operator"
	ProgramNameSidecar  = "bloodraven-sidecar"
	// ProgramNamePromotion marks the operator's emergency promotion
	// sessions (Checker.PinPromotionSession): a demoted or self-fencing
	// site's sidecar ends them before it reports its fence
	// (EndPromotionSessions, promotion_sessions.go).
	ProgramNamePromotion = "bloodraven-operator-promotion"
	programNameAttr      = "program_name"
)

// Drain completion reasons (DrainPass.Reason).
const (
	// DrainCohortGone: no session of the cohort is connected any more.
	DrainCohortGone = "cohortGone"
	// DrainServerRestarted: the server answering is not the one the cohort
	// was taken on (another server_uuid, hostname or boot time), so every
	// cohort session has ended with the old process.
	DrainServerRestarted = "serverRestarted"
)

// bootTimeTolerance absorbs the jitter of NOW() - Uptime, which is read at
// one-second resolution.
const bootTimeTolerance = 2

// DrainCohort is the state of one drain across its passes. The zero value
// is a drain that has not taken its cohort yet; the first pass takes it.
// It is owned by one caller at a time and is not safe for concurrent use.
type DrainCohort struct {
	// ServerUUID, Hostname and BootUnix identify the server the cohort was
	// taken on. BootUnix is the server's start time in Unix seconds, 0 when
	// the server did not report it.
	ServerUUID string
	Hostname   string
	BootUnix   int64
	// IDs are the cohort's processlist ids; the value is true once this
	// drain's KILL of the session succeeded.
	IDs     map[uint64]bool
	started bool
}

// Started reports whether the cohort has been taken.
func (c *DrainCohort) Started() bool { return c != nil && c.started }

// DrainPass is the outcome of one pass.
type DrainPass struct {
	// Killed is the number of cohort sessions this pass killed.
	Killed int
	// Remaining is the number of cohort sessions still connected when this
	// pass listed them, sessions it then killed and sessions already
	// killed but not yet ended included. Zero when Complete.
	Remaining int
	// Complete reports that no cohort session is left; Reason says why.
	Complete bool
	Reason   string
	// ConnectAttrsUnavailable reports that the server's connection
	// attributes (performance_schema.session_connect_attrs) could not be
	// read, so Bloodraven's own sessions could not be told apart: when the
	// cohort is taken on such a pass, it includes them.
	ConnectAttrsUnavailable bool
}

// AppSessionDrainer runs one cohort drain pass on one connection. The
// pinned Session of the production checker implements it; callers
// type-assert a pinned Session (Checker.PinSession) for it.
type AppSessionDrainer interface {
	// DrainAppSessions runs one pass: it reads the server's identity, takes
	// the cohort on the first pass, and kills each cohort session it has
	// not killed yet. An error means the pass learned nothing it can act
	// on (the identity or the session list could not be read, or the
	// connection broke); it never completes the drain.
	DrainAppSessions(ctx context.Context, c *DrainCohort) (DrainPass, error)
}

var _ AppSessionDrainer = (*connSession)(nil)

// DrainIdentity identifies the server a pass ran on. BootUnix 0 means
// unknown.
type DrainIdentity struct {
	ServerUUID string
	Hostname   string
	BootUnix   int64
}

// ProcessSession is one row of the server's session list, as a drain pass
// sees it. ProgramName is the session's program_name connection attribute
// ("" when it has none, or when attributes could not be read).
type ProcessSession struct {
	ID          uint64
	User        string
	Command     string
	ProgramName string
}

// drainExempt reports whether the drain never evicts s: server threads,
// replication feeds, and Bloodraven's own sessions.
func drainExempt(s ProcessSession) bool {
	switch s.User {
	case "system user", "event_scheduler":
		return true
	}
	switch s.Command {
	case "Daemon", "Binlog Dump", "Binlog Dump GTID":
		return true
	}
	switch s.ProgramName {
	case ProgramNameOperator, ProgramNameSidecar, ProgramNamePromotion:
		return true
	}
	return false
}

// sameServer reports whether id is the server the cohort was taken on.
// Each field is compared only when both sides know it.
func (c *DrainCohort) sameServer(id DrainIdentity) bool {
	if c.ServerUUID != "" && id.ServerUUID != "" && !strings.EqualFold(c.ServerUUID, id.ServerUUID) {
		return false
	}
	if c.Hostname != "" && id.Hostname != "" && c.Hostname != id.Hostname {
		return false
	}
	if c.BootUnix != 0 && id.BootUnix != 0 {
		d := c.BootUnix - id.BootUnix
		if d > bootTimeTolerance || d < -bootTimeTolerance {
			return false
		}
	}
	return true
}

// ObserveDrainPass applies one pass's observations to the cohort: the
// identity of the server, and its session list (the pass's own connection
// already left out). It returns the cohort sessions to kill now, and the
// pass's outcome before those kills (Killed is 0; the caller counts the
// kills that succeed, and marks each with MarkKilled).
//
// It is the whole decision of a pass, shared by the production session and
// the test doubles, so they cannot disagree on what the drain counts.
func (c *DrainCohort) ObserveDrainPass(id DrainIdentity, sessions []ProcessSession) (kill []uint64, pass DrainPass) {
	if !c.started {
		c.ServerUUID, c.Hostname, c.BootUnix = id.ServerUUID, id.Hostname, id.BootUnix
		c.IDs = make(map[uint64]bool)
		for _, s := range sessions {
			if !drainExempt(s) {
				c.IDs[s.ID] = false
			}
		}
		c.started = true
	} else if !c.sameServer(id) {
		c.IDs = map[uint64]bool{}
		return nil, DrainPass{Complete: true, Reason: DrainServerRestarted}
	}
	present := make(map[uint64]bool, len(sessions))
	for _, s := range sessions {
		killed, inCohort := c.IDs[s.ID]
		if !inCohort {
			continue
		}
		if drainExempt(s) {
			// The same id cannot belong to another session while the
			// server runs, but a session can turn into a replication
			// feed (a replica's connection that the first pass caught
			// before its Binlog Dump command) or show a tag the first
			// pass could not read. It is not an application session.
			delete(c.IDs, s.ID)
			continue
		}
		present[s.ID] = true
		if !killed && s.Command != "Killed" {
			kill = append(kill, s.ID)
		}
	}
	for cid := range c.IDs {
		if !present[cid] {
			delete(c.IDs, cid)
		}
	}
	pass.Remaining = len(c.IDs)
	if pass.Remaining == 0 {
		pass.Complete, pass.Reason = true, DrainCohortGone
	}
	return kill, pass
}

// MarkKilled records that this drain's KILL of a cohort session succeeded.
func (c *DrainCohort) MarkKilled(id uint64) {
	if _, ok := c.IDs[id]; ok {
		c.IDs[id] = true
	}
}

// MySQL error numbers the drain handles.
const (
	errNoSuchThread     = 1094 // ER_NO_SUCH_THREAD: the session ended before the KILL
	errTableAccessDeny  = 1142 // ER_TABLEACCESS_DENIED_ERROR
	errNoSuchTable      = 1146 // ER_NO_SUCH_TABLE
	errUnknownTable     = 1109 // ER_UNKNOWN_TABLE
	errBadDB            = 1049 // ER_BAD_DB_ERROR
	errDBAccessDenied   = 1044 // ER_DBACCESS_DENIED_ERROR
	errPerfSchemaAbsent = 1683 // ER_WRONG_PERFSCHEMA_USAGE
)

// performanceSchemaUnavailable reports whether err says the statement could
// not read performance_schema (no table, no privilege, disabled), as
// opposed to a broken connection.
func performanceSchemaUnavailable(err error) bool {
	var myErr *mysqldriver.MySQLError
	if !errors.As(err, &myErr) {
		return false
	}
	switch myErr.Number {
	case errTableAccessDeny, errNoSuchTable, errUnknownTable, errBadDB, errDBAccessDenied, errPerfSchemaAbsent, errSpecificAccessDenied:
		return true
	}
	return false
}

const (
	drainIdentitySQL = "SELECT @@server_uuid, @@hostname, " +
		"(SELECT CAST(UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS UNSIGNED) AS SIGNED) " +
		"FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime')"
	drainIdentityFallbackSQL = "SELECT @@server_uuid, @@hostname"
	drainSessionsSQL         = "SELECT ID, USER, COMMAND FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID()"
	drainProgramNamesSQL     = "SELECT PROCESSLIST_ID, ATTR_VALUE FROM performance_schema.session_connect_attrs " +
		"WHERE ATTR_NAME = '" + programNameAttr + "' AND PROCESSLIST_ID <> CONNECTION_ID()"
)

// DrainAppSessions implements AppSessionDrainer on the pinned connection:
// every statement of the pass runs on it, and the session list is read in
// full and its rows closed before the first KILL.
func (s *connSession) DrainAppSessions(ctx context.Context, c *DrainCohort) (DrainPass, error) {
	id, err := readDrainIdentity(ctx, s.conn)
	if err != nil {
		return DrainPass{}, err
	}
	sessions, attrsOK, err := listDrainSessions(ctx, s.conn)
	if err != nil {
		return DrainPass{}, err
	}
	kill, pass := c.ObserveDrainPass(id, sessions)
	pass.ConnectAttrsUnavailable = !attrsOK
	for _, pid := range kill {
		_, err := s.conn.ExecContext(ctx, fmt.Sprintf("KILL %d", pid))
		if err == nil {
			c.MarkKilled(pid)
			pass.Killed++
			continue
		}
		var myErr *mysqldriver.MySQLError
		if errors.As(err, &myErr) {
			if myErr.Number == errNoSuchThread {
				// Gone already; the next pass's list no longer shows it.
				c.MarkKilled(pid)
			}
			// Any other refusal (no privilege, say) is retried next pass.
			continue
		}
		// The connection broke: the pass is incomplete, and the cohort
		// keeps what it recorded. The next pass resumes on a new one.
		return pass, fmt.Errorf("kill session %d: %w", pid, err)
	}
	return pass, nil
}

func readDrainIdentity(ctx context.Context, conn *sql.Conn) (DrainIdentity, error) {
	var id DrainIdentity
	var boot sql.NullInt64
	err := conn.QueryRowContext(ctx, drainIdentitySQL).Scan(&id.ServerUUID, &id.Hostname, &boot)
	if err != nil {
		if !performanceSchemaUnavailable(err) {
			return DrainIdentity{}, fmt.Errorf("read server identity: %w", err)
		}
		// No boot time without performance_schema: the server_uuid and
		// hostname still tell a replaced server apart.
		if err := conn.QueryRowContext(ctx, drainIdentityFallbackSQL).Scan(&id.ServerUUID, &id.Hostname); err != nil {
			return DrainIdentity{}, fmt.Errorf("read server identity: %w", err)
		}
		boot = sql.NullInt64{}
	}
	id.ServerUUID = strings.TrimSpace(id.ServerUUID)
	id.Hostname = strings.TrimSpace(id.Hostname)
	if boot.Valid && boot.Int64 > 0 {
		id.BootUnix = boot.Int64
	}
	return id, nil
}

// listDrainSessions reads the session list and the program_name attribute
// of each session, both in full, closing their rows before it returns.
// attrsOK is false when the attributes could not be read.
func listDrainSessions(ctx context.Context, conn *sql.Conn) (sessions []ProcessSession, attrsOK bool, err error) {
	rows, err := conn.QueryContext(ctx, drainSessionsSQL)
	if err != nil {
		return nil, false, fmt.Errorf("list sessions: %w", err)
	}
	for rows.Next() {
		var s ProcessSession
		var user, command sql.NullString
		if err := rows.Scan(&s.ID, &user, &command); err != nil {
			_ = rows.Close()
			return nil, false, fmt.Errorf("list sessions: %w", err)
		}
		s.User, s.Command = user.String, command.String
		sessions = append(sessions, s)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, false, fmt.Errorf("list sessions: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, false, fmt.Errorf("list sessions: %w", err)
	}

	programs, err := readProgramNames(ctx, conn)
	if err != nil {
		if !performanceSchemaUnavailable(err) {
			return nil, false, err
		}
		return sessions, false, nil
	}
	for i := range sessions {
		sessions[i].ProgramName = programs[sessions[i].ID]
	}
	return sessions, true, nil
}

func readProgramNames(ctx context.Context, conn *sql.Conn) (map[uint64]string, error) {
	rows, err := conn.QueryContext(ctx, drainProgramNamesSQL)
	if err != nil {
		return nil, fmt.Errorf("read connection attributes: %w", err)
	}
	programs := make(map[uint64]string)
	for rows.Next() {
		var pid sql.NullInt64
		var value sql.NullString
		if err := rows.Scan(&pid, &value); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("read connection attributes: %w", err)
		}
		if pid.Valid && pid.Int64 > 0 {
			programs[uint64(pid.Int64)] = value.String
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("read connection attributes: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("read connection attributes: %w", err)
	}
	return programs, nil
}

// WithProgramName returns the go-sql-driver connectionAttributes value
// attrs (comma-separated key:value pairs) with program_name set to name,
// replacing any program_name it had.
func WithProgramName(attrs, name string) string {
	var kept []string
	for _, kv := range strings.Split(attrs, ",") {
		if kv == "" {
			continue
		}
		if k, _, _ := strings.Cut(kv, ":"); strings.TrimSpace(k) == programNameAttr {
			continue
		}
		kept = append(kept, kv)
	}
	return strings.Join(append(kept, programNameAttr+":"+name), ",")
}
