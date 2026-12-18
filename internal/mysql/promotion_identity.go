package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// The emergency promotion records which session of which server
// incarnation sent its clears (the attempt marker), so a successor can
// prove what that session can still do: the session's CONNECTION_ID() and
// the server's start time are read in the same statement as the
// promotion's GTID snapshot. A session id is unique for the life of one
// mysqld process, and the start time tells a restarted process (whose
// sessions all ended, whatever their ids) from the same one.
//
// These are optional interfaces, as IdentityProber is: the Checker and
// Session interfaces are unchanged, a pinned session of the production
// checker implements all of them, and a fake without them tells the caller
// less (ErrSessionUnsupported).

// SessionIdentity is a server's identity as one session reads it: its
// server_uuid, @@hostname, start time (BootTime, Unix seconds; 0 when the
// server did not report it), the reading session's own id, and the
// server's clock at the statement (ServerTimeMicros, Unix microseconds;
// 0 unknown), which bounds the promotion's clears (GuardedClearer).
type SessionIdentity struct {
	ServerUUID       string
	Hostname         string
	BootTime         int64
	ConnectionID     uint64
	ServerTimeMicros int64
}

// SameBoot reports whether two start times describe the same mysqld
// process: both known and within bootTimeTolerance of each other. Unknown
// on either side is not the same boot.
func SameBoot(a, b int64) bool {
	if a == 0 || b == 0 {
		return false
	}
	d := a - b
	return d <= bootTimeTolerance && d >= -bootTimeTolerance
}

// PromotionSnapshotReader is the optional part of a Session that reads the
// GTID snapshot together with the session's id, the server's start time
// and its hostname (GTIDSnapshot.ConnectionID, BootTime, Hostname), in one
// statement.
type PromotionSnapshotReader interface {
	ReadPromotionSnapshot(ctx context.Context) (GTIDSnapshot, error)
}

// SessionIdentityReader is the optional part of a Session that reads
// SessionIdentity: the promotion's identity when its GTID read failed, and
// the identity a successor compares with a recorded attempt.
type SessionIdentityReader interface {
	ReadSessionIdentity(ctx context.Context) (SessionIdentity, error)
}

// ConnectionKiller is the optional part of a Session or Checker that ends
// one session of its server: KILL <id>. A session already gone (ER_NO_SUCH_THREAD)
// counts as ended, so the call returns nil.
type ConnectionKiller interface {
	KillConnection(ctx context.Context, id uint64) error
}

// ConnectionLister is the optional part of a Session or Checker that reports
// whether a session id is still in the server's process list.
type ConnectionLister interface {
	ConnectionListed(ctx context.Context, id uint64) (bool, error)
}

// SessionDiscarder is the optional part of a Session whose connection can
// be closed instead of returned to its pool when the session is closed.
// The emergency promotion discards its session once it has sent STOP
// REPLICA: the server then ends the thread, so the id the attempt marker
// records is never reused by a pooled read, and a successor that finds it
// listed knows it is that session.
type SessionDiscarder interface {
	DiscardOnClose()
}

// serverTimeMicrosExpr is the server's clock at the start of the statement
// it is part of, in Unix microseconds. UNIX_TIMESTAMP() (no argument) and
// NOW(6) both read the statement's start time; the time zone of NOW(6)
// shifts it by whole minutes only, so its microseconds are the start
// time's. No time zone conversion is involved, so a daylight saving change
// on the server cannot make it ambiguous.
const serverTimeMicrosExpr = "CAST(UNIX_TIMESTAMP() AS SIGNED) * 1000000 + MICROSECOND(NOW(6))"

const (
	promotionSnapshotSQL = "SELECT @@server_uuid, @@global.gtid_executed, CONNECTION_ID(), @@hostname, " +
		serverTimeMicrosExpr + ", " +
		"(SELECT CAST(UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS UNSIGNED) AS SIGNED) " +
		"FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime')"
	promotionSnapshotFallbackSQL = "SELECT @@server_uuid, @@global.gtid_executed, CONNECTION_ID(), @@hostname, " + serverTimeMicrosExpr
	sessionIdentitySQL           = "SELECT @@server_uuid, @@hostname, CONNECTION_ID(), " + serverTimeMicrosExpr + ", " +
		"(SELECT CAST(UNIX_TIMESTAMP() - CAST(VARIABLE_VALUE AS UNSIGNED) AS SIGNED) " +
		"FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime')"
	sessionIdentityFallbackSQL = "SELECT @@server_uuid, @@hostname, CONNECTION_ID(), " + serverTimeMicrosExpr
	connectionListedSQL        = "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?"
)

// readPromotionSnapshot reads the snapshot with the session id and boot
// time. Without performance_schema the boot time is 0 and the rest is read.
func readPromotionSnapshot(ctx context.Context, r sqlRunner) (GTIDSnapshot, error) {
	var snap GTIDSnapshot
	var boot sql.NullInt64
	err := r.QueryRowContext(ctx, promotionSnapshotSQL).Scan(&snap.ServerUUID, &snap.GtidExecuted, &snap.ConnectionID, &snap.Hostname, &snap.ServerTimeMicros, &boot)
	if err != nil {
		if !performanceSchemaUnavailable(err) {
			return GTIDSnapshot{}, fmt.Errorf("query server_uuid, gtid_executed, connection id and boot time: %w", err)
		}
		snap = GTIDSnapshot{}
		boot = sql.NullInt64{}
		if err := r.QueryRowContext(ctx, promotionSnapshotFallbackSQL).Scan(&snap.ServerUUID, &snap.GtidExecuted, &snap.ConnectionID, &snap.Hostname, &snap.ServerTimeMicros); err != nil {
			return GTIDSnapshot{}, fmt.Errorf("query server_uuid, gtid_executed and connection id: %w", err)
		}
	}
	snap.ServerUUID = strings.TrimSpace(snap.ServerUUID)
	snap.GtidExecuted = strings.TrimSpace(snap.GtidExecuted)
	snap.Hostname = strings.TrimSpace(snap.Hostname)
	if boot.Valid && boot.Int64 > 0 {
		snap.BootTime = boot.Int64
	}
	return snap, nil
}

// readSessionIdentity reads SessionIdentity on r.
func readSessionIdentity(ctx context.Context, r sqlRunner) (SessionIdentity, error) {
	var id SessionIdentity
	var boot sql.NullInt64
	err := r.QueryRowContext(ctx, sessionIdentitySQL).Scan(&id.ServerUUID, &id.Hostname, &id.ConnectionID, &id.ServerTimeMicros, &boot)
	if err != nil {
		if !performanceSchemaUnavailable(err) {
			return SessionIdentity{}, fmt.Errorf("read session identity: %w", err)
		}
		id = SessionIdentity{}
		boot = sql.NullInt64{}
		if err := r.QueryRowContext(ctx, sessionIdentityFallbackSQL).Scan(&id.ServerUUID, &id.Hostname, &id.ConnectionID, &id.ServerTimeMicros); err != nil {
			return SessionIdentity{}, fmt.Errorf("read session identity: %w", err)
		}
	}
	id.ServerUUID = strings.TrimSpace(id.ServerUUID)
	id.Hostname = strings.TrimSpace(id.Hostname)
	if boot.Valid && boot.Int64 > 0 {
		id.BootTime = boot.Int64
	}
	return id, nil
}

// killConnection sends KILL id on r; ER_NO_SUCH_THREAD means the session
// is gone already.
func killConnection(ctx context.Context, r sqlRunner, id uint64) error {
	if id == 0 {
		return errors.New("kill connection: no session id")
	}
	if _, err := r.ExecContext(ctx, fmt.Sprintf("KILL %d", id)); err != nil {
		var myErr *mysqldriver.MySQLError
		if errors.As(err, &myErr) && myErr.Number == errNoSuchThread {
			return nil
		}
		return fmt.Errorf("kill connection %d: %w", id, err)
	}
	return nil
}

// connectionListed reports whether id is in the process list r reads.
func connectionListed(ctx context.Context, r sqlRunner, id uint64) (bool, error) {
	var n int64
	if err := r.QueryRowContext(ctx, connectionListedSQL, id).Scan(&n); err != nil {
		return false, fmt.Errorf("list connection %d: %w", id, err)
	}
	return n > 0, nil
}

// ReadPromotionSnapshot reads the snapshot of the server the session is
// pinned to, with the session's id, the server's start time and hostname.
func (s *connSession) ReadPromotionSnapshot(ctx context.Context) (GTIDSnapshot, error) {
	return readPromotionSnapshot(ctx, s.conn)
}

// ReadSessionIdentity reads the identity of the server the session is
// pinned to, and the session's id.
func (s *connSession) ReadSessionIdentity(ctx context.Context) (SessionIdentity, error) {
	return readSessionIdentity(ctx, s.conn)
}

// KillConnection ends session id of the server the session is pinned to.
func (s *connSession) KillConnection(ctx context.Context, id uint64) error {
	return killConnection(ctx, s.conn, id)
}

// ConnectionListed reports whether session id is in the process list of the
// server the session is pinned to.
func (s *connSession) ConnectionListed(ctx context.Context, id uint64) (bool, error) {
	return connectionListed(ctx, s.conn, id)
}

// DiscardOnClose makes Close discard the connection instead of returning
// it to the pool.
func (s *connSession) DiscardOnClose() { s.discard = true }

// KillConnection ends session id through the pool.
func (m *checker) KillConnection(ctx context.Context, id uint64) error {
	return killConnection(ctx, m.db, id)
}

// ConnectionListed reports through the pool whether session id is listed.
func (m *checker) ConnectionListed(ctx context.Context, id uint64) (bool, error) {
	return connectionListed(ctx, m.db, id)
}

// ReadPromotionSnapshot sends the read through the Checker when it
// implements PromotionSnapshotReader, and otherwise returns
// ErrSessionUnsupported.
func (s checkerSession) ReadPromotionSnapshot(ctx context.Context) (GTIDSnapshot, error) {
	if r, ok := s.c.(PromotionSnapshotReader); ok {
		return r.ReadPromotionSnapshot(ctx)
	}
	return GTIDSnapshot{}, ErrSessionUnsupported
}

// ReadSessionIdentity sends the read through the Checker when it
// implements SessionIdentityReader, and otherwise returns
// ErrSessionUnsupported.
func (s checkerSession) ReadSessionIdentity(ctx context.Context) (SessionIdentity, error) {
	if r, ok := s.c.(SessionIdentityReader); ok {
		return r.ReadSessionIdentity(ctx)
	}
	return SessionIdentity{}, ErrSessionUnsupported
}

// KillConnection sends the KILL through the Checker when it implements
// ConnectionKiller, and otherwise returns ErrSessionUnsupported.
func (s checkerSession) KillConnection(ctx context.Context, id uint64) error {
	if k, ok := s.c.(ConnectionKiller); ok {
		return k.KillConnection(ctx, id)
	}
	return ErrSessionUnsupported
}

// ConnectionListed asks the Checker when it implements ConnectionLister,
// and otherwise returns ErrSessionUnsupported.
func (s checkerSession) ConnectionListed(ctx context.Context, id uint64) (bool, error) {
	if l, ok := s.c.(ConnectionLister); ok {
		return l.ConnectionListed(ctx, id)
	}
	return false, ErrSessionUnsupported
}

// GuardedClearer is the optional part of a Session that clears the
// read-only flags only while the server's own clock is before a deadline
// (Unix microseconds on that clock): each clear is one statement whose
// value the server computes when it starts to run the statement,
//
//	SET GLOBAL super_read_only = IF(<server time> < deadline, 0, @@global.super_read_only)
//
// so a clear that reaches the server late (held in a socket, behind a
// partition, or queued behind another statement on its session) leaves the
// flag as it finds it. The bound is the moment the server evaluates the
// value, not the moment it installs it: SET GLOBAL evaluates every value
// first, then takes LOCK_global_system_variables and installs them, so a
// thread that evaluated a clear before the deadline and then stalled can
// still install it after the deadline (and a cleared read_only clears
// super_read_only too). The deadline therefore bounds the clears only
// together with the end of the session that sent them: the promotion runs
// on a session the sidecars can find (PinPromotionSession), and a sidecar
// that must fence ends it before it reads its flags (EndPromotionSessions,
// promotion_sessions.go). The deadline remains the bound for the operator's
// own waits (emergency_attempt.go: attemptClearsLiveUntil), and the
// resolution's KILL ends the session where it reaches the candidate
// (plans/final.md §2.4).
type GuardedClearer interface {
	ClearSuperReadOnlyBefore(ctx context.Context, serverDeadlineMicros int64) error
	ClearReadOnlyBefore(ctx context.Context, serverDeadlineMicros int64) error
}

// guardedClearSQL is the statement of a guarded clear of variable. It
// starts with guardedClearPrefix, by which a sidecar finds a running clear
// whatever its session's attributes (EndPromotionSessions).
func guardedClearSQL(variable string, deadlineMicros int64) string {
	return fmt.Sprintf("%s%d, 0, @@global.%s)", guardedClearPrefix(variable), deadlineMicros, variable)
}

// guardedClearPrefix is the fixed start of a guarded clear of variable,
// up to its deadline.
func guardedClearPrefix(variable string) string {
	return fmt.Sprintf("SET GLOBAL %s = IF(%s < ", variable, serverTimeMicrosExpr)
}

// ClearSuperReadOnlyBefore clears super_read_only unless the server's clock
// has reached deadline.
func (s *connSession) ClearSuperReadOnlyBefore(ctx context.Context, deadline int64) error {
	if deadline <= 0 {
		return errors.New("clear super_read_only: no deadline")
	}
	if _, err := s.conn.ExecContext(ctx, guardedClearSQL("super_read_only", deadline)); err != nil {
		return fmt.Errorf("SET GLOBAL super_read_only (until %d): %w", deadline, err)
	}
	return nil
}

// ClearReadOnlyBefore clears read_only unless the server's clock has
// reached deadline.
func (s *connSession) ClearReadOnlyBefore(ctx context.Context, deadline int64) error {
	if deadline <= 0 {
		return errors.New("clear read_only: no deadline")
	}
	if _, err := s.conn.ExecContext(ctx, guardedClearSQL("read_only", deadline)); err != nil {
		return fmt.Errorf("SET GLOBAL read_only (until %d): %w", deadline, err)
	}
	return nil
}

// connSession is a FenceSession (readonly_flags.go) on its pinned
// connection, so the operator's own raises of super_read_only run
// RunFence: the bounded lock wait, the rotation check and the read-back
// the sidecar's fence runs.
var _ FenceSession = (*connSession)(nil)

// ReadFenceState reads the pinned server's identity, both flags and its
// running master key rotations.
func (s *connSession) ReadFenceState(ctx context.Context) (FenceState, error) {
	return sqlFenceSession{s.conn}.ReadFenceState(ctx)
}

// RaiseSuperReadOnly shortens the session's lock_wait_timeout to
// FenceLockWaitSeconds, then sets super_read_only=ON. The session's
// variables change, so its connection is discarded at Close.
func (s *connSession) RaiseSuperReadOnly(ctx context.Context) error {
	s.discard = true
	return sqlFenceSession{s.conn}.RaiseSuperReadOnly(ctx)
}

// ReadSuperReadOnly reads @@global.super_read_only on the pinned session.
func (s *connSession) ReadSuperReadOnly(ctx context.Context) (bool, error) {
	return sqlFenceSession{s.conn}.ReadSuperReadOnly(ctx)
}

// Discard makes Close discard the connection.
func (s *connSession) Discard() { s.discard = true }
