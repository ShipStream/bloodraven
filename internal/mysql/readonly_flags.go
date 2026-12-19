package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// CheckReadOnlyFlags reads @@global.read_only and @@global.super_read_only
// in one statement. The topology poll's liveness probe uses it, when a
// checker implements it, in place of CheckReadOnly: the same round trip
// then also samples the fence of a read-only follower (the operator's
// follower fence audit). readOnly is what CheckReadOnly reports.
func (m *checker) CheckReadOnlyFlags(ctx context.Context) (readOnly, superReadOnly bool, err error) {
	return checkReadOnlyFlags(ctx, m.db)
}

func checkReadOnlyFlags(ctx context.Context, r sqlRunner) (readOnly, superReadOnly bool, err error) {
	var ro, sro int
	if err := r.QueryRowContext(ctx, "SELECT @@global.read_only, @@global.super_read_only").Scan(&ro, &sro); err != nil {
		return false, false, fmt.Errorf("query read_only and super_read_only: %w", err)
	}
	return ro == 1, sro == 1, nil
}

// keyRotationStatementPattern matches the text of an ALTER INSTANCE ROTATE
// INNODB MASTER KEY statement as PROCESSLIST shows it, whoever sent it:
// leading blanks and /* */ comments, then the statement, in any case. It
// is anchored, so it never matches the query that searches for it (or any
// other statement that merely mentions it). It is passed as a parameter,
// never quoted into the query text, so no sql_mode changes its meaning.
const keyRotationStatementPattern = `^\s*(/\*.*?\*/\s*)*ALTER\s+INSTANCE\s+ROTATE\s+INNODB\s+MASTER\s+KEY\b`

// runningKeyRotations returns the PROCESSLIST ids of the sessions running
// ALTER INSTANCE ROTATE INNODB MASTER KEY on the server, any actor's: this
// or an earlier operator process, a sidecar, an administrator. A rotation
// runs to its end whatever its client does (a KILLed session stays listed,
// as Killed, until the rotation completes), and while it runs a SET GLOBAL
// super_read_only=ON waits behind it for the global read lock, stalling
// the replica's applier: no fence write is sent to a server for which this
// is not empty. Seeing other users' sessions needs the PROCESS privilege,
// which the operator account has.
func runningKeyRotations(ctx context.Context, q RowsQuerier) ([]uint64, error) {
	rows, err := q.QueryContext(ctx,
		"SELECT ID FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() AND REGEXP_LIKE(INFO, ?, 'i')",
		keyRotationStatementPattern)
	if err != nil {
		return nil, fmt.Errorf("list running master key rotations: %w", err)
	}
	defer rows.Close()
	var ids []uint64
	for rows.Next() {
		var id uint64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list running master key rotations: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list running master key rotations: %w", err)
	}
	return ids, nil
}

// FollowerFenceResult reports what FenceReadOnlyFollower found and did.
type FollowerFenceResult struct {
	ServerUUID string
	// ReadOnly and SuperReadOnly are the flags as read before any write.
	ReadOnly      bool
	SuperReadOnly bool
	// RotationRunning: a master key rotation runs on the server
	// (RunningSessions), so nothing was written.
	RotationRunning bool
	RunningSessions []uint64
	// Raised: super_read_only was set ON and read back ON.
	Raised bool
}

// Fenced reports whether the server ended at read_only=ON with
// super_read_only=ON: it read so, or the fence was raised.
func (r FollowerFenceResult) Fenced() bool {
	return r.ReadOnly && (r.SuperReadOnly || r.Raised)
}

// FenceReadOnlyFollower sets super_read_only ON on a follower that reads
// read_only=ON and super_read_only=OFF (mysqld's own boot state for a
// replica, or a fence that a lift left down), on one pinned session:
//
//  1. read @@server_uuid, both flags and the running rotations
//     (runningKeyRotations);
//  2. a running rotation: nothing is written (RotationRunning). Its
//     owner, or a later call, raises the fence once it has ended;
//  3. read_only=OFF (a writable server, not a follower) or
//     super_read_only=ON: nothing to do;
//  4. otherwise SET SESSION lock_wait_timeout = 2 (a write that does
//     queue behind a rotation started meanwhile then gives up on the
//     server too), SET GLOBAL super_read_only = ON and read it back.
//
// ctx bounds every step. The session is discarded after a write. The
// caller serializes this with everything else that changes
// super_read_only on the server (the follower-mutation gate) and decides
// first that the server is a follower no one promotes meanwhile: steps 1
// and 4 are separate statements.
func (m *checker) FenceReadOnlyFollower(ctx context.Context) (FollowerFenceResult, error) {
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return FollowerFenceResult{}, fmt.Errorf("pin connection: %w", err)
	}
	defer conn.Close()
	return fenceReadOnlyFollower(ctx, conn)
}

func fenceReadOnlyFollower(ctx context.Context, conn pinnedConn) (FollowerFenceResult, error) {
	var res FollowerFenceResult
	var ro, sro int
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid, @@global.read_only, @@global.super_read_only").Scan(&res.ServerUUID, &ro, &sro); err != nil {
		return res, fmt.Errorf("query server identity and read-only flags: %w", err)
	}
	res.ServerUUID = strings.TrimSpace(res.ServerUUID)
	res.ReadOnly, res.SuperReadOnly = ro == 1, sro == 1
	running, err := runningKeyRotations(ctx, conn)
	if err != nil {
		return res, err
	}
	if len(running) > 0 {
		res.RotationRunning = true
		res.RunningSessions = running
		return res, nil
	}
	if !res.ReadOnly || res.SuperReadOnly {
		return res, nil
	}
	if err := raiseFollowerFence(ctx, conn); err != nil {
		return res, err
	}
	res.Raised = true
	return res, nil
}

// raiseFollowerFence sets super_read_only ON on conn and reads it back,
// under ctx, with the session's lock_wait_timeout shortened first. The
// session is discarded afterwards.
func raiseFollowerFence(ctx context.Context, conn pinnedConn) error {
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }) }()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", followerMasterKeyLockWaitSeconds)); err != nil {
		return fmt.Errorf("shorten the session's lock wait: %w", err)
	}
	setErr := setSuperReadOnly(ctx, conn, true)
	on, readErr := checkSuperReadOnly(ctx, conn)
	if readErr == nil && on {
		return nil
	}
	if readErr == nil {
		readErr = errors.New("super_read_only reads OFF")
	}
	return errors.Join(setErr, readErr)
}

// KeyRotationQuiescence is what KeyRotationQuiescence found: whether a
// master key rotation can still run, or still start, on the server.
type KeyRotationQuiescence struct {
	// ServerUUID is the server's @@server_uuid now.
	ServerUUID string
	// RunningSessions are the sessions running a master key rotation
	// (runningKeyRotations), any actor's.
	RunningSessions []uint64
	// SessionListed: the session that sent the operator's rotation is
	// still listed on the same server. Its statement may not have started
	// yet (a client that gave up right after sending it), so it could
	// still store a key.
	SessionListed bool
}

// Quiet reports whether no rotation runs and none can start from the
// session that sent the operator's.
func (q KeyRotationQuiescence) Quiet() bool {
	return len(q.RunningSessions) == 0 && !q.SessionListed
}

// KeyRotationQuiescence reads, without writing anything, whether a master
// key rotation still runs on the server or can still start from session
// sessionID, the one that sent the operator's rotation on the server
// serverUUID (0 when unknown). A server with another server_uuid has
// restarted, which ended that session. A direct pod replacement of a
// replica whose rotation's fence is owed asks this first: replacing the
// pod while MySQL re-wraps the tablespace keys, or before a pending
// rotation stores its key, loses the key with the pod's keyring.
func (m *checker) KeyRotationQuiescence(ctx context.Context, serverUUID string, sessionID uint64) (KeyRotationQuiescence, error) {
	return keyRotationQuiescence(ctx, m.db, serverUUID, sessionID)
}

func keyRotationQuiescence(ctx context.Context, q sqlRunner, serverUUID string, sessionID uint64) (KeyRotationQuiescence, error) {
	var res KeyRotationQuiescence
	if err := q.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&res.ServerUUID); err != nil {
		return res, fmt.Errorf("read the server's identity: %w", err)
	}
	res.ServerUUID = strings.TrimSpace(res.ServerUUID)
	running, err := runningKeyRotations(ctx, q)
	if err != nil {
		return res, err
	}
	res.RunningSessions = running
	if sessionID != 0 && (serverUUID == "" || serverUUID == res.ServerUUID) {
		var listed int64
		if err := q.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?", sessionID).Scan(&listed); err != nil {
			return res, fmt.Errorf("look up session %d: %w", sessionID, err)
		}
		res.SessionListed = listed > 0
	}
	return res, nil
}

// RowsQuerier is the one method RunningKeyRotations needs: a pool or a
// pinned connection.
type RowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// RunningKeyRotations is runningKeyRotations for callers outside this
// package (the sidecar's native test): the PROCESSLIST ids of the sessions
// running ALTER INSTANCE ROTATE INNODB MASTER KEY, any actor's. Seeing
// other users' sessions needs the PROCESS privilege.
func RunningKeyRotations(ctx context.Context, q RowsQuerier) ([]uint64, error) {
	return runningKeyRotations(ctx, q)
}

// FenceMode is how much a caller of FenceSuperReadOnly needs the fence.
type FenceMode int

const (
	// FencePrecautionary is a safety net's fence: the startup safety net
	// and the deferred one. Nothing is sent when the server's state
	// cannot be read; the caller retries.
	FencePrecautionary FenceMode = iota + 1
	// FenceRequired is a fence the sidecar owes now (its watchdog, its
	// monitor's fence rules): a possibly writable server cannot wait, so
	// the bounded write is sent even when the probe failed.
	FenceRequired
)

func (m FenceMode) String() string {
	switch m {
	case FencePrecautionary:
		return "precautionary"
	case FenceRequired:
		return "required"
	}
	return fmt.Sprintf("FenceMode(%d)", int(m))
}

// FenceOutcomeKind is what FenceSuperReadOnly found and did.
type FenceOutcomeKind string

const (
	// FenceAlreadyFenced: the server read super_read_only=ON; nothing was
	// sent.
	FenceAlreadyFenced FenceOutcomeKind = "alreadyFenced"
	// FenceRaised: super_read_only=ON was set and read back ON (or the
	// server acknowledged the SET).
	FenceRaised FenceOutcomeKind = "raised"
	// FenceDeferredRotation: the server reads read_only=ON and runs a
	// master key rotation. No write is left queued behind the rotation:
	// none was sent, or the one sent gave up at its lock wait. The server
	// takes no application writes; the fence is still owed, and a later
	// call raises it once the rotation has ended.
	FenceDeferredRotation FenceOutcomeKind = "deferredRotation"
	// FenceTimedOutBehindRotation: a writable server's SET waited behind a
	// running rotation and gave up at its 2s lock wait (error 1205). The
	// fence is not in place.
	FenceTimedOutBehindRotation FenceOutcomeKind = "timedOutBehindRotation"
	// FenceProbeFailed: what the fence must know was not read. Either the
	// flags were not read (Probed false), or the server reads
	// read_only=ON and its rotations could not be listed
	// (RotationsUnknown). A precautionary fence sent nothing; a required
	// one sent the write, which was not confirmed.
	FenceProbeFailed FenceOutcomeKind = "probeFailed"
	// FenceAmbiguous: the write failed or was not confirmed: its
	// read-back failed or read OFF. One that was sent (Sent) may still
	// land: a write the client gave up on runs on in the server until its
	// lock wait ends.
	FenceAmbiguous FenceOutcomeKind = "ambiguous"
)

// FenceOutcome reports what FenceSuperReadOnly found and did.
type FenceOutcome struct {
	Kind FenceOutcomeKind
	// Probed: the read of the flags answered, and ServerUUID, ReadOnly
	// and SuperReadOnly are what it read. After a write that timed out
	// behind a rotation, ReadOnly is the re-read's.
	Probed        bool
	ServerUUID    string
	ReadOnly      bool
	SuperReadOnly bool
	// RotationSessions are the PROCESSLIST ids of the master key
	// rotations listed, at the probe or after a write that timed out.
	RotationSessions []uint64
	// RotationsUnknown: the flags were read but the running rotations
	// could not be listed (FenceState.RotationsErr), so RotationSessions
	// may miss a rotation.
	RotationsUnknown bool
	// Sent: SET GLOBAL super_read_only = ON was sent.
	Sent bool
	// WriteErr is the error the write returned although the fence was
	// read back ON afterwards (Raised): its answer was lost, so the
	// connection that carried it may be gone too. Nil otherwise.
	WriteErr error
}

// Fenced reports whether super_read_only is known to be ON.
func (o FenceOutcome) Fenced() bool {
	return o.Kind == FenceAlreadyFenced || o.Kind == FenceRaised
}

// FenceState is what one read of a server's fence finds: its identity,
// both read-only flags and the running master key rotations.
type FenceState struct {
	ServerUUID    string
	ReadOnly      bool
	SuperReadOnly bool
	Rotations     []uint64
	// RotationsErr is the error of a rotation listing that failed after
	// the flags were read: the flags hold, Rotations is not known. A
	// session that cannot tell the two apart returns the error from
	// ReadFenceState instead, and the flags count as unread.
	RotationsErr error
}

// ErrFenceNotSent marks an error of FenceSession.RaiseSuperReadOnly
// returned before SET GLOBAL super_read_only = ON was sent (shortening the
// lock wait failed). An error without it counts as a write that may have
// been sent.
var ErrFenceNotSent = errors.New("super_read_only write not sent")

// FenceSession is the server session a fence runs on: one pinned
// connection in production (FenceSuperReadOnly), the simulated server in
// the deterministic simulation. RunFence holds the decisions; a session
// only runs statements.
type FenceSession interface {
	// ReadFenceState reads @@server_uuid, @@global.read_only,
	// @@global.super_read_only and the running rotations. When only the
	// rotation listing fails it returns the flags with
	// FenceState.RotationsErr set and a nil error.
	ReadFenceState(ctx context.Context) (FenceState, error)
	// RaiseSuperReadOnly shortens the session's lock_wait_timeout to
	// FenceLockWaitSeconds, then sends SET GLOBAL super_read_only = ON. It
	// sends the second statement only when the first succeeded, and wraps
	// the first one's error in ErrFenceNotSent.
	RaiseSuperReadOnly(ctx context.Context) error
	// ReadSuperReadOnly reads @@global.super_read_only.
	ReadSuperReadOnly(ctx context.Context) (bool, error)
	// Discard ends the session once a write was sent on it: its variables
	// (the lock wait) are never handed back to a pool.
	Discard()
}

// FenceLockWaitSeconds is the lock_wait_timeout of a fence write: a SET
// GLOBAL super_read_only=ON queued behind a running master key rotation
// (or anything else holding the global read lock) gives up in the server
// after this long, with error 1205, instead of waiting for the rotation's
// end while it holds up every writer of the server, the replica's applier
// included. It fits the sidecar's watchdog write bound (3s).
const FenceLockWaitSeconds = followerMasterKeyLockWaitSeconds

// FenceSuperReadOnly sets super_read_only ON on conn, one pinned session,
// unless a master key rotation forbids it:
//
//  1. read @@server_uuid, both flags and the running rotations;
//  2. super_read_only=ON: AlreadyFenced, nothing sent;
//  3. read_only=ON and a rotation listed: DeferredRotation, in both
//     modes, nothing sent. A write would wait behind the rotation for the
//     global read lock and stall the replica's applier, and a read-only
//     server takes no application writes;
//  4. otherwise (read_only=OFF whether or not a rotation runs or could be
//     listed, or no rotation): SET SESSION lock_wait_timeout = 2, SET
//     GLOBAL super_read_only = ON, and read it back. A writable server is
//     never skipped. Error 1205 with a rotation listed (at step 1 or in a
//     re-read right after) is TimedOutBehindRotation, or DeferredRotation
//     when the re-read finds the server read-only; any other write that is
//     not read back ON is Ambiguous;
//  5. when step 1 cannot read the flags: Precautionary sends nothing
//     (ProbeFailed); Required sends the bounded write of step 4 anyway,
//     since a possibly writable server cannot wait, and reports
//     ProbeFailed unless it is read back ON. When it reads the flags but
//     cannot list the rotations of a read_only=ON server, the same holds,
//     with the flags reported (Probed, RotationsUnknown): a writable
//     server is never in that case, it always gets step 4.
//
// The session is discarded after any write. ctx bounds every step; the
// server bounds the write itself to FenceLockWaitSeconds whatever the
// client does, since a cancelled client does not dequeue a statement the
// server is waiting to run. The error is nil for AlreadyFenced, Raised and
// DeferredRotation, and says what failed otherwise.
func FenceSuperReadOnly(ctx context.Context, conn pinnedConn, mode FenceMode) (FenceOutcome, error) {
	return RunFence(ctx, sqlFenceSession{conn}, mode)
}

// RunFence runs FenceSuperReadOnly's steps on s.
func RunFence(ctx context.Context, s FenceSession, mode FenceMode) (FenceOutcome, error) {
	st, probeErr := s.ReadFenceState(ctx)
	if probeErr != nil {
		if mode != FenceRequired {
			return FenceOutcome{Kind: FenceProbeFailed}, probeErr
		}
		return raiseUnprobed(ctx, s, FenceOutcome{}, probeErr)
	}
	out := FenceOutcome{
		Probed: true, ServerUUID: st.ServerUUID, ReadOnly: st.ReadOnly, SuperReadOnly: st.SuperReadOnly,
		RotationSessions: st.Rotations, RotationsUnknown: st.RotationsErr != nil,
	}
	switch {
	case st.SuperReadOnly:
		out.Kind = FenceAlreadyFenced
		return out, nil
	case st.ReadOnly && len(st.Rotations) > 0:
		out.Kind = FenceDeferredRotation
		return out, nil
	case st.ReadOnly && st.RotationsErr != nil:
		// A read-only server whose rotations are unknown: a write could
		// queue behind one, so a safety net waits for a listing; a
		// required fence cannot, and sends the bounded write.
		if mode != FenceRequired {
			out.Kind = FenceProbeFailed
			return out, st.RotationsErr
		}
		return raiseUnprobed(ctx, s, out, st.RotationsErr)
	}
	defer s.Discard()
	setErr := s.RaiseSuperReadOnly(ctx)
	out.Sent = !errors.Is(setErr, ErrFenceNotSent)
	if setErr == nil {
		on, readErr := s.ReadSuperReadOnly(ctx)
		if raisedConfirmed(nil, on, readErr) {
			out.Kind = FenceRaised
			return out, nil
		}
		out.Kind = FenceAmbiguous
		return out, readBackError(on, readErr)
	}
	// The write failed. Read the server again on the same session: the
	// write may have landed all the same, and a lock wait that gave up may
	// have queued behind a rotation that started after step 1.
	after, readErr := s.ReadFenceState(ctx)
	if readErr == nil && after.SuperReadOnly {
		out.Kind = FenceRaised
		out.WriteErr = setErr
		return out, nil
	}
	if readErr == nil && after.RotationsErr != nil {
		out.RotationsUnknown = true
	}
	if isLockWaitTimeout(setErr) {
		var rotations []uint64
		if readErr == nil {
			rotations = after.Rotations
		}
		rotations = mergeSessions(st.Rotations, rotations)
		if len(rotations) > 0 {
			out.RotationSessions = rotations
			if readErr == nil {
				out.ReadOnly = after.ReadOnly
			}
			if readErr == nil && after.ReadOnly {
				out.Kind = FenceDeferredRotation
				return out, nil
			}
			out.Kind = FenceTimedOutBehindRotation
			return out, errors.Join(setErr, readErr)
		}
	}
	out.Kind = FenceAmbiguous
	if readErr == nil {
		readErr = errors.New("super_read_only reads OFF")
	}
	return out, errors.Join(setErr, readErr)
}

// raiseUnprobed is a required fence's write to a server whose state is
// not fully known (the probe failed, or the rotations of a read-only
// server could not be listed): it is sent anyway, bounded by the lock
// wait, and is ProbeFailed unless it is read back ON. out carries what the
// probe did read.
func raiseUnprobed(ctx context.Context, s FenceSession, out FenceOutcome, probeErr error) (FenceOutcome, error) {
	defer s.Discard()
	setErr := s.RaiseSuperReadOnly(ctx)
	out.Sent = !errors.Is(setErr, ErrFenceNotSent)
	on, readErr := s.ReadSuperReadOnly(ctx)
	if raisedConfirmed(setErr, on, readErr) {
		out.Kind = FenceRaised
		out.WriteErr = setErr
		return out, nil
	}
	out.Kind = FenceProbeFailed
	return out, errors.Join(probeErr, setErr, readBackError(on, readErr))
}

// raisedConfirmed reports whether a fence write is in place: the
// read-back reads ON, or the server acknowledged the SET and the read-back
// could not be made (a SET GLOBAL the server answered took effect).
func raisedConfirmed(setErr error, on bool, readErr error) bool {
	if readErr == nil {
		return on
	}
	return setErr == nil
}

// readBackError is the error of a read-back that did not confirm the
// fence.
func readBackError(on bool, readErr error) error {
	if readErr != nil {
		return readErr
	}
	if !on {
		return errors.New("super_read_only reads OFF")
	}
	return nil
}

// isLockWaitTimeout reports whether err is MySQL's ER_LOCK_WAIT_TIMEOUT
// (1205): the statement gave up at its session's lock_wait_timeout.
func isLockWaitTimeout(err error) bool {
	var myErr *mysqldriver.MySQLError
	return errors.As(err, &myErr) && myErr.Number == 1205
}

// mergeSessions is a ∪ b, in a's order then b's new ids.
func mergeSessions(a, b []uint64) []uint64 {
	out := slices.Clone(a)
	for _, id := range b {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// sqlFenceSession is FenceSession on a pinned connection.
type sqlFenceSession struct{ conn pinnedConn }

func (s sqlFenceSession) ReadFenceState(ctx context.Context) (FenceState, error) {
	var st FenceState
	var ro, sro int
	if err := s.conn.QueryRowContext(ctx, "SELECT @@server_uuid, @@global.read_only, @@global.super_read_only").Scan(&st.ServerUUID, &ro, &sro); err != nil {
		return st, fmt.Errorf("query server identity and read-only flags: %w", err)
	}
	st.ServerUUID = strings.TrimSpace(st.ServerUUID)
	st.ReadOnly, st.SuperReadOnly = ro == 1, sro == 1
	running, err := runningKeyRotations(ctx, s.conn)
	if err != nil {
		// The flags hold: a writable server is fenced whatever runs.
		st.RotationsErr = err
		return st, nil
	}
	st.Rotations = running
	return st, nil
}

func (s sqlFenceSession) RaiseSuperReadOnly(ctx context.Context) error {
	if _, err := s.conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", FenceLockWaitSeconds)); err != nil {
		return fmt.Errorf("%w: shorten the session's lock wait: %w", ErrFenceNotSent, err)
	}
	return setSuperReadOnly(ctx, s.conn, true)
}

func (s sqlFenceSession) ReadSuperReadOnly(ctx context.Context) (bool, error) {
	return checkSuperReadOnly(ctx, s.conn)
}

func (s sqlFenceSession) Discard() {
	_ = s.conn.Raw(func(any) error { return driver.ErrBadConn })
}
