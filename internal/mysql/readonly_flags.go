package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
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
func runningKeyRotations(ctx context.Context, q sqlRunner) ([]uint64, error) {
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
