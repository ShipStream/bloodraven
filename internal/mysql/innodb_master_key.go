package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// InnoDBMasterKeyPrefix starts the keyring data_id of every InnoDB master
// key: INNODBKey-<server_uuid>-<id>. The name is MySQL-internal;
// TestInnoDBMasterKeyNative pins it against the default image.
const InnoDBMasterKeyPrefix = "INNODBKey-"

// KeyringDocumentInnoDBKeys returns the data_ids of the InnoDB master keys
// in a component_keyring_file document. ok is false when raw is not such a
// document (unknown or malformed content), so a caller can tell "no key"
// from "cannot tell".
func KeyringDocumentInnoDBKeys(raw []byte) (ids []string, ok bool) {
	var doc struct {
		Elements *[]struct {
			DataID string `json:"data_id"`
		} `json:"elements"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || doc.Elements == nil {
		return nil, false
	}
	for _, e := range *doc.Elements {
		if strings.HasPrefix(e.DataID, InnoDBMasterKeyPrefix) {
			ids = append(ids, e.DataID)
		}
	}
	return ids, true
}

// KeyringDocumentHasInnoDBKey reports whether a keyring document holds an
// InnoDB master key. With serverUUID set only a key named for that server
// counts (INNODBKey-<serverUUID>-); with it empty any InnoDB master key
// does. ok is false when raw is not a keyring document.
func KeyringDocumentHasInnoDBKey(raw []byte, serverUUID string) (has, ok bool) {
	ids, ok := KeyringDocumentInnoDBKeys(raw)
	if !ok {
		return false, false
	}
	want := InnoDBMasterKeyPrefix
	if serverUUID != "" {
		want += serverUUID + "-"
	}
	for _, id := range ids {
		if strings.HasPrefix(id, want) {
			return true, true
		}
	}
	return false, true
}

// InnoDBMasterKeyUsable decides whether a server whose keyring file holds
// doc has an InnoDB master key it can keep using once the keyring is
// sealed (read-only). A sealed keyring can never gain a key, so a server
// without one fails the first encrypted DDL: ERROR 3185 to a client, error
// 1533 in a replica's applier (issue #175).
//
// InnoDB finds its master key at start in one of two ways, both checked
// against mysql:9.7 by TestInnoDBMasterKeyNative:
//
//   - an encrypted InnoDB object names its key, whatever server_uuid the
//     key carries: a clone recipient keeps using the donor's key this way;
//   - with nothing encrypted, InnoDB uses INNODBKey-<server_uuid>-1 of
//     its own server_uuid. A key of an earlier identity (the uuid a clone
//     recipient had before the clone) is not used, and InnoDB tries to
//     create a new one.
//
// The second check accepts any id of the server's own uuid. That is too
// loose in one case TestInnoDBMasterKeyNative pins (case f, a #175
// follow-up): a clone recipient whose only encrypted object is a tenant
// table gets its own key at id 2 (the rotation continues the id that
// table names), which InnoDB no longer uses once the table is dropped.
//
// Only a durable anchor counts for the first way: the `mysql` system
// tablespace encrypted, or the redo or undo log encrypted. None of them
// can be undone by a tenant. A tenant's encrypted tablespace can: once
// the last one is dropped, a restart finds no encrypted object, InnoDB
// looks for a key of its own server_uuid, and on a sealed keyring it
// cannot create one, so the next encrypted DDL fails.
//
// encryptionInUse is that durable anchor, from the server; the second way
// is read from doc, the bytes that are escrowed and sealed. known is
// false when doc is not a keyring document or serverUUID is unknown and
// there is no anchor.
func InnoDBMasterKeyUsable(doc []byte, serverUUID string, encryptionInUse bool) (usable, known bool) {
	hasAny, ok := KeyringDocumentHasInnoDBKey(doc, "")
	if !ok {
		return false, false
	}
	if !hasAny {
		// No InnoDB key at all: nothing can be encrypted with one either.
		return false, true
	}
	if encryptionInUse {
		return true, true
	}
	if serverUUID == "" {
		return false, false
	}
	own, _ := KeyringDocumentHasInnoDBKey(doc, serverUUID)
	return own, true
}

// InnoDBMasterKeyEvidence is what a running server says about its InnoDB
// master key.
type InnoDBMasterKeyEvidence struct {
	ServerUUID    string
	ReadOnly      bool
	SuperReadOnly bool
	// KeyringReadOnly is the keyring component's Read_only status: a
	// sealed site's keyring, where no key can be stored.
	KeyringReadOnly bool
	// EncryptionInUse: a durable encryption anchor exists, the `mysql`
	// system tablespace encrypted or the redo or undo log encrypted. Each
	// makes InnoDB load the master key it names at every start, and no
	// tenant can remove it. A tenant's encrypted tablespace does not
	// count: it can be dropped (see InnoDBMasterKeyUsable).
	EncryptionInUse bool
	// OwnKeyInKeyring: the keyring holds INNODBKey-<ServerUUID>-<id>.
	OwnKeyInKeyring bool
}

// Usable reports whether the server has an InnoDB master key it can keep
// using with a sealed keyring (see InnoDBMasterKeyUsable).
func (e InnoDBMasterKeyEvidence) Usable() bool {
	return e.EncryptionInUse || e.OwnKeyInKeyring
}

// RowQuerier is the query surface ReadInnoDBMasterKeyEvidence needs; a
// *sql.DB and a *sql.Conn both satisfy it.
type RowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// ReadInnoDBMasterKeyEvidence reads InnoDBMasterKeyEvidence from a server
// that runs a keyring component.
func ReadInnoDBMasterKeyEvidence(ctx context.Context, q RowQuerier) (InnoDBMasterKeyEvidence, error) {
	var ev InnoDBMasterKeyEvidence
	var ro, sro int
	var redo, undo sql.NullString
	if err := q.QueryRowContext(ctx,
		"SELECT @@server_uuid, @@global.read_only, @@global.super_read_only, @@innodb_redo_log_encrypt, @@innodb_undo_log_encrypt",
	).Scan(&ev.ServerUUID, &ro, &sro, &redo, &undo); err != nil {
		return InnoDBMasterKeyEvidence{}, fmt.Errorf("query server identity and encryption settings: %w", err)
	}
	ev.ReadOnly = ro == 1
	ev.SuperReadOnly = sro == 1
	if isOn(redo) || isOn(undo) {
		ev.EncryptionInUse = true
	}

	var keyringRO sql.NullString
	err := q.QueryRowContext(ctx,
		"SELECT STATUS_VALUE FROM performance_schema.keyring_component_status WHERE STATUS_KEY = 'Read_only'",
	).Scan(&keyringRO)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return InnoDBMasterKeyEvidence{}, fmt.Errorf("no keyring component is loaded")
	case err != nil:
		return InnoDBMasterKeyEvidence{}, fmt.Errorf("query keyring component status: %w", err)
	}
	ev.KeyringReadOnly = strings.EqualFold(strings.TrimSpace(keyringRO.String), "yes")

	if !ev.EncryptionInUse {
		// The one tablespace that is a durable anchor, by name: no scan
		// of every tenant's tablespace.
		var sysEnc sql.NullString
		err := q.QueryRowContext(ctx,
			"SELECT ENCRYPTION FROM information_schema.INNODB_TABLESPACES WHERE NAME = 'mysql'",
		).Scan(&sysEnc)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return InnoDBMasterKeyEvidence{}, fmt.Errorf("query system tablespace encryption: %w", err)
		default:
			ev.EncryptionInUse = strings.EqualFold(strings.TrimSpace(sysEnc.String), "y")
		}
	}

	var own int64
	if err := q.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM performance_schema.keyring_keys WHERE KEY_ID LIKE ?",
		InnoDBMasterKeyPrefix+ev.ServerUUID+"-%",
	).Scan(&own); err != nil {
		return InnoDBMasterKeyEvidence{}, fmt.Errorf("list innodb master keys: %w", err)
	}
	ev.OwnKeyInKeyring = own > 0
	return ev, nil
}

func isOn(v sql.NullString) bool {
	if !v.Valid {
		return false
	}
	s := strings.TrimSpace(v.String)
	return s == "1" || strings.EqualFold(s, "on")
}

// ErrFollowerWritable is returned by EnsureFollowerInnoDBMasterKey for a
// server that answers read_only=OFF: it is not a follower, and the key of
// a writable primary is its sidecar's to create.
var ErrFollowerWritable = errors.New("server is writable (read_only=OFF); not a follower")

// ErrKeyringSealed is returned by EnsureFollowerInnoDBMasterKey when the
// server's keyring is read-only: no key can be stored until the site is
// unsealed.
var ErrKeyringSealed = errors.New("keyring is read-only (sealed); no key can be stored")

// FollowerMasterKeyResult reports what EnsureFollowerInnoDBMasterKey did.
type FollowerMasterKeyResult struct {
	ServerUUID string
	// Created: the server had no usable key and now has
	// INNODBKey-<ServerUUID>-<id>.
	Created bool
	// FenceLifted: super_read_only was ON and was lifted (read_only stayed
	// ON) for the statement. FenceRestored: it was set back ON and read
	// back ON on the same connection. A lifted fence that is not restored
	// is returned with ErrFenceNotRestored.
	FenceLifted   bool
	FenceRestored bool
	// SessionID is the CONNECTION_ID() of the session that lowered the
	// fence (0 before it was read). With ErrFenceNotRestored the caller
	// passes it, and ServerUUID, to RestoreFollowerFence: that session's
	// lowering may still be pending on the server.
	SessionID uint64
}

// ErrFenceNotRestored wraps the error of a super_read_only restore that
// could not be confirmed, on the pinned connection or on a fresh one. The
// server is left at read_only=ON and super_read_only possibly OFF
// (mysqld's own boot state for a replica): the caller must re-fence it.
var ErrFenceNotRestored = errors.New("super_read_only could not be restored")

// FollowerFenceRestoreTimeout bounds each detached attempt to restore
// super_read_only after the key statement: one on the pinned connection
// and, when that fails, one on a fresh pooled connection. The same bound
// applies to ending the pinned session after a lift whose outcome is
// unknown.
const FollowerFenceRestoreTimeout = 2 * time.Second

// followerFenceRestoreTimeout is FollowerFenceRestoreTimeout; tests
// shorten it.
var followerFenceRestoreTimeout = FollowerFenceRestoreTimeout

// followerMasterKeyLockWaitSeconds is the session lock_wait_timeout of
// the key statement: ALTER INSTANCE ROTATE INNODB MASTER KEY waits for
// locks, and with the server default (a year) a statement abandoned by
// its caller's deadline would run on in the server.
const followerMasterKeyLockWaitSeconds = 2

// EnsureFollowerInnoDBMasterKey gives a read-only follower an InnoDB master
// key of its own when it has no usable one, on one pinned connection:
//
//  1. read the evidence (identity, both read-only flags, keyring status);
//     no-op when a key is usable, ErrFollowerWritable on a writable
//     server, ErrKeyringSealed on a sealed keyring;
//  2. read the session's CONNECTION_ID(), then SET SESSION sql_log_bin=0
//     (the key is per instance and must not replicate, and the statement
//     then writes no GTID) and a short lock_wait_timeout;
//  3. lift super_read_only if it is ON (read_only stays ON, so only
//     SUPER/CONNECTION_ADMIN sessions could write meanwhile);
//  4. ALTER INSTANCE ROTATE INNODB MASTER KEY;
//  5. restore super_read_only and read it back right away, under a
//     context detached from ctx's cancellation: on the pinned connection,
//     then, when that fails (a broken connection cannot restore
//     anything), once more on a fresh pooled connection.
//
// The session's variables are never set back: the pinned connection is
// discarded instead, so the fence is down only for the lift and the key
// statement, and no cleanup round trip delays the caller.
//
// A lift that returned an error may still run on the server after it: the
// client gave up, not the server. Its session is then KILLed from a fresh
// connection, and only once it is gone from PROCESSLIST is a fresh
// super_read_only=ON read back taken as final; otherwise the result is
// ErrFenceNotRestored (the caller keeps re-fencing).
//
// ALTER INSTANCE ROTATE INNODB MASTER KEY is refused under
// super_read_only=ON (ERROR 1290), which is why step 3 exists. The caller
// must serialize this with everything else that changes super_read_only on
// the server (the topology manager's follower-mutation gate). The caller's
// ctx bounds steps 1 to 4; step 5 takes at most two
// FollowerFenceRestoreTimeout attempts, as does a lift of unknown outcome
// (ending the session, then one restore).
func (m *checker) EnsureFollowerInnoDBMasterKey(ctx context.Context) (FollowerMasterKeyResult, error) {
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return FollowerMasterKeyResult{}, fmt.Errorf("pin connection: %w", err)
	}
	defer conn.Close()
	return ensureFollowerInnoDBMasterKey(ctx, conn, m.db)
}

// pinnedConn is the *sql.Conn surface ensureFollowerInnoDBMasterKey needs.
type pinnedConn interface {
	sqlRunner
	Raw(f func(driverConn any) error) error
}

// ensureFollowerInnoDBMasterKey runs EnsureFollowerInnoDBMasterKey on
// conn. pool, the connection pool conn came from, serves the fresh
// connections.
func ensureFollowerInnoDBMasterKey(ctx context.Context, conn pinnedConn, pool sqlRunner) (FollowerMasterKeyResult, error) {
	ev, err := ReadInnoDBMasterKeyEvidence(ctx, conn)
	if err != nil {
		return FollowerMasterKeyResult{}, err
	}
	res := FollowerMasterKeyResult{ServerUUID: ev.ServerUUID}
	if ev.Usable() {
		return res, nil
	}
	if !ev.ReadOnly {
		return res, ErrFollowerWritable
	}
	if ev.KeyringReadOnly {
		return res, ErrKeyringSealed
	}

	ran, _, err := runWithFollowerFenceLifted(ctx, conn, pool, ev.SuperReadOnly, followerKeyCreation, &res)
	res.Created = ran
	return res, err
}

// followerKeyStatement is a statement runWithFollowerFenceLifted runs on
// a read-only follower with super_read_only lifted, and how its end is
// handled.
type followerKeyStatement struct {
	sql string
	// restoreAlways sets super_read_only ON after the statement also when
	// the fence was found down. A rotation does
	// (RotateFollowerInnoDBMasterKey): one that ran before the sidecar's
	// safety net fenced the replica would otherwise leave it unfenced. Key
	// creation restores only a fence it lifted.
	restoreAlways bool
	// outlivesClient: when the caller's ctx ends before the statement
	// returns, the server keeps running it (a KILL does not interrupt
	// ALTER INSTANCE ROTATE INNODB MASTER KEY either), and a SET GLOBAL
	// super_read_only=ON would wait behind it for the global read lock,
	// stalling the replica's applier meanwhile. Nothing is sent then: the
	// fence is owed (ErrFenceNotRestored) until the server no longer runs
	// a rotation (FenceReadOnlyFollower).
	outlivesClient bool
}

// followerKeyCreation is EnsureFollowerInnoDBMasterKey's statement. On a
// server without a usable key it takes milliseconds.
var followerKeyCreation = followerKeyStatement{sql: "ALTER INSTANCE ROTATE INNODB MASTER KEY"}

// FollowerKeyRotationComment tags the operator's rotation statement. MySQL
// keeps it verbatim in PROCESSLIST, where the doctor and an administrator
// can tell the operator's rotation from another; the running-rotation
// check (runningKeyRotations) matches every rotation, tagged or not.
const FollowerKeyRotationComment = "/* bloodraven:follower-key-rotation */"

// followerKeyRotation is RotateFollowerInnoDBMasterKey's statement. It
// re-wraps the key of every encrypted tablespace: milliseconds while their
// files are open, about 0.3 ms per tablespace beyond innodb_open_files
// (about 3 s at 10,000 on mysql:9.7, tens of seconds at 100,000).
var followerKeyRotation = followerKeyStatement{
	sql:            "ALTER INSTANCE ROTATE INNODB MASTER KEY " + FollowerKeyRotationComment,
	restoreAlways:  true,
	outlivesClient: true,
}

// runWithFollowerFenceLifted runs stmt on conn, a pinned connection to a
// read-only follower whose super_read_only was just read as
// superReadOnly, with binary logging off and the fence lifted for the
// statement only:
//
//  1. read the session's CONNECTION_ID(), then SET SESSION sql_log_bin=0
//     (the key is per instance and must not replicate, and the statement
//     then writes no GTID) and a short lock_wait_timeout;
//  2. lift super_read_only if it is ON (read_only stays ON, so only
//     SUPER/CONNECTION_ADMIN sessions could write meanwhile);
//  3. run stmt under ctx;
//  4. restore super_read_only and read it back right away, under a
//     context detached from ctx's cancellation, when step 2 lifted it or
//     stmt.restoreAlways: on the pinned connection, then, when that fails
//     (a broken connection cannot restore anything), once more on a fresh
//     connection from pool. With stmt.outlivesClient nothing is sent when
//     ctx ended before the statement returned (see outlivesClient).
//
// A lift that returned an error may still run on the server after it: the
// client gave up, not the server. Its session is then KILLed from a fresh
// connection, and only once it is gone from PROCESSLIST is a fresh
// super_read_only=ON read back taken as final; otherwise the result is
// ErrFenceNotRestored (the caller keeps re-fencing). stmt is not run.
//
// The session's variables are never set back: the pinned connection is
// discarded instead, so the fence is down only for the lift and the
// statement, and no cleanup round trip delays the caller. ran reports
// that stmt returned without an error, outlived that ctx ended while it
// ran (stmt.outlivesClient only).
func runWithFollowerFenceLifted(ctx context.Context, conn pinnedConn, pool sqlRunner, superReadOnly bool,
	stmt followerKeyStatement, res *FollowerMasterKeyResult) (ran, outlived bool, err error) {
	var connID uint64
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connID); err != nil {
		return false, false, fmt.Errorf("read the session's connection id: %w", err)
	}
	res.SessionID = connID
	// From here on the session's state may differ from the pool's: it
	// never goes back to the pool, where a later statement would silently
	// stop replicating. Discarding it after the fence restore below keeps
	// the restore's own use of it.
	defer func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }) }()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION sql_log_bin = 0, lock_wait_timeout = %d", followerMasterKeyLockWaitSeconds)); err != nil {
		return false, false, fmt.Errorf("disable binary logging for the master key: %w", err)
	}

	if superReadOnly {
		if err := setSuperReadOnly(ctx, conn, false); err != nil {
			// The statement's outcome is unknown, and it may still run
			// after any restore read back ON.
			res.FenceLifted = true
			return false, false, errors.Join(err, restoreAfterUnknownLift(ctx, pool, connID, res))
		}
		res.FenceLifted = true
	}

	var stmtErr error
	if _, err := conn.ExecContext(ctx, stmt.sql); err != nil {
		stmtErr = fmt.Errorf("alter instance rotate innodb master key: %w", err)
		var serverErr *mysqldriver.MySQLError
		if stmt.outlivesClient && (ctx.Err() != nil || !errors.As(err, &serverErr)) {
			// The client gave up (its ctx ended) or lost the connection,
			// not the server: only an error the server answered shows the
			// statement over. Otherwise it may run to its end there, and a
			// fence write now would queue behind it.
			return false, true, fmt.Errorf("%w: the rotation outlived its client and may still run on the server; the fence is restored once it no longer runs: %w",
				ErrFenceNotRestored, stmtErr)
		}
	} else {
		ran = true
	}
	if res.FenceLifted || stmt.restoreAlways {
		stmtErr = errors.Join(stmtErr, restoreFollowerFence(ctx, conn, pool, res))
	}
	return ran, false, stmtErr
}

// restoreFollowerFence sets super_read_only back ON and reads it back,
// detached from ctx's cancellation and bounded on its own: on conn first,
// then, if that is not confirmed, once on a fresh connection from pool
// (the pinned connection may be what broke). It records the outcome in
// res and returns ErrFenceNotRestored when neither attempt confirms it.
func restoreFollowerFence(ctx context.Context, conn, pool sqlRunner, res *FollowerMasterKeyResult) error {
	pinnedErr := confirmFenceRestored(ctx, conn)
	if pinnedErr == nil {
		res.FenceRestored = true
		return nil
	}
	if pool == nil {
		return fmt.Errorf("%w: %w", ErrFenceNotRestored, pinnedErr)
	}
	freshErr := confirmFenceRestored(ctx, pool)
	if freshErr == nil {
		res.FenceRestored = true
		return nil
	}
	return fmt.Errorf("%w: on the pinned connection: %w; on a fresh connection: %w", ErrFenceNotRestored, pinnedErr, freshErr)
}

// restoreAfterUnknownLift handles a SET GLOBAL super_read_only=OFF that
// returned an error: the server may still execute it, also after a
// restore read back ON. From a fresh connection it KILLs the pinned
// session (connID) and waits until PROCESSLIST no longer lists it, then
// sets super_read_only ON and reads it back. Only both together restore
// the fence; the ON is still attempted when the session cannot be shown
// gone, but the result is then ErrFenceNotRestored.
func restoreAfterUnknownLift(ctx context.Context, pool sqlRunner, connID uint64, res *FollowerMasterKeyResult) error {
	if pool == nil {
		return fmt.Errorf("%w: no connection to end the lifting session from", ErrFenceNotRestored)
	}
	goneErr := endSession(ctx, pool, connID)
	restoreErr := confirmFenceRestored(ctx, pool)
	if goneErr == nil && restoreErr == nil {
		res.FenceRestored = true
		return nil
	}
	return fmt.Errorf("%w: %w", ErrFenceNotRestored, errors.Join(goneErr, restoreErr))
}

// endSession KILLs session connID and waits, bounded by
// followerFenceRestoreTimeout and detached from ctx's cancellation, until
// information_schema.PROCESSLIST no longer lists it.
func endSession(ctx context.Context, pool sqlRunner, connID uint64) error {
	kctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), followerFenceRestoreTimeout)
	defer cancel()
	if _, err := pool.ExecContext(kctx, fmt.Sprintf("KILL CONNECTION %d", connID)); err != nil && !isNoSuchThread(err) {
		return fmt.Errorf("kill session %d: %w", connID, err)
	}
	for {
		var listed int64
		err := pool.QueryRowContext(kctx, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ?", connID).Scan(&listed)
		if err == nil && listed == 0 {
			return nil
		}
		select {
		case <-kctx.Done():
			if err == nil {
				err = kctx.Err()
			}
			return fmt.Errorf("session %d not shown gone after KILL: %w", connID, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// RestoreFollowerFence settles a fence EnsureFollowerInnoDBMasterKey owed
// (ErrFenceNotRestored): the session that lowered super_read_only
// (sessionID, on the server serverUUID; FollowerMasterKeyResult) may still
// have that statement pending, and a super_read_only=ON read back before
// it lands is not final. So the session is first shown gone: a server
// with another server_uuid has restarted, which ended it; on the same
// server it is KILLed and PROCESSLIST must stop listing it. Only then is
// super_read_only set ON and read back. Each step is bounded on its own
// (FollowerFenceRestoreTimeout; the identity read by ctx). A session that
// cannot be shown gone is an error, the obligation stays, and ON is still
// set.
func (m *checker) RestoreFollowerFence(ctx context.Context, serverUUID string, sessionID uint64) error {
	return restoreOwedFence(ctx, m.db, serverUUID, sessionID)
}

func restoreOwedFence(ctx context.Context, pool sqlRunner, serverUUID string, sessionID uint64) error {
	if sessionID != 0 {
		var uuid string
		if err := pool.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&uuid); err != nil {
			return fmt.Errorf("read the server's identity: %w", err)
		}
		if serverUUID == "" || strings.TrimSpace(uuid) == serverUUID {
			if err := endSession(ctx, pool, sessionID); err != nil {
				// Not final either way; ON still narrows the window.
				return errors.Join(err, confirmFenceRestored(ctx, pool))
			}
		}
	}
	return confirmFenceRestored(ctx, pool)
}

// isNoSuchThread reports MySQL's ER_NO_SUCH_THREAD (1094): the session a
// KILL names is already gone.
func isNoSuchThread(err error) bool {
	var myErr *mysqldriver.MySQLError
	return errors.As(err, &myErr) && myErr.Number == 1094
}

// confirmFenceRestored is one bounded, detached attempt to set
// super_read_only ON and read it back ON through r.
func confirmFenceRestored(ctx context.Context, r sqlRunner) error {
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), followerFenceRestoreTimeout)
	defer cancel()
	setErr := setSuperReadOnly(restoreCtx, r, true)
	on, readErr := checkSuperReadOnly(restoreCtx, r)
	if readErr == nil && on {
		return nil
	}
	if readErr == nil {
		readErr = errors.New("super_read_only reads OFF")
	}
	return errors.Join(setErr, readErr)
}

// ErrFenceRaisedDuringRotation is returned by RotateFollowerInnoDBMasterKey
// when the rotation statement was refused with ERROR 1290: something set
// super_read_only back ON between the lift and the statement (the
// sidecar's safety net, at its start). Nothing was rotated; the caller
// retries soon.
var ErrFenceRaisedDuringRotation = errors.New("super_read_only was set ON again before the rotation ran (ERROR 1290)")

// FollowerKeyRotationResult reports what RotateFollowerInnoDBMasterKey
// found and did. The embedded FollowerMasterKeyResult carries the server's
// identity, the fence lift and restore, and the session that lowered the
// fence (its Created is never set).
type FollowerKeyRotationResult struct {
	FollowerMasterKeyResult
	// Rotated: this call's rotation statement returned and the server
	// holds a key of its own identity that is not in the baseline.
	Rotated bool
	// AlreadyRotated: the server already held such a key, and no rotation
	// ran: one completed earlier (a previous call, a sidecar, an
	// administrator, InnoDB at start).
	AlreadyRotated bool
	// RotationRunning: a rotation is running on the server, found before
	// any write (RunningSessions lists it), or this call's own rotation
	// outlived its client (with ErrFenceNotRestored).
	RotationRunning bool
	// RunningSessions are the PROCESSLIST ids of the rotations found
	// running.
	RunningSessions []uint64
	// Settled: the server holds a key not in the baseline, runs no
	// rotation, and reads super_read_only=ON (as read, or set and read
	// back). Only the check before any rotation sets it, so a rotation
	// this call ran is settled by the next call.
	Settled bool
	// NewKeys are the server's own InnoDB master keys that are not in the
	// baseline (the rotation proof), sorted.
	NewKeys []string
	// Duration is how long the rotation statement ran (zero when none
	// was sent).
	Duration time.Duration
}

// InnoDBMasterKeysNotIn returns the InnoDB master key data_ids of ids that
// are named for serverUUID (INNODBKey-<serverUUID>-; any InnoDB master key
// when serverUUID is empty) and are not in baseline, sorted. It is the
// rotation proof: a set difference on full data_ids. "The highest id plus
// one" is not: a clone recipient continues the id sequence of the key its
// tablespaces name, and an id of another identity can be larger.
func InnoDBMasterKeysNotIn(ids []string, serverUUID string, baseline []string) []string {
	want := InnoDBMasterKeyPrefix
	if serverUUID != "" {
		want += serverUUID + "-"
	}
	var out []string
	for _, id := range ids {
		if strings.HasPrefix(id, want) && !slices.Contains(baseline, id) && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// listOwnInnoDBMasterKeys lists the keyring's InnoDB master keys named
// for serverUUID.
func listOwnInnoDBMasterKeys(ctx context.Context, q sqlRunner, serverUUID string) ([]string, error) {
	rows, err := q.QueryContext(ctx, "SELECT KEY_ID FROM performance_schema.keyring_keys WHERE KEY_ID LIKE ?",
		InnoDBMasterKeyPrefix+serverUUID+"-%")
	if err != nil {
		return nil, fmt.Errorf("list innodb master keys: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list innodb master keys: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list innodb master keys: %w", err)
	}
	return ids, nil
}

// RotateFollowerInnoDBMasterKey rotates a read-only follower's InnoDB
// master key unless it already holds a key of its own identity that is
// not in baseline, the data_ids of the escrow the rotation started from
// (an admin rotation of a replica, issue #393). On one pinned connection:
//
//  1. read the evidence, the server's own InnoDB master keys and the
//     rotations PROCESSLIST lists (runningKeyRotations, any actor). A
//     running rotation is reported (RotationRunning) and nothing is
//     written: a fence write would queue behind it, and nothing can stop
//     it. A key not in baseline is reported (AlreadyRotated) without a
//     rotation; a server at read_only=ON with super_read_only=OFF is then
//     fenced (set ON and read back, with a short lock_wait_timeout). Either
//     way the result is Settled;
//  2. ErrFollowerWritable on a writable server, ErrKeyringSealed on a
//     sealed keyring;
//  3. run ALTER INSTANCE ROTATE INNODB MASTER KEY with binary logging off
//     and super_read_only lifted (runWithFollowerFenceLifted), and set
//     super_read_only ON afterwards whatever it was before, so that a
//     rotation that ran before the sidecar's safety net leaves the replica
//     fenced. When ctx ends first the server keeps rotating: nothing is
//     sent, the result is RotationRunning with ErrFenceNotRestored, and
//     the caller owes the fence until the rotation is no longer listed;
//  4. list the keys again: success requires one not in baseline
//     (NewKeys).
//
// ERROR 1290 from the rotation (the fence was raised again between the
// lift and the statement) is ErrFenceRaisedDuringRotation. The caller must
// serialize this with everything else that changes super_read_only on the
// server (the topology manager's follower-mutation gate). ctx bounds the
// reads and the rotation; the restore after it takes at most two
// FollowerFenceRestoreTimeout attempts, the key listing after it one.
//
// The new key is stored when the rotation starts and the tablespace keys
// are re-wrapped afterwards, so a key not in baseline does not show that
// the rotation completed: only Settled, from step 1, says that no rotation
// runs and the fence is ON.
//
// The session is pinned on the clone pool, which has no driver-level I/O
// deadline: a rotation legitimately runs longer than the primary pool's
// statusNetTimeout, which would cut it off client side (and the server
// would rotate on). ctx alone bounds it. A clone of the same server can
// never run meanwhile: both are follower-mutation sections, and clone
// admission refuses a rotating site. The fresh connections of the restore
// and the key listing come from the primary pool.
func (m *checker) RotateFollowerInnoDBMasterKey(ctx context.Context, baseline []string) (FollowerKeyRotationResult, error) {
	pool := m.cloneDB
	if pool == nil {
		pool = m.db
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return FollowerKeyRotationResult{}, fmt.Errorf("pin connection: %w", err)
	}
	defer conn.Close()
	return rotateFollowerInnoDBMasterKey(ctx, conn, m.db, baseline)
}

func rotateFollowerInnoDBMasterKey(ctx context.Context, conn pinnedConn, pool sqlRunner, baseline []string) (FollowerKeyRotationResult, error) {
	var res FollowerKeyRotationResult
	ev, err := ReadInnoDBMasterKeyEvidence(ctx, conn)
	if err != nil {
		return res, err
	}
	res.ServerUUID = ev.ServerUUID
	own, err := listOwnInnoDBMasterKeys(ctx, conn, ev.ServerUUID)
	if err != nil {
		return res, err
	}
	res.NewKeys = InnoDBMasterKeysNotIn(own, ev.ServerUUID, baseline)
	running, err := runningKeyRotations(ctx, conn)
	if err != nil {
		return res, err
	}
	if len(running) > 0 {
		res.RotationRunning = true
		res.RunningSessions = running
		return res, nil
	}
	if len(res.NewKeys) > 0 {
		res.AlreadyRotated = true
		if !ev.ReadOnly {
			return res, ErrFollowerWritable
		}
		if !ev.SuperReadOnly {
			if err := raiseFollowerFence(ctx, conn); err != nil {
				return res, fmt.Errorf("%w: %w", ErrFenceNotRestored, err)
			}
			res.FenceRestored = true
		}
		res.Settled = true
		return res, nil
	}
	if !ev.ReadOnly {
		return res, ErrFollowerWritable
	}
	if ev.KeyringReadOnly {
		return res, ErrKeyringSealed
	}

	start := time.Now()
	ran, outlived, err := runWithFollowerFenceLifted(ctx, conn, pool, ev.SuperReadOnly, followerKeyRotation, &res.FollowerMasterKeyResult)
	res.Duration = time.Since(start)
	if outlived {
		res.RotationRunning = true
		return res, err
	}
	var myErr *mysqldriver.MySQLError
	if errors.As(err, &myErr) && myErr.Number == 1290 {
		err = fmt.Errorf("%w: %w", ErrFenceRaisedDuringRotation, err)
	}
	if !ran {
		return res, err
	}
	// The pinned connection is discarded by now; the listing runs on a
	// fresh one, detached: the rotation has ended, and its proof is what
	// the caller records.
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), followerFenceRestoreTimeout)
	defer cancel()
	own, listErr := listOwnInnoDBMasterKeys(checkCtx, pool, ev.ServerUUID)
	if listErr != nil {
		return res, errors.Join(err, fmt.Errorf("after the rotation: %w", listErr))
	}
	res.NewKeys = InnoDBMasterKeysNotIn(own, ev.ServerUUID, baseline)
	if len(res.NewKeys) == 0 {
		return res, errors.Join(err, errors.New("the rotation returned success but the keyring holds no new key of the server's identity"))
	}
	res.Rotated = true
	return res, err
}
