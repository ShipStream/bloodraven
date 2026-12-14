package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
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
}

// ErrFenceNotRestored wraps the error of a super_read_only restore that
// could not be confirmed, on the pinned connection or on a fresh one. The
// server is left at read_only=ON and super_read_only possibly OFF
// (mysqld's own boot state for a replica): the caller must re-fence it.
var ErrFenceNotRestored = errors.New("super_read_only could not be restored")

// FollowerFenceRestoreTimeout bounds each detached attempt to restore
// super_read_only after the key statement: one on the pinned connection
// and, when that fails, one on a fresh pooled connection.
const FollowerFenceRestoreTimeout = 2 * time.Second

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
//  2. lift super_read_only if it is ON (read_only stays ON, so only
//     SUPER/CONNECTION_ADMIN sessions could write meanwhile);
//  3. SET SESSION sql_log_bin=0 (the key is per instance and must not
//     replicate, and the statement then writes no GTID) and a short
//     lock_wait_timeout, then ALTER INSTANCE ROTATE INNODB MASTER KEY,
//     then restore both session values;
//  4. restore super_read_only and read it back, under a context detached
//     from ctx's cancellation; when that fails on the pinned connection
//     (a broken connection cannot restore anything), once more on a fresh
//     pooled connection.
//
// ALTER INSTANCE ROTATE INNODB MASTER KEY is refused under
// super_read_only=ON (ERROR 1290), which is why step 2 exists. The caller
// must serialize this with everything else that changes super_read_only on
// the server (the topology manager's follower-mutation gate).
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
// conn. pool, the connection pool conn came from, serves the second fence
// restore attempt.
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

	if ev.SuperReadOnly {
		if err := setSuperReadOnly(ctx, conn, false); err != nil {
			// The statement's outcome is unknown: the fence may be down.
			res.FenceLifted = true
			return res, errors.Join(err, restoreFollowerFence(ctx, conn, pool, &res))
		}
		res.FenceLifted = true
	}

	var keyErr error
	// sessionUnsafe: the session may still have sql_log_bin=0 (or the
	// short lock_wait_timeout), so it must not go back to the pool, where
	// a later statement would silently stop replicating.
	sessionUnsafe := false
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION sql_log_bin = 0, lock_wait_timeout = %d", followerMasterKeyLockWaitSeconds)); err != nil {
		// The outcome of a failed SET is unknown.
		sessionUnsafe = true
		keyErr = fmt.Errorf("disable binary logging for the master key: %w", err)
	} else {
		if _, err := conn.ExecContext(ctx, "ALTER INSTANCE ROTATE INNODB MASTER KEY"); err != nil {
			keyErr = fmt.Errorf("alter instance rotate innodb master key: %w", err)
		} else {
			res.Created = true
		}
		restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), FollowerFenceRestoreTimeout)
		if _, err := conn.ExecContext(restoreCtx, "SET SESSION sql_log_bin = 1, lock_wait_timeout = DEFAULT"); err != nil {
			sessionUnsafe = true
			keyErr = errors.Join(keyErr, fmt.Errorf("restore sql_log_bin: %w", err))
		}
		cancel()
	}
	if res.FenceLifted {
		// Before the connection is discarded: discarding closes it, and
		// a restore attempted after that could only fail. SET GLOBAL is
		// not binary logged, so the session's sql_log_bin does not
		// matter to it.
		keyErr = errors.Join(keyErr, restoreFollowerFence(ctx, conn, pool, &res))
	}
	if sessionUnsafe {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	return res, keyErr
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

// confirmFenceRestored is one bounded, detached attempt to set
// super_read_only ON and read it back ON through r.
func confirmFenceRestored(ctx context.Context, r sqlRunner) error {
	restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), FollowerFenceRestoreTimeout)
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
