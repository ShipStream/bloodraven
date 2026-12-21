package sidecar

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

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// StatusInfo holds the MySQL status information returned by the sidecar.
type StatusInfo struct {
	Role                string `json:"role"`
	ReadOnly            bool   `json:"read_only"`
	SuperReadOnly       bool   `json:"super_read_only"`
	GtidExecuted        string `json:"gtid_executed"`
	ReplicaIORunning    bool   `json:"replica_io_running"`
	ReplicaSQLRunning   bool   `json:"replica_sql_running"`
	SecondsBehindSource *int64 `json:"seconds_behind_source"`
	ServerID            int    `json:"server_id"`
	Uptime              int64  `json:"uptime"`
	// SelfFenced reports whether *this sidecar process* self-fenced and
	// has not rearmed. It is deliberately process-scoped: a container
	// restart clears it, and the safety net's fences (RunSafetyNet's, or
	// the monitor's deferred one) are not counted either, so a site can be
	// fenced with self_fenced=false. Read
	// super_read_only for whether the instance is fenced; read this for
	// whether this monitor is the one that fenced it.
	SelfFenced bool `json:"self_fenced"`
	// RotationInFlight reports whether an InnoDB master key rotation is
	// known to run on this server: one this sidecar issued, or one its
	// latest fence attempt found listed (any actor's) and deferred or timed
	// out behind. It explains a fence that is owed but not written: the
	// sidecar sends no super_read_only write to a read-only server while a
	// rotation runs, because the write would wait behind it for the global
	// read lock and stall the replica's applier.
	RotationInFlight bool `json:"rotation_in_flight"`
}

// mysqlQuerier abstracts MySQL queries for testing.
type mysqlQuerier interface {
	queryStatus(ctx context.Context) (*StatusInfo, error)
	isConnectable(ctx context.Context) bool
	IsReadOnly(ctx context.Context) (bool, error)
	FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error)
	ClearSuperReadOnly(ctx context.Context) error
}

// LiveMysql queries the actual local MySQL instance.
// It implements mysqlQuerier and Fencer interfaces.
type LiveMysql struct {
	db *sql.DB
}

// NewLiveMysqlFromDSN creates a new LiveMysql from a DSN string. The DSN is
// parsed with internalmysql.ParseDSN, whose errors never quote it: the
// driver's own parser, which sql.Open would run, can echo the password.
func NewLiveMysqlFromDSN(dsn string) (*LiveMysql, error) {
	cfg, err := internalmysql.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	tagSidecarConnections(cfg)
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(3)
	db.SetMaxIdleConns(1)
	return &LiveMysql{db: db}, nil
}

func (m *LiveMysql) queryStatus(ctx context.Context) (*StatusInfo, error) {
	info := &StatusInfo{}

	// Query global variables
	var readOnly, superReadOnly int
	var serverID int
	var gtidExecuted string
	err := m.db.QueryRowContext(ctx,
		"SELECT @@read_only, @@super_read_only, @@server_id, @@global.gtid_executed",
	).Scan(&readOnly, &superReadOnly, &serverID, &gtidExecuted)
	if err != nil {
		return nil, fmt.Errorf("query global vars: %w", err)
	}

	info.ReadOnly = readOnly == 1
	info.SuperReadOnly = superReadOnly == 1
	info.ServerID = serverID
	info.GtidExecuted = strings.TrimSpace(gtidExecuted)

	if info.ReadOnly {
		info.Role = "replica"
	} else {
		info.Role = "primary"
	}

	// Query replica status
	rows, err := m.db.QueryContext(ctx, "SHOW REPLICA STATUS")
	if err != nil {
		return nil, fmt.Errorf("show replica status: %w", err)
	}
	defer rows.Close()

	if rows.Next() {
		cols, err := rows.Columns()
		if err != nil {
			return nil, fmt.Errorf("get replica status columns: %w", err)
		}

		// Build a map from column name -> value
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, fmt.Errorf("scan replica status: %w", err)
		}

		colMap := make(map[string]any, len(cols))
		for i, col := range cols {
			colMap[col] = vals[i]
		}

		if v, ok := colMap["Replica_IO_Running"]; ok {
			info.ReplicaIORunning = asString(v) == "Yes"
		}
		if v, ok := colMap["Replica_SQL_Running"]; ok {
			info.ReplicaSQLRunning = asString(v) == "Yes"
		}
		if v, ok := colMap["Seconds_Behind_Source"]; ok && v != nil {
			if sbs, err := asInt64(v); err == nil {
				info.SecondsBehindSource = &sbs
			}
		}
	}

	// Query uptime
	var uptimeStr string
	err = m.db.QueryRowContext(ctx,
		"SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime'",
	).Scan(&uptimeStr)
	if err != nil {
		// Non-fatal: uptime query may fail if performance_schema is disabled
		info.Uptime = 0
	} else {
		info.Uptime, _ = strconv.ParseInt(uptimeStr, 10, 64)
	}

	return info, nil
}

func (m *LiveMysql) isConnectable(ctx context.Context) bool {
	return m.db.PingContext(ctx) == nil
}

func (m *LiveMysql) IsReadOnly(ctx context.Context) (bool, error) {
	var readOnly int
	err := m.db.QueryRowContext(ctx, "SELECT @@read_only").Scan(&readOnly)
	if err != nil {
		return false, fmt.Errorf("query read_only: %w", err)
	}
	return readOnly == 1, nil
}
func (m *LiveMysql) IsSuperReadOnly(ctx context.Context) (bool, error) {
	var superReadOnly int
	err := m.db.QueryRowContext(ctx, "SELECT @@super_read_only").Scan(&superReadOnly)
	if err != nil {
		return false, fmt.Errorf("query super_read_only: %w", err)
	}
	return superReadOnly == 1, nil
}

// FenceSuperReadOnly sets super_read_only ON with
// internalmysql.FenceSuperReadOnly, on a connection pinned for it: it
// reads the flags and the running master key rotations first, sends no
// write to a read-only server that rotates, and bounds the write to the
// server's 2s lock wait. A connection that cannot be pinned (mysqld
// refuses, or the pool's connections are all stuck) is a failed probe,
// whatever the mode: nothing can be sent.
func (m *LiveMysql) FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error) {
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return internalmysql.FenceOutcome{Kind: internalmysql.FenceProbeFailed}, fmt.Errorf("set super_read_only: pin connection: %w", err)
	}
	defer conn.Close()
	out, err := internalmysql.FenceSuperReadOnly(ctx, conn, mode)
	if err != nil {
		return out, fmt.Errorf("set super_read_only: %w", err)
	}
	return out, nil
}

func (m *LiveMysql) ClearSuperReadOnly(ctx context.Context) error {
	if _, err := m.db.ExecContext(ctx, "SET GLOBAL super_read_only = OFF"); err != nil {
		return fmt.Errorf("clear super_read_only: %w", err)
	}
	if _, err := m.db.ExecContext(ctx, "SET GLOBAL read_only = OFF"); err != nil {
		return fmt.Errorf("clear read_only: %w", err)
	}
	return nil
}

// killableConnection reports whether a processlist row is an
// application session that a fence must boot.
//
// Server-internal threads are recognized by user, not by command. On a
// replica the replication I/O and applier threads run as `system user`
// with command `Connect`/`Query`, so a command-only filter selects them
// and the KILL stops replication on the very site being fenced. That is
// collateral damage with no safety value: super_read_only does not stop
// the applier, and replicating from the authoritative primary is exactly
// what a fenced site should keep doing. Losing the channel instead
// stalls the site until the operator's convergence invariant restarts it
// — and on a diverged site convergence is Blocked, so it never comes
// back on its own (issue #119).
//
// `Binlog Dump`/`Binlog Dump GTID` keep their own command-based
// exemption, unchanged from before: those are a fenced primary's
// outbound feeds to its replicas, they authenticate as the ordinary
// replication user rather than `system user`, and cutting them would
// strand peers short of the transactions this site committed before the
// fence — the opposite of what fencing is for.
//
// The operator's mysql.Checker.KillAppConnections deliberately does NOT
// share this filter. Its call sites want the applier gone: the bootstrap
// path kills connections so CLONE's DROP DATA phase is not blocked on
// open table handles. Do not "unify" the two.
//
// The operator's own sessions are spared too, by their connection
// attribute rather than here (operatorSessionIDs).
func killableConnection(user, command string) bool {
	switch user {
	case "", "system user", "event_scheduler":
		return false
	}
	switch command {
	case "Binlog Dump", "Binlog Dump GTID", "Daemon":
		return false
	}
	return true
}

// cloneSessionID returns the processlist id of the session running a
// CLONE INSTANCE on this server, if one is running. The processlist cannot
// identify it: MySQL shows a NULL info for a statement that carries a
// password, which CLONE INSTANCE ... IDENTIFIED BY always does.
// performance_schema.clone_status names the session in its PID column.
// A server without the clone plugin has no such table, and no clone.
func (m *LiveMysql) cloneSessionID(ctx context.Context) (int64, bool, error) {
	var pid int64
	err := m.db.QueryRowContext(ctx,
		`SELECT PID FROM performance_schema.clone_status WHERE STATE = 'In Progress' LIMIT 1`).Scan(&pid)
	if errors.Is(err, sql.ErrNoRows) || isNoSuchTable(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read clone status: %w", err)
	}
	return pid, true, nil
}

// CloneInProgress reports whether a CLONE INSTANCE is running on this
// server. Only the operator issues CLONE (it needs CLONE_ADMIN), and the
// fencing monitor must neither fence nor evict sessions while one runs:
// killing the clone after it has dropped the recipient's data leaves an
// empty datadir.
func (m *LiveMysql) CloneInProgress(ctx context.Context) (bool, error) {
	_, running, err := m.cloneSessionID(ctx)
	return running, err
}

func isNoSuchTable(err error) bool {
	const erNoSuchTable = 1146
	var mysqlErr *mysqldriver.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == erNoSuchTable
}

// operatorSessionsSQL lists the sessions that carry a program_name
// connection attribute, with its value.
const operatorSessionsSQL = "SELECT PROCESSLIST_ID, ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE ATTR_NAME = 'program_name'"

// operatorSessionIDs returns the processlist ids of the operator's own
// sessions: those whose program_name connection attribute is
// bloodraven-operator (internalmysql.ProgramNameOperator, set by the
// operator's checker on every connection). ok is false when the attributes
// cannot be read (no performance_schema, no privilege, a broken
// connection); the caller then spares none, as before the attribute
// existed.
//
// The fence evicts application sessions; the operator's are not. During an
// emergency failover the operator reads the fenced old primary on a pinned
// session (its catch-up), and the old primary's sidecar fences on the
// demotion the operator published just before: killing that session broke
// the catch-up. Sparing a session that sets the attribute itself is
// harmless: super_read_only already stops its writes.
func (m *LiveMysql) operatorSessionIDs(ctx context.Context) (ids map[int64]bool, ok bool) {
	rows, err := m.db.QueryContext(ctx, operatorSessionsSQL)
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	ids = make(map[int64]bool)
	for rows.Next() {
		var id sql.NullInt64
		var value sql.NullString
		if err := rows.Scan(&id, &value); err != nil {
			return nil, false
		}
		if id.Valid && value.String == internalmysql.ProgramNameOperator {
			ids[id.Int64] = true
		}
	}
	if rows.Err() != nil {
		return nil, false
	}
	return ids, true
}

func (m *LiveMysql) KillConnections(ctx context.Context) (int, error) {
	// The operator's CLONE INSTANCE is not an application session; spare
	// it. If clone status cannot be read, evict as before rather than
	// leave the fence incomplete.
	cloneID, cloning, _ := m.cloneSessionID(ctx)

	rows, err := m.db.QueryContext(ctx,
		`SELECT id, COALESCE(user, ''), COALESCE(command, '')
		 FROM information_schema.processlist
		 WHERE id != CONNECTION_ID()`)
	if err != nil {
		return 0, fmt.Errorf("list connections: %w", err)
	}
	defer rows.Close()

	var targets []int64
	var unreadable int
	for rows.Next() {
		var id int64
		var user, command string
		if err := rows.Scan(&id, &user, &command); err != nil {
			// A row we cannot read is a session we cannot kill. Count it
			// so a partial fence is reported rather than silently passing
			// for a complete one.
			unreadable++
			continue
		}
		if cloning && id == cloneID {
			continue
		}
		if killableConnection(user, command) {
			targets = append(targets, id)
		}
	}
	iterErr := rows.Err()
	// Release the pooled connection before issuing the KILLs, and never
	// KILL while rows are still streaming — the session feeding this very
	// result set is a candidate. Close is idempotent with the defer above.
	rows.Close()

	// Read after the list, so every listed operator session already has its
	// attributes. Processlist ids are never reused while the server runs.
	if operator, ok := m.operatorSessionIDs(ctx); ok && len(operator) > 0 {
		targets = slices.DeleteFunc(targets, func(id int64) bool { return operator[id] })
	}

	var killed, failed int
	var killErrs []error
	for _, id := range targets {
		if _, err := m.db.ExecContext(ctx, fmt.Sprintf("KILL %d", id)); err != nil {
			// A session that ended on its own between the SELECT and the
			// KILL is the outcome the fence wanted, not a failure to
			// report. Sessions churn constantly, so counting these would
			// fire the partial-fence warning on nearly every fence and
			// bury the cases that matter (a privilege error, a connection
			// lost mid-batch).
			if isUnknownThread(err) {
				continue
			}
			failed++
			// Keep the causes, not just the tally: a permission denial,
			// a lost connection and a cancelled context are three very
			// different operational stories and the warning has to be
			// able to tell them apart. evictionError truncates the list;
			// collecting it whole keeps that policy in one testable place
			// and is bounded by len(targets) either way.
			killErrs = append(killErrs, fmt.Errorf("kill %d: %w", id, err))
			continue
		}
		killed++
	}

	return killed, evictionError(iterErr, unreadable, failed, len(targets), killErrs)
}

// maxReportedKillErrors caps how many individual KILL failures are
// carried in the eviction error, so a site that refuses every KILL
// cannot turn one log line into hundreds. The count is always exact;
// only the per-session causes are truncated.
const maxReportedKillErrors = 3

// evictionError aggregates every reason an eviction pass was incomplete,
// and returns nil when it covered every session.
//
// Enumeration and eviction problems do not cancel the fence: the sessions
// that could be identified are evicted first, and this only reports the
// gap. The causes are independent — an iteration that ended early can
// coincide with rows that would not scan and KILLs that were refused — so
// they are joined rather than ranked. Reporting only the first would hide
// the rest.
func evictionError(iterErr error, unreadable, failed, targets int, killErrs []error) error {
	var problems []error
	if iterErr != nil {
		problems = append(problems, fmt.Errorf("iterate connections: %w", iterErr))
	}
	if unreadable > 0 {
		problems = append(problems, fmt.Errorf("skipped %d unreadable processlist rows", unreadable))
	}
	if failed > 0 {
		problems = append(problems, fmt.Errorf("failed to kill %d of %d sessions", failed, targets))
		if len(killErrs) > maxReportedKillErrors {
			killErrs = killErrs[:maxReportedKillErrors]
		}
		problems = append(problems, killErrs...)
	}
	return errors.Join(problems...)
}

// isUnknownThread reports whether err is MySQL's ER_NO_SUCH_THREAD, i.e.
// the session named by a KILL no longer exists.
func isUnknownThread(err error) bool {
	const erNoSuchThread = 1094
	var mysqlErr *mysqldriver.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == erNoSuchThread
}

// KeyringComponentStatus reads performance_schema.keyring_component_status,
// which is the authoritative view of whether a keyring component loaded
// and whether it is read-only. The table is a key/value shape, so the
// rows are folded into a struct here.
//
// An empty table means no keyring component is installed; that is
// returned as a zero-valued status rather than an error so the operator
// can distinguish "no keyring" from "cannot reach MySQL".
func (m *LiveMysql) KeyringComponentStatus(ctx context.Context) (*KeyringComponentStatus, error) {
	rows, err := m.db.QueryContext(ctx,
		"SELECT STATUS_KEY, STATUS_VALUE FROM performance_schema.keyring_component_status")
	if err != nil {
		return nil, fmt.Errorf("query keyring_component_status: %w", err)
	}
	defer rows.Close()

	out := &KeyringComponentStatus{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, fmt.Errorf("scan keyring_component_status: %w", err)
		}
		switch k {
		case "Component_name":
			out.Name = v
		case "Component_status":
			out.Status = v
		case "Data_file":
			out.DataFile = v
		case "Read_only":
			out.ReadOnly = strings.EqualFold(v, "Yes")
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate keyring_component_status: %w", err)
	}
	return out, nil
}

// EncryptionCoverage reports what is actually encrypted on this
// instance. It deliberately reads the live dictionary rather than
// trusting my.cnf: a site adopted from an unencrypted cluster can have
// every variable set correctly and still hold plaintext tables that were
// never rebuilt.
//
// The `mysql` system tablespace is called out separately because
// default_table_encryption does not cover it — it needs an explicit
// ALTER TABLESPACE, and leaving it plaintext exposes the data
// dictionary (schema, table, and column names) on disk.
func (m *LiveMysql) EncryptionCoverage(ctx context.Context) (*KeyringCoverage, error) {
	out := &KeyringCoverage{}

	var redo, undo, binlog sql.NullString
	if err := m.db.QueryRowContext(ctx,
		"SELECT @@innodb_redo_log_encrypt, @@innodb_undo_log_encrypt, @@binlog_encryption",
	).Scan(&redo, &undo, &binlog); err != nil {
		return nil, fmt.Errorf("query encryption variables: %w", err)
	}
	out.RedoLogEncrypted = mysqlOptionalBool(redo)
	out.UndoLogEncrypted = mysqlOptionalBool(undo)
	out.BinlogEncrypted = mysqlOptionalBool(binlog)

	var sysEnc string
	err := m.db.QueryRowContext(ctx,
		"SELECT ENCRYPTION FROM information_schema.INNODB_TABLESPACES WHERE NAME = 'mysql'",
	).Scan(&sysEnc)
	switch {
	case err == nil:
		out.SystemTablespaceEncrypted = tablespaceEncrypted(sysEnc)
	case errors.Is(err, sql.ErrNoRows):
		// No row means the general tablespace isn't present in this
		// deployment shape; leave it unreported rather than failing the
		// whole coverage sample.
	default:
		return nil, fmt.Errorf("query system tablespace encryption: %w", err)
	}

	// Count user tablespaces still reporting ENCRYPTION='N'. InnoDB
	// system/temporary tablespaces are excluded: they are not
	// file-per-table and are governed by the redo/undo settings above.
	if err := m.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.INNODB_TABLESPACES
		  WHERE ENCRYPTION = 'N'
		    AND SPACE_TYPE = 'Single'
		    AND NAME NOT LIKE 'mysql/%'
		    AND NAME NOT LIKE 'sys/%'`,
	).Scan(&out.UnencryptedTablespaces); err != nil {
		return nil, fmt.Errorf("count unencrypted tablespaces: %w", err)
	}

	return out, nil
}

// mysqlOptionalBool parses a MySQL boolean variable: nil for NULL or a
// value that is neither on nor off, so an unknown is never reported as
// false.
func mysqlOptionalBool(value sql.NullString) *bool {
	if !value.Valid {
		return nil
	}
	switch s := strings.TrimSpace(value.String); {
	case s == "1" || strings.EqualFold(s, "on") || strings.EqualFold(s, "true"):
		return boolPtr(true)
	case s == "0" || strings.EqualFold(s, "off") || strings.EqualFold(s, "false"):
		return boolPtr(false)
	}
	return nil
}

func boolPtr(b bool) *bool { return &b }

// tablespaceEncrypted parses INFORMATION_SCHEMA.INNODB_TABLESPACES.ENCRYPTION:
// nil for a value that is neither Y nor N.
func tablespaceEncrypted(value string) *bool {
	switch {
	case strings.EqualFold(value, "Y"):
		return boolPtr(true)
	case strings.EqualFold(value, "N"):
		return boolPtr(false)
	}
	return nil
}

func mysqlBool(value sql.NullString) bool {
	if !value.Valid {
		return false
	}
	s := strings.TrimSpace(value.String)
	return s == "1" || strings.EqualFold(s, "on") || strings.EqualFold(s, "true")
}

// sqlLogBinRestoreTimeout bounds the detached SET SESSION sql_log_bin=1
// after a master-key rotation. The statement is instantaneous on a
// healthy server; the deadline only exists so a wedged MySQL cannot
// stall the keyring tick forever.
const sqlLogBinRestoreTimeout = 5 * time.Second

// RotateInnoDBMasterKey issues the master-key rotation. It only
// succeeds against a writable keyring: with the sealed rendering (the
// keyring on a read-only mount) MySQL cannot store the new key and
// rejects it with ER_CANNOT_FIND_KEY_IN_KEYRING, which
// is precisely the guardrail that stops an ad-hoc rotation from
// stranding data behind a key nobody escrowed.
// The rotation is deliberately kept out of the binary log.
//
// MySQL binlogs ALTER INSTANCE ROTATE INNODB MASTER KEY so that a
// rotation on a source propagates to its replicas. Bloodraven inverts
// that: it refuses to rotate the active primary (losing the keyring
// mid-rotation there costs data rather than a re-clone) and rotates the
// REPLICA instead. A binlogged rotation on a replica is written under
// that replica's own server UUID, so the replica ends up permanently one
// transaction ahead of the primary. Replication keeps running — the
// divergence is latent — but the next time anything has to restart or
// re-point it (a pod replace, a failover, a source-convergence pass) the
// operator's GTID check correctly refuses to start a follower that is
// ahead of its source, and the only recovery is a re-clone.
//
// Suppressing the binlog is also the semantically correct scope, not
// just a workaround: every site holds its own keyring and its own escrow
// version, so a master-key rotation is a per-instance physical operation
// that rewraps that instance's tablespace keys in place. It has no
// business replicating. (ALTER TABLESPACE ... ENCRYPTION is the
// opposite — a logical schema change that must replicate — which is why
// EncryptSystemTablespace below is left alone and only ever runs on the
// writable primary.)
func (m *LiveMysql) RotateInnoDBMasterKey(ctx context.Context) error {
	// A pinned connection: sql_log_bin is a session variable, so it has
	// to be set on the same connection that runs the rotation.
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("open connection for master key rotation: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "SET SESSION sql_log_bin = 0"); err != nil {
		return fmt.Errorf("disable binary logging for master key rotation: %w", err)
	}

	_, rotateErr := conn.ExecContext(ctx, "ALTER INSTANCE ROTATE INNODB MASTER KEY")
	if rotateErr != nil {
		rotateErr = fmt.Errorf("alter instance rotate innodb master key: %w", rotateErr)
	}

	// Restore before the connection goes back to the pool, or every later
	// statement that reuses it would silently stop replicating. Detach
	// from the caller's cancellation so a timed-out rotation cannot skip
	// the restore, but keep a short deadline so a wedged server cannot
	// stall the keyring tick forever. A failure here means the connection
	// is unsafe to reuse: mark it bad so Close discards it instead of
	// returning a session that still has sql_log_bin=0 to the pool.
	restoreCtx, cancelRestore := context.WithTimeout(context.WithoutCancel(ctx), sqlLogBinRestoreTimeout)
	defer cancelRestore()
	if _, err := conn.ExecContext(restoreCtx, "SET SESSION sql_log_bin = 1"); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return errors.Join(rotateErr, fmt.Errorf(
			"restore sql_log_bin after master key rotation: %w", err))
	}
	return rotateErr
}

// EncryptSystemTablespace encrypts the `mysql` tablespace. With a usable
// InnoDB master key (internalmysql.InnoDBMasterKeyUsable) it reuses that
// key and works against a sealed, read-only keyring too. Without one
// InnoDB must create a key first: a writable keyring stores it, a sealed
// one cannot and the statement fails with error 1533 (issue #175).
func (m *LiveMysql) EncryptSystemTablespace(ctx context.Context) error {
	if _, err := m.db.ExecContext(ctx, "ALTER TABLESPACE mysql ENCRYPTION='Y'"); err != nil {
		return fmt.Errorf("alter tablespace mysql encryption: %w", err)
	}
	return nil
}

// MasterKeyIdentity reads, in one statement, what the keyring agent's
// InnoDB master key verdict needs besides the keyring file: the server's
// identity and its durable encryption anchors (the redo and undo log
// settings and the `mysql` tablespace's ENCRYPTION, read by name). It
// never counts tablespaces, so it stays cheap on an instance with many.
func (m *LiveMysql) MasterKeyIdentity(ctx context.Context) (masterKeyIdentity, error) {
	var uuid string
	var redo, undo, sys sql.NullString
	if err := m.db.QueryRowContext(ctx,
		"SELECT @@server_uuid, @@innodb_redo_log_encrypt, @@innodb_undo_log_encrypt, "+
			"(SELECT ENCRYPTION FROM information_schema.INNODB_TABLESPACES WHERE NAME = 'mysql')",
	).Scan(&uuid, &redo, &undo, &sys); err != nil {
		return masterKeyIdentity{}, fmt.Errorf("query server identity and encryption anchors: %w", err)
	}
	id := masterKeyIdentity{
		ServerUUID:       strings.TrimSpace(uuid),
		RedoLogEncrypted: mysqlOptionalBool(redo),
		UndoLogEncrypted: mysqlOptionalBool(undo),
	}
	if sys.Valid {
		id.SystemTablespaceEncrypted = tablespaceEncrypted(sys.String)
	}
	return id, nil
}

// Close closes the underlying database connection.
func (m *LiveMysql) Close() error {
	return m.db.Close()
}

// asString converts a database value to string.
func asString(v any) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case []byte:
		return string(val)
	case string:
		return val
	default:
		return fmt.Sprintf("%v", val)
	}
}

// asInt64 converts a database value to int64.
func asInt64(v any) (int64, error) {
	if v == nil {
		return 0, fmt.Errorf("nil value")
	}
	switch val := v.(type) {
	case []byte:
		return strconv.ParseInt(string(val), 10, 64)
	case string:
		return strconv.ParseInt(val, 10, 64)
	case int64:
		return val, nil
	case uint64:
		return int64(val), nil
	default:
		return 0, fmt.Errorf("unsupported type %T", v)
	}
}
