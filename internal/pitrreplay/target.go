package pitrreplay

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/pitrplan"
)

const (
	channel    = internalmysql.ReplayChannelName
	forChannel = " FOR CHANNEL '" + channel + "'"

	// queryTimeout is for statements that only read. The driver closes the
	// connection when it is over, which fails the replay.
	queryTimeout = time.Minute
)

// target is the server that is restored, over one connection. A server that
// restarts or is replaced takes the connection with it, so what it answers is
// always about the same process.
type target struct {
	config *mysqldriver.Config
	uuid   string
	db     *sql.DB
	conn   *sql.Conn
	// unanswered is set when the server did not answer the statement that
	// creates the channel. It may still run it, so finding no channel then
	// proves nothing.
	unanswered bool
}

func newTarget(host string, port int, user, password, uuid string, tlsConfig *tls.Config) *target {
	cfg := mysqldriver.NewConfig()
	cfg.User, cfg.Passwd = user, password
	cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(host, strconv.Itoa(port))
	cfg.Timeout = 10 * time.Second
	cfg.ConnectionAttributes = "program_name:bloodraven-pitr-replay"
	if tlsConfig != nil {
		cfg.TLS = tlsConfig
	} else {
		// As restore.py's client without spec.tls: encrypted when the
		// server can, and not verified.
		cfg.TLSConfig, cfg.AllowFallbackToPlaintext = "preferred", true
	}
	return &target{config: cfg, uuid: uuid}
}

func (t *target) connect(ctx context.Context) error {
	t.close()
	connector, err := mysqldriver.NewConnector(t.config)
	if err != nil {
		return err
	}
	db := sql.OpenDB(connector)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return fmt.Errorf("connect to %s: %w", t.config.Addr, err)
	}
	t.db, t.conn = db, conn
	v, err := t.values(ctx, "@@GLOBAL.server_uuid")
	if err == nil && !strings.EqualFold(v[0], t.uuid) {
		err = fmt.Errorf("%s is the server %s, not %s", t.config.Addr, v[0], t.uuid)
	}
	if err == nil {
		// The connection is idle while the staged files are read.
		_, err = conn.ExecContext(ctx, "SET SESSION wait_timeout=604800")
	}
	if err != nil {
		t.close()
	}
	return err
}

func (t *target) close() {
	if t.db != nil {
		_ = t.conn.Close()
		_ = t.db.Close()
		t.db, t.conn = nil, nil
	}
}

// values reads expressions. NULL is an error.
func (t *target) values(ctx context.Context, expressions ...string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	values := make([]string, len(expressions))
	into := make([]any, len(values))
	for i := range values {
		into[i] = &values[i]
	}
	query := "SELECT " + strings.Join(expressions, ", ")
	if err := t.conn.QueryRowContext(ctx, query).Scan(into...); err != nil {
		return nil, fmt.Errorf("%s: %w", query, err)
	}
	return values, nil
}

func (t *target) exec(ctx context.Context, statement string) error {
	if _, err := t.conn.ExecContext(ctx, statement); err != nil {
		return fmt.Errorf("%s: %w", strings.SplitN(statement, " USER=", 2)[0], err)
	}
	return nil
}

func (t *target) executed(ctx context.Context) (pitrplan.Set, error) {
	v, err := t.values(ctx, "@@GLOBAL.gtid_executed")
	if err != nil {
		return nil, err
	}
	return pitrplan.ParseSet(v[0])
}

// facts is what the replay needs to know about the target.
type facts struct {
	serverID         uint32
	version          string
	workers          string
	maxPacket        int64
	relayFile        int64 // bytes after which it begins a new one by itself
	heartbeatSeconds float64
}

// requirements are the settings with which the channel does what the serial
// replay does. A server on which one differs, or cannot be read, is replayed
// serially.
var requirements = []struct {
	variable, want, why string
}{
	{"performance_schema", "1", "filters and errors of the channel are read there"},
	{"gtid_mode", "ON", "the channel needs GTIDs"},
	{"log_bin", "1", "the replayed transactions have to be in the target's binlog"},
	{"log_replica_updates", "1", "the replayed transactions have to be in the target's binlog"},
	{"super_read_only", "0", "it stops a serial replay, but not a channel"},
	{"relay_log_purge", "1", "the relay log would grow without bound"},
	{"relay_log_space_limit", "0", "the target would hold back the stream by itself"},
	{"default_storage_engine", "InnoDB", "the replayed statements would create tables without transactions"},
	{"init_replica", "", "the channel would run it"},
	{"replica_preserve_commit_order", "1", "transactions could commit out of order"},
	{"replica_skip_errors", "OFF", "the channel would skip errors"},
	{"replica_exec_mode", "STRICT", "the channel would skip errors"},
	{"replica_type_conversions", "", "the channel would convert values"},
}

var errFilters = errors.New("the target has replication filters")

const filterCount = "(SELECT COUNT(*) FROM performance_schema.replication_applier_global_filters) + " +
	"(SELECT COUNT(*) FROM performance_schema.replication_applier_filters)"

// examine returns why the target cannot replay in parallel as an error.
// tolerate lets a test go on with settings and filters that forbid it.
func (t *target) examine(ctx context.Context, tolerate bool) (facts, error) {
	var f facts
	for _, r := range requirements {
		v, err := t.values(ctx, "@@GLOBAL."+r.variable)
		if err != nil {
			return f, err
		}
		if !strings.EqualFold(v[0], r.want) && !tolerate {
			return f, fmt.Errorf("%s is %q, not %q: %s", r.variable, v[0], r.want, r.why)
		}
	}
	v, err := t.values(ctx, "@@GLOBAL.server_id", "@@GLOBAL.version", "@@GLOBAL.replica_parallel_workers",
		"@@GLOBAL.replica_max_allowed_packet", "@@GLOBAL.replica_net_timeout", filterCount,
		"(SELECT COUNT(*) FROM performance_schema.replication_connection_configuration)",
		"IF(@@GLOBAL.max_relay_log_size=0, @@GLOBAL.max_binlog_size, @@GLOBAL.max_relay_log_size)",
		// Not every version has the variable.
		"(SELECT COUNT(*) FROM performance_schema.global_variables WHERE VARIABLE_NAME='replica_parallel_type' AND VARIABLE_VALUE<>'LOGICAL_CLOCK')")
	if err != nil {
		return f, err
	}
	var numbers [9]int64
	for i, s := range v {
		if i == 1 {
			continue
		}
		if numbers[i], err = strconv.ParseInt(s, 10, 64); err != nil {
			return f, err
		}
	}
	f.serverID, f.version, f.workers, f.maxPacket = uint32(numbers[0]), v[1], v[2], numbers[3] //nolint:gosec // a server_id
	f.relayFile = numbers[7]
	f.heartbeatSeconds = min(5, float64(numbers[4])/2)
	switch {
	case numbers[2] < 2:
		return f, fmt.Errorf("replica_parallel_workers is %s", f.workers)
	case numbers[8] != 0:
		return f, errors.New("replica_parallel_type is not LOGICAL_CLOCK: transactions could overtake what they depend on")
	case numbers[5] != 0 && !tolerate:
		return f, errFilters
	case numbers[6] != 0:
		return f, errors.New("the target has a replication channel")
	}
	status, err := t.status(ctx, "")
	if err != nil {
		return f, err
	}
	if len(status) != 0 {
		return f, errors.New("the target has a replication channel")
	}
	return f, t.checkBinlogFilters(ctx)
}

// checkBinlogFilters returns an error unless the target's own binlog has no
// filters. MySQL excepts servers that have some from what
// replica_preserve_commit_order promises.
func (t *target) checkBinlogFilters(ctx context.Context) error {
	rows, err := t.show(ctx, "SHOW BINARY LOG STATUS")
	if err != nil {
		return err
	}
	for _, name := range []string{"Binlog_Do_DB", "Binlog_Ignore_DB"} {
		if len(rows) != 1 {
			return errors.New("the binlog filters of the target are not readable")
		}
		if v, ok := rows[0][name]; !ok {
			return errors.New("the binlog filters of the target are not readable")
		} else if v != "" {
			return fmt.Errorf("the target has binlog-do-db or binlog-ignore-db (%s is %q): transactions could commit out of order", name, v)
		}
	}
	return nil
}

// otherEngines are the tables that are not InnoDB, those whose engine the
// server cannot tell included, without the server's own that no binlog has.
func (t *target) otherEngines(ctx context.Context) ([]tableEngine, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	fail := func(err error) ([]tableEngine, error) {
		return nil, fmt.Errorf("the engines of the target's tables: %w", err)
	}
	rows, err := t.conn.QueryContext(ctx, "SELECT TABLE_SCHEMA, TABLE_NAME, COALESCE(ENGINE, '') FROM information_schema.TABLES "+
		"WHERE TABLE_TYPE='BASE TABLE' AND COALESCE(ENGINE, '')<>'InnoDB' AND TABLE_SCHEMA NOT IN ('performance_schema', 'information_schema') "+
		"AND (TABLE_SCHEMA<>'mysql' OR TABLE_NAME NOT IN ('general_log', 'slow_log'))")
	if err != nil {
		return fail(err)
	}
	defer rows.Close()
	var out []tableEngine
	for rows.Next() {
		var e tableEngine
		if err := rows.Scan(&e.schema, &e.table, &e.engine); err != nil {
			return fail(err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return fail(err)
	}
	return out, nil
}

// createChannel creates the channel and checks what the server made of it.
// Nothing runs yet.
func (t *target) createChannel(ctx context.Context, host string, port int, sourceCA string, heartbeat float64, tolerate bool) error {
	statement := fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST=%s, SOURCE_PORT=%d, SOURCE_AUTO_POSITION=1, "+
		"SOURCE_CONNECT_RETRY=1, SOURCE_RETRY_COUNT=60, SOURCE_HEARTBEAT_PERIOD=%g, SOURCE_SSL=1", quote(host), port, heartbeat)
	if sourceCA != "" {
		statement += ", SOURCE_SSL_CA=" + quote(sourceCA)
	}
	if err := t.exec(ctx, statement+forChannel); err != nil {
		var refused *mysqldriver.MySQLError
		t.unanswered = !errors.As(err, &refused)
		return err
	}
	// The global filters are copied into a new channel, so they are read
	// again now that no change of them can reach it.
	v, err := t.values(ctx, filterCount,
		"(SELECT COUNT(*) FROM performance_schema.replication_connection_configuration)",
		"(SELECT CONCAT_WS(' ', c.HOST, c.PORT, c.AUTO_POSITION, c.SSL_ALLOWED, a.DESIRED_DELAY, COALESCE(a.PRIVILEGE_CHECKS_USER, ''), a.REQUIRE_ROW_FORMAT, a.ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS_TYPE) "+
			"FROM performance_schema.replication_connection_configuration c JOIN performance_schema.replication_applier_configuration a USING (CHANNEL_NAME) WHERE CHANNEL_NAME='"+channel+"')")
	if err != nil {
		return err
	}
	if v[0] != "0" && !tolerate {
		return errFilters
	}
	if want := fmt.Sprintf("%s %d 1 YES 0  NO OFF", host, port); v[1] != "1" || v[2] != want {
		return fmt.Errorf("the channel (of %s) is configured as %q, not %q", v[1], v[2], want)
	}
	return nil
}

func quote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

func (t *target) startChannel(ctx context.Context, user, password string) error {
	return t.exec(ctx, "START REPLICA USER="+quote(user)+" PASSWORD="+quote(password)+forChannel)
}

// status is SHOW REPLICA STATUS, one map per channel.
func (t *target) status(ctx context.Context, clause string) ([]map[string]string, error) {
	return t.show(ctx, "SHOW REPLICA STATUS"+clause)
}

// show returns the rows of a SHOW statement by the names of their columns.
func (t *target) show(ctx context.Context, statement string) ([]map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := t.conn.QueryContext(ctx, statement)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", statement, err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		into := make([]any, len(columns))
		for i := range values {
			into[i] = &values[i]
		}
		if err := rows.Scan(into...); err != nil {
			return nil, err
		}
		row := make(map[string]string, len(columns))
		for i, c := range columns {
			row[c] = values[i].String
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// channelStatus is one reading of the replay channel.
type channelStatus struct {
	observation
	receiver, applier           string // Yes, No or Connecting
	receiverError, applierError string
	executed, retrieved         pitrplan.Set
}

func (t *target) channelStatus(ctx context.Context) (channelStatus, error) {
	c := channelStatus{observation: observation{at: time.Now()}}
	rows, err := t.status(ctx, forChannel)
	if err != nil {
		return c, err
	}
	if len(rows) != 1 {
		return c, fmt.Errorf("the target has %d channels %s", len(rows), channel)
	}
	row := rows[0]
	for name, into := range map[string]*string{
		"Replica_IO_Running": &c.receiver, "Replica_SQL_Running": &c.applier, "Source_Log_File": &c.file,
	} {
		v, ok := row[name]
		if !ok {
			return c, fmt.Errorf("SHOW REPLICA STATUS has no column %s", name)
		}
		*into = v
	}
	for name, into := range map[string]*int64{"Relay_Log_Space": &c.space, "Read_Source_Log_Pos": &c.pos} {
		if *into, err = strconv.ParseInt(row[name], 10, 64); err != nil {
			return c, fmt.Errorf("SHOW REPLICA STATUS, %s: %w", name, err)
		}
	}
	for name, into := range map[string]*pitrplan.Set{"Executed_Gtid_Set": &c.executed, "Retrieved_Gtid_Set": &c.retrieved} {
		v, ok := row[name]
		if !ok {
			return c, fmt.Errorf("SHOW REPLICA STATUS has no column %s", name)
		}
		if *into, err = pitrplan.ParseSet(v); err != nil {
			return c, fmt.Errorf("SHOW REPLICA STATUS, %s: %w", name, err)
		}
	}
	for prefix, into := range map[string]*string{"Last_IO_Err": &c.receiverError, "Last_SQL_Err": &c.applierError} {
		number, ok := row[prefix+"no"]
		if !ok {
			return c, fmt.Errorf("SHOW REPLICA STATUS has no column %sno", prefix)
		}
		if number != "0" {
			*into = number + " " + row[prefix+"or"]
		}
	}
	return c, nil
}

// workerError is the first error of an applier worker, which SHOW REPLICA
// STATUS only points to.
func (t *target) workerError(ctx context.Context) string {
	v, err := t.values(ctx, "(SELECT CONCAT(LAST_ERROR_NUMBER, ' ', LAST_ERROR_MESSAGE) FROM performance_schema.replication_applier_status_by_worker "+
		"WHERE CHANNEL_NAME='"+channel+"' AND LAST_ERROR_NUMBER<>0 ORDER BY LAST_ERROR_TIMESTAMP LIMIT 1)")
	if err != nil {
		return ""
	}
	return v[0]
}

// workers says what the applier's workers are doing.
func (t *target) workers(ctx context.Context) string {
	v, err := t.values(ctx, "(SELECT COALESCE(GROUP_CONCAT(CONCAT(w.WORKER_ID, ' ', IF(w.APPLYING_TRANSACTION='', 'idle', w.APPLYING_TRANSACTION), ' (', COALESCE(t.PROCESSLIST_STATE, 'no state'), ')') "+
		"ORDER BY w.WORKER_ID SEPARATOR ', '), 'none') FROM performance_schema.replication_applier_status_by_worker w LEFT JOIN performance_schema.threads t USING (THREAD_ID) WHERE w.CHANNEL_NAME='"+channel+"')")
	if err != nil {
		return "unreadable: " + err.Error()
	}
	return v[0]
}

// removeChannel removes the channel and confirms that it is gone. It uses a
// new connection to the same server when the old one is lost.
func (t *target) removeChannel(ctx context.Context) error {
	for {
		err := errors.New("no connection to the target")
		if t.conn != nil {
			err = internalmysql.RemoveReplayChannel(ctx, t.conn)
		}
		if err == nil {
			return nil
		}
		if !errors.Is(err, internalmysql.ErrReplayChannelBusy) {
			if connectErr := t.connect(ctx); connectErr != nil {
				err = connectErr
			}
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(500 * time.Millisecond):
		}
	}
}
