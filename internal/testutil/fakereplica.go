package testutil

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// ---------------------------------------------------------------------------
// FakeReplica — an in-memory MySQL replica served through database/sql
// ---------------------------------------------------------------------------

// FakeReplica models the replication state of one MySQL replica and serves it
// through a database/sql driver, so the real mysql.Checker (statement text,
// SHOW REPLICA STATUS column parsing, drain loop) runs against it unmodified.
// Only the statements the replica/promotion path issues are modelled; any
// other statement is an error so new SQL fails loudly instead of passing.
type FakeReplica struct {
	mu         sync.Mutex
	state      FakeReplicaState
	onPoll     func(poll int, s *FakeReplicaState)
	onFlush    func(ctx context.Context) error
	polls      int
	statements []string
}

// FakeReplicaState is the replica state SHOW REPLICA STATUS reports.
type FakeReplicaState struct {
	// Configured is false once RESET REPLICA ALL has removed the channel;
	// SHOW REPLICA STATUS then returns no rows.
	Configured bool
	// ReplayChannel is a second channel, bloodraven_pitr, that a restore's
	// replay left. SHOW REPLICA STATUS lists it first with
	// ReplayChannelFirst, last otherwise.
	ReplayChannel      bool
	ReplayChannelFirst bool
	// IORunning reports Replica_IO_Running=Yes. IOConnecting reports
	// "Connecting", the state of a receiver retrying a dead source.
	IORunning    bool
	IOConnecting bool
	SQLRunning   bool
	// SecondsBehindSource is reported as NULL when nil.
	SecondsBehindSource *int64
	LastIOErrno         int
	LastIOError         string
	// LastSQLErrno/LastSQLError are also reported as Last_Errno/Last_Error,
	// which MySQL defines as their aliases.
	LastSQLErrno     int
	LastSQLError     string
	SourceHost       string
	RetrievedGtidSet string
	ExecutedGtidSet  string
	ReadOnly         bool
	SuperReadOnly    bool
	// ServerUUID is reported as @@server_uuid.
	ServerUUID string
	// Hostname is reported as @@hostname (the pod's name).
	Hostname string
	// SourceUUID is reported as Source_UUID: the server_uuid of the source
	// the receiver last connected to.
	SourceUUID string
	// Discarded accumulates the retrieved-but-unexecuted transactions that
	// RESET REPLICA ALL deleted with the relay log.
	Discarded string
	// Grants are the SHOW GRANTS lines. Empty reports
	// "GRANT ALL PRIVILEGES ON *.* TO `operator`@`%`".
	Grants []string
	// BinlogPreviousGtids holds, for every FLUSH BINARY LOGS that rotated
	// the binary log, the Previous_gtids header of the file it opened: the
	// executed set at that moment. RESET REPLICA ALL keeps it.
	BinlogPreviousGtids []string
	// BinlogStatusErr fails SHOW BINARY LOG STATUS. Without it the
	// statement reports the active file "binlog.NNNNNN", numbered from
	// 000001 plus one per rotation in BinlogPreviousGtids.
	BinlogStatusErr error
	// BinlogOff makes SHOW BINARY LOG STATUS return no row, as a server
	// without a binary log does.
	BinlogOff bool
	// BinlogPosition is the Position SHOW BINARY LOG STATUS reports (158,
	// the position after the format description, when zero);
	// BinlogPositionRaw, when set, is reported in its place as it is.
	BinlogPosition    uint64
	BinlogPositionRaw string
	// ExecSourceLogFile and ExecSourceLogPos are reported as
	// Relay_Source_Log_File and Exec_Source_Log_Pos: how far the applier
	// has executed the source's binary log.
	ExecSourceLogFile string
	ExecSourceLogPos  uint64
	// PerformanceSchemaOff models a server started with
	// performance_schema=OFF: it keeps no connection attributes, so its
	// performance_schema.session_connect_attrs answers empty and no
	// session is found by its program_name.
	PerformanceSchemaOff bool
}

// NewFakeReplica returns a fake replica in the given state.
func NewFakeReplica(s FakeReplicaState) *FakeReplica {
	return &FakeReplica{state: s}
}

// OnPoll registers fn to run before each SHOW REPLICA STATUS is answered,
// with the 1-based poll count, so a test can advance the applier or receiver
// between polls.
func (f *FakeReplica) OnPoll(fn func(poll int, s *FakeReplicaState)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onPoll = fn
}

// OnFlush registers fn to run when FLUSH BINARY LOGS arrives, before the
// rotation and without the fake's lock, with the statement's context: fn
// can block until that context ends (a slow flush) or return an error (a
// failing one). The rotation happens only when fn returns nil.
func (f *FakeReplica) OnFlush(fn func(ctx context.Context) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFlush = fn
}

// Checker returns a real mysql.Checker connected to this fake. Its pool's
// sessions carry the operator's program_name, and its emergency promotion
// sessions (PinPromotionSession) the promotion's, as the production
// checker's do.
func (f *FakeReplica) Checker() mysql.Checker {
	return mysql.NewCheckerWithPromotion(sql.OpenDB(f), sql.OpenDB(f), f, fakeReplicaConnector{f: f, program: mysql.ProgramNamePromotion})
}

// fakeReplicaConnector dials connections to f that carry program as
// their program_name connection attribute.
type fakeReplicaConnector struct {
	f       *FakeReplica
	program string
}

func (c fakeReplicaConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeReplicaConn{f: c.f, program: c.program}, nil
}

func (c fakeReplicaConnector) Driver() driver.Driver { return fakeReplicaDriver{} }

// Mutate applies fn to the replica state under its lock, for a test that
// changes the server between statements.
func (f *FakeReplica) Mutate(fn func(s *FakeReplicaState)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(&f.state)
}

// State returns a copy of the current state.
func (f *FakeReplica) State() FakeReplicaState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

// Polls returns how many times SHOW REPLICA STATUS was answered.
func (f *FakeReplica) Polls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.polls
}

// Statements returns every statement executed or queried, in order.
func (f *FakeReplica) Statements() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.statements...)
}

// Connect implements driver.Connector. Its connections carry the
// operator's program_name, as the production checker's pool does.
func (f *FakeReplica) Connect(context.Context) (driver.Conn, error) {
	return &fakeReplicaConn{f: f, program: mysql.ProgramNameOperator}, nil
}

// Driver implements driver.Connector.
func (f *FakeReplica) Driver() driver.Driver { return fakeReplicaDriver{} }

type fakeReplicaDriver struct{}

func (fakeReplicaDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fake replica: open through sql.OpenDB(*FakeReplica)")
}

// fakeReplicaConn is one session of f; program is the program_name
// connection attribute it was dialled with.
type fakeReplicaConn struct {
	f       *FakeReplica
	program string
}

func (c *fakeReplicaConn) Prepare(query string) (driver.Stmt, error) {
	return nil, fmt.Errorf("fake replica: prepared statements not modelled: %q", query)
}
func (c *fakeReplicaConn) Close() error { return nil }
func (c *fakeReplicaConn) Begin() (driver.Tx, error) {
	return nil, errors.New("fake replica: transactions not modelled")
}

func (c *fakeReplicaConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if len(args) > 0 {
		return nil, fmt.Errorf("fake replica: statement arguments not modelled: %q", query)
	}
	f := c.f
	if query == "FLUSH BINARY LOGS" {
		f.mu.Lock()
		f.statements = append(f.statements, query)
		onFlush := f.onFlush
		f.mu.Unlock()
		if onFlush != nil {
			if err := onFlush(ctx); err != nil {
				return nil, err
			}
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		// The statement is not written to the binary log and adds no GTID;
		// it works under super_read_only.
		f.state.BinlogPreviousGtids = append(f.state.BinlogPreviousGtids, f.state.ExecutedGtidSet)
		return driver.RowsAffected(0), nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statements = append(f.statements, query)
	s := &f.state

	switch {
	case query == mysql.SetSessionSQLModeStatement:
		// The session-scoped sql_mode pin before a statement that renders
		// a literal (CHANGE REPLICATION SOURCE); it changes no server state.
	case query == "START REPLICA SQL_THREAD FOR CHANNEL ''":
		if !s.Configured {
			return nil, errors.New("Error 3080: replica is not configured")
		}
		// Starting the applier clears its last error.
		s.SQLRunning, s.LastSQLErrno, s.LastSQLError = true, 0, ""
	case query == "START REPLICA":
		if !s.Configured {
			return nil, errors.New("Error 3080: replica is not configured")
		}
		s.IORunning, s.SQLRunning, s.LastSQLErrno, s.LastSQLError = true, true, 0, ""
	case strings.HasPrefix(query, "CHANGE REPLICATION SOURCE TO "):
		if s.IORunning || s.IOConnecting || s.SQLRunning {
			return nil, errors.New("Error 3021: replica threads must be stopped before CHANGE REPLICATION SOURCE")
		}
		s.Configured = true
		if _, rest, ok := strings.Cut(query, "SOURCE_HOST='"); ok {
			s.SourceHost, _, _ = strings.Cut(rest, "'")
		}
	case query == "STOP REPLICA":
		s.IORunning, s.IOConnecting, s.SQLRunning = false, false, false
	case query == "STOP REPLICA IO_THREAD":
		// Only the receiver stops; the applier keeps applying the relay
		// log it already has.
		s.IORunning, s.IOConnecting = false, false
	case query == "RESET REPLICA ALL":
		if s.IORunning || s.IOConnecting || s.SQLRunning {
			return nil, errors.New("Error 3081: replica threads must be stopped before RESET REPLICA ALL")
		}
		lost, err := gtidSubtract(s.RetrievedGtidSet, s.ExecutedGtidSet)
		if err != nil {
			return nil, err
		}
		if s.Discarded, err = gtidUnion(s.Discarded, lost); err != nil {
			return nil, err
		}
		*s = FakeReplicaState{
			ExecutedGtidSet: s.ExecutedGtidSet, ReadOnly: s.ReadOnly,
			SuperReadOnly: s.SuperReadOnly, Discarded: s.Discarded,
			ServerUUID: s.ServerUUID, BinlogPreviousGtids: s.BinlogPreviousGtids,
			// The server is the same: its @@hostname (the pod) and its
			// settings stay.
			Hostname:             s.Hostname,
			PerformanceSchemaOff: s.PerformanceSchemaOff,
		}
	case strings.HasPrefix(query, "SET GLOBAL super_read_only = "):
		on := strings.TrimPrefix(query, "SET GLOBAL super_read_only = ") == "ON"
		s.SuperReadOnly = on
		if on {
			s.ReadOnly = true
		}
	case strings.HasPrefix(query, "SET GLOBAL read_only = "):
		on := strings.TrimPrefix(query, "SET GLOBAL read_only = ") == "ON"
		s.ReadOnly = on
		if !on {
			s.SuperReadOnly = false
		}
	default:
		return nil, fmt.Errorf("fake replica: statement not modelled: %q", query)
	}
	return driver.RowsAffected(0), nil
}

func (c *fakeReplicaConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if len(args) > 0 {
		return nil, fmt.Errorf("fake replica: query arguments not modelled: %q", query)
	}
	f := c.f
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statements = append(f.statements, query)
	s := &f.state

	switch query {
	case "SHOW REPLICA STATUS":
		f.polls++
		if f.onPoll != nil {
			f.onPoll(f.polls, s)
		}
		var rows [][]driver.Value
		if s.Configured {
			rows = append(rows, append(replicaStatusRow(s), ""))
		}
		if s.ReplayChannel {
			at := len(rows)
			if s.ReplayChannelFirst {
				at = 0
			}
			rows = slices.Insert(rows, at, replayChannelRow())
		}
		return &fakeRows{cols: replicaStatusColumns, rows: rows}, nil
	case "SHOW REPLICA STATUS FOR CHANNEL '" + mysql.ReplayChannelName + "'":
		if !s.ReplayChannel {
			return nil, &mysqldriver.MySQLError{Number: 3074, Message: "Replica channel '" + mysql.ReplayChannelName + "' does not exist."}
		}
		return &fakeRows{cols: replicaStatusColumns, rows: [][]driver.Value{replayChannelRow()}}, nil
	case "SELECT @@global.gtid_executed":
		return &fakeRows{cols: []string{"@@global.gtid_executed"}, rows: [][]driver.Value{{s.ExecutedGtidSet}}}, nil
	case "SHOW BINARY LOG STATUS":
		if s.BinlogStatusErr != nil {
			return nil, s.BinlogStatusErr
		}
		if s.BinlogOff {
			return &fakeRows{cols: []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"}}, nil
		}
		return &fakeRows{
			cols: []string{"File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"},
			rows: [][]driver.Value{{fmt.Sprintf("binlog.%06d", 1+len(s.BinlogPreviousGtids)), binlogPositionValue(s), "", "", s.ExecutedGtidSet}},
		}, nil
	case "SELECT @@server_uuid, @@global.gtid_executed":
		return &fakeRows{cols: []string{"@@server_uuid", "@@global.gtid_executed"}, rows: [][]driver.Value{{s.ServerUUID, s.ExecutedGtidSet}}}, nil
	case "SHOW GRANTS":
		grants := s.Grants
		if len(grants) == 0 {
			grants = []string{"GRANT ALL PRIVILEGES ON *.* TO `operator`@`%`"}
		}
		rows := make([][]driver.Value, 0, len(grants))
		for _, g := range grants {
			rows = append(rows, []driver.Value{g})
		}
		return &fakeRows{cols: []string{"Grants for operator@%"}, rows: rows}, nil
	case "SELECT @@read_only":
		v := int64(0)
		if s.ReadOnly {
			v = 1
		}
		return &fakeRows{cols: []string{"@@read_only"}, rows: [][]driver.Value{{v}}}, nil
	case "SELECT @@super_read_only":
		v := int64(0)
		if s.SuperReadOnly {
			v = 1
		}
		return &fakeRows{cols: []string{"@@super_read_only"}, rows: [][]driver.Value{{v}}}, nil
	case "SELECT @@global.read_only, @@global.super_read_only, @@hostname":
		ro, sro := int64(0), int64(0)
		if s.ReadOnly {
			ro = 1
		}
		if s.SuperReadOnly {
			sro = 1
		}
		return &fakeRows{cols: []string{"@@global.read_only", "@@global.super_read_only", "@@hostname"}, rows: [][]driver.Value{{ro, sro, s.Hostname}}}, nil
	case "SELECT ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = CONNECTION_ID() AND ATTR_NAME = 'program_name'":
		// The session's own tag (mysql.PromotionTagVerifier).
		r := &fakeRows{cols: []string{"ATTR_VALUE"}}
		if !s.PerformanceSchemaOff && c.program != "" {
			r.rows = [][]driver.Value{{c.program}}
		}
		return r, nil
	case "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_connect_attrs WHERE PROCESSLIST_ID = CONNECTION_ID()":
		r := &fakeRows{cols: []string{"ATTR_NAME", "ATTR_VALUE"}}
		if !s.PerformanceSchemaOff {
			r.rows = [][]driver.Value{{"_client_name", "Go-MySQL-Driver"}, {"_os", "linux"}}
			if c.program != "" {
				r.rows = append(r.rows, []driver.Value{"program_name", c.program})
			}
		}
		return r, nil
	case "SELECT @@global.performance_schema, @@global.performance_schema_session_connect_attrs_size":
		pfs := int64(1)
		if s.PerformanceSchemaOff {
			pfs = 0
		}
		return &fakeRows{cols: []string{"@@global.performance_schema", "@@global.performance_schema_session_connect_attrs_size"}, rows: [][]driver.Value{{pfs, int64(512)}}}, nil
	case "SHOW GLOBAL STATUS LIKE 'Performance_schema_session_connect_attrs_lost'":
		return &fakeRows{cols: []string{"Variable_name", "Value"}, rows: [][]driver.Value{{"Performance_schema_session_connect_attrs_lost", "0"}}}, nil
	}
	return nil, fmt.Errorf("fake replica: query not modelled: %q", query)
}

var replicaStatusColumns = []string{
	"Source_Host", "Replica_IO_Running", "Replica_SQL_Running",
	"Last_Errno", "Last_Error", "Seconds_Behind_Source",
	"Last_IO_Errno", "Last_IO_Error", "Last_SQL_Errno", "Last_SQL_Error",
	"Retrieved_Gtid_Set", "Executed_Gtid_Set", "Source_UUID",
	"Relay_Source_Log_File", "Exec_Source_Log_Pos", "Channel_Name",
}

// replayChannelRow is a replay that runs: read as the server's replication
// it would pass for a healthy replica.
func replayChannelRow() []driver.Value {
	row := replicaStatusRow(&FakeReplicaState{Configured: true, IORunning: true, SQLRunning: true, SourceHost: "10.0.0.7"})
	return append(row, mysql.ReplayChannelName)
}

func binlogPositionValue(s *FakeReplicaState) driver.Value {
	switch {
	case s.BinlogPositionRaw != "":
		return s.BinlogPositionRaw
	case s.BinlogPosition != 0:
		return int64(s.BinlogPosition)
	}
	return int64(158)
}

func replicaStatusRow(s *FakeReplicaState) []driver.Value {
	io := "No"
	switch {
	case s.IORunning:
		io = "Yes"
	case s.IOConnecting:
		io = "Connecting"
	}
	sqlRunning := "No"
	if s.SQLRunning {
		sqlRunning = "Yes"
	}
	var sbs driver.Value
	if s.SecondsBehindSource != nil {
		sbs = strconv.FormatInt(*s.SecondsBehindSource, 10)
	}
	return []driver.Value{
		s.SourceHost, io, sqlRunning,
		strconv.Itoa(s.LastSQLErrno), s.LastSQLError, sbs,
		strconv.Itoa(s.LastIOErrno), s.LastIOError, strconv.Itoa(s.LastSQLErrno), s.LastSQLError,
		s.RetrievedGtidSet, s.ExecutedGtidSet, s.SourceUUID,
		s.ExecSourceLogFile, strconv.FormatUint(s.ExecSourceLogPos, 10),
	}
}

type fakeRows struct {
	cols []string
	rows [][]driver.Value
	i    int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

func gtidSubtract(a, b string) (string, error) {
	as, err := mysql.ParseGTIDSet(a)
	if err != nil {
		return "", err
	}
	bs, err := mysql.ParseGTIDSet(b)
	if err != nil {
		return "", err
	}
	return as.Subtract(bs).String(), nil
}

func gtidUnion(a, b string) (string, error) {
	switch {
	case a == "":
		return b, nil
	case b == "":
		return a, nil
	}
	as, err := mysql.ParseGTIDSet(a)
	if err != nil {
		return "", err
	}
	bs, err := mysql.ParseGTIDSet(b)
	if err != nil {
		return "", err
	}
	for uuid, ivs := range bs {
		as[uuid] = append(as[uuid], ivs...)
	}
	return as.String(), nil
}
