package mysql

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
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// drainFakeServer is a MySQL server's session list served through a
// database/sql driver, so connSession.DrainAppSessions runs its real
// statements against it. Every connection the driver opens is itself a
// session of the server, tagged program_name=bloodraven-operator as the
// operator's checker tags its own.
type drainFakeServer struct {
	mu       sync.Mutex
	uuid     string
	hostname string
	boot     int64
	nextID   uint64
	sessions map[uint64]*drainFakeSession
	// identityErr fails the identity statement; noPerfSchema fails every
	// performance_schema read as a server without it does.
	identityErr  error
	noPerfSchema bool
	// killErr, when set for an id, is what KILL of it returns.
	killErr map[uint64]error
	// log is every statement with the session id of the connection it ran
	// on; openRows is the connection's unclosed result sets.
	log      []drainFakeStmt
	openRows map[uint64]int
	// failures are protocol violations the driver saw (a statement sent
	// while the connection still had an open result set).
	failures []string
}

type drainFakeStmt struct {
	conn  uint64
	query string
}

type drainFakeSession struct {
	user, command, program string
}

func newDrainFakeServer() *drainFakeServer {
	return &drainFakeServer{uuid: "11111111-1111-1111-1111-111111111111", hostname: "mysql-dc1-7d9f-abcde",
		boot: 1_700_000_000, nextID: 10, sessions: map[uint64]*drainFakeSession{},
		killErr: map[uint64]error{}, openRows: map[uint64]int{}}
}

// connect adds a session and returns its id.
func (f *drainFakeServer) connect(user, command, program string) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	f.sessions[f.nextID] = &drainFakeSession{user: user, command: command, program: program}
	return f.nextID
}

func (f *drainFakeServer) disconnect(id uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.sessions, id)
}

func (f *drainFakeServer) present(id uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.sessions[id]
	return ok
}

// endKilled ends every session marked Killed (their rollback finished).
func (f *drainFakeServer) endKilled() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, s := range f.sessions {
		if s.command == "Killed" {
			delete(f.sessions, id)
		}
	}
}

// restart models a new server process: every session ends, ids start
// again from a low number, the boot time moves.
func (f *drainFakeServer) restart() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessions = map[uint64]*drainFakeSession{}
	f.nextID = 5
	f.boot += 600
}

func (f *drainFakeServer) kills() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, s := range f.log {
		if strings.HasPrefix(s.query, "KILL ") {
			out = append(out, s.query)
		}
	}
	return out
}

func (f *drainFakeServer) Connect(context.Context) (driver.Conn, error) {
	id := f.connect("operator", "Sleep", ProgramNameOperator)
	return &drainFakeConn{f: f, id: id}, nil
}

func (f *drainFakeServer) Driver() driver.Driver { return drainFakeDriver{} }

type drainFakeDriver struct{}

func (drainFakeDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("open through sql.OpenDB")
}

type drainFakeConn struct {
	f  *drainFakeServer
	id uint64
}

func (c *drainFakeConn) Prepare(q string) (driver.Stmt, error) {
	return nil, fmt.Errorf("prepared statements not modelled: %q", q)
}
func (c *drainFakeConn) Close() error {
	c.f.disconnect(c.id)
	return nil
}
func (c *drainFakeConn) Begin() (driver.Tx, error) { return nil, errors.New("no transactions") }

// begin records a statement; the caller holds f.mu.
func (c *drainFakeConn) beginLocked(q string) {
	f := c.f
	if f.openRows[c.id] > 0 {
		f.failures = append(f.failures, fmt.Sprintf("%q sent on connection %d with an open result set", q, c.id))
	}
	f.log = append(f.log, drainFakeStmt{conn: c.id, query: q})
}

func (c *drainFakeConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	f := c.f
	f.mu.Lock()
	defer f.mu.Unlock()
	c.beginLocked(q)
	idText, ok := strings.CutPrefix(q, "KILL ")
	if !ok {
		return nil, fmt.Errorf("statement not modelled: %q", q)
	}
	id, err := strconv.ParseUint(idText, 10, 64)
	if err != nil {
		return nil, err
	}
	if err := f.killErr[id]; err != nil {
		return nil, err
	}
	s, ok := f.sessions[id]
	if !ok {
		return nil, &mysqldriver.MySQLError{Number: 1094, Message: fmt.Sprintf("Unknown thread id: %d", id)}
	}
	// KILL is asynchronous: the session shows Killed until it ends.
	s.command = "Killed"
	return driver.RowsAffected(0), nil
}

func (c *drainFakeConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	f := c.f
	f.mu.Lock()
	defer f.mu.Unlock()
	c.beginLocked(q)
	psErr := &mysqldriver.MySQLError{Number: 1146, Message: "Table 'performance_schema.x' doesn't exist"}
	var rows [][]driver.Value
	var cols []string
	switch q {
	case drainIdentitySQL:
		if f.identityErr != nil {
			return nil, f.identityErr
		}
		if f.noPerfSchema {
			return nil, psErr
		}
		cols = []string{"uuid", "host", "boot"}
		rows = [][]driver.Value{{f.uuid, f.hostname, strconv.FormatInt(f.boot, 10)}}
	case drainIdentityFallbackSQL:
		cols = []string{"uuid", "host"}
		rows = [][]driver.Value{{f.uuid, f.hostname}}
	case drainSessionsSQL:
		cols = []string{"ID", "USER", "COMMAND"}
		for _, id := range f.sortedIDsLocked() {
			if id == c.id {
				continue
			}
			s := f.sessions[id]
			rows = append(rows, []driver.Value{strconv.FormatUint(id, 10), s.user, s.command})
		}
	case drainProgramNamesSQL:
		if f.noPerfSchema {
			return nil, psErr
		}
		cols = []string{"PROCESSLIST_ID", "ATTR_VALUE"}
		for _, id := range f.sortedIDsLocked() {
			if s := f.sessions[id]; id != c.id && s.program != "" {
				rows = append(rows, []driver.Value{strconv.FormatUint(id, 10), s.program})
			}
		}
	default:
		return nil, fmt.Errorf("query not modelled: %q", q)
	}
	f.openRows[c.id]++
	return &drainFakeRows{c: c, cols: cols, rows: rows}, nil
}

func (f *drainFakeServer) sortedIDsLocked() []uint64 {
	ids := make([]uint64, 0, len(f.sessions))
	for id := range f.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

type drainFakeRows struct {
	c      *drainFakeConn
	cols   []string
	rows   [][]driver.Value
	closed bool
}

func (r *drainFakeRows) Columns() []string { return r.cols }
func (r *drainFakeRows) Close() error {
	if !r.closed {
		r.closed = true
		r.c.f.mu.Lock()
		r.c.f.openRows[r.c.id]--
		r.c.f.mu.Unlock()
	}
	return nil
}
func (r *drainFakeRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

// drainPass pins a connection, runs one pass and closes it, as the
// operator does at each poll.
func drainPass(t *testing.T, db *sql.DB, c *DrainCohort) (DrainPass, error) {
	t.Helper()
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("pin: %v", err)
	}
	sess := &connSession{conn: conn}
	defer sess.Close()
	var s Session = sess
	d, ok := s.(AppSessionDrainer)
	if !ok {
		t.Fatal("the pinned session does not implement AppSessionDrainer")
	}
	return d.DrainAppSessions(context.Background(), c)
}

func TestDrainAppSessions_ListAndKillOnOneConnection(t *testing.T) {
	f := newDrainFakeServer()
	app := f.connect("app", "Sleep", "")
	appTx := f.connect("app", "Query", "php")
	sidecar := f.connect("operator", "Sleep", ProgramNameSidecar)
	otherOperator := f.connect("operator", "Sleep", ProgramNameOperator)
	applier := f.connect("system user", "Connect", "")
	scheduler := f.connect("event_scheduler", "Daemon", "")
	dump := f.connect("repl", "Binlog Dump GTID", "")
	daemon := f.connect("", "Daemon", "")

	db := sql.OpenDB(f)
	defer db.Close()
	db.SetMaxOpenConns(4)

	var c DrainCohort
	pass, err := drainPass(t, db, &c)
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if !c.Started() || c.ServerUUID != f.uuid || c.Hostname != f.hostname || c.BootUnix != f.boot {
		t.Fatalf("cohort identity = %+v", c)
	}
	if got, want := sortedKeys(c.IDs), []uint64{app, appTx}; !slices.Equal(got, want) {
		t.Fatalf("cohort = %v, want only the application sessions %v", got, want)
	}
	if pass.Killed != 2 || pass.Remaining != 2 || pass.Complete || pass.ConnectAttrsUnavailable {
		t.Fatalf("pass 1 = %+v, want 2 killed, 2 remaining (KILL is asynchronous), not complete", pass)
	}
	if got, want := f.kills(), []string{fmt.Sprintf("KILL %d", app), fmt.Sprintf("KILL %d", appTx)}; !slices.Equal(got, want) {
		t.Fatalf("kills = %v, want %v", got, want)
	}

	// One connection per pass: the identity read, the list, the attribute
	// read and the kills all ran on it, with every result set closed
	// before the first KILL.
	f.mu.Lock()
	conns := map[uint64]bool{}
	for _, s := range f.log {
		conns[s.conn] = true
	}
	failures := append([]string(nil), f.failures...)
	f.mu.Unlock()
	if len(conns) != 1 {
		t.Fatalf("pass 1 ran on %d connections, want 1: %+v", len(conns), f.log)
	}
	if len(failures) > 0 {
		t.Fatalf("protocol violations: %v", failures)
	}

	// A client reconnects at once and a new operator session opens: both
	// are newer than the cohort, so neither is killed or waited for. The
	// killed sessions are still rolling back.
	reconnect := f.connect("app", "Sleep", "")
	pass, err = drainPass(t, db, &c)
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if pass.Killed != 0 || pass.Remaining != 2 || pass.Complete {
		t.Fatalf("pass 2 = %+v, want nothing killed again, 2 still ending", pass)
	}
	f.endKilled()
	pass, err = drainPass(t, db, &c)
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if !pass.Complete || pass.Reason != DrainCohortGone || pass.Remaining != 0 {
		t.Fatalf("pass 3 = %+v, want complete (cohortGone)", pass)
	}
	for _, id := range []uint64{reconnect, sidecar, otherOperator, applier, scheduler, dump, daemon} {
		if !f.present(id) {
			t.Errorf("session %d was killed; only the cohort's application sessions may be", id)
		}
	}
	if got := len(f.kills()); got != 2 {
		t.Errorf("%d KILLs, want 2", got)
	}
}

func TestDrainAppSessions_EmptyCohortCompletesOnFirstPass(t *testing.T) {
	f := newDrainFakeServer()
	f.connect("operator", "Sleep", ProgramNameOperator)
	f.connect("system user", "Connect", "")
	db := sql.OpenDB(f)
	defer db.Close()
	var c DrainCohort
	pass, err := drainPass(t, db, &c)
	if err != nil || !pass.Complete || pass.Reason != DrainCohortGone || pass.Killed != 0 {
		t.Fatalf("pass = %+v, %v; want complete with nothing killed", pass, err)
	}
}

func TestDrainAppSessions_IdentityErrorNeverCompletes(t *testing.T) {
	f := newDrainFakeServer()
	app := f.connect("app", "Sleep", "")
	db := sql.OpenDB(f)
	defer db.Close()
	var c DrainCohort
	if _, err := drainPass(t, db, &c); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	f.disconnect(app)
	f.identityErr = errors.New("read tcp: i/o timeout")
	pass, err := drainPass(t, db, &c)
	if err == nil || pass.Complete {
		t.Fatalf("pass = %+v, %v; want an error and no completion", pass, err)
	}
	f.identityErr = nil
	pass, err = drainPass(t, db, &c)
	if err != nil || !pass.Complete || pass.Reason != DrainCohortGone {
		t.Fatalf("pass after the error = %+v, %v; want complete (cohortGone)", pass, err)
	}
}

func TestDrainAppSessions_ServerRestartCompletes(t *testing.T) {
	f := newDrainFakeServer()
	f.connect("app", "Query", "")
	db := sql.OpenDB(f)
	defer db.Close()
	var c DrainCohort
	if _, err := drainPass(t, db, &c); err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	cohort := sortedKeys(c.IDs)
	f.restart()
	// The new process hands out low ids again; one lands on a cohort id.
	for f.nextID < cohort[0]-1 {
		f.connect("app", "Sleep", "")
	}
	reused := f.connect("app", "Sleep", "")
	pass, err := drainPass(t, db, &c)
	if err != nil || !pass.Complete || pass.Reason != DrainServerRestarted {
		t.Fatalf("pass = %+v, %v; want complete (serverRestarted)", pass, err)
	}
	if !f.present(reused) {
		t.Fatal("a session of the new server that reused a cohort id was killed")
	}
	if len(f.kills()) != 1 {
		t.Fatalf("kills = %v, want only the first pass's", f.kills())
	}
}

func TestDrainAppSessions_BootJitterIsNotARestart(t *testing.T) {
	f := newDrainFakeServer()
	f.connect("app", "Query", "")
	db := sql.OpenDB(f)
	defer db.Close()
	var c DrainCohort
	if _, err := drainPass(t, db, &c); err != nil {
		t.Fatal(err)
	}
	f.boot += 1 // NOW() - Uptime read in another second
	pass, err := drainPass(t, db, &c)
	if err != nil || pass.Complete || pass.Remaining != 1 {
		t.Fatalf("pass = %+v, %v; want the killed session still counted", pass, err)
	}
}

func TestDrainAppSessions_WithoutPerformanceSchema(t *testing.T) {
	f := newDrainFakeServer()
	f.noPerfSchema = true
	app := f.connect("app", "Sleep", "")
	sidecar := f.connect("operator", "Sleep", ProgramNameSidecar)
	db := sql.OpenDB(f)
	defer db.Close()
	var c DrainCohort
	pass, err := drainPass(t, db, &c)
	if err != nil {
		t.Fatalf("pass: %v", err)
	}
	if !pass.ConnectAttrsUnavailable {
		t.Fatal("ConnectAttrsUnavailable = false; the attributes were not readable")
	}
	if c.BootUnix != 0 || c.ServerUUID != f.uuid {
		t.Fatalf("cohort identity = %+v, want the uuid and no boot time", c)
	}
	// Without the attributes the sidecar's session cannot be told apart:
	// the cohort includes it, and the drain still ends once it is gone.
	if got, want := sortedKeys(c.IDs), []uint64{app, sidecar}; !slices.Equal(got, want) {
		t.Fatalf("cohort = %v, want %v", got, want)
	}
	f.endKilled()
	pass, err = drainPass(t, db, &c)
	if err != nil || !pass.Complete {
		t.Fatalf("pass 2 = %+v, %v; want complete", pass, err)
	}
}

func TestDrainAppSessions_KillOutcomes(t *testing.T) {
	f := newDrainFakeServer()
	gone := f.connect("app", "Sleep", "")
	denied := f.connect("app", "Sleep", "")
	broken := f.connect("app", "Sleep", "")
	f.killErr[gone] = &mysqldriver.MySQLError{Number: 1094, Message: "Unknown thread id"}
	f.killErr[denied] = &mysqldriver.MySQLError{Number: 1095, Message: "You are not owner of thread"}
	f.killErr[broken] = driver.ErrBadConn
	db := sql.OpenDB(f)
	defer db.Close()
	var c DrainCohort
	pass, err := drainPass(t, db, &c)
	if err == nil {
		t.Fatalf("pass = %+v; want the broken connection reported", pass)
	}
	if pass.Complete || !c.IDs[gone] || c.IDs[denied] || c.IDs[broken] {
		t.Fatalf("pass = %+v, cohort = %v; want the vanished session marked, the refused and broken ones retried", pass, c.IDs)
	}
	delete(f.killErr, denied)
	delete(f.killErr, broken)
	f.disconnect(gone)
	pass, err = drainPass(t, db, &c)
	if err != nil || pass.Killed != 2 || pass.Remaining != 2 {
		t.Fatalf("retry pass = %+v, %v; want both remaining sessions killed", pass, err)
	}
}

func TestObserveDrainPass_SessionTurnedReplicationFeedIsLeftAlone(t *testing.T) {
	var c DrainCohort
	id := DrainIdentity{ServerUUID: "u", Hostname: "h", BootUnix: 100}
	kill, _ := c.ObserveDrainPass(id, []ProcessSession{{ID: 7, User: "repl", Command: "Sleep"}})
	if !slices.Equal(kill, []uint64{7}) {
		t.Fatalf("kill = %v", kill)
	}
	// The KILL was refused; by the next pass the connection is a feed.
	kill, pass := c.ObserveDrainPass(id, []ProcessSession{{ID: 7, User: "repl", Command: "Binlog Dump GTID"}})
	if len(kill) != 0 || !pass.Complete {
		t.Fatalf("kill = %v, pass = %+v; want the feed left alone and the drain complete", kill, pass)
	}
}

func TestWithProgramName(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", "program_name:bloodraven-operator"},
		{"app:x", "app:x,program_name:bloodraven-operator"},
		{"program_name:mine,app:x", "app:x,program_name:bloodraven-operator"},
	} {
		if got := WithProgramName(tc.in, ProgramNameOperator); got != tc.want {
			t.Errorf("WithProgramName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestOperatorDSNsCarryProgramName(t *testing.T) {
	const dsn = "user:pass@tcp(127.0.0.1:3306)/?connectionAttributes=program_name%3Aapp"
	for name, fn := range map[string]func(string) (string, error){"primaryDSN": primaryDSN, "cloneDSN": cloneDSN} {
		out, err := fn(dsn)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		cfg, err := ParseDSN(out)
		if err != nil {
			t.Fatalf("%s: parse: %v", name, err)
		}
		if cfg.ConnectionAttributes != "program_name:"+ProgramNameOperator {
			t.Errorf("%s connectionAttributes = %q, want program_name:%s only", name, cfg.ConnectionAttributes, ProgramNameOperator)
		}
	}
}

func sortedKeys(m map[uint64]bool) []uint64 {
	out := make([]uint64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
