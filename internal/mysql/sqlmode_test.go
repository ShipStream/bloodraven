package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// scriptedServer is a database/sql connector that records every statement
// with the connection that ran it, and which connections were closed, so a
// test can prove which session a statement ran on.
type scriptedServer struct {
	mu     sync.Mutex
	nextID int
	log    []scriptedStmt
	closed map[int]bool
	// fail returns an error for a statement before it runs.
	fail func(stmt string) error
	// answer, when set, returns a query's rows, nil for the default answer.
	answer func(query string) driver.Rows
}

type scriptedStmt struct {
	conn int
	stmt string
}

func newScriptedServer() *scriptedServer {
	return &scriptedServer{closed: map[int]bool{}}
}

func (s *scriptedServer) Connect(context.Context) (driver.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	return &scriptedConn{s: s, id: s.nextID}, nil
}

func (s *scriptedServer) Driver() driver.Driver { return scriptedDriver{} }

func (s *scriptedServer) statements() []scriptedStmt {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *scriptedServer) isClosed(id int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed[id]
}

type scriptedDriver struct{}

func (scriptedDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("scripted server: open through sql.OpenDB")
}

type scriptedConn struct {
	s  *scriptedServer
	id int
}

func (c *scriptedConn) Prepare(q string) (driver.Stmt, error) {
	return nil, fmt.Errorf("scripted server: prepare %q", q)
}

func (c *scriptedConn) Close() error {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.closed[c.id] = true
	return nil
}

func (c *scriptedConn) Begin() (driver.Tx, error) { return nil, errors.New("scripted server: no tx") }

func (c *scriptedConn) record(stmt string) error {
	c.s.mu.Lock()
	fail := c.s.fail
	c.s.log = append(c.s.log, scriptedStmt{conn: c.id, stmt: stmt})
	c.s.mu.Unlock()
	if fail != nil {
		return fail(stmt)
	}
	return nil
}

func (c *scriptedConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	if err := c.record(q); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

func (c *scriptedConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := c.record(q); err != nil {
		return nil, err
	}
	if c.s.answer != nil {
		if rows := c.s.answer(q); rows != nil {
			return rows, nil
		}
	}
	if q == replayChannelStatusQuery {
		return nil, &mysqldriver.MySQLError{Number: noSuchChannelCode, Message: "Replica channel '" + ReplayChannelName + "' does not exist."}
	}
	return &oneValueRows{v: int64(1)}, nil
}

type oneValueRows struct {
	v    driver.Value
	done bool
}

func (r *oneValueRows) Columns() []string { return []string{"v"} }
func (r *oneValueRows) Close() error      { return nil }
func (r *oneValueRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.v
	return nil
}

func scriptedChecker(s *scriptedServer) *checker {
	cloneDB := sql.OpenDB(s)
	cloneDB.SetMaxOpenConns(1)
	return NewCheckerFromPools(sql.OpenDB(s), cloneDB, s).(*checker)
}

// stmtsOn returns the statements connection id ran, in order.
func stmtsOn(log []scriptedStmt, id int) []string {
	var out []string
	for _, st := range log {
		if st.conn == id {
			out = append(out, st.stmt)
		}
	}
	return out
}

// connOf returns the connection the first statement with prefix ran on.
func connOf(t *testing.T, log []scriptedStmt, prefix string) int {
	t.Helper()
	for _, st := range log {
		if strings.HasPrefix(st.stmt, prefix) {
			return st.conn
		}
	}
	t.Fatalf("no statement starting with %q in %v", prefix, log)
	return 0
}

func TestPinSQLModeParamSurvivesTheDSN(t *testing.T) {
	cfg := mysqldriver.NewConfig()
	cfg.User, cfg.Passwd, cfg.Net, cfg.Addr = "op", `a\b'c`, "tcp", "db:3306"
	if SQLModePinned(cfg) {
		t.Fatal("a fresh config reports the pin")
	}
	PinSQLModeParam(cfg)
	if !SQLModePinned(cfg) {
		t.Fatal("PinSQLModeParam did not set the parameter")
	}
	parsed, err := ParseDSN(cfg.FormatDSN())
	if err != nil {
		t.Fatalf("parse formatted DSN: %v", err)
	}
	if got := parsed.Params["sql_mode"]; got != SessionSQLModeExpr {
		t.Fatalf("sql_mode param after a DSN round trip = %q; want %q", got, SessionSQLModeExpr)
	}
	// An existing parameter is kept.
	cfg = mysqldriver.NewConfig()
	cfg.Params = map[string]string{"time_zone": "'+00:00'"}
	PinSQLModeParam(cfg)
	if cfg.Params["time_zone"] != "'+00:00'" || !SQLModePinned(cfg) {
		t.Fatalf("params = %v; want both", cfg.Params)
	}
}

// The pool path pins a connection of its own, runs CHANGE REPLICATION
// SOURCE on it and discards it; the probe pool's next statement runs on
// another, unpinned connection.
func TestChangeReplicationSourcePinsSQLMode(t *testing.T) {
	ctx := context.Background()
	opts := ReplicationSourceOpts{Host: "pdx", User: "repl", Password: `a\b'c`}

	t.Run("pool", func(t *testing.T) {
		srv := newScriptedServer()
		c := scriptedChecker(srv)
		defer c.Close()
		if err := c.ChangeReplicationSource(ctx, opts); err != nil {
			t.Fatalf("ChangeReplicationSource: %v", err)
		}
		log := srv.statements()
		id := connOf(t, log, "CHANGE REPLICATION SOURCE")
		want := []string{SetSessionSQLModeStatement, replayChannelStatusQuery, changeReplicationSourceSQL(opts)}
		if got := stmtsOn(log, id); !slices.Equal(got, want) {
			t.Fatalf("statements on the CHANGE connection = %q; want %q", got, want)
		}
		if !srv.isClosed(id) {
			t.Fatal("the pinned connection went back to the pool")
		}
		if _, err := c.CheckReadOnly(ctx); err != nil {
			t.Fatalf("CheckReadOnly: %v", err)
		}
		log = srv.statements()
		probe := log[len(log)-1]
		if probe.conn == id {
			t.Fatal("the probe ran on the discarded connection")
		}
		if got := stmtsOn(log, probe.conn); slices.Contains(got, SetSessionSQLModeStatement) {
			t.Fatalf("the probe's connection was pinned: %q", got)
		}
	})

	t.Run("pinned session", func(t *testing.T) {
		srv := newScriptedServer()
		c := scriptedChecker(srv)
		defer c.Close()
		sess, err := c.PinSession(ctx)
		if err != nil {
			t.Fatalf("PinSession: %v", err)
		}
		if err := sess.StopReplica(ctx); err != nil {
			t.Fatalf("StopReplica: %v", err)
		}
		if err := sess.ChangeReplicationSource(ctx, opts); err != nil {
			t.Fatalf("ChangeReplicationSource: %v", err)
		}
		if err := sess.StartReplica(ctx); err != nil {
			t.Fatalf("StartReplica: %v", err)
		}
		if err := sess.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		log := srv.statements()
		id := connOf(t, log, "STOP REPLICA")
		want := []string{
			replayChannelStatusQuery, "STOP REPLICA",
			SetSessionSQLModeStatement, replayChannelStatusQuery, changeReplicationSourceSQL(opts),
			replayChannelStatusQuery, "START REPLICA",
		}
		if got := stmtsOn(log, id); !slices.Equal(got, want) {
			t.Fatalf("session statements = %q; want %q", got, want)
		}
		if !srv.isClosed(id) {
			t.Fatal("a session whose sql_mode was pinned went back to the pool")
		}
	})

	t.Run("session without CHANGE keeps its connection pooled", func(t *testing.T) {
		srv := newScriptedServer()
		c := scriptedChecker(srv)
		defer c.Close()
		sess, err := c.PinSession(ctx)
		if err != nil {
			t.Fatalf("PinSession: %v", err)
		}
		if err := sess.StopReplica(ctx); err != nil {
			t.Fatalf("StopReplica: %v", err)
		}
		if err := sess.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if id := connOf(t, srv.statements(), "STOP REPLICA"); srv.isClosed(id) {
			t.Fatal("an unpinned session's connection was discarded")
		}
	})

	t.Run("pin refused", func(t *testing.T) {
		srv := newScriptedServer()
		srv.fail = func(stmt string) error {
			if stmt == SetSessionSQLModeStatement {
				return &mysqldriver.MySQLError{Number: 1231, Message: "Variable 'sql_mode' can't be set"}
			}
			return nil
		}
		c := scriptedChecker(srv)
		defer c.Close()
		err := c.ChangeReplicationSource(ctx, opts)
		if err == nil || !strings.Contains(err.Error(), "pin session sql_mode") {
			t.Fatalf("ChangeReplicationSource = %v; want the pin's error", err)
		}
		for _, st := range srv.statements() {
			if strings.HasPrefix(st.stmt, "CHANGE REPLICATION SOURCE") {
				t.Fatal("CHANGE REPLICATION SOURCE ran on an unpinned session")
			}
		}
	})
}

// CLONE INSTANCE renders the donor password as a literal: the clone pool's
// one connection is pinned before it.
func TestCloneInstancePinsSQLMode(t *testing.T) {
	srv := newScriptedServer()
	c := scriptedChecker(srv)
	defer c.Close()
	if err := c.CloneInstance(context.Background(), "repl", "iad", `a\b'c`, true, 60); err != nil {
		t.Fatalf("CloneInstance: %v", err)
	}
	log := srv.statements()
	id := connOf(t, log, "CLONE INSTANCE")
	want := []string{
		SetSessionSQLModeStatement,
		"SET SESSION net_read_timeout = 60",
		"SET SESSION net_write_timeout = 60",
		"SET GLOBAL clone_ddl_timeout = 60",
		`CLONE INSTANCE FROM 'repl'@'iad':3306 IDENTIFIED BY 'a\\b''c' REQUIRE SSL`,
	}
	if got := stmtsOn(log, id); !slices.Equal(got, want) {
		t.Fatalf("clone session statements = %q; want %q", got, want)
	}
}

// The clone session is one held connection (F6). A connection that breaks
// between the pin and CLONE INSTANCE must not let the pool run the rest of
// the sequence, or the clone itself, on a replacement that never ran the
// pin and the timeouts: the attempt fails and the whole sequence runs again
// on a new connection, and every connection that ran clone statements is
// discarded instead of going back to the pool the key rotation also uses.
func TestCloneInstanceRunsOnOneHeldSession(t *testing.T) {
	ctx := context.Background()
	want := []string{
		SetSessionSQLModeStatement,
		"SET SESSION net_read_timeout = 60",
		"SET SESSION net_write_timeout = 60",
		"SET GLOBAL clone_ddl_timeout = 60",
		`CLONE INSTANCE FROM 'repl'@'iad':3306 IDENTIFIED BY 'a\\b''c'`,
	}
	// failOnce fails the first run of stmt with err.
	failOnce := func(srv *scriptedServer, stmt string, err error) {
		var mu sync.Mutex
		done := false
		srv.fail = func(s string) error {
			mu.Lock()
			defer mu.Unlock()
			if s == stmt && !done {
				done = true
				return err
			}
			return nil
		}
	}

	t.Run("a session broken before the clone is prepared again", func(t *testing.T) {
		srv := newScriptedServer()
		failOnce(srv, "SET SESSION net_read_timeout = 60", driver.ErrBadConn)
		c := scriptedChecker(srv)
		defer c.Close()
		if err := c.CloneInstance(ctx, "repl", "iad", `a\b'c`, false, 60); err != nil {
			t.Fatalf("CloneInstance: %v", err)
		}
		log := srv.statements()
		id := connOf(t, log, "CLONE INSTANCE")
		if got := stmtsOn(log, id); !slices.Equal(got, want) {
			t.Fatalf("statements on the clone's connection = %q; want the whole prepared sequence %q", got, want)
		}
		first := connOf(t, log, "SET SESSION net_read_timeout")
		if first == id {
			t.Fatal("the clone ran on the broken connection")
		}
		for _, conn := range []int{first, id} {
			if !srv.isClosed(conn) {
				t.Fatalf("clone connection %d went back to the pool", conn)
			}
		}
	})

	t.Run("a session that stays broken fails as not started", func(t *testing.T) {
		srv := newScriptedServer()
		srv.fail = func(s string) error {
			if s == "SET SESSION net_write_timeout = 60" {
				return driver.ErrBadConn
			}
			return nil
		}
		c := scriptedChecker(srv)
		defer c.Close()
		err := c.CloneInstance(ctx, "repl", "iad", `a\b'c`, false, 60)
		if !errors.Is(err, ErrCloneNotStarted) {
			t.Fatalf("CloneInstance = %v; want ErrCloneNotStarted", err)
		}
		for _, st := range srv.statements() {
			if strings.HasPrefix(st.stmt, "CLONE INSTANCE") {
				t.Fatal("CLONE INSTANCE ran on a session whose preparation failed")
			}
		}
	})

	t.Run("a refused clone is not a not-started one and its session is discarded", func(t *testing.T) {
		srv := newScriptedServer()
		srv.fail = func(s string) error {
			if strings.HasPrefix(s, "CLONE INSTANCE") {
				return &mysqldriver.MySQLError{Number: 1045, Message: "Access denied"}
			}
			return nil
		}
		c := scriptedChecker(srv)
		defer c.Close()
		err := c.CloneInstance(ctx, "repl", "iad", `a\b'c`, false, 60)
		if err == nil || errors.Is(err, ErrCloneNotStarted) {
			t.Fatalf("CloneInstance = %v; want the clone's own error", err)
		}
		if id := connOf(t, srv.statements(), "CLONE INSTANCE"); !srv.isClosed(id) {
			t.Fatal("the clone's session went back to the pool with its sql_mode and timeouts")
		}
	})
}
