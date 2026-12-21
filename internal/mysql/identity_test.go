package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
)

// identityKillScript is a database/sql driver whose connections are numbered. It
// answers the identity probe, lists application sessions and records every
// KILL with the connection that sent it, so a test can prove the list and
// the kills ran on one connection.
type identityKillScript struct {
	mu    sync.Mutex
	conns int
	ids   []int64
	kills []string
	// failList fails the processlist query.
	failList bool
}

func (k *identityKillScript) Open(string) (driver.Conn, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.conns++
	return &identityKillConn{k: k, n: k.conns}, nil
}

func (k *identityKillScript) Connect(context.Context) (driver.Conn, error) { return k.Open("") }
func (k *identityKillScript) Driver() driver.Driver                        { return k }

type identityKillConn struct {
	k *identityKillScript
	n int
}

func (c *identityKillConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}
func (c *identityKillConn) Close() error              { return nil }
func (c *identityKillConn) Begin() (driver.Tx, error) { return nil, errors.New("not supported") }

func (c *identityKillConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(query, "KILL ") {
		c.k.mu.Lock()
		c.k.kills = append(c.k.kills, fmt.Sprintf("%d:%s", c.n, query))
		c.k.mu.Unlock()
		return driver.RowsAffected(0), nil
	}
	return nil, fmt.Errorf("exec not modelled: %q", query)
}

func (c *identityKillConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	switch {
	case query == identityProbeQuery:
		return &identityKillRows{cols: []string{"ro", "sro", "host"}, rows: [][]driver.Value{{int64(1), int64(1), "mysql-lion-dc1-a"}}}, nil
	case query == appSessionListQuery:
		c.k.mu.Lock()
		defer c.k.mu.Unlock()
		if c.k.failList {
			return nil, errors.New("list refused")
		}
		r := &identityKillRows{cols: []string{"id"}}
		for _, id := range c.k.ids {
			r.rows = append(r.rows, []driver.Value{id})
		}
		return r, nil
	}
	return nil, fmt.Errorf("query not modelled: %q", query)
}

type identityKillRows struct {
	cols []string
	rows [][]driver.Value
	i    int
}

func (r *identityKillRows) Columns() []string { return r.cols }
func (r *identityKillRows) Close() error      { return nil }
func (r *identityKillRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

// The identity probe reads read_only, super_read_only and the pod in one
// statement, pooled and pinned.
func TestProbeIdentity_OneStatement(t *testing.T) {
	k := &identityKillScript{}
	db := sql.OpenDB(k)
	defer db.Close()
	c := &checker{db: db}
	p, err := c.ProbeIdentity(context.Background())
	if err != nil || !p.ReadOnly || !p.SuperReadOnly || p.Hostname != "mysql-lion-dc1-a" || p.Writable() {
		t.Fatalf("pooled probe = %+v, %v", p, err)
	}
	sess, err := c.PinSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if p, err := sess.ProbeIdentity(context.Background()); err != nil || p.Hostname != "mysql-lion-dc1-a" {
		t.Fatalf("pinned probe = %+v, %v", p, err)
	}
}

// KillAppSessions lists the sessions and kills each on the connection
// that listed them, never on another pooled connection.
func TestKillAppSessions_ListAndKillOnOneConnection(t *testing.T) {
	k := &identityKillScript{ids: []int64{11, 12, 13}}
	db := sql.OpenDB(k)
	defer db.Close()
	db.SetMaxOpenConns(4)
	c := &checker{db: db}
	// Another connection of the pool is in use meanwhile.
	other, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	sess, err := c.PinSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	n, err := sess.KillAppSessions(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("KillAppSessions = %d, %v; want 3", n, err)
	}
	if len(k.kills) != 3 {
		t.Fatalf("kills %v", k.kills)
	}
	conn := strings.SplitN(k.kills[0], ":", 2)[0]
	for _, kill := range k.kills {
		if !strings.HasPrefix(kill, conn+":") {
			t.Fatalf("kills %v ran on more than one connection", k.kills)
		}
	}
	k.failList = true
	if _, err := sess.KillAppSessions(context.Background()); err == nil {
		t.Fatal("a failed list was not reported")
	}
}

// A CheckerSession over a Checker without the identity probe reports
// ErrSessionUnsupported: the server is not identified.
func TestCheckerSession_ProbeIdentityUnsupported(t *testing.T) {
	type bare struct{ Checker }
	if _, err := CheckerSession(bare{}).ProbeIdentity(context.Background()); !errors.Is(err, ErrSessionUnsupported) {
		t.Fatalf("err = %v, want ErrSessionUnsupported", err)
	}
}
