package fakemysql

import (
	"context"
	"database/sql"
	"testing"

	"github.com/shipstream/bloodraven/internal/mysql"
)

func sessionMode(t *testing.T, conn *sql.Conn, query string) string {
	t.Helper()
	var mode string
	if err := conn.QueryRowContext(context.Background(), query).Scan(&mode); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return mode
}

// Each session has its own sql_mode: it starts from the global one, the
// dialer's session init and SET SESSION change that session only, and a
// password literal is read under the mode of the session that sent it,
// also when a replica applies it.
func TestFakeSessionSQLModePerConnection(t *testing.T) {
	ctx := context.Background()
	c := NewCluster()
	src, dst := c.AddServer("iad"), c.AddServer("pdx")
	src.GlobalSQLMode = "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES,NO_ENGINE_SUBSTITUTION"
	dst.GlobalSQLMode = DefaultSQLMode
	src.AddUser("root", "pw")
	c.Route("iad:3306", src)

	unpinned, err := c.Dialer()("root", "pw", "iad:3306", "")
	if err != nil {
		t.Fatal(err)
	}
	defer unpinned.Close()
	pinned, err := c.Dialer(mysql.SetSessionSQLModeStatement)("root", "pw", "iad:3306", "")
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Close()

	uc, err := unpinned.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer uc.Close()
	pc, err := pinned.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if got := sessionMode(t, uc, "SELECT @@SESSION.sql_mode"); got != src.GlobalSQLMode {
		t.Fatalf("unpinned session mode = %q; want the global mode", got)
	}
	if got := sessionMode(t, pc, "SELECT @@SESSION.sql_mode"); got != "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION" {
		t.Fatalf("pinned session mode = %q; want the global mode without NO_BACKSLASH_ESCAPES", got)
	}
	if got := sessionMode(t, pc, "SELECT @@GLOBAL.sql_mode"); got != src.GlobalSQLMode {
		t.Fatalf("global mode = %q; the pin must not change it", got)
	}

	const literal = `'a\\b''c'`
	if _, err := uc.ExecContext(ctx, "CREATE USER IF NOT EXISTS 'u1'@'%' IDENTIFIED BY "+literal); err != nil {
		t.Fatal(err)
	}
	if _, err := pc.ExecContext(ctx, "CREATE USER IF NOT EXISTS 'u2'@'%' IDENTIFIED BY "+literal); err != nil {
		t.Fatal(err)
	}
	if got, _ := src.PasswordOf("u1", "%"); got != `a\\b'c` {
		t.Fatalf("unpinned session stored %q; want the backslashes as written", got)
	}
	if got, _ := src.PasswordOf("u2", "%"); got != `a\b'c` {
		t.Fatalf("pinned session stored %q; want one backslash", got)
	}

	// SET SESSION changes this session only and is neither recorded nor
	// binlogged.
	n, logLen := src.StatementCount(), src.LogLen()
	if _, err := uc.ExecContext(ctx, "SET SESSION sql_mode = 'ANSI_QUOTES'"); err != nil {
		t.Fatal(err)
	}
	if got := sessionMode(t, uc, "SELECT @@sql_mode"); got != "ANSI_QUOTES" {
		t.Fatalf("session mode after SET = %q", got)
	}
	if got := sessionMode(t, pc, "SELECT @@sql_mode"); got != "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION" {
		t.Fatalf("another session's mode changed to %q", got)
	}
	if src.StatementCount() != n || src.LogLen() != logLen {
		t.Fatal("SET SESSION was recorded or binlogged")
	}
	if _, err := uc.ExecContext(ctx, "SET SESSION time_zone = '+00:00'"); err == nil {
		t.Fatal("an unmodelled session statement was accepted")
	}

	// The replica applies each statement under its origin session's mode,
	// whatever its own global mode, as the binlog event carries it.
	if err := c.Replicate("iad", "pdx", -1); err != nil {
		t.Fatal(err)
	}
	if got, _ := dst.PasswordOf("u1", "%"); got != `a\\b'c` {
		t.Fatalf("replica stored %q for the unpinned statement", got)
	}
	if got, _ := dst.PasswordOf("u2", "%"); got != `a\b'c` {
		t.Fatalf("replica stored %q for the pinned statement", got)
	}

	// A refused session init fails the connection, as the driver does.
	if _, err := c.Dialer("SET SESSION sql_mode = REPLACE(x)")("root", "pw", "iad:3306", ""); err == nil {
		t.Fatal("a dial whose session init fails succeeded")
	}
}

// RETAIN CURRENT PASSWORD keeps the replaced password as a secondary one
// that authenticates; a later ALTER USER without it leaves that secondary.
func TestFakeSecondaryPassword(t *testing.T) {
	s := NewServer("iad")
	s.AddUser("root", "pw")
	s.AddUser("repl", "old")
	db, err := s.Dialer()("root", "pw", "iad:3306", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, "ALTER USER 'repl'@'%' IDENTIFIED BY 'new' RETAIN CURRENT PASSWORD")
	login := func(pw string) bool {
		d, err := s.Dialer()("repl", pw, "iad:3306", "")
		if err == nil {
			_ = d.Close()
		}
		return err == nil
	}
	if !login("new") || !login("old") || login("other") {
		t.Fatal("after RETAIN, the new and the old password authenticate and nothing else")
	}
	mustExec(t, db, "ALTER USER 'repl'@'%' IDENTIFIED BY 'newer'")
	if !login("newer") || !login("old") || login("new") {
		t.Fatal("an ALTER USER without RETAIN replaces the primary password and keeps the secondary")
	}
}
