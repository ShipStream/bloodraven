package fakemysql

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

func mustExec(t *testing.T, db *sql.DB, stmt string) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), stmt); err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
}

func adminServer(t *testing.T, name string) (*Server, *sql.DB) {
	t.Helper()
	s := NewServer(name)
	s.AddUser("operator", "op-pw")
	s.PartialRevokes = true
	db, err := s.Dialer()("operator", "op-pw", name+":3306", "")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return s, db
}

func TestExactAccountAuthentication(t *testing.T) {
	s := NewServer("a")
	s.AddAccount("app", "192.168.1.0/24", "cidr-pw")
	s.AddAccount("app", "10.244.%", "pod-pw")
	dial := s.Dialer()

	// The client host is DefaultClientHost (10.244.0.10): only the
	// 10.244.% account matches, so its password is the only one accepted.
	if db, err := dial("app", "pod-pw", "x:3306", ""); err != nil {
		t.Fatalf("matching account rejected: %v", err)
	} else {
		_ = db.Close()
	}
	_, err := dial("app", "cidr-pw", "x:3306", "")
	var myErr *mysqldriver.MySQLError
	if !errors.As(err, &myErr) || myErr.Number != 1045 {
		t.Fatalf("password of a non-matching host's account = %v, want 1045", err)
	}

	s.AddAccount("app", "%", "any-pw")
	if _, err := dial("app", "any-pw", "x:3306", ""); err == nil {
		t.Fatal("'%' account authenticated although a more specific account matches")
	}
	if got := s.Counters(); got.AuthAttempts != 3 || got.AuthFailures != 2 || got.Dials != 3 {
		t.Fatalf("counters = %+v, want 3 dials, 3 auth attempts, 2 failures", got)
	}
}

func TestHostMatching(t *testing.T) {
	for _, tc := range []struct {
		pattern, host string
		want          bool
	}{
		{"%", "10.0.0.1", true},
		{"10.0.%", "10.0.3.4", true},
		{"10.0.%", "10.1.3.4", false},
		{"10.0.0._", "10.0.0.7", true},
		{"10.0.0._", "10.0.0.17", false},
		{"10.0.0.0/8", "10.200.1.1", true},
		{"10.0.0.0/8", "11.0.0.1", false},
		{"192.168.1.0/255.255.255.0", "192.168.1.9", true},
		{"192.168.1.0/255.255.255.0", "192.168.2.9", false},
		{"10.0.0.1", "10.0.0.1", true},
	} {
		if got := hostMatches(tc.pattern, tc.host); got != tc.want {
			t.Errorf("hostMatches(%q, %q) = %v, want %v", tc.pattern, tc.host, got, tc.want)
		}
	}
}

func TestSuperReadOnlyRefusesWrites(t *testing.T) {
	s, db := adminServer(t, "b")
	s.SetSuperReadOnly(true)
	_, err := db.Exec("CREATE DATABASE IF NOT EXISTS `t1` CHARACTER SET utf8mb4")
	var myErr *mysqldriver.MySQLError
	if !errors.As(err, &myErr) || myErr.Number != 1290 {
		t.Fatalf("write on super_read_only = %v, want 1290", err)
	}
	mustExec(t, db, "SET GLOBAL partial_revokes = ON")
	var ro int64
	if err := db.QueryRow("SELECT @@GLOBAL.super_read_only").Scan(&ro); err != nil || ro != 1 {
		t.Fatalf("super_read_only = %d, %v", ro, err)
	}
	s.SetSuperReadOnly(false)
	mustExec(t, db, "CREATE DATABASE IF NOT EXISTS `t1` CHARACTER SET utf8mb4")

	got := s.Counters()
	if got.ExecAttempts != 3 || got.Failures != 1 || got.Mutations != 1 {
		t.Fatalf("counters = %+v, want 3 attempts, 1 failure, 1 mutation (SET GLOBAL is not binlogged)", got)
	}
	var uuid string
	if err := db.QueryRow("SELECT @@server_uuid").Scan(&uuid); err != nil || uuid != s.ServerUUID || len(uuid) != 36 {
		t.Fatalf("server_uuid = %q, %v", uuid, err)
	}
}

func TestCountersPrecedeFaults(t *testing.T) {
	s, db := adminServer(t, "a")
	boom := errors.New("connection lost")
	s.FailStatements("CREATE DATABASE", boom, false)
	if _, err := db.Exec("CREATE DATABASE IF NOT EXISTS `t1` CHARACTER SET utf8mb4"); !errors.Is(err, boom) {
		t.Fatalf("faulted exec = %v", err)
	}
	if got := s.Counters(); got.ExecAttempts != 1 || got.Failures != 1 || got.Mutations != 0 {
		t.Fatalf("counters = %+v", got)
	}
}

func TestReplicationPromoteFromPrefix(t *testing.T) {
	c := NewCluster()
	a, b := c.AddServer("a"), c.AddServer("b")
	for _, s := range []*Server{a, b} {
		s.AddUser("operator", "op-pw")
		s.PartialRevokes = true
	}
	c.Route("a:3306", a)
	c.Route("b:3306", b)
	db, err := c.Dialer()("operator", "op-pw", "a:3306", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, "CREATE DATABASE IF NOT EXISTS `t1` CHARACTER SET utf8mb4")
	mustExec(t, db, "CREATE USER IF NOT EXISTS 'u1'@'%' IDENTIFIED BY 'one'")
	mustExec(t, db, "ALTER USER 'u1'@'%' IDENTIFIED BY 'two'")

	lost, err := c.Promote("a", "b", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(lost) != 1 || !strings.HasPrefix(lost[0].Stmt, "ALTER USER") {
		t.Fatalf("lost = %+v, want the ALTER USER", lost)
	}
	if pw, _ := b.PasswordOf("u1", "%"); pw != "one" {
		t.Fatalf("b password = %q, want the pre-rotation one", pw)
	}
	// Replaying the whole log skips what b already executed.
	if err := c.Replicate("a", "b", -1); err != nil {
		t.Fatal(err)
	}
	if pw, _ := b.PasswordOf("u1", "%"); pw != "two" {
		t.Fatalf("b password after catch-up = %q", pw)
	}
	if a.SemanticDigest() != b.SemanticDigest() {
		t.Fatal("caught-up replica digests differently")
	}
	if b.Counters().Mutations != 0 {
		t.Fatal("replicated statements counted as client mutations")
	}
	// The unrouted address is refused like a closed port.
	if _, err := c.Dialer()("operator", "op-pw", "c:3306", ""); err == nil {
		t.Fatal("dial to an unrouted address succeeded")
	}
}

func benchTenantFixture() Tenant {
	return Tenant{
		Database:     "acme_wms",
		CharacterSet: "utf8mb4",
		Owner:        Principal{Username: "acme_app", Password: "owner-pw", Privileges: []string{"ALL PRIVILEGES"}},
		Users: []Principal{{
			Username: "acme_ro", Password: "ro-pw", Hosts: []string{"10.0.%", "192.168.1.0/24"},
			Privileges: []string{"SELECT", "SHOW VIEW"}, Limits: &Limits{MaxUserConnections: 5, MaxQueriesPerHour: 100},
		}},
		Grants: []Grant{{Username: "maester", Privileges: []string{"SELECT"}}},
	}
}

func TestSeedTenantMatchesStatementsAndAssert(t *testing.T) {
	applied, db := adminServer(t, "a")
	applied.AddUser("maester", "m")
	for _, stmt := range []string{
		"CREATE DATABASE IF NOT EXISTS `acme_wms` CHARACTER SET utf8mb4",
		"CREATE USER IF NOT EXISTS 'acme_app'@'%' IDENTIFIED BY 'owner-pw'",
		"GRANT ALL PRIVILEGES ON `acme_wms`.* TO 'acme_app'@'%'",
		"CREATE USER IF NOT EXISTS 'acme_ro'@'10.0.%' IDENTIFIED BY 'ro-pw', 'acme_ro'@'192.168.1.0/24' IDENTIFIED BY 'ro-pw'",
		"ALTER USER 'acme_ro'@'10.0.%' IDENTIFIED BY 'ro-pw', 'acme_ro'@'192.168.1.0/24' IDENTIFIED BY 'ro-pw' WITH MAX_USER_CONNECTIONS 5 MAX_QUERIES_PER_HOUR 100",
		"GRANT SHOW VIEW, SELECT ON `acme_wms`.* TO 'acme_ro'@'10.0.%', 'acme_ro'@'192.168.1.0/24'",
		"GRANT SELECT ON `acme_wms`.* TO 'maester'@'%'",
	} {
		mustExec(t, db, stmt)
	}
	seeded := NewServer("b")
	seeded.AddUser("operator", "op-pw")
	seeded.AddUser("maester", "m")
	seeded.PartialRevokes = true
	if err := seeded.SeedTenant(benchTenantFixture()); err != nil {
		t.Fatal(err)
	}
	if applied.SemanticDigest() != seeded.SemanticDigest() {
		t.Fatal("seeded tenant digests differently from the applied one")
	}
	if err := seeded.AssertTenant(benchTenantFixture()); err != nil {
		t.Fatalf("AssertTenant on the seed: %v", err)
	}
	if seeded.Counters() != (Counters{}) || seeded.LogLen() != 0 {
		t.Fatal("seeding moved counters or wrote the binlog")
	}

	// Every kind of drift is reported.
	mustExec(t, db, "ALTER USER 'acme_app'@'%' IDENTIFIED BY 'rotated'")
	mustExec(t, db, "REVOKE IF EXISTS SELECT ON `acme_wms`.* FROM 'maester'@'%'")
	mustExec(t, db, "CREATE USER IF NOT EXISTS 'acme_ro'@'%' IDENTIFIED BY 'ro-pw'")
	applied.DropDatabase("acme_wms")
	err := applied.AssertTenant(benchTenantFixture())
	for _, want := range []string{"schema missing", "stale password", "maester@% has no privileges", "undeclared host"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("AssertTenant error %v does not report %q", err, want)
		}
	}
}

func TestLatencyHonoursContextOutsideTheLock(t *testing.T) {
	s, db := adminServer(t, "a")
	s.SetLatency(Latency{StatementDelay: time.Hour})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS `t1` CHARACTER SET utf8mb4")
		done <- err
	}()
	// The delayed statement must not hold the server lock.
	time.Sleep(10 * time.Millisecond)
	if !s.HasAccount("operator", "%") {
		t.Fatal("operator account missing")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("delayed exec = %v, want the context's deadline", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("statement delay ignored the context")
	}
}

func TestStatementRetentionOff(t *testing.T) {
	s := NewServer("a")
	s.AddUser("operator", "op-pw")
	s.SetStatementRetention(false)
	db, err := s.Dialer()("operator", "op-pw", "a:3306", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustExec(t, db, "CREATE DATABASE IF NOT EXISTS `t1` CHARACTER SET utf8mb4")
	if s.StatementCount() != 1 || s.Statements() != nil || len(s.DialedAddrs) != 0 {
		t.Fatalf("retention off: count %d, statements %v, dialed %v", s.StatementCount(), s.Statements(), s.DialedAddrs)
	}
}

// TestRefuseAccountCreation: a refused username's CREATE USER fails with
// MySQL's refusal and creates nothing, on every host; other statements and
// other usernames are untouched; accepting lifts it.
func TestRefuseAccountCreation(t *testing.T) {
	s, db := adminServer(t, "refuse")
	s.RefuseAccountCreation("alice")
	for _, stmt := range []string{
		"CREATE USER IF NOT EXISTS 'alice'@'%' IDENTIFIED BY 'pw'",
		"CREATE USER 'alice'@'10.0.%' IDENTIFIED BY 'pw'",
	} {
		_, err := db.ExecContext(context.Background(), stmt)
		var myErr *mysqldriver.MySQLError
		if !errors.As(err, &myErr) || myErr.Number != 1227 {
			t.Fatalf("%s: err = %v, want MySQL error 1227", stmt, err)
		}
	}
	if s.HasUser("alice") {
		t.Fatal("a refused CREATE USER created the account")
	}
	mustExec(t, db, "CREATE USER IF NOT EXISTS 'bob'@'%' IDENTIFIED BY 'pw'")
	s.AcceptAccountCreation("alice")
	mustExec(t, db, "CREATE USER IF NOT EXISTS 'alice'@'%' IDENTIFIED BY 'pw'")
	if !s.HasUser("alice") || !s.HasUser("bob") {
		t.Fatal("accounts missing after the refusal was lifted")
	}
}
