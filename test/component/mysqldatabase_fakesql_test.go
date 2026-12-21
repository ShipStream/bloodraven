package component

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// ---------------------------------------------------------------------------
// fakeSQLServer adapts the shared in-memory MySQL model
// (internal/testing/fakemysql) to the names the MysqlDatabase component
// tests were written against. It runs in single-server mode: every address
// the reconciler dials reaches this one server, so a failover is observed
// through the dialed address rather than through a second server.
//
// The model's exported state (Mu, Databases, Restrictions,
// GlobalPrivileges, GrantOptions, PartialRevokes, StatementFault,
// QueryFault, DialedAddrs) is reached directly through the embedded
// *fakemysql.Server.
// ---------------------------------------------------------------------------

type fakeSQLServer struct {
	*fakemysql.Server
}

func newFakeSQLServer() *fakeSQLServer {
	return &fakeSQLServer{Server: fakemysql.NewServer("default")}
}

// accountKey is how the model keys one 'user'@'host' account.
func accountKey(username, host string) string { return fakemysql.AccountKey(username, host) }

// addUser pre-seeds an account on '%', the host every pre-hosts test means.
func (s *fakeSQLServer) addUser(username, password string) { s.AddUser(username, password) }

func (s *fakeSQLServer) addAccount(username, host, password string) {
	s.AddAccount(username, host, password)
}

// addDatabase pre-seeds a schema the model did not create through the
// reconciler: the setup for the adoption-refusal tests.
func (s *fakeSQLServer) addDatabase(name, charset, collation string) {
	s.AddDatabase(name, charset, collation)
}

// removeUser deletes an account, to simulate mid-rotation states where the
// old owner has already been dropped.
func (s *fakeSQLServer) removeUser(username string) { s.RemoveUser(username) }

func (s *fakeSQLServer) hasUser(username string) bool { return s.HasUser(username) }

func (s *fakeSQLServer) hasAccount(username, host string) bool { return s.HasAccount(username, host) }

func (s *fakeSQLServer) hostsOf(username string) []string { return s.HostsOf(username) }

func (s *fakeSQLServer) password(username string) (string, bool) { return s.Password(username) }

func (s *fakeSQLServer) passwordOf(username, host string) (string, bool) {
	return s.PasswordOf(username, host)
}

func (s *fakeSQLServer) database(name string) (string, bool) { return s.Database(name) }

func (s *fakeSQLServer) resourceLimitsFor(username string) (string, bool) {
	return s.ResourceLimitsFor(username)
}

func (s *fakeSQLServer) resourceLimitsForAccount(username, host string) (string, bool) {
	return s.ResourceLimitsForAccount(username, host)
}

func (s *fakeSQLServer) grantsFor(database, username string) ([]string, bool) {
	return s.GrantsFor(database, username)
}

func (s *fakeSQLServer) grantsForAccount(database, username, host string) ([]string, bool) {
	return s.GrantsForAccount(database, username, host)
}

func (s *fakeSQLServer) grantRowKey(database string) string { return s.GrantRowKey(database) }

func (s *fakeSQLServer) grantRow(rowKey, username, host string) ([]string, bool) {
	return s.GrantRow(rowKey, username, host)
}

func (s *fakeSQLServer) seedGrantRow(rowKey, username, host string, privs ...string) {
	s.SeedGrantRow(rowKey, username, host, privs...)
}

func (s *fakeSQLServer) statementCount() int { return s.StatementCount() }

func (s *fakeSQLServer) statementsSince(n int) []string { return s.StatementsSince(n) }

func (s *fakeSQLServer) lastDialedAddr() string { return s.LastDialedAddr() }

func (s *fakeSQLServer) failStatements(prefix string, err error, applied bool) {
	s.FailStatements(prefix, err, applied)
}

func (s *fakeSQLServer) failQueries(arg string, err error) { s.FailQueries(arg, err) }

func (s *fakeSQLServer) clearFaults() { s.ClearFaults() }

// dialer returns an openMySQLFunc-shaped dialer that authenticates against
// the model.
func (s *fakeSQLServer) dialer() func(user, password, addr, tlsConfigName string) (*sql.DB, error) {
	return s.Dialer()
}

// assertNoGrantOption fails if any statement the reconciler has ever emitted
// carries WITH GRANT OPTION. Asserted over the whole recorded history rather
// than per-case, because the property is absolute.
func (s *fakeSQLServer) assertNoGrantOption(t *testing.T) {
	t.Helper()
	for _, stmt := range s.Statements() {
		if strings.Contains(strings.ToUpper(stmt), "GRANT OPTION") {
			t.Fatalf("reconciler emitted %q; a MysqlDatabase must never confer GRANT OPTION", stmt)
		}
	}
}
