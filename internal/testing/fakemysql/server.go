// Package fakemysql is an in-memory model of the parts of MySQL the
// MysqlDatabase reconciler touches: accounts with passwords, schemas with
// character set and collation, schema-level grant rows, partial-revoke
// restrictions, account resource limits, and a few server variables.
//
// It exists so tests drive the real reconciler (real hashing, real
// rendering, real ordering) against fake SQL rather than driving a fake
// reconciler. It registers nothing globally: a Cluster hands out an
// openMySQLFunc-shaped dialer, so the reconciler's own dial seam is the
// only thing substituted and the statements under test are the ones
// production emits, verbatim.
//
// Unrecognised statements and queries are errors on purpose. If the
// reconciler starts emitting SQL this model does not model, the test must
// fail loudly rather than silently accept it.
//
// The package is imported only by tests (the component tests and the
// tenant-sweep benchmark). It is a regular package, not a _test.go file,
// so both can share one model.
package fakemysql

import (
	"context"
	"database/sql/driver"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// Server is one in-memory MySQL server.
//
// Mu guards every exported state field. Test code may read or change that
// state directly, holding Mu while the server is in use; StatementFault and
// QueryFault are called without Mu held, so a fault may take it.
type Server struct {
	// Name identifies the server in a Cluster and in replication log
	// entries (the GTID source of the statements it executes).
	Name string

	Mu sync.Mutex

	// Databases maps schema name to "charset/collation".
	Databases map[string]string
	// GlobalPrivileges maps "user@host" to the account's global
	// privileges. A partial revoke only records a restriction for a
	// privilege the account holds globally.
	GlobalPrivileges map[string][]string
	// Restrictions maps schema name to "user@host" to the privileges a
	// partial revoke withholds there (User_attributes.Restrictions).
	Restrictions map[string]map[string][]string
	// GrantOptions maps a grant row to "user@host" to whether the account
	// holds GRANT OPTION there.
	GrantOptions map[string]map[string]bool
	// PartialRevokes is @@GLOBAL.partial_revokes. Off, as on a default
	// server, `_` in a grant row is a wildcard and a schema's own row is
	// spelled with `\_`.
	PartialRevokes bool
	// ResourceLimits maps "user@host" to
	// "maxUserConnections/maxQueriesPerHour" as last applied via
	// ALTER USER ... WITH.
	ResourceLimits map[string]string

	// Server variables.
	ServerUUID                 string
	SuperReadOnly              bool
	ReadOnly                   bool
	LowerCaseTableNames        int64
	DefaultCollationForUTF8MB4 string
	// DefaultPasswordLifetime is @@GLOBAL.default_password_lifetime in
	// days (0: passwords never expire by age).
	DefaultPasswordLifetime int64
	// GlobalSQLMode is @@GLOBAL.sql_mode; empty means DefaultSQLMode.
	// Each session starts with it and keeps its own @@SESSION.sql_mode
	// from then on (SET SESSION sql_mode, the dialer's session init).
	// Under NO_BACKSLASH_ESCAPES in the session that runs it, a password
	// literal's backslashes are stored as written.
	GlobalSQLMode string
	// HashRounds is caching_sha2_password_digest_rounds; 0 means
	// DefaultHashRounds.
	HashRounds int
	// Now is the server's clock (UNIX_TIMESTAMP(), password_last_changed);
	// nil means time.Now.
	Now func() time.Time

	// StatementFault, when set, is consulted for every statement: a
	// non-nil err is returned to the caller, after applying the statement
	// when applied is true (a connection lost after the server executed
	// it) and without any effect otherwise (a server refusal).
	StatementFault func(stmt string) (applied bool, err error)
	// QueryFault is StatementFault for queries; a faulted query never
	// answers.
	QueryFault func(query string, args []driver.NamedValue) error
	// refusedCreate is the set of usernames whose CREATE USER the server
	// refuses (RefuseAccountCreation).
	refusedCreate map[string]bool

	// DialedAddrs records every address a connection was opened against,
	// so a failover can be observed rather than inferred. It is kept only
	// while statement retention is on.
	DialedAddrs []string

	// users maps "user@host" (host lowercased) to password: one entry per
	// MySQL account, exactly as mysql.user does.
	users map[string]string
	// secondary maps "user@host" to the account's secondary password
	// (ALTER USER ... RETAIN CURRENT PASSWORD), which authenticates as
	// well as the primary one.
	secondary map[string]string
	// accountsByUser indexes users by username: username -> set of hosts.
	accountsByUser map[string]map[string]struct{}
	// grants maps the database of a grant row, exactly as GRANT spelled it
	// (`acme\_wms` and `acme_wms` are different rows), to "user@host" to
	// the granted privilege list.
	grants map[string]map[string][]string
	// grantRowsByAccount indexes grants: "user@host" -> set of grant rows
	// holding a privilege list for it, so DROP USER does not scan every
	// row.
	grantRowsByAccount map[string]map[string]struct{}
	// accountMeta holds each account's mysql.user columns besides the
	// password (verify.go).
	accountMeta map[string]*accountMeta
	saltCounter uint64

	// statements records every statement executed, in order, across all
	// connections, while retainStatements is set. statementTotal counts
	// them either way.
	statements       []string
	statementTotal   int
	retainStatements bool

	// binlog is the ordered mutation log: every statement this server
	// executed successfully that MySQL would binlog, whether it came from
	// a client or from replication.
	binlog []LogEntry
	// executed is the GTID-executed model: for each origin server, the
	// highest sequence number applied here. Replication skips entries an
	// origin already has, as MySQL's GTID auto-positioning does.
	executed map[string]int64
	nextSeq  int64

	latency Latency
	// applyingSQLMode is the sql_mode of the statement applyLocked is
	// interpreting: the client session's, or for a replicated entry the
	// origin session's, which a binlog event carries. Set and read under
	// Mu.
	applyingSQLMode string
	// aclLock serializes account and grant statements, like MySQL's ACL
	// lock, when latency.ACLStatementsSerialized is set.
	aclLock sync.Mutex

	counters serverCounters
}

// Latency are the delay knobs of a Server. They are applied outside Mu and
// honour the caller's context.
type Latency struct {
	// DialDelay is added to every connection attempt (TCP, TLS and
	// authentication handshake).
	DialDelay time.Duration
	// StatementDelay is added to every statement (ExecContext) round
	// trip: the writes, which a real server binlogs and commits.
	StatementDelay time.Duration
	// QueryDelay is added to every query (QueryContext) round trip.
	QueryDelay time.Duration
	// ACLStatementsSerialized makes account and grant statements
	// (CREATE/ALTER/DROP USER, GRANT, REVOKE, FLUSH PRIVILEGES) hold a
	// server-wide lock for their whole round trip, as MySQL's ACL cache
	// lock serializes them.
	ACLStatementsSerialized bool
}

// LogEntry is one binlogged statement: its origin server, the origin's
// sequence number for it (the GTID), the statement text and the sql_mode of
// the session that ran it, which MySQL writes into the event and the
// replica's applier uses.
type LogEntry struct {
	Origin  string
	Seq     int64
	Stmt    string
	SQLMode string
}

// NewServer returns an empty server named name with partial_revokes OFF,
// as on a default MySQL server.
func NewServer(name string) *Server {
	return &Server{
		Name:                       name,
		Databases:                  map[string]string{},
		GlobalPrivileges:           map[string][]string{},
		Restrictions:               map[string]map[string][]string{},
		GrantOptions:               map[string]map[string]bool{},
		ResourceLimits:             map[string]string{},
		ServerUUID:                 fakeServerUUID(name),
		DefaultCollationForUTF8MB4: "utf8mb4_0900_ai_ci",
		users:                      map[string]string{},
		accountsByUser:             map[string]map[string]struct{}{},
		grants:                     map[string]map[string][]string{},
		grantRowsByAccount:         map[string]map[string]struct{}{},
		retainStatements:           true,
		executed:                   map[string]int64{},
	}
}

// fakeServerUUID derives a stable, well-formed server_uuid from a name.
func fakeServerUUID(name string) string {
	var b [16]byte
	for i := 0; i < len(name); i++ {
		b[i%16] = b[i%16]*31 + name[i]
	}
	const hexdigits = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, v := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hexdigits[v>>4], hexdigits[v&0xf])
	}
	return string(out)
}

// SetLatency replaces the server's delay knobs.
func (s *Server) SetLatency(l Latency) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.latency = l
}

func (s *Server) currentLatency() Latency {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return s.latency
}

// SetStatementRetention turns recording of statement text and dialed
// addresses on or off. It is on by default; the benchmark turns it off so
// a large run does not accumulate every statement in memory. Set it before
// the server is used: Statements and StatementsSince return nothing while
// it is off.
func (s *Server) SetStatementRetention(on bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.retainStatements = on
}

// SetSuperReadOnly models a replica (on: super_read_only and read_only
// both ON, as MySQL turns read_only on with super_read_only) or a promoted
// primary (off: both OFF, as a promotion leaves them). While it is on,
// client writes fail with error 1290.
func (s *Server) SetSuperReadOnly(on bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.SuperReadOnly, s.ReadOnly = on, on
}

// AccountKey is how the model keys one 'user'@'host' account.
func AccountKey(username, host string) string { return username + "@" + strings.ToLower(host) }

func splitAccountKey(key string) (user, host string) {
	i := strings.LastIndex(key, "@")
	return key[:i], key[i+1:]
}

// ---------------------------------------------------------------------------
// Account and grant state, with the indexes kept in step
// ---------------------------------------------------------------------------

func (s *Server) setUserLocked(key, password string) {
	s.users[key] = password
	s.passwordSetLocked(key)
	user, host := splitAccountKey(key)
	hosts := s.accountsByUser[user]
	if hosts == nil {
		hosts = map[string]struct{}{}
		s.accountsByUser[user] = hosts
	}
	hosts[host] = struct{}{}
}

func (s *Server) setSecondaryPasswordLocked(key, password string) {
	if s.secondary == nil {
		s.secondary = map[string]string{}
	}
	s.secondary[key] = password
}

// SetSecondaryPassword pre-seeds the secondary password of the exact
// 'username'@'host' account, as ALTER USER ... RETAIN CURRENT PASSWORD
// leaves it.
func (s *Server) SetSecondaryPassword(username, host, password string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.setSecondaryPasswordLocked(AccountKey(username, host), password)
}

// SecondaryPasswordOf returns the secondary password of the exact
// 'username'@'host' account, if it has one.
func (s *Server) SecondaryPasswordOf(username, host string) (string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	pw, ok := s.secondary[AccountKey(username, host)]
	return pw, ok
}

func (s *Server) deleteUserLocked(key string) {
	delete(s.users, key)
	delete(s.secondary, key)
	delete(s.accountMeta, key)
	user, host := splitAccountKey(key)
	if hosts := s.accountsByUser[user]; hosts != nil {
		delete(hosts, host)
		if len(hosts) == 0 {
			delete(s.accountsByUser, user)
		}
	}
}

func (s *Server) setGrantLocked(row, key string, privileges []string) {
	byUser := s.grants[row]
	if byUser == nil {
		byUser = map[string][]string{}
		s.grants[row] = byUser
	}
	byUser[key] = privileges
	rows := s.grantRowsByAccount[key]
	if rows == nil {
		rows = map[string]struct{}{}
		s.grantRowsByAccount[key] = rows
	}
	rows[row] = struct{}{}
}

func (s *Server) deleteGrantLocked(row, key string) {
	if byUser := s.grants[row]; byUser != nil {
		delete(byUser, key)
		if len(byUser) == 0 {
			delete(s.grants, row)
		}
	}
	if rows := s.grantRowsByAccount[key]; rows != nil {
		delete(rows, row)
		if len(rows) == 0 {
			delete(s.grantRowsByAccount, key)
		}
	}
}

// AddUser pre-seeds an account on '%', the host every pre-hosts test
// means.
func (s *Server) AddUser(username, password string) {
	s.AddAccount(username, "%", password)
}

// AddAccount pre-seeds the account 'username'@'host'.
func (s *Server) AddAccount(username, host, password string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.setUserLocked(AccountKey(username, host), password)
}

// AddDatabase pre-seeds a schema the model did not create through a
// statement.
func (s *Server) AddDatabase(name, charset, collation string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.Databases[name] = charset + "/" + collation
}

// RemoveUser deletes every account of username, as a hand-run DROP USER
// on each host would, without the statement.
func (s *Server) RemoveUser(username string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	for host := range s.accountsByUser[username] {
		s.dropAccountLocked(AccountKey(username, host))
	}
}

// RemoveAccount deletes the one account 'username'@'host', as a hand-run
// DROP USER would, without the statement.
func (s *Server) RemoveAccount(username, host string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.dropAccountLocked(AccountKey(username, host))
}

// HasUser reports whether username exists on any host.
func (s *Server) HasUser(username string) bool {
	return len(s.HostsOf(username)) > 0
}

// HasAccount reports whether the exact 'user'@'host' account exists.
func (s *Server) HasAccount(username, host string) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	_, ok := s.users[AccountKey(username, host)]
	return ok
}

// HostsOf lists the hosts username exists on, sorted.
func (s *Server) HostsOf(username string) []string {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	out := make([]string, 0, len(s.accountsByUser[username]))
	for host := range s.accountsByUser[username] {
		out = append(out, host)
	}
	slices.Sort(out)
	return out
}

// Password returns the password of username's '%' account or, when it has
// no '%' account, of one of its other accounts. Multi-host accounts share
// a password by construction (one statement sets all of them).
func (s *Server) Password(username string) (string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if pw, ok := s.users[AccountKey(username, "%")]; ok {
		return pw, true
	}
	for host := range s.accountsByUser[username] {
		return s.users[AccountKey(username, host)], true
	}
	return "", false
}

// PasswordOf returns the password of the exact 'username'@'host' account.
func (s *Server) PasswordOf(username, host string) (string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	pw, ok := s.users[AccountKey(username, host)]
	return pw, ok
}

// Database returns the "charset/collation" of a schema.
func (s *Server) Database(name string) (string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	spec, ok := s.Databases[name]
	return spec, ok
}

// DropDatabase removes a schema without a statement: out-of-band drift.
func (s *Server) DropDatabase(name string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	delete(s.Databases, name)
}

// ResourceLimitsFor returns the limits of username's '%' account or,
// failing that, of any of its accounts.
func (s *Server) ResourceLimitsFor(username string) (string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if limits, ok := s.ResourceLimits[AccountKey(username, "%")]; ok {
		return limits, true
	}
	for host := range s.accountsByUser[username] {
		if limits, ok := s.ResourceLimits[AccountKey(username, host)]; ok {
			return limits, true
		}
	}
	return "", false
}

// ResourceLimitsForAccount returns the limits of the exact account.
func (s *Server) ResourceLimitsForAccount(username, host string) (string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	limits, ok := s.ResourceLimits[AccountKey(username, host)]
	return limits, ok
}

// GrantsFor returns the grants of username's '%' account on database or,
// failing that, of any of its accounts.
func (s *Server) GrantsFor(database, username string) ([]string, bool) {
	return s.GrantsForAccount(database, username, "")
}

// GrantsForAccount returns the grants of one account on database's own
// grant row; host "" means "the '%' account, else any".
func (s *Server) GrantsForAccount(database, username, host string) ([]string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return s.grantRowLocked(s.grantRowKeyLocked(database), username, host)
}

// GrantRowKey is the grant-row spelling that matches exactly the schema
// named database on this server.
func (s *Server) GrantRowKey(database string) string {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return s.grantRowKeyLocked(database)
}

func (s *Server) grantRowKeyLocked(database string) string {
	if s.PartialRevokes {
		return database
	}
	return strings.ReplaceAll(database, "_", `\_`)
}

// GrantRow returns the grants of one account on a grant row spelled
// exactly as rowKey; host "" means "the '%' account, else any".
func (s *Server) GrantRow(rowKey, username, host string) ([]string, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return s.grantRowLocked(rowKey, username, host)
}

// SeedGrantRow pre-seeds a grant row spelled exactly as rowKey, as an
// earlier release would have left it.
func (s *Server) SeedGrantRow(rowKey, username, host string, privs ...string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.setGrantLocked(rowKey, AccountKey(username, host), privs)
}

func (s *Server) grantRowLocked(rowKey, username, host string) ([]string, bool) {
	byUser, ok := s.grants[rowKey]
	if !ok {
		return nil, false
	}
	if host != "" {
		privs, ok := byUser[AccountKey(username, host)]
		return privs, ok
	}
	if privs, ok := byUser[AccountKey(username, "%")]; ok {
		return privs, true
	}
	hosts := make([]string, 0, len(s.accountsByUser[username]))
	for h := range s.accountsByUser[username] {
		hosts = append(hosts, h)
	}
	slices.Sort(hosts)
	for _, h := range hosts {
		if privs, ok := byUser[AccountKey(username, h)]; ok {
			return privs, true
		}
	}
	// A grant row can outlive its account (a hand-seeded row).
	for key, privs := range byUser {
		if u, _ := splitAccountKey(key); u == username {
			return privs, true
		}
	}
	return nil, false
}

// StatementCount is the number of statements executed so far, retained or
// not.
func (s *Server) StatementCount() int {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return s.statementTotal
}

// StatementsSince returns the statements executed after the first n. It
// returns nil while statement retention is off.
func (s *Server) StatementsSince(n int) []string {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if !s.retainStatements || n > len(s.statements) {
		return nil
	}
	out := make([]string, len(s.statements)-n)
	copy(out, s.statements[n:])
	return out
}

// Statements returns every retained statement.
func (s *Server) Statements() []string { return s.StatementsSince(0) }

// LastDialedAddr returns the address of the most recent connection.
func (s *Server) LastDialedAddr() string {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if len(s.DialedAddrs) == 0 {
		return ""
	}
	return s.DialedAddrs[len(s.DialedAddrs)-1]
}

// FailStatements injects err for every statement with the given prefix.
// A *mysql.MySQLError models the server refusing the statement (it did
// not run); any other error models an ambiguous connection failure, which
// applied controls.
func (s *Server) FailStatements(prefix string, err error, applied bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.StatementFault = func(stmt string) (bool, error) {
		if strings.HasPrefix(stmt, prefix) {
			return applied, err
		}
		return false, nil
	}
}

// FailQueries injects err for every query whose first argument is arg.
func (s *Server) FailQueries(arg string, err error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.QueryFault = func(_ string, args []driver.NamedValue) error {
		if len(args) > 0 && args[0].Value == arg {
			return err
		}
		return nil
	}
}

// RefuseAccountCreation makes the server refuse CREATE USER for the named
// usernames, on any host, the way MySQL refuses a statement the session may
// not run: error 1227, nothing applied. It models a tenant whose account
// creation fails after its write-ahead stamp, and composes with
// StatementFault (the refusal is checked first). AcceptAccountCreation, or
// ClearFaults, lifts it.
func (s *Server) RefuseAccountCreation(usernames ...string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.refusedCreate == nil {
		s.refusedCreate = map[string]bool{}
	}
	for _, u := range usernames {
		s.refusedCreate[u] = true
	}
}

// AcceptAccountCreation lifts RefuseAccountCreation for the named usernames.
func (s *Server) AcceptAccountCreation(usernames ...string) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	for _, u := range usernames {
		delete(s.refusedCreate, u)
	}
}

// accountCreationRefusedLocked returns the refusal for a CREATE USER of a
// refused username, or nil.
func (s *Server) accountCreationRefusedLocked(stmt string) error {
	if len(s.refusedCreate) == 0 {
		return nil
	}
	rest, ok := strings.CutPrefix(stmt, "CREATE USER ")
	if !ok {
		return nil
	}
	rest = strings.TrimPrefix(rest, "IF NOT EXISTS ")
	if !strings.HasPrefix(rest, "'") {
		return nil
	}
	name, _, _ := strings.Cut(rest[1:], "'")
	if !s.refusedCreate[name] {
		return nil
	}
	return &mysqldriver.MySQLError{Number: 1227, SQLState: [5]byte{'4', '2', '0', '0', '0'},
		Message: "Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation"}
}

// ClearFaults removes every injected failure.
func (s *Server) ClearFaults() {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.StatementFault, s.QueryFault = nil, nil
	s.refusedCreate = nil
}

// ---------------------------------------------------------------------------
// Counters
// ---------------------------------------------------------------------------

type serverCounters struct {
	queries      atomic.Int64
	execAttempts atomic.Int64
	mutations    atomic.Int64
	failures     atomic.Int64
	rowsReturned atomic.Int64
	dials        atomic.Int64
	authAttempts atomic.Int64
	authFailures atomic.Int64
}

// Counters is a snapshot of a server's activity. Every client call is
// counted when it arrives, before any delay, read-only refusal or injected
// fault, so a faulted call is still a call the operator made.
type Counters struct {
	// Queries is the number of QueryContext calls (reads).
	Queries int64 `json:"queries"`
	// ExecAttempts is the number of ExecContext calls (statements).
	ExecAttempts int64 `json:"execAttempts"`
	// Mutations is the number of statements that executed successfully
	// and would be binlogged (everything but SET GLOBAL).
	Mutations int64 `json:"mutations"`
	// Failures is the number of statements and queries that returned an
	// error, whatever the cause.
	Failures int64 `json:"failures"`
	// RowsReturned is the number of rows the queries answered.
	RowsReturned int64 `json:"rowsReturned"`
	// Dials is the number of connection attempts routed to this server.
	Dials int64 `json:"dials"`
	// AuthAttempts is the number of authentications attempted; dials that
	// were cancelled before authenticating are not among them.
	AuthAttempts int64 `json:"authAttempts"`
	// AuthFailures is the number of rejected authentications.
	AuthFailures int64 `json:"authFailures"`
}

// Sub returns c minus base, for the activity inside a window.
func (c Counters) Sub(base Counters) Counters {
	return Counters{
		Queries:      c.Queries - base.Queries,
		ExecAttempts: c.ExecAttempts - base.ExecAttempts,
		Mutations:    c.Mutations - base.Mutations,
		Failures:     c.Failures - base.Failures,
		RowsReturned: c.RowsReturned - base.RowsReturned,
		Dials:        c.Dials - base.Dials,
		AuthAttempts: c.AuthAttempts - base.AuthAttempts,
		AuthFailures: c.AuthFailures - base.AuthFailures,
	}
}

// Counters returns the server's counters.
func (s *Server) Counters() Counters {
	return Counters{
		Queries:      s.counters.queries.Load(),
		ExecAttempts: s.counters.execAttempts.Load(),
		Mutations:    s.counters.mutations.Load(),
		Failures:     s.counters.failures.Load(),
		RowsReturned: s.counters.rowsReturned.Load(),
		Dials:        s.counters.dials.Load(),
		AuthAttempts: s.counters.authAttempts.Load(),
		AuthFailures: s.counters.authFailures.Load(),
	}
}

// AuthFailures is the number of connection attempts rejected for a bad
// credential.
func (s *Server) AuthFailures() int { return int(s.counters.authFailures.Load()) }

// sleepCtx waits d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
