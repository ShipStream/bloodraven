package fakemysql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// DefaultClientHost is the address every connection appears to come from:
// a pod IP, so only accounts whose host pattern matches it (such as '%')
// authenticate.
const DefaultClientHost = "10.244.0.10"

// connector opens connections to whichever server addr routes to.
type connector struct {
	cluster        *Cluster
	user, password string
	addr           string
	clientHost     string
	// sessionInit runs on every new session before it is handed out, as
	// the MySQL driver sends a DSN's Params; an error fails the connection.
	sessionInit []string
}

func (c *connector) Driver() driver.Driver { return noDSNDriver{} }

// noDSNDriver exists only to satisfy driver.Connector; connections are
// always opened through the connector.
type noDSNDriver struct{}

func (noDSNDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fake mysql: open connections through the cluster's dialer")
}

// Connect counts the dial, waits the dial delay outside every lock, and
// authenticates the exact account the client host matches.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	server := c.cluster.route(c.addr)
	if server == nil {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: fmt.Errorf("fake mysql: no server at %s: connection refused", c.addr)}
	}
	server.counters.dials.Add(1)
	server.Mu.Lock()
	if server.retainStatements {
		server.DialedAddrs = append(server.DialedAddrs, c.addr)
	}
	delay := server.latency.DialDelay
	server.Mu.Unlock()
	if err := sleepCtx(ctx, delay); err != nil {
		return nil, err
	}
	server.counters.authAttempts.Add(1)
	key, err := server.authenticate(c.user, c.password, c.clientHost)
	if err != nil {
		server.counters.authFailures.Add(1)
		return nil, err
	}
	server.Mu.Lock()
	cn := &conn{server: server, account: key, sqlMode: server.globalSQLModeLocked()}
	server.Mu.Unlock()
	for _, stmt := range c.sessionInit {
		if err := cn.setSession(stmt); err != nil {
			return nil, err
		}
	}
	return cn, nil
}

// authenticate picks the account MySQL would match for user connecting
// from clientHost (the most specific host pattern that matches) and checks
// the password against that account only. There is no fallback to another
// host's account of the same user.
func (s *Server) authenticate(user, password, clientHost string) (string, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	var hosts []string
	for host := range s.accountsByUser[user] {
		if hostMatches(host, clientHost) {
			hosts = append(hosts, host)
		}
	}
	denied := &mysqldriver.MySQLError{Number: 1045, SQLState: [5]byte{'2', '8', '0', '0', '0'},
		Message: fmt.Sprintf("fake mysql: access denied for user %q", user)}
	if len(hosts) == 0 {
		return "", denied
	}
	slices.SortFunc(hosts, compareHostSpecificity)
	key := AccountKey(user, hosts[0])
	if s.users[key] != password {
		if secondary, ok := s.secondary[key]; !ok || secondary != password {
			return "", denied
		}
	}
	return key, nil
}

// conn is one authenticated session.
type conn struct {
	server  *Server
	account string // "user@host" the session authenticated as
	// sqlMode is the session's @@SESSION.sql_mode: the server's global
	// mode when the session opened, then whatever SET SESSION set.
	sqlMode string
}

func (c *conn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("fake mysql: Prepare is not supported; use ExecContext/QueryContext")
}
func (c *conn) Close() error { return nil }
func (c *conn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("fake mysql: no transactions")
}

// ExecContext counts the attempt first, then applies the latency, the ACL
// lock, the read-only refusal and any injected fault, in that order.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s := c.server
	s.counters.execAttempts.Add(1)
	err := c.exec(ctx, query, args)
	if err != nil {
		s.counters.failures.Add(1)
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

func (c *conn) exec(ctx context.Context, query string, args []driver.NamedValue) error {
	s := c.server
	lat := s.currentLatency()
	if lat.ACLStatementsSerialized && isACLStatement(query) {
		s.aclLock.Lock()
		defer s.aclLock.Unlock()
	}
	if err := sleepCtx(ctx, lat.StatementDelay); err != nil {
		return err
	}
	if len(args) != 0 {
		return fmt.Errorf("fake mysql: unexpected args on exec %q", query)
	}
	// Session variables change this session only: nothing is recorded,
	// binlogged or refused by super_read_only.
	if strings.HasPrefix(query, "SET SESSION ") {
		return c.setSession(query)
	}
	if err := s.checkGrantor(c.account, query); err != nil {
		return err
	}
	return s.exec(query, c.sqlMode)
}

// QueryContext counts the query first, then applies the latency and any
// injected fault.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s := c.server
	s.counters.queries.Add(1)
	rows, err := c.query(ctx, query, args)
	if err != nil {
		s.counters.failures.Add(1)
		return nil, err
	}
	s.counters.rowsReturned.Add(int64(len(rows.values)))
	return rows, nil
}

func (c *conn) query(ctx context.Context, query string, args []driver.NamedValue) (*valueRows, error) {
	s := c.server
	if err := sleepCtx(ctx, s.currentLatency().QueryDelay); err != nil {
		return nil, err
	}
	s.Mu.Lock()
	fault := s.QueryFault
	s.Mu.Unlock()
	if fault != nil {
		if err := fault(query, args); err != nil {
			return nil, err
		}
	}
	c.computeHashes(query, args)
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return c.answerLocked(query, args)
}

func (c *conn) answerLocked(query string, args []driver.NamedValue) (*valueRows, error) {
	s := c.server
	if rows, ok, err := c.answerSnapshotLocked(query, args); ok {
		return rows, err
	}
	connUser, connHost := splitAccountKey(c.account)
	if strings.HasPrefix(query, "SELECT User, Host, COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions')") {
		raw, err := s.restrictionsJSONLocked(c.account)
		if err != nil {
			return nil, err
		}
		return &valueRows{columns: []string{"User", "Host", "Restrictions"}, values: [][]driver.Value{{connUser, connHost, raw}}}, nil
	}
	if strings.HasPrefix(query, "SELECT COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions')") {
		if len(args) != 2 {
			return nil, fmt.Errorf("restrictions query wants 2 args")
		}
		username, _ := args[0].Value.(string)
		host, _ := args[1].Value.(string)
		rows := &valueRows{columns: []string{"Restrictions", "self"}}
		key := AccountKey(username, host)
		if _, ok := s.users[key]; !ok {
			return rows, nil
		}
		raw, err := s.restrictionsJSONLocked(key)
		if err != nil {
			return nil, err
		}
		rows.values = [][]driver.Value{{raw, key == c.account}}
		return rows, nil
	}
	if strings.HasPrefix(query, "SELECT PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES ") {
		if len(args) != 3 {
			return nil, fmt.Errorf("schema grants query wants 3 args")
		}
		account, _ := args[0].Value.(string)
		database, _ := args[1].Value.(string)
		accounts, err := ParseAccountList(account)
		if err != nil || len(accounts) != 1 {
			return nil, fmt.Errorf("invalid schema-grants account %q", account)
		}
		rows := &valueRows{columns: []string{"PRIVILEGE_TYPE"}}
		// GRANTEE is compared as binary text, unlike MySQL's account-name
		// matching. Hosts in the metadata are always stored lowercased.
		if accounts[0].Host != strings.ToLower(accounts[0].Host) {
			return rows, nil
		}
		privileges, _ := s.grantRowLocked(database, accounts[0].User, accounts[0].Host)
		if slices.Contains(privileges, "ALL PRIVILEGES") {
			privileges = AllPrivileges
		}
		grantOption := s.GrantOptions[database][AccountKey(accounts[0].User, accounts[0].Host)]
		if len(privileges) == 0 && grantOption {
			privileges = []string{"USAGE"}
		}
		for _, privilege := range privileges {
			rows.values = append(rows.values, []driver.Value{privilege})
		}
		return rows, nil
	}
	switch query {
	case "SELECT 1 FROM mysql.user WHERE user = ? AND host = ?":
		if len(args) != 2 {
			return nil, fmt.Errorf("fake mysql: user-existence query wants 2 args, got %d", len(args))
		}
		username, _ := args[0].Value.(string)
		host, _ := args[1].Value.(string)
		rows := &valueRows{columns: []string{"1"}}
		if _, ok := s.users[AccountKey(username, host)]; ok {
			rows.values = [][]driver.Value{{int64(1)}}
		}
		return rows, nil

	case "SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?":
		if len(args) != 1 {
			return nil, fmt.Errorf("fake mysql: schema-existence query wants 1 arg, got %d", len(args))
		}
		name, _ := args[0].Value.(string)
		rows := &valueRows{columns: []string{"1"}}
		if _, exists := s.Databases[name]; exists {
			rows.values = [][]driver.Value{{int64(1)}}
		}
		return rows, nil

	case credentialStoredAuthQuery:
		// The credential encoding check's read of one '%' account
		// (controller credential_encoding.go).
		if len(args) != 1 {
			return nil, fmt.Errorf("fake mysql: stored-auth query wants 1 arg, got %d", len(args))
		}
		username, _ := args[0].Value.(string)
		rows := &valueRows{columns: []string{"plugin", "authentication_string", "tracking"}}
		key := AccountKey(username, "%")
		if _, ok := s.users[key]; ok {
			m := s.metaLocked(key)
			tracking := int64(0)
			if m.failedLoginTracking {
				tracking = 1
			}
			rows.values = [][]driver.Value{{m.plugin, s.authStringLocked(key), tracking}}
		}
		return rows, nil

	case rolePasswordStateQuery:
		// The role pass's read of one '%' account (controller
		// credentials.go).
		if len(args) != 1 {
			return nil, fmt.Errorf("fake mysql: role password query wants 1 arg, got %d", len(args))
		}
		username, _ := args[0].Value.(string)
		rows := &valueRows{columns: []string{"plugin", "authentication_string", "password_expired",
			"password_lifetime", "password_last_changed", "default_password_lifetime", "now"}}
		key := AccountKey(username, "%")
		if _, ok := s.users[key]; ok {
			m := s.metaLocked(key)
			expired := "N"
			if m.expired {
				expired = "Y"
			}
			var lifetime, changed driver.Value
			if m.lifetime != nil {
				lifetime = *m.lifetime
			}
			if !m.changed.IsZero() {
				changed = m.changed.Unix()
			}
			rows.values = [][]driver.Value{{m.plugin, s.authStringLocked(key), expired, lifetime, changed,
				s.DefaultPasswordLifetime, s.now().Unix()}}
		}
		return rows, nil

	case "SELECT @@SESSION.sql_mode", "SELECT @@sql_mode":
		return &valueRows{columns: []string{"sql_mode"}, values: [][]driver.Value{{c.sqlMode}}}, nil

	case "SELECT @@GLOBAL.sql_mode":
		return &valueRows{columns: []string{"sql_mode"}, values: [][]driver.Value{{s.globalSQLModeLocked()}}}, nil
	}
	if v, ok := s.variableLocked(query); ok {
		return &valueRows{columns: []string{strings.TrimPrefix(query, "SELECT ")}, values: [][]driver.Value{{v}}}, nil
	}
	return nil, fmt.Errorf("fake mysql: unmodelled query %q", query)
}

// variableLocked answers `SELECT @@[GLOBAL.]name` for the modelled server
// variables.
func (s *Server) variableLocked(query string) (driver.Value, bool) {
	name, ok := strings.CutPrefix(query, "SELECT @@")
	if !ok {
		return nil, false
	}
	name = strings.TrimPrefix(name, "GLOBAL.")
	boolean := func(b bool) int64 {
		if b {
			return 1
		}
		return 0
	}
	switch name {
	case "server_uuid":
		return s.ServerUUID, true
	case "super_read_only":
		return boolean(s.SuperReadOnly), true
	case "read_only":
		return boolean(s.ReadOnly || s.SuperReadOnly), true
	case "partial_revokes":
		return boolean(s.PartialRevokes), true
	case "lower_case_table_names":
		return s.LowerCaseTableNames, true
	case "default_collation_for_utf8mb4":
		return s.DefaultCollationForUTF8MB4, true
	}
	return nil, false
}

// valueRows answers a query with fixed rows.
type valueRows struct {
	columns []string
	values  [][]driver.Value
}

func (r *valueRows) Columns() []string { return r.columns }
func (r *valueRows) Close() error      { return nil }
func (r *valueRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	copy(dest, r.values[0])
	r.values = r.values[1:]
	return nil
}
