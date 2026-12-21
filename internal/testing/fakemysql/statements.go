package fakemysql

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"
)

var (
	reCreateDatabase = regexp.MustCompile("^CREATE DATABASE IF NOT EXISTS `([^`]+)` CHARACTER SET (\\S+)(?: COLLATE (\\S+))?$")
	reAlterDatabase  = regexp.MustCompile("^ALTER DATABASE `([^`]+)` CHARACTER SET (\\S+)(?: COLLATE (\\S+))?$")
	reCreateUser     = regexp.MustCompile(`^CREATE USER IF NOT EXISTS (.+)$`)
	reAlterUserWith  = regexp.MustCompile(`^ALTER USER (.+?) WITH MAX_USER_CONNECTIONS (\d+) MAX_QUERIES_PER_HOUR (\d+)$`)
	reAlterUser      = regexp.MustCompile(`^ALTER USER (.+)$`)
	reAccountUnlock  = regexp.MustCompile(`^ALTER USER (.+) ACCOUNT UNLOCK$`)
	reGrant          = regexp.MustCompile("^GRANT (.+) ON `([^`]+)`\\.\\* TO (.+)$")
	reGrantGlobal    = regexp.MustCompile(`^GRANT (.+) ON \*\.\* TO (.+?)( WITH GRANT OPTION)?$`)
	reRevokePartial  = regexp.MustCompile("^REVOKE IF EXISTS (.+) ON `([^`]+)`\\.\\* FROM (.+?)( IGNORE UNKNOWN USER)?$")
	reDropDatabase   = regexp.MustCompile("^DROP DATABASE IF EXISTS `([^`]+)`$")
	reDropUser       = regexp.MustCompile(`^DROP USER IF EXISTS (.+)$`)

	// reAccountAuth matches one `'user'@'host' IDENTIFIED BY 'password'`
	// element of a CREATE USER / ALTER USER account list; reAccount one
	// bare `'user'@'host'` of a GRANT / REVOKE / DROP USER list. Passwords
	// may contain the escaped forms the reconciler's escapeSingleQuotes
	// produces.
	reAccountAuth = regexp.MustCompile(`'([^']*)'@'([^']*)' IDENTIFIED BY '((?:[^'\\]|\\.|'')*)'`)
	reAccount     = regexp.MustCompile(`'([^']*)'@'([^']*)'`)
)

// Collation is the collation a CREATE or ALTER DATABASE leaves: the named
// one, or, with no COLLATE clause, the character set's default, as MySQL
// 8.0 and later resolve it.
func Collation(charset, collation string) string {
	if collation != "" {
		return collation
	}
	if charset == "utf8mb4" {
		return "utf8mb4_0900_ai_ci"
	}
	return charset + "_general_ci"
}

// Account is one 'user'@'host', with the password of an auth clause.
type Account struct{ User, Host, Password string }

// ParseAccountAuthList splits a CREATE/ALTER USER account list. It errors
// on an element without an auth clause: the reconciler always renders one
// per account, and a statement that drifted from that must fail loudly.
func ParseAccountAuthList(list string) ([]Account, error) {
	matches := reAccountAuth.FindAllStringSubmatch(list, -1)
	if len(matches) == 0 || len(matches) != len(reAccount.FindAllString(list, -1)) {
		return nil, fmt.Errorf("fake mysql: account list %q is not 'user'@'host' IDENTIFIED BY '...' per account", list)
	}
	out := make([]Account, 0, len(matches))
	for _, m := range matches {
		out = append(out, Account{User: m[1], Host: m[2], Password: unescape(m[3])})
	}
	return out, nil
}

// ParseAccountList splits a bare 'user'@'host' list.
func ParseAccountList(list string) ([]Account, error) {
	matches := reAccount.FindAllStringSubmatch(list, -1)
	if len(matches) == 0 {
		return nil, fmt.Errorf("fake mysql: empty account list %q", list)
	}
	out := make([]Account, 0, len(matches))
	for _, m := range matches {
		out = append(out, Account{User: m[1], Host: m[2]})
	}
	return out, nil
}

// AllPrivileges is what ALL PRIVILEGES expands to on a schema: every
// database-level privilege except GRANT OPTION. Revoking a named privilege
// from an account that holds ALL must leave the rest, exactly as the real
// server does.
var AllPrivileges = []string{
	"SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER",
	"INDEX", "REFERENCES", "LOCK TABLES", "SHOW VIEW", "TRIGGER", "EVENT", "EXECUTE",
	"CREATE TEMPORARY TABLES", "CREATE VIEW", "CREATE ROUTINE", "ALTER ROUTINE",
}

// isACLStatement reports statements that take MySQL's ACL lock.
func isACLStatement(stmt string) bool {
	for _, prefix := range []string{"CREATE USER", "ALTER USER", "DROP USER", "GRANT ", "REVOKE ", "FLUSH PRIVILEGES"} {
		if strings.HasPrefix(stmt, prefix) {
			return true
		}
	}
	return false
}

// binlogged reports whether MySQL writes stmt to the binary log. SET
// GLOBAL is the only statement the reconciler sends that it does not.
func binlogged(stmt string) bool { return !strings.HasPrefix(stmt, "SET GLOBAL ") }

// readOnlyExempt reports statements super_read_only does not refuse.
func readOnlyExempt(stmt string) bool {
	return strings.HasPrefix(stmt, "SET GLOBAL ") || stmt == "FLUSH PRIVILEGES"
}

// errSuperReadOnly is MySQL's refusal of a write on a super_read_only
// server: ER_OPTION_PREVENTS_STATEMENT.
func errSuperReadOnly() error {
	return &mysqldriver.MySQLError{Number: 1290, SQLState: [5]byte{'H', 'Y', '0', '0', '0'},
		Message: "The MySQL server is running with the --super-read-only option so it cannot execute this statement"}
}

// checkGrantor: a grantor's partial restriction also limits the GRANTs and
// REVOKEs it can execute. The model otherwise assumes the admin has the
// required privileges.
func (s *Server) checkGrantor(grantor, stmt string) error {
	var match []string
	if match = reGrant.FindStringSubmatch(stmt); match == nil {
		match = reRevokePartial.FindStringSubmatch(stmt)
	}
	if match == nil {
		return nil
	}
	privileges := strings.Split(match[1], ", ")
	if match[1] == "ALL PRIVILEGES" {
		privileges = AllPrivileges
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.PartialRevokes {
		user, _ := splitAccountKey(grantor)
		for _, privilege := range privileges {
			if slices.Contains(s.Restrictions[match[2]][grantor], privilege) {
				return &mysqldriver.MySQLError{Number: 1044, Message: fmt.Sprintf("access denied for grantor %s on %s", user, match[2])}
			}
		}
	}
	return nil
}

// exec runs one client statement, from a session whose sql_mode is
// sqlMode, after the read-only check and the injected fault.
func (s *Server) exec(stmt, sqlMode string) error {
	s.Mu.Lock()
	readOnly := s.SuperReadOnly || s.ReadOnly
	fault := s.StatementFault
	refused := s.accountCreationRefusedLocked(stmt)
	s.Mu.Unlock()
	if readOnly && !readOnlyExempt(stmt) {
		return errSuperReadOnly()
	}
	if refused != nil {
		return refused
	}
	if fault != nil {
		if applied, err := fault(stmt); err != nil {
			if applied {
				if aerr := s.applyClientStatement(stmt, sqlMode); aerr != nil {
					return aerr
				}
			}
			return err
		}
	}
	return s.applyClientStatement(stmt, sqlMode)
}

// applyClientStatement records and applies a statement a client sent, and
// on success writes it to the binlog under this server's own GTID.
func (s *Server) applyClientStatement(stmt, sqlMode string) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.statementTotal++
	if s.retainStatements {
		s.statements = append(s.statements, stmt)
	}
	s.applyingSQLMode = sqlMode
	if err := s.applyLocked(stmt); err != nil {
		return err
	}
	if binlogged(stmt) {
		s.nextSeq++
		s.executed[s.Name] = s.nextSeq
		s.binlog = append(s.binlog, LogEntry{Origin: s.Name, Seq: s.nextSeq, Stmt: stmt, SQLMode: sqlMode})
		s.counters.mutations.Add(1)
	}
	return nil
}

// applyReplicated applies an entry a replica received, as the SQL thread
// does: no read-only refusal, no fault, no client counters.
func (s *Server) applyReplicated(e LogEntry) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if e.Seq <= s.executed[e.Origin] {
		return nil
	}
	s.applyingSQLMode = e.SQLMode
	if err := s.applyLocked(e.Stmt); err != nil {
		return fmt.Errorf("fake mysql: replica %s cannot apply %s:%d %q: %w", s.Name, e.Origin, e.Seq, e.Stmt, err)
	}
	s.executed[e.Origin] = e.Seq
	s.binlog = append(s.binlog, e)
	return nil
}

// applyLocked interprets one statement against the model.
func (s *Server) applyLocked(stmt string) error {
	switch {
	case stmt == "FLUSH PRIVILEGES":
		return nil

	case stmt == "SET GLOBAL partial_revokes = ON":
		s.PartialRevokes = true
		return nil

	case reCreateDatabase.MatchString(stmt):
		m := reCreateDatabase.FindStringSubmatch(stmt)
		if _, exists := s.Databases[m[1]]; !exists {
			s.Databases[m[1]] = m[2] + "/" + s.collationLocked(m[2], m[3])
		}
		return nil

	case reAlterDatabase.MatchString(stmt):
		m := reAlterDatabase.FindStringSubmatch(stmt)
		if _, exists := s.Databases[m[1]]; !exists {
			return fmt.Errorf("fake mysql: ALTER DATABASE on nonexistent database %q", m[1])
		}
		s.Databases[m[1]] = m[2] + "/" + s.collationLocked(m[2], m[3])
		return nil

	case reCreateUser.MatchString(stmt):
		m := reCreateUser.FindStringSubmatch(stmt)
		accounts, err := s.parseAccountAuthListLocked(m[1])
		if err != nil {
			return err
		}
		for _, a := range accounts {
			key := AccountKey(a.User, a.Host)
			if _, exists := s.users[key]; !exists {
				s.setUserLocked(key, a.Password)
			}
		}
		return nil

	case reAccountUnlock.MatchString(stmt):
		// ACCOUNT UNLOCK alone, or after IDENTIFIED BY in the same
		// statement (the credential encoding repair): MySQL applies both
		// or neither.
		m := reAccountUnlock.FindStringSubmatch(stmt)
		var accounts []Account
		var err error
		if strings.Contains(m[1], " IDENTIFIED BY ") {
			accounts, err = s.alterUserPasswordsLocked(m[1])
		} else {
			accounts, err = ParseAccountList(m[1])
		}
		if err != nil {
			return err
		}
		for _, a := range accounts {
			key := AccountKey(a.User, a.Host)
			if _, exists := s.users[key]; !exists {
				return fmt.Errorf("fake mysql: ALTER USER on nonexistent account %q", key)
			}
			s.metaLocked(key).unlocks++
		}
		return nil

	case reAlterUserWith.MatchString(stmt):
		m := reAlterUserWith.FindStringSubmatch(stmt)
		accounts, err := s.parseAccountAuthListLocked(m[1])
		if err != nil {
			return err
		}
		for _, a := range accounts {
			key := AccountKey(a.User, a.Host)
			if _, exists := s.users[key]; !exists {
				return fmt.Errorf("fake mysql: ALTER USER on nonexistent account %q", key)
			}
			s.setUserLocked(key, a.Password)
			s.ResourceLimits[key] = m[2] + "/" + m[3]
		}
		return nil

	case reAlterUser.MatchString(stmt):
		m := reAlterUser.FindStringSubmatch(stmt)
		_, err := s.alterUserPasswordsLocked(m[1])
		return err

	case reGrantGlobal.MatchString(stmt):
		// A global grant (the operator's role accounts): recorded as the
		// account's global privileges, additively.
		m := reGrantGlobal.FindStringSubmatch(stmt)
		accounts, err := ParseAccountList(m[2])
		if err != nil {
			return err
		}
		for _, a := range accounts {
			key := AccountKey(a.User, a.Host)
			if _, exists := s.users[key]; !exists {
				return fmt.Errorf("fake mysql: GRANT to nonexistent account %q", key)
			}
			for _, privilege := range strings.Split(m[1], ", ") {
				if !slices.Contains(s.GlobalPrivileges[key], privilege) {
					s.GlobalPrivileges[key] = append(s.GlobalPrivileges[key], privilege)
				}
			}
		}
		return nil

	case reGrant.MatchString(stmt):
		m := reGrant.FindStringSubmatch(stmt)
		privs, database := m[1], m[2]
		accounts, err := ParseAccountList(m[3])
		if err != nil {
			return err
		}
		// A grant row must match exactly one existing schema: with
		// partial_revokes OFF an unescaped `_` is a wildcard over others.
		if !s.isExactGrantRowLocked(database) && len(s.Restrictions[database]) == 0 {
			return fmt.Errorf("fake mysql: GRANT on %q, which is not the exact grant row of an existing database", database)
		}
		for _, a := range accounts {
			key := AccountKey(a.User, a.Host)
			if _, exists := s.users[key]; !exists {
				return fmt.Errorf("fake mysql: GRANT to nonexistent account %q", key)
			}
			// Real MySQL GRANT is additive: it unions the new privileges
			// with whatever the account already holds, so narrowing
			// requires an explicit REVOKE. Modelling GRANT as replacement
			// would let a narrowing test pass without the reconciler ever
			// revoking: the model must not be more forgiving than the
			// server.
			existing := slices.Clone(s.grants[database][key])
			requested := strings.Split(privs, ", ")
			if privs == "ALL PRIVILEGES" && len(s.Restrictions[database][key]) == 0 {
				s.setGrantLocked(database, key, []string{"ALL PRIVILEGES"})
				continue
			}
			if privs == "ALL PRIVILEGES" {
				requested = AllPrivileges
			}
			for _, privilege := range requested {
				if s.PartialRevokes && slices.Contains(s.Restrictions[database][key], privilege) {
					s.Restrictions[database][key] = slices.DeleteFunc(s.Restrictions[database][key], func(p string) bool { return p == privilege })
					continue
				}
				if !slices.Contains(existing, privilege) {
					existing = append(existing, privilege)
				}
			}
			if slices.Contains(existing, "ALL PRIVILEGES") {
				existing = []string{"ALL PRIVILEGES"}
			}
			if len(existing) > 0 {
				s.setGrantLocked(database, key, existing)
			}
		}
		return nil

	case reRevokePartial.MatchString(stmt):
		m := reRevokePartial.FindStringSubmatch(stmt)
		privs, database, ignoreUnknown := m[1], m[2], m[4] != ""
		accounts, err := ParseAccountList(m[3])
		if err != nil {
			return err
		}
		requested := strings.Split(privs, ", ")
		if privs == "ALL PRIVILEGES" {
			requested = AllPrivileges
		}
		for _, a := range accounts {
			key := AccountKey(a.User, a.Host)
			if _, exists := s.users[key]; !exists {
				if !ignoreUnknown {
					return fmt.Errorf("fake mysql: REVOKE from nonexistent account %q without IGNORE UNKNOWN USER", key)
				}
				continue
			}
			current := slices.Clone(s.grants[database][key])
			if slices.Contains(current, "ALL PRIVILEGES") {
				current = slices.Clone(AllPrivileges)
			}
			for _, privilege := range requested {
				if s.PartialRevokes && slices.Contains(s.GlobalPrivileges[key], privilege) && !slices.Contains(current, privilege) {
					if s.Restrictions[database] == nil {
						s.Restrictions[database] = map[string][]string{}
					}
					if !slices.Contains(s.Restrictions[database][key], privilege) {
						s.Restrictions[database][key] = append(s.Restrictions[database][key], privilege)
					}
				}
				current = slices.DeleteFunc(current, func(p string) bool { return p == privilege })
			}
			if len(current) == 0 {
				s.deleteGrantLocked(database, key)
			} else {
				s.setGrantLocked(database, key, current)
			}
		}
		return nil

	case reDropDatabase.MatchString(stmt):
		m := reDropDatabase.FindStringSubmatch(stmt)
		delete(s.Databases, m[1])
		return nil

	case reDropUser.MatchString(stmt):
		m := reDropUser.FindStringSubmatch(stmt)
		accounts, err := ParseAccountList(m[1])
		if err != nil {
			return err
		}
		for _, a := range accounts {
			s.dropAccountLocked(AccountKey(a.User, a.Host))
		}
		return nil
	}

	return fmt.Errorf("fake mysql: unmodelled statement %q", stmt)
}

// isExactGrantRowLocked reports whether row is the exact grant-row spelling
// of an existing schema. Schema names cannot contain a backslash, so the
// row's schema is recovered by unescaping `\_` and checked by lookup
// rather than by scanning every schema.
func (s *Server) isExactGrantRowLocked(row string) bool {
	name := strings.ReplaceAll(row, `\_`, "_")
	if _, ok := s.Databases[name]; !ok {
		return false
	}
	return s.grantRowKeyLocked(name) == row
}

func (s *Server) dropAccountLocked(key string) {
	s.deleteUserLocked(key)
	delete(s.ResourceLimits, key)
	delete(s.GlobalPrivileges, key)
	for _, accounts := range s.GrantOptions {
		delete(accounts, key)
	}
	for _, accounts := range s.Restrictions {
		delete(accounts, key)
	}
	for row := range s.grantRowsByAccount[key] {
		s.deleteGrantLocked(row, key)
	}
}

// restrictionsJSONLocked renders an account's User_attributes.Restrictions.
func (s *Server) restrictionsJSONLocked(key string) ([]byte, error) {
	var databases []string
	for database := range s.Restrictions {
		databases = append(databases, database)
	}
	slices.Sort(databases)
	var restrictions []map[string]any
	for _, database := range databases {
		if privileges := s.Restrictions[database][key]; len(privileges) > 0 {
			restrictions = append(restrictions, map[string]any{"Database": database, "Privileges": privileges})
		}
	}
	return json.Marshal(restrictions)
}

// parseAccountAuthListLocked is ParseAccountAuthList under the sql_mode of
// the session that ran the statement: with NO_BACKSLASH_ESCAPES a backslash
// in a password literal is stored as written, so doubled backslashes stay
// doubled.
func (s *Server) parseAccountAuthListLocked(list string) ([]Account, error) {
	accounts, err := ParseAccountAuthList(list)
	if err != nil || !sqlModeHas(s.applyingSQLMode, "NO_BACKSLASH_ESCAPES") {
		return accounts, err
	}
	raw := reAccountAuth.FindAllStringSubmatch(list, -1)
	for i := range accounts {
		accounts[i].Password = strings.ReplaceAll(raw[i][3], "''", "'")
	}
	return accounts, nil
}

// unescape reverses the reconciler's escapeSingleQuotes so the model
// stores the real password and can authenticate against it.
func unescape(s string) string {
	s = strings.ReplaceAll(s, "''", "'")
	return strings.ReplaceAll(s, `\\`, `\`)
}

// alterUserPasswordsLocked applies the `'user'@'host' IDENTIFIED BY '...'
// [RETAIN CURRENT PASSWORD]` part of an ALTER USER statement and returns its
// accounts. RETAIN CURRENT PASSWORD keeps the replaced password as the
// account's secondary one; without it a secondary password the account
// already has is left as it is. Every account must exist; none is changed
// otherwise.
func (s *Server) alterUserPasswordsLocked(list string) ([]Account, error) {
	list, retain := strings.CutSuffix(list, " RETAIN CURRENT PASSWORD")
	accounts, err := s.parseAccountAuthListLocked(list)
	if err != nil {
		return nil, err
	}
	for _, a := range accounts {
		if key := AccountKey(a.User, a.Host); !s.hasUserLocked(key) {
			return nil, fmt.Errorf("fake mysql: ALTER USER on nonexistent account %q", key)
		}
	}
	out := make([]Account, 0, len(accounts))
	for _, a := range accounts {
		key := AccountKey(a.User, a.Host)
		if retain {
			s.setSecondaryPasswordLocked(key, s.users[key])
		}
		s.setUserLocked(key, a.Password)
		out = append(out, Account{User: a.User, Host: a.Host})
	}
	return out, nil
}

func (s *Server) hasUserLocked(key string) bool {
	_, ok := s.users[key]
	return ok
}
