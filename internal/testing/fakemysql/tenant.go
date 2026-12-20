package fakemysql

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Tenant is the MySQL state one MysqlDatabase promises, written down
// independently of the reconciler: the contract its docs state, not the
// statements it happens to render. AssertTenant checks a server against
// it and SeedTenant writes it directly.
type Tenant struct {
	// Database is spec.databaseName.
	Database string
	// CharacterSet and Collation are the schema defaults; an empty
	// Collation means the character set's default.
	CharacterSet string
	Collation    string
	// Owner is the owner principal (spec.owner and its Secret).
	Owner Principal
	// Users are the spec.users[] principals.
	Users []Principal
	// Grants are the spec.grants[] entries: privileges on this database
	// for existing principals at host '%'.
	Grants []Grant
}

// Principal is one account set the tenant manages: a username with one
// account per host, all sharing a password.
type Principal struct {
	Username string
	Password string
	// Hosts defaults to ["%"].
	Hosts []string
	// Privileges on the tenant's schema; "ALL PRIVILEGES" may stand
	// alone.
	Privileges []string
	// Limits, when set, are the account resource limits every host's
	// account must carry. nil asserts nothing about limits.
	Limits *Limits
}

// Limits are MAX_USER_CONNECTIONS and MAX_QUERIES_PER_HOUR.
type Limits struct {
	MaxUserConnections int32
	MaxQueriesPerHour  int32
}

func (l Limits) String() string {
	return fmt.Sprintf("%d/%d", l.MaxUserConnections, l.MaxQueriesPerHour)
}

// Grant is one spec.grants[] entry.
type Grant struct {
	Username   string
	Privileges []string
}

// EffectiveHosts returns p.Hosts or the default ["%"].
func (p Principal) EffectiveHosts() []string {
	if len(p.Hosts) == 0 {
		return []string{"%"}
	}
	return p.Hosts
}

// privilegeSet normalises a privilege list for comparison: ALL PRIVILEGES
// expands, and order and duplicates do not matter.
func privilegeSet(privs []string) []string {
	if slices.Contains(privs, "ALL PRIVILEGES") {
		privs = AllPrivileges
	}
	out := slices.Clone(privs)
	slices.Sort(out)
	return slices.Compact(out)
}

// SeedTenant writes the state an apply of desired would leave, directly:
// no statement, no binlog entry, no counter moves. It is how a benchmark
// loads thousands of tenants without measuring their creation.
func (s *Server) SeedTenant(desired Tenant) error {
	if desired.Database == "" || desired.Owner.Username == "" {
		return errors.New("fakemysql: a tenant needs a database and an owner")
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.Databases[desired.Database] = desired.CharacterSet + "/" + Collation(desired.CharacterSet, desired.Collation)
	row := s.grantRowKeyLocked(desired.Database)
	for _, p := range append([]Principal{desired.Owner}, desired.Users...) {
		for _, host := range p.EffectiveHosts() {
			key := AccountKey(p.Username, host)
			s.setUserLocked(key, p.Password)
			if p.Limits != nil {
				s.ResourceLimits[key] = p.Limits.String()
			}
			s.setGrantLocked(row, key, seededPrivileges(p.Privileges))
		}
	}
	for _, g := range desired.Grants {
		key := AccountKey(g.Username, "%")
		if _, ok := s.users[key]; !ok {
			return fmt.Errorf("fakemysql: grants[] user %q does not exist on '%%'", g.Username)
		}
		s.setGrantLocked(row, key, seededPrivileges(g.Privileges))
	}
	return nil
}

func seededPrivileges(privs []string) []string {
	if slices.Contains(privs, "ALL PRIVILEGES") {
		return []string{"ALL PRIVILEGES"}
	}
	return slices.Clone(privs)
}

// AssertTenant checks that the server holds everything desired promises:
// the schema with its defaults; for the owner and every users[] principal,
// an account on exactly the declared hosts with the declared password,
// exactly the declared privileges on the schema, and the declared limits;
// and for every grants[] entry exactly the declared privileges at '%'. It
// returns every mismatch, or nil.
func (s *Server) AssertTenant(desired Tenant) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: "+format, append([]any{desired.Database}, args...)...))
	}
	wantSchema := desired.CharacterSet + "/" + Collation(desired.CharacterSet, desired.Collation)
	if got, ok := s.Databases[desired.Database]; !ok {
		fail("schema missing")
	} else if got != wantSchema {
		fail("schema defaults %q, want %q", got, wantSchema)
	}
	row := s.grantRowKeyLocked(desired.Database)
	checkPrivileges := func(key string, want []string) {
		got, ok := s.grants[row][key]
		if !ok {
			fail("%s has no privileges on the schema, want %v", key, want)
			return
		}
		if !slices.Equal(privilegeSet(got), privilegeSet(want)) {
			fail("%s privileges %v, want %v", key, got, want)
		}
	}
	for _, p := range append([]Principal{desired.Owner}, desired.Users...) {
		hosts := p.EffectiveHosts()
		for host := range s.accountsByUser[p.Username] {
			if !slices.Contains(hosts, host) {
				fail("account %s@%s exists on an undeclared host", p.Username, host)
			}
		}
		for _, host := range hosts {
			key := AccountKey(p.Username, host)
			pw, ok := s.users[key]
			switch {
			case !ok:
				fail("account %s missing", key)
				continue
			case pw != p.Password:
				fail("account %s has a stale password", key)
			}
			if p.Limits != nil {
				if got := s.ResourceLimits[key]; got != p.Limits.String() {
					fail("account %s limits %q, want %q", key, got, p.Limits.String())
				}
			}
			checkPrivileges(key, p.Privileges)
		}
	}
	for _, g := range desired.Grants {
		checkPrivileges(AccountKey(g.Username, "%"), g.Privileges)
	}
	return errors.Join(errs...)
}

// SemanticDigest digests the server's semantic ACL and data-dictionary
// state: schemas and their defaults, accounts with the identity of their
// password, resource limits, global privileges, partial-revoke
// restrictions, grant options and privilege rows, and partial_revokes.
// Order, privilege spelling order and server identity (server_uuid,
// read-only state) do not contribute. Two servers with the same digest
// answer every modelled read the same way.
func (s *Server) SemanticDigest() string {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	var lines []string
	add := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	for name, spec := range s.Databases {
		add("schema %s %s", name, spec)
	}
	for key, pw := range s.users {
		sum := sha256.Sum256([]byte(pw))
		add("account %s %s", key, hex.EncodeToString(sum[:8]))
	}
	for key, limits := range s.ResourceLimits {
		add("limits %s %s", key, limits)
	}
	for key, privs := range s.GlobalPrivileges {
		if len(privs) > 0 {
			add("global %s %s", key, strings.Join(privilegeSet(privs), ","))
		}
	}
	for database, accounts := range s.Restrictions {
		for key, privs := range accounts {
			if len(privs) > 0 {
				add("restriction %s %s %s", database, key, strings.Join(privilegeSet(privs), ","))
			}
		}
	}
	for row, accounts := range s.GrantOptions {
		for key, on := range accounts {
			if on {
				add("grantoption %s %s", row, key)
			}
		}
	}
	for row, accounts := range s.grants {
		for key, privs := range accounts {
			add("grant %s %s %s", row, key, strings.Join(privilegeSet(privs), ","))
		}
	}
	add("partial_revokes %t", s.PartialRevokes)
	slices.Sort(lines)
	sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return hex.EncodeToString(sum[:])
}
