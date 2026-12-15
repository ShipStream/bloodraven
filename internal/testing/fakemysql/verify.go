package fakemysql

import (
	"crypto/sha256"
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// The read surfaces of the tenant verification snapshot (plan 4.3): the
// account columns a verifier checks (plugin, authentication_string,
// password expiry and age, limits, restrictions), the server variables it
// binds to and SCHEMA_PRIVILEGES and SCHEMATA in bulk. The statement texts
// are the controller's, repeated here because the controller's tests import
// this package; a drift between them fails those tests loudly, since an
// unrecognised query is an error.

const (
	snapshotServerQuery = "SELECT @@server_uuid, @@GLOBAL.super_read_only, @@GLOBAL.read_only, @@GLOBAL.partial_revokes, " +
		"@@GLOBAL.lower_case_table_names, @@GLOBAL.default_collation_for_utf8mb4, " +
		"@@GLOBAL.default_password_lifetime, UNIX_TIMESTAMP()"
	snapshotCharsetsQuery         = "SELECT CHARACTER_SET_NAME, DEFAULT_COLLATE_NAME FROM information_schema.CHARACTER_SETS"
	snapshotSchemataQuery         = "SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA"
	snapshotManagedAccountsPrefix = "SELECT User, Host, plugin, authentication_string, password_expired, " +
		"password_lifetime, UNIX_TIMESTAMP(password_last_changed), " +
		"max_user_connections, max_questions, " +
		"COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()) " +
		"FROM mysql.user WHERE User IN ("
	snapshotGrantedAccountsPrefix = "SELECT User, Host, " +
		"COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()) " +
		"FROM mysql.user WHERE User IN ("
	snapshotPrivilegesQuery = "SELECT GRANTEE, TABLE_SCHEMA, PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES LIMIT ?"

	// DefaultHashRounds is caching_sha2_password_digest_rounds on MySQL
	// 9.7: authentication strings are $A$00A$...
	DefaultHashRounds = 10000
	// DefaultSQLMode is MySQL 9.7's default sql_mode.
	DefaultSQLMode = "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION"
	// DefaultPlugin is the plugin CREATE USER gives an account.
	DefaultPlugin = "caching_sha2_password"
)

// accountMeta is the mysql.user state of one account besides its
// password: what IDENTIFIED BY sets (a new salted hash, the change time,
// an unexpired password) and what tests set directly.
type accountMeta struct {
	plugin   string
	expired  bool
	lifetime *int64
	changed  time.Time
	saltGen  uint64
	// failedLoginTracking models FAILED_LOGIN_ATTEMPTS on an account that
	// is not locked by an administrator; unlocks counts ACCOUNT UNLOCK.
	failedLoginTracking bool
	unlocks             int
	// override replaces the computed authentication_string (a malformed or
	// foreign hash); IDENTIFIED BY clears it.
	override []byte
	// auth is the computed hash of authFor at rounds, cached.
	auth    []byte
	authFor string
	rounds  int
}

func (s *Server) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *Server) metaLocked(key string) *accountMeta {
	if s.accountMeta == nil {
		s.accountMeta = map[string]*accountMeta{}
	}
	m := s.accountMeta[key]
	if m == nil {
		m = &accountMeta{plugin: DefaultPlugin}
		s.accountMeta[key] = m
	}
	return m
}

// passwordSetLocked records what IDENTIFIED BY does besides storing the
// password: a fresh salt, the change time, an unexpired password.
func (s *Server) passwordSetLocked(key string) {
	m := s.metaLocked(key)
	s.saltCounter++
	m.saltGen = s.saltCounter
	m.changed = s.now()
	m.expired = false
	m.override = nil
	m.auth = nil
}

func (s *Server) hashRoundsLocked() int {
	if s.HashRounds > 0 {
		return s.HashRounds
	}
	return DefaultHashRounds
}

// saltFor derives a 20-byte caching_sha2_password salt: 7-bit, no NUL and
// no '$', as MySQL generates them.
func (s *Server) saltFor(key string, gen uint64) []byte {
	var seed [8]byte
	binary.BigEndian.PutUint64(seed[:], gen)
	sum := sha256.Sum256(append([]byte(s.Name+"/"+key+"/"), seed[:]...))
	salt := make([]byte, cachingsha2.SaltLength)
	for i := range salt {
		b := 0x21 + sum[i]%94
		if b == '$' {
			b = '%'
		}
		salt[i] = b
	}
	return salt
}

// pendingHash is one authentication_string to compute outside Mu.
type pendingHash struct {
	key, password string
	salt          []byte
	rounds        int
	gen           uint64
}

// hashesNeededLocked lists the accounts of usernames whose
// authentication_string is not computed for their current password.
func (s *Server) hashesNeededLocked(usernames []string) []pendingHash {
	var out []pendingHash
	rounds := s.hashRoundsLocked()
	for _, u := range usernames {
		for host := range s.accountsByUser[u] {
			key := AccountKey(u, host)
			m := s.metaLocked(key)
			password := s.users[key]
			if m.override != nil || (m.auth != nil && m.authFor == password && m.rounds == rounds) {
				continue
			}
			out = append(out, pendingHash{key: key, password: password, salt: s.saltFor(key, m.saltGen), rounds: rounds, gen: m.saltGen})
		}
	}
	return out
}

// computeHashes fills the authentication strings of a managed-accounts
// query before it is answered. SHA-256-crypt runs outside Mu, as the real
// server's runs at ALTER USER time, not while other sessions wait.
func (c *conn) computeHashes(query string, args []driver.NamedValue) {
	if !strings.HasPrefix(query, snapshotManagedAccountsPrefix) {
		return
	}
	s := c.server
	usernames := make([]string, 0, len(args))
	for _, a := range args {
		if u, ok := a.Value.(string); ok {
			usernames = append(usernames, u)
		}
	}
	s.Mu.Lock()
	todo := s.hashesNeededLocked(usernames)
	s.Mu.Unlock()
	if len(todo) == 0 {
		return
	}
	hashes := make([][]byte, len(todo))
	for i, h := range todo {
		hashes[i] = cachingsha2.Hash(h.password, h.salt, h.rounds)
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	for i, h := range todo {
		m := s.metaLocked(h.key)
		if m.saltGen == h.gen && s.users[h.key] == h.password {
			m.auth, m.authFor, m.rounds = hashes[i], h.password, h.rounds
		}
	}
}

func (s *Server) authStringLocked(key string) []byte {
	m := s.metaLocked(key)
	if m.override != nil {
		return slices.Clone(m.override)
	}
	if m.auth == nil || m.authFor != s.users[key] || m.rounds != s.hashRoundsLocked() {
		// Not precomputed (a direct read): compute under the lock.
		m.auth = cachingsha2.Hash(s.users[key], s.saltFor(key, m.saltGen), s.hashRoundsLocked())
		m.authFor, m.rounds = s.users[key], s.hashRoundsLocked()
	}
	return slices.Clone(m.auth)
}

// globalSQLModeLocked is @@GLOBAL.sql_mode, the mode every session starts
// with.
func (s *Server) globalSQLModeLocked() string {
	if s.GlobalSQLMode != "" {
		return s.GlobalSQLMode
	}
	return DefaultSQLMode
}

// sqlModeHas reports whether the sql_mode list mode contains flag.
func sqlModeHas(mode, flag string) bool {
	for _, m := range strings.Split(mode, ",") {
		if strings.EqualFold(strings.TrimSpace(m), flag) {
			return true
		}
	}
	return false
}

// collationLocked is Collation with the server's
// @@default_collation_for_utf8mb4.
func (s *Server) collationLocked(charset, collation string) string {
	if collation == "" && charset == "utf8mb4" && s.DefaultCollationForUTF8MB4 != "" {
		return s.DefaultCollationForUTF8MB4
	}
	return Collation(charset, collation)
}

// answerSnapshotLocked answers the snapshot's queries; ok is false for any
// other query.
func (c *conn) answerSnapshotLocked(query string, args []driver.NamedValue) (*valueRows, bool, error) {
	s := c.server
	boolean := func(b bool) int64 {
		if b {
			return 1
		}
		return 0
	}
	usernames := func() []string {
		out := make([]string, 0, len(args))
		for _, a := range args {
			u, _ := a.Value.(string)
			out = append(out, u)
		}
		return out
	}
	accountsOf := func(names []string) []string {
		var keys []string
		for _, u := range names {
			for host := range s.accountsByUser[u] {
				keys = append(keys, AccountKey(u, host))
			}
		}
		slices.Sort(keys)
		return keys
	}
	switch {
	case query == snapshotServerQuery:
		return &valueRows{
			columns: []string{"uuid", "sro", "ro", "pr", "lcn", "coll", "life", "now"},
			values: [][]driver.Value{{s.ServerUUID, boolean(s.SuperReadOnly), boolean(s.ReadOnly || s.SuperReadOnly),
				boolean(s.PartialRevokes), s.LowerCaseTableNames, s.DefaultCollationForUTF8MB4,
				s.DefaultPasswordLifetime, s.now().Unix()}},
		}, true, nil
	case query == snapshotCharsetsQuery:
		rows := &valueRows{columns: []string{"CHARACTER_SET_NAME", "DEFAULT_COLLATE_NAME"}}
		for _, cs := range []string{"ascii", "binary", "latin1", "utf8mb3", "utf8mb4"} {
			rows.values = append(rows.values, []driver.Value{cs, Collation(cs, "")})
		}
		return rows, true, nil
	case query == snapshotSchemataQuery:
		rows := &valueRows{columns: []string{"SCHEMA_NAME", "DEFAULT_CHARACTER_SET_NAME", "DEFAULT_COLLATION_NAME"}}
		for _, name := range slices.Sorted(maps.Keys(s.Databases)) {
			cs, coll, _ := strings.Cut(s.Databases[name], "/")
			rows.values = append(rows.values, []driver.Value{name, cs, coll})
		}
		return rows, true, nil
	case strings.HasPrefix(query, snapshotManagedAccountsPrefix):
		rows := &valueRows{columns: []string{"User", "Host", "plugin", "authentication_string", "password_expired",
			"password_lifetime", "password_last_changed", "max_user_connections", "max_questions", "Restrictions"}}
		for _, key := range accountsOf(usernames()) {
			user, host := splitAccountKey(key)
			m := s.metaLocked(key)
			restrictions, err := s.restrictionsJSONLocked(key)
			if err != nil {
				return nil, true, err
			}
			expired := "N"
			if m.expired {
				expired = "Y"
			}
			var lifetime driver.Value
			if m.lifetime != nil {
				lifetime = *m.lifetime
			}
			var changed driver.Value
			if !m.changed.IsZero() {
				changed = m.changed.Unix()
			}
			conns, queries := limitsOf(s.ResourceLimits[key])
			rows.values = append(rows.values, []driver.Value{user, host, m.plugin, s.authStringLocked(key), expired,
				lifetime, changed, conns, queries, restrictions})
		}
		return rows, true, nil
	case strings.HasPrefix(query, snapshotGrantedAccountsPrefix):
		rows := &valueRows{columns: []string{"User", "Host", "Restrictions"}}
		for _, key := range accountsOf(usernames()) {
			user, host := splitAccountKey(key)
			restrictions, err := s.restrictionsJSONLocked(key)
			if err != nil {
				return nil, true, err
			}
			rows.values = append(rows.values, []driver.Value{user, host, restrictions})
		}
		return rows, true, nil
	case query == snapshotPrivilegesQuery:
		rows := &valueRows{columns: []string{"GRANTEE", "TABLE_SCHEMA", "PRIVILEGE_TYPE"}}
		for _, row := range slices.Sorted(maps.Keys(s.grants)) {
			for _, key := range slices.Sorted(maps.Keys(s.grants[row])) {
				user, host := splitAccountKey(key)
				grantee := "'" + user + "'@'" + host + "'"
				privs := s.grants[row][key]
				if slices.Contains(privs, "ALL PRIVILEGES") {
					privs = AllPrivileges
				}
				for _, p := range privs {
					rows.values = append(rows.values, []driver.Value{grantee, row, p})
				}
			}
		}
		for row, accounts := range s.GrantOptions {
			for key, on := range accounts {
				if on && len(s.grants[row][key]) == 0 {
					user, host := splitAccountKey(key)
					rows.values = append(rows.values, []driver.Value{"'" + user + "'@'" + host + "'", row, "USAGE"})
				}
			}
		}
		if len(args) != 1 {
			return nil, true, fmt.Errorf("fakemysql: %q takes one LIMIT argument, got %d", query, len(args))
		}
		limit, err := limitArg(args[0].Value)
		if err != nil {
			return nil, true, err
		}
		if int64(len(rows.values)) > limit {
			rows.values = rows.values[:limit]
		}
		return rows, true, nil
	}
	return nil, false, nil
}

func limitsOf(v string) (int64, int64) {
	a, b, ok := strings.Cut(v, "/")
	if !ok {
		return 0, 0
	}
	conns, _ := strconv.ParseInt(a, 10, 64)
	queries, _ := strconv.ParseInt(b, 10, 64)
	return conns, queries
}

// ---------------------------------------------------------------------------
// Test knobs for the account columns
// ---------------------------------------------------------------------------

func (s *Server) withAccount(username, host string, f func(*accountMeta)) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	key := AccountKey(username, host)
	if _, ok := s.users[key]; !ok {
		return fmt.Errorf("fakemysql: no account %s", key)
	}
	f(s.metaLocked(key))
	return nil
}

// SetPlugin sets an account's authentication plugin (ALTER USER without
// IDENTIFIED WITH keeps it).
func (s *Server) SetPlugin(username, host, plugin string) error {
	return s.withAccount(username, host, func(m *accountMeta) { m.plugin = plugin })
}

// SetFailedLoginTracking models FAILED_LOGIN_ATTEMPTS on an account that
// is not locked by an administrator.
func (s *Server) SetFailedLoginTracking(username, host string, on bool) error {
	return s.withAccount(username, host, func(m *accountMeta) { m.failedLoginTracking = on })
}

// AccountUnlocks is the number of ALTER USER ... ACCOUNT UNLOCK statements
// the account received.
func (s *Server) AccountUnlocks(username, host string) int {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if m := s.accountMeta[AccountKey(username, host)]; m != nil {
		return m.unlocks
	}
	return 0
}

// ExpirePassword marks an account's password expired, as ALTER USER ...
// PASSWORD EXPIRE does; IDENTIFIED BY clears it.
func (s *Server) ExpirePassword(username, host string) error {
	return s.withAccount(username, host, func(m *accountMeta) { m.expired = true })
}

// SetPasswordLifetime sets mysql.user.password_lifetime; nil is NULL (the
// account follows @@default_password_lifetime).
func (s *Server) SetPasswordLifetime(username, host string, days *int64) error {
	return s.withAccount(username, host, func(m *accountMeta) { m.lifetime = days })
}

// SetPasswordLastChanged sets mysql.user.password_last_changed; the zero
// time is NULL.
func (s *Server) SetPasswordLastChanged(username, host string, t time.Time) error {
	return s.withAccount(username, host, func(m *accountMeta) { m.changed = t })
}

// SetAuthString replaces an account's authentication_string with raw bytes
// until the next IDENTIFIED BY.
func (s *Server) SetAuthString(username, host string, auth []byte) error {
	return s.withAccount(username, host, func(m *accountMeta) { m.override = slices.Clone(auth) })
}

// AuthString returns an account's authentication_string.
func (s *Server) AuthString(username, host string) ([]byte, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	key := AccountKey(username, host)
	if _, ok := s.users[key]; !ok {
		return nil, false
	}
	return s.authStringLocked(key), true
}

// SetPasswordWithoutStatement changes an account's stored password with no
// statement and no binlog entry, as an out-of-band change or a lost
// replication event leaves it.
func (s *Server) SetPasswordWithoutStatement(username, host, password string) error {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	key := AccountKey(username, host)
	if _, ok := s.users[key]; !ok {
		return fmt.Errorf("fakemysql: no account %s", key)
	}
	s.setUserLocked(key, password)
	return nil
}

// PasswordChanged returns mysql.user.password_last_changed of an account.
func (s *Server) PasswordChanged(username, host string) (time.Time, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	key := AccountKey(username, host)
	if _, ok := s.users[key]; !ok {
		return time.Time{}, false
	}
	return s.metaLocked(key).changed, true
}

// PrecomputeAuthStrings computes every account's authentication_string
// now, as the real server did when each password was set, so a later
// snapshot read does not pay for hashes a seeded server would already
// hold. The benchmark calls it while seeding, outside the measured window.
func (s *Server) PrecomputeAuthStrings() {
	s.Mu.Lock()
	users := make([]string, 0, len(s.accountsByUser))
	for u := range s.accountsByUser {
		users = append(users, u)
	}
	todo := s.hashesNeededLocked(users)
	s.Mu.Unlock()
	hashes := make([][]byte, len(todo))
	var wg sync.WaitGroup
	next := make(chan int)
	for range runtime.GOMAXPROCS(0) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				hashes[i] = cachingsha2.Hash(todo[i].password, todo[i].salt, todo[i].rounds)
			}
		}()
	}
	for i := range todo {
		next <- i
	}
	close(next)
	wg.Wait()
	s.Mu.Lock()
	defer s.Mu.Unlock()
	for i, h := range todo {
		m := s.metaLocked(h.key)
		if m.saltGen == h.gen && s.users[h.key] == h.password {
			m.auth, m.authFor, m.rounds = hashes[i], h.password, h.rounds
		}
	}
}

// limitArg reads a LIMIT placeholder's value as MySQL does: a non-negative
// integer.
func limitArg(v driver.Value) (int64, error) {
	var n int64
	switch x := v.(type) {
	case int64:
		n = x
	case int:
		n = int64(x)
	default:
		return 0, fmt.Errorf("fakemysql: LIMIT argument %v (%T) is not an integer", v, v)
	}
	if n < 0 {
		return 0, fmt.Errorf("fakemysql: negative LIMIT %d", n)
	}
	return n, nil
}
