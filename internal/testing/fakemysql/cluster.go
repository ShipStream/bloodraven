package fakemysql

import (
	"database/sql"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
)

// Cluster routes dial addresses to servers and replicates between them.
//
// In single-server mode (NewServer(...).Dialer(), or SetDefault) every
// address reaches the same server, which is what the component tests
// assume. A benchmark routes each site's Service address to its own server
// with Route and models a failover with Replicate and Promote.
type Cluster struct {
	mu         sync.Mutex
	servers    map[string]*Server
	routes     map[string]*Server
	def        *Server
	clientHost string
}

// NewCluster returns a cluster with no servers.
func NewCluster() *Cluster {
	return &Cluster{servers: map[string]*Server{}, routes: map[string]*Server{}, clientHost: DefaultClientHost}
}

// AddServer creates a server named name in the cluster.
func (c *Cluster) AddServer(name string) *Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, dup := c.servers[name]; dup {
		panic(fmt.Sprintf("fakemysql: duplicate server %q", name))
	}
	s := NewServer(name)
	c.servers[name] = s
	return s
}

// Server returns the server named name, or nil.
func (c *Cluster) Server(name string) *Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.servers[name]
}

// Route sends connections for addr ("host:port") to s.
func (c *Cluster) Route(addr string, s *Server) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.adoptLocked(s)
	c.routes[addr] = s
}

// SetDefault sends every address without a Route to s.
func (c *Cluster) SetDefault(s *Server) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.adoptLocked(s)
	c.def = s
}

// SetClientHost sets the address connections appear to come from.
func (c *Cluster) SetClientHost(host string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clientHost = host
}

func (c *Cluster) adoptLocked(s *Server) {
	if existing, ok := c.servers[s.Name]; ok && existing != s {
		panic(fmt.Sprintf("fakemysql: another server is already named %q", s.Name))
	}
	c.servers[s.Name] = s
}

func (c *Cluster) route(addr string) *Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.routes[addr]; ok {
		return s
	}
	return c.def
}

// Dialer returns an openMySQLFunc-shaped dialer into the cluster. Like the
// production dialer it opens a pool of at most two connections and pings
// it, so a bad address or credential fails at dial time. The type is left
// unnamed so it assigns to the reconciler's OpenDB field.
//
// sessionInit runs on every session the dialer opens, before its first
// statement, as the production dialer's DSN parameters do (the controller's
// AdminSessionInitStatements). Without it a session keeps the server's
// global sql_mode, as an unpinned session would.
func (c *Cluster) Dialer(sessionInit ...string) func(user, password, addr, tlsConfigName string) (*sql.DB, error) {
	sessionInit = slices.Clone(sessionInit)
	return func(user, password, addr, _ string) (*sql.DB, error) {
		c.mu.Lock()
		clientHost := c.clientHost
		c.mu.Unlock()
		db := sql.OpenDB(&connector{cluster: c, user: user, password: password, addr: addr, clientHost: clientHost,
			sessionInit: sessionInit})
		db.SetMaxOpenConns(2)
		if err := db.Ping(); err != nil {
			_ = db.Close()
			return nil, err
		}
		return db, nil
	}
}

// Dialer returns a single-server dialer: every address reaches s.
// sessionInit is Cluster.Dialer's.
func (s *Server) Dialer(sessionInit ...string) func(user, password, addr, tlsConfigName string) (*sql.DB, error) {
	c := NewCluster()
	c.SetDefault(s)
	return c.Dialer(sessionInit...)
}

// ---------------------------------------------------------------------------
// Replication
// ---------------------------------------------------------------------------

// LogLen is the length of the server's binlog.
func (s *Server) LogLen() int {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return len(s.binlog)
}

// Log returns a copy of the server's binlog.
func (s *Server) Log() []LogEntry {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	out := make([]LogEntry, len(s.binlog))
	copy(out, s.binlog)
	return out
}

func (c *Cluster) pair(from, to string) (*Server, *Server, error) {
	src, dst := c.Server(from), c.Server(to)
	if src == nil || dst == nil {
		return nil, nil, fmt.Errorf("fakemysql: unknown server in %q -> %q", from, to)
	}
	if src == dst {
		return nil, nil, fmt.Errorf("fakemysql: cannot replicate %q to itself", from)
	}
	return src, dst, nil
}

// Replicate applies the first upTo entries of from's binlog to to, skipping
// entries to has already executed (GTID auto-positioning). upTo < 0 means
// the whole log.
func (c *Cluster) Replicate(from, to string, upTo int) error {
	src, dst, err := c.pair(from, to)
	if err != nil {
		return err
	}
	entries := src.Log()
	if upTo < 0 || upTo > len(entries) {
		upTo = len(entries)
	}
	for _, e := range entries[:upTo] {
		if err := dst.applyReplicated(e); err != nil {
			return err
		}
	}
	return nil
}

// Promote models the replication state of a promotion from from to to:
// to receives from's binlog except its last lagStatements entries, which
// are returned as lost (the entries to had not received when the source
// went away). It does not change either server's read-only state; the
// caller models the promotion window with SetSuperReadOnly.
func (c *Cluster) Promote(from, to string, lagStatements int) ([]LogEntry, error) {
	src, dst, err := c.pair(from, to)
	if err != nil {
		return nil, err
	}
	entries := src.Log()
	if lagStatements < 0 || lagStatements > len(entries) {
		return nil, fmt.Errorf("fakemysql: lag %d outside the %d-entry log of %q", lagStatements, len(entries), from)
	}
	cut := len(entries) - lagStatements
	if err := c.Replicate(from, to, cut); err != nil {
		return nil, err
	}
	var lost []LogEntry
	dst.Mu.Lock()
	for _, e := range entries[cut:] {
		if e.Seq > dst.executed[e.Origin] {
			lost = append(lost, e)
		}
	}
	dst.Mu.Unlock()
	return lost, nil
}

// ---------------------------------------------------------------------------
// Host matching
// ---------------------------------------------------------------------------

// hostMatches reports whether an account host pattern admits clientHost:
// '%' and '_' wildcards (LIKE), an IPv4 CIDR prefix, or an IPv4/netmask
// pair, as MySQL matches the host part of an account.
func hostMatches(pattern, clientHost string) bool {
	if base, mask, ok := strings.Cut(pattern, "/"); ok {
		ip := net.ParseIP(clientHost)
		if ip == nil {
			return false
		}
		if strings.Contains(mask, ".") {
			m := net.ParseIP(mask).To4()
			b := net.ParseIP(base).To4()
			if m == nil || b == nil || ip.To4() == nil {
				return false
			}
			return ip.To4().Mask(net.IPMask(m)).Equal(b)
		}
		_, network, err := net.ParseCIDR(pattern)
		return err == nil && network.Contains(ip)
	}
	return likeMatch(strings.ToLower(pattern), strings.ToLower(clientHost))
}

// likeMatch is SQL LIKE without escapes: '%' any run, '_' one character.
func likeMatch(pattern, s string) bool {
	if pattern == "" {
		return s == ""
	}
	switch pattern[0] {
	case '%':
		for i := 0; i <= len(s); i++ {
			if likeMatch(pattern[1:], s[i:]) {
				return true
			}
		}
		return false
	case '_':
		return s != "" && likeMatch(pattern[1:], s[1:])
	}
	return s != "" && s[0] == pattern[0] && likeMatch(pattern[1:], s[1:])
}

// compareHostSpecificity orders host patterns most specific first, as
// MySQL sorts mysql.user: literal hosts, then patterns by the length of
// their literal prefix, '%' last.
func compareHostSpecificity(a, b string) int {
	return hostRank(b) - hostRank(a)
}

func hostRank(h string) int {
	if !strings.ContainsAny(h, "%_") {
		return 1 << 20
	}
	return strings.IndexAny(h, "%_")
}
