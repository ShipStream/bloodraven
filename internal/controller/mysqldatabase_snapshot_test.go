package controller

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// vfServer is a small scripted MySQL for the verification unit tests: it
// answers the snapshot's queries, the live per-account privilege read and
// the restriction repair's reads, and records every statement. Component
// tests use internal/testing/fakemysql instead; this one exists so the
// unit tests can pin the snapshot's parsing and the shared normalisation
// without the controller-runtime harness.
type vfServer struct {
	mu sync.Mutex

	uuid           string
	superReadOnly  int64
	readOnly       int64
	partialRevokes int64
	lcn            int64
	defaultColl    string
	globalMode     string
	sessionMode    string
	defaultLife    int64
	now            int64

	charsets map[string]string
	schemas  [][3]string
	users    []vfUser
	privs    [][3]string // grantee, schema, privilege

	grantorUser, grantorHost, grantorRestrictions string

	queries []string
	execs   []string
	// failOn makes any statement containing it fail with failErr.
	failOn  string
	failErr error

	// privLimits records the LIMIT argument of each privileges read;
	// ignorePrivLimit streams every row regardless (a server-side bound
	// that did not hold), so the client-side cap and the close path are
	// what is tested.
	privLimits      []int64
	ignorePrivLimit bool
	// drained counts rows a result set's Close read past the last Next,
	// as go-sql-driver does when an unfinished result set is closed on a
	// live session (a cancelled one is abandoned instead).
	drained atomic.Int64
}

type vfUser struct {
	user, host, plugin string
	auth               []byte
	expired            string
	lifetime           any // nil or int64
	lastChanged        any // nil or int64
	maxConn, maxQ      int64
	restrictions       string
}

func newVFServer() *vfServer {
	return &vfServer{
		uuid:                "uuid-iad-1",
		partialRevokes:      1,
		defaultColl:         "utf8mb4_0900_ai_ci",
		globalMode:          "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES",
		sessionMode:         "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES",
		now:                 1_800_000_000,
		charsets:            map[string]string{"utf8mb4": "utf8mb4_general_ci", "latin1": "latin1_swedish_ci", "utf8mb3": "utf8mb3_general_ci"},
		grantorUser:         "bloodraven",
		grantorHost:         "%",
		grantorRestrictions: "[]",
	}
}

func (s *vfServer) db() *sql.DB { return sql.OpenDB(vfConnector{s}) }

func (s *vfServer) grantee(user, host string) string {
	return mysqlAccount{user: user, host: strings.ToLower(host)}.String()
}

func (s *vfServer) grant(user, host, schema string, privs ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range privs {
		s.privs = append(s.privs, [3]string{s.grantee(user, host), schema, p})
	}
}

type vfConnector struct{ s *vfServer }

func (c vfConnector) Connect(context.Context) (driver.Conn, error) { return vfConn(c), nil }
func (c vfConnector) Driver() driver.Driver                        { return nil }

type vfConn struct{ s *vfServer }

func (vfConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("prepare not supported") }
func (vfConn) Close() error                        { return nil }
func (vfConn) Begin() (driver.Tx, error)           { return nil, errors.New("tx not supported") }

func (c vfConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execs = append(s.execs, q)
	if s.failOn != "" && strings.Contains(q, s.failOn) {
		return nil, s.failErr
	}
	return driver.RowsAffected(0), nil
}

func (c vfConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	s := c.s
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queries = append(s.queries, q)
	if s.failOn != "" && strings.Contains(q, s.failOn) {
		return nil, s.failErr
	}
	arg := func(i int) string { return args[i].Value.(string) }
	inArgs := func() []string {
		out := make([]string, len(args))
		for i := range args {
			out[i] = arg(i)
		}
		return out
	}
	switch {
	case q == snapshotServerQuery:
		return vfRows("a,b,c,d,e,f,g,h,i,j", [][]driver.Value{{s.uuid, s.superReadOnly, s.readOnly, s.partialRevokes, s.lcn,
			s.defaultColl, s.globalMode, s.sessionMode, s.defaultLife, s.now}}), nil
	case q == snapshotCharsetsQuery:
		var rows [][]driver.Value
		for cs, coll := range s.charsets {
			rows = append(rows, []driver.Value{cs, coll})
		}
		return vfRows("a,b", rows), nil
	case q == snapshotSchemataQuery:
		var rows [][]driver.Value
		for _, sc := range s.schemas {
			rows = append(rows, []driver.Value{sc[0], sc[1], sc[2]})
		}
		return vfRows("a,b,c", rows), nil
	case strings.HasPrefix(q, snapshotManagedAccountsPrefix):
		names := inArgs()
		var rows [][]driver.Value
		for _, u := range s.users {
			if slices.Contains(names, u.user) {
				rows = append(rows, []driver.Value{u.user, u.host, u.plugin, slices.Clone(u.auth), u.expired, u.lifetime, u.lastChanged,
					u.maxConn, u.maxQ, []byte(orEmptyJSON(u.restrictions))})
			}
		}
		return vfRows("a,b,c,d,e,f,g,h,i,j", rows), nil
	case strings.HasPrefix(q, snapshotGrantedAccountsPrefix):
		names := inArgs()
		var rows [][]driver.Value
		for _, u := range s.users {
			if slices.Contains(names, u.user) {
				rows = append(rows, []driver.Value{u.user, u.host, []byte(orEmptyJSON(u.restrictions))})
			}
		}
		return vfRows("a,b,c", rows), nil
	case q == snapshotPrivilegesQuery:
		var rows [][]driver.Value
		for _, p := range s.privs {
			rows = append(rows, []driver.Value{p[0], p[1], p[2]})
		}
		limit := args[0].Value.(int64)
		s.privLimits = append(s.privLimits, limit)
		if !s.ignorePrivLimit && int64(len(rows)) > limit {
			rows = rows[:limit]
		}
		r := vfRows("a,b,c", rows)
		r.ctx, r.drained = ctx, &s.drained
		return r, nil
	case q == tenantGrantorRestrictionsQuery:
		return vfRows("a,b,c", [][]driver.Value{{s.grantorUser, s.grantorHost, []byte(s.grantorRestrictions)}}), nil
	case q == "SELECT @@GLOBAL.lower_case_table_names":
		return vfRows("a", [][]driver.Value{{s.lcn}}), nil
	case q == tenantRestrictionsQuery:
		var rows [][]driver.Value
		for _, u := range s.users {
			if u.user == arg(0) && u.host == arg(1) {
				self := int64(0)
				if u.user == s.grantorUser && u.host == s.grantorHost {
					self = 1
				}
				rows = append(rows, []driver.Value{[]byte(orEmptyJSON(u.restrictions)), self})
			}
		}
		return vfRows("a,b", rows), nil
	case q == schemaGrantPrivilegesQuery:
		want := arg(1)
		if s.lcn != 0 {
			want = strings.ToLower(want)
		}
		var rows [][]driver.Value
		for _, p := range s.privs {
			if p[0] == arg(0) && p[1] == want {
				rows = append(rows, []driver.Value{p[2]})
			}
		}
		return vfRows("a", rows), nil
	}
	return nil, fmt.Errorf("vfServer: unexpected query %q", q)
}

func orEmptyJSON(s string) string {
	if s == "" {
		return "[]"
	}
	return s
}

type vfResultRows struct {
	cols []string
	data [][]driver.Value
	i    int
	// ctx and drained model the driver's close of an unfinished result
	// set (see vfServer.drained); nil for result sets that do not.
	ctx     context.Context
	drained *atomic.Int64
}

func vfRows(cols string, data [][]driver.Value) *vfResultRows {
	return &vfResultRows{cols: strings.Split(cols, ","), data: data}
}

func (r *vfResultRows) Columns() []string { return r.cols }
func (r *vfResultRows) Close() error {
	if r.drained != nil && r.ctx.Err() == nil {
		r.drained.Add(int64(len(r.data) - r.i))
		r.i = len(r.data)
	}
	return nil
}
func (r *vfResultRows) Next(dest []driver.Value) error {
	if r.i >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.i])
	r.i++
	return nil
}

// readVF reads a snapshot from s for the cohort of items.
func readVF(t *testing.T, s *vfServer, items ...v1beta1.MysqlDatabase) (*tenantSnapshot, error) {
	t.Helper()
	db := s.db()
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	cohort := buildTenantSnapshotCohort(items, "epoch-2")
	return readTenantSnapshot(context.Background(), conn, cohort, "group-uid-1", "epoch-2", "uuid-iad-1", time.Unix(1_800_000_000, 0))
}

func cohortTenant(uid, db, owner string, grants ...string) v1beta1.MysqlDatabase {
	mdb := v1beta1.MysqlDatabase{}
	mdb.UID = types.UID(uid)
	mdb.Spec.DatabaseName = db
	mdb.Status.OwnerUser = owner
	mdb.Status.Phase = v1beta1.MysqlDatabasePhaseReady
	mdb.Status.VerifiedEpoch = "epoch-1"
	for _, g := range grants {
		mdb.Spec.Grants = append(mdb.Spec.Grants, v1beta1.MysqlDatabaseGrant{Username: g, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}})
	}
	return mdb
}

func TestSnapshotCompactStorage(t *testing.T) {
	for i, name := range schemaPrivilegeNames {
		var held schemaPrivilegeSet
		if err := collectSchemaPrivilege(&held, name); err != nil {
			t.Fatal(err)
		}
		if got := held.names(); !slices.Equal(got, []string{name}) || held != 1<<i {
			t.Fatalf("%s round-trips as %v (%b)", name, got, held)
		}
	}
	var held schemaPrivilegeSet
	for _, name := range schemaPrivilegeNames {
		_ = collectSchemaPrivilege(&held, name)
	}
	if held != allSchemaPrivileges || !slices.Equal(held.names(), schemaPrivilegeNames) {
		t.Fatalf("all privileges = %b", held)
	}
	if err := collectSchemaPrivilege(&held, "USAGE"); err != nil || held != allSchemaPrivileges {
		t.Fatal("USAGE must add nothing")
	}
	if err := collectSchemaPrivilege(&held, "GRANT OPTION"); err == nil {
		t.Fatal("a privilege outside the allowlist must be an error")
	}

	s := newVFServer()
	s.schemas = [][3]string{{"app_db", "utf8mb4", "utf8mb4_0900_ai_ci"}, {"other", "utf8mb4", "x"}}
	s.users = []vfUser{
		{user: "app", host: "%", plugin: "caching_sha2_password", auth: []byte("x"), expired: "N"},
		{user: "reader", host: "%"},
		{user: "stranger", host: "%"},
	}
	s.grant("app", "%", "app_db", schemaPrivilegeNames...)
	s.grant("app", "%", `app\_db`, "SELECT")
	s.grant("reader", "%", "app_db", "SELECT")
	s.grant("stranger", "%", "app_db", "SELECT")
	s.grant("app", "%", "other", "SELECT")
	snap, err := readVF(t, s, cohortTenant("t1", "app_db", "app", "reader"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if got, _ := snap.heldPrivileges(ctx, "app_db", mysqlAccount{"app", "%"}); !slices.Equal(got, schemaPrivilegeNames) {
		t.Fatalf("owner holds %v", got)
	}
	if got, _ := snap.heldPrivileges(ctx, `app\_db`, mysqlAccount{"app", "%"}); !slices.Equal(got, []string{"SELECT"}) {
		t.Fatalf("legacy spelling holds %v", got)
	}
	if got, _ := snap.heldPrivileges(ctx, "app_db", mysqlAccount{"reader", "%"}); !slices.Equal(got, []string{"SELECT"}) {
		t.Fatalf("reader holds %v", got)
	}
	// Retained: 18+1+1 rows of cohort accounts on cohort spellings, in 3
	// (account, spelling) words. Not retained: the stranger and "other".
	if snap.stats.privilegeRows != 20 || len(snap.privileges) != 3 || snap.stats.scanned != 22 {
		t.Fatalf("stats %+v, %d keys", snap.stats, len(snap.privileges))
	}
	if len(snap.schemas) != 1 || snap.account("stranger", "%") != nil {
		t.Fatal("non-cohort rows were retained")
	}
	if a := snap.account("reader", "%"); a == nil || a.managed || a.authString != nil {
		t.Fatal("a grants[]-only principal must be read without auth material")
	}
	if !slices.ContainsFunc(s.queries, func(q string) bool { return strings.HasPrefix(q, snapshotGrantedAccountsPrefix) }) {
		t.Fatal("the grants[]-only shape was not used")
	}
}

func TestSchemaRevokePlanSnapshotMatchesLive(t *testing.T) {
	for _, lcn := range []int64{0, 1} {
		t.Run(fmt.Sprintf("lcn=%d", lcn), func(t *testing.T) {
			s := newVFServer()
			s.lcn = lcn
			stored := func(name string) string {
				if lcn != 0 {
					return strings.ToLower(name)
				}
				return name
			}
			db := "App_db"
			s.schemas = [][3]string{{stored(db), "utf8mb4", "utf8mb4_0900_ai_ci"}}
			s.users = []vfUser{
				{user: "app", host: "%", plugin: "caching_sha2_password", expired: "N"},
				{user: "app", host: "10.0.0.1", plugin: "caching_sha2_password", expired: "N"},
				{user: "Rw", host: "%", plugin: "caching_sha2_password", expired: "N"},
				{user: "reader", host: "%"},
			}
			s.grant("app", "%", stored(db), "SELECT", "INSERT", "DROP")
			s.grant("app", "10.0.0.1", stored(db), "SELECT")
			s.grant("app", "%", stored(`App\_db`), "SELECT", "UPDATE")
			s.grant("Rw", "%", stored(db), "SELECT", "DELETE", "USAGE")
			s.grant("reader", "%", stored(db), "SELECT", "EVENT")
			mdb := cohortTenant("t1", db, "app", "reader")
			mdb.Status.AppliedUsers = []v1beta1.MysqlDatabaseUserState{{SecretName: "rw", Username: "Rw"}}
			snap, err := readVF(t, s, mdb)
			if err != nil {
				t.Fatal(err)
			}
			live := s.db()
			defer live.Close()
			forms := grantDatabaseSpellings(db)
			cases := []struct {
				user  string
				hosts []string
				privs []v1beta1.MysqlPrivilege
			}{
				{"app", []string{"%", "10.0.0.1"}, []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
				{"app", []string{"%"}, []v1beta1.MysqlPrivilege{v1beta1.PrivilegeAllPrivileges}},
				{"Rw", []string{"%"}, []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeDelete}},
				{"Rw", []string{"%"}, []v1beta1.MysqlPrivilege{v1beta1.PrivilegeInsert}},
				{"reader", []string{"%"}, []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}},
				{"reader", []string{"%"}, nil},
			}
			for _, tc := range cases {
				plans, err := planSchemaRevokes("test", forms, tc.user, tc.hosts, tc.privs)
				if err != nil {
					t.Fatal(err)
				}
				for _, plan := range plans {
					var fromLive, fromSnap []string
					if err := plan.run(context.Background(), live, func(stmt string) error { fromLive = append(fromLive, stmt); return nil }); err != nil {
						t.Fatal(err)
					}
					if err := plan.runWith(context.Background(), snap.heldPrivileges, func(stmt string) error { fromSnap = append(fromSnap, stmt); return nil }); err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(fromLive, fromSnap) {
						t.Errorf("%s on %s: live %q, snapshot %q", tc.user, plan.database, fromLive, fromSnap)
					}
				}
			}
		})
	}

	// missing(): ALL expands; legacy spellings desire nothing.
	plans, _ := planSchemaRevokes("test", grantDatabaseSpellings("a_b"), "u", defaultHosts, []v1beta1.MysqlPrivilege{v1beta1.PrivilegeAllPrivileges})
	if got := plans[0].missing([]string{"SELECT"}); len(got) != len(schemaPrivilegeNames)-1 {
		t.Fatalf("ALL missing %v", got)
	}
	if got := plans[0].missing(schemaPrivilegeNames); got != nil {
		t.Fatalf("ALL held, missing %v", got)
	}
	if got := plans[1].missing(nil); got != nil {
		t.Fatalf("legacy spelling misses %v", got)
	}
}

func TestSnapshotBoundsAbort(t *testing.T) {
	saved := tenantSnapshotLimits
	t.Cleanup(func() { tenantSnapshotLimits = saved })

	base := func() (*vfServer, v1beta1.MysqlDatabase) {
		s := newVFServer()
		s.schemas = [][3]string{{"app_db", "utf8mb4", "c"}, {"b_db", "utf8mb4", "c"}}
		s.users = []vfUser{
			{user: "app", host: "%", plugin: "caching_sha2_password", auth: []byte("secret-hash"), expired: "N"},
			{user: "app", host: "localhost", plugin: "caching_sha2_password", auth: []byte("secret-hash"), expired: "N"},
		}
		s.grant("app", "%", "app_db", "SELECT")
		s.grant("app", "localhost", "app_db", "SELECT")
		s.grant("x", "%", "app_db", "SELECT")
		t2 := cohortTenant("t2", "b_db", "app")
		return s, t2
	}
	cases := []struct {
		name  string
		limit func()
	}{
		{"accounts", func() { tenantSnapshotLimits.accounts = 1 }},
		{"privilege keys", func() { tenantSnapshotLimits.privilegeKeys = 1 }},
		{"schemas", func() { tenantSnapshotLimits.schemas = 1 }},
		{"scanned rows", func() { tenantSnapshotLimits.scannedPrivilegeRows = 2 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tenantSnapshotLimits = saved
			tc.limit()
			s, t2 := base()
			snap, err := readVF(t, s, cohortTenant("t1", "app_db", "app"), t2)
			if !errors.Is(err, errSnapshotTooLarge) || snap != nil {
				t.Fatalf("got %v, %v", snap, err)
			}
			if snapshotOutcome(err) != snapshotOutcomeTooLarge {
				t.Fatalf("outcome %s", snapshotOutcome(err))
			}
		})
	}
	tenantSnapshotLimits = saved

	// Wait classes.
	s, _ := base()
	s.readOnly = 1
	if _, err := readVF(t, s); snapshotOutcome(err) != snapshotOutcomeReadOnly {
		t.Fatalf("read-only: %v", err)
	}
	s, _ = base()
	s.uuid = "uuid-other"
	if _, err := readVF(t, s); snapshotOutcome(err) != snapshotOutcomeServerUUIDMismatch {
		t.Fatalf("uuid mismatch: %v", err)
	}
	s, _ = base()
	s.partialRevokes = 0
	if _, err := readVF(t, s); !errors.Is(err, errSnapshotPartialRevokesOff) {
		t.Fatalf("partial_revokes off: %v", err)
	}
	// A read that breaks mid-stream is an error carrying no auth bytes.
	s, _ = base()
	s.failOn = "SCHEMA_PRIVILEGES"
	s.failErr = errors.New("connection reset")
	_, err := readVF(t, s, cohortTenant("t1", "app_db", "app"))
	if err == nil || strings.Contains(err.Error(), "secret-hash") {
		t.Fatalf("mid-stream failure: %v", err)
	}
}

// vfClock is a settable clock for the cache tests.
type vfClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *vfClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *vfClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type vfTimers struct {
	mu    sync.Mutex
	fires []func()
}

func (v *vfTimers) afterFunc(_ time.Duration, f func()) func() bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fires = append(v.fires, f)
	return func() bool { return true }
}

func newTestSnapshotCache(clock *vfClock) (*tenantSnapshotCache, *vfTimers) {
	c := newTenantSnapshotCache(clock.now)
	timers := &vfTimers{}
	c.afterFunc = timers.afterFunc
	return c, timers
}

func testSnap(clock *vfClock) *tenantSnapshot {
	return &tenantSnapshot{
		startedAt: clock.now(),
		accounts:  map[mysqlAccount]*snapshotAccount{{user: "app", host: "%"}: {managed: true, authString: []byte("$A$005$secret")}},
	}
}

func TestSnapshotCacheSingleflightTTLEviction(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, timers := newTestSnapshotCache(clock)
	key := tenantSnapshotKey{group: "g1", epoch: "e1", serverUUID: "u1"}
	ctx := context.Background()

	// Concurrent callers share one read, which runs in exactly one caller.
	var fills atomic.Int32
	release := make(chan struct{})
	fill := func(context.Context) (*tenantSnapshot, error) {
		fills.Add(1)
		<-release
		return testSnap(clock), nil
	}
	const callers = 8
	var wg sync.WaitGroup
	var ranCount atomic.Int32
	snaps := make([]*tenantSnapshot, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			snap, ran, err := c.get(ctx, key, fill)
			if err != nil {
				t.Error(err)
			}
			if ran {
				ranCount.Add(1)
			}
			snaps[i] = snap
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if fills.Load() != 1 || ranCount.Load() != 1 {
		t.Fatalf("fills=%d ran=%d, want one read run by one caller", fills.Load(), ranCount.Load())
	}
	for _, s := range snaps {
		if s != snaps[0] {
			t.Fatal("callers got different snapshots")
		}
	}
	if !c.snapshotAttempted("g1", "e1") || c.snapshotAttempted("g1", "e2") {
		t.Fatal("attempt tracking")
	}
	c.attempted[tenantEpochKey{group: "g1", epoch: "e0"}] = true
	c.noteAuthority("g1", authorityToken{epoch: "e1"})
	if !c.snapshotAttempted("g1", "e1") || c.snapshotAttempted("g1", "e0") {
		t.Fatal("noteAuthority did not drop the other epochs' attempt records")
	}
	delete(c.current, "g1") // the rest of this test uses keys of several epochs
	// The snapshot session reads longer streams than the interactive one.
	if bulkReadDialOptions.readTimeout <= interactiveDialOptions.readTimeout || bulkReadDialOptions.maxOpen != 1 {
		t.Fatal("bulk dial options")
	}

	// Cached within the TTL, measured from the read's start.
	if s, ran, _ := c.get(ctx, key, fill); s != snaps[0] || ran {
		t.Fatal("not served from cache")
	}
	clock.add(tenantSnapshotTTL)
	if _, ran, _ := c.get(ctx, key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil }); !ran {
		t.Fatal("served past the TTL")
	}
	if !snaps[0].evicted || snaps[0].accounts[mysqlAccount{"app", "%"}].authString != nil {
		t.Fatal("an expired snapshot must be zeroed")
	}

	// Timer eviction zeroes the auth bytes and makes acquire fail.
	cur, _, _ := c.get(ctx, key, nil)
	auth := cur.accounts[mysqlAccount{"app", "%"}].authString
	timers.mu.Lock()
	fire := timers.fires[len(timers.fires)-1]
	timers.mu.Unlock()
	fire()
	if cur.acquire() || !cur.evicted || slices.ContainsFunc(auth, func(b byte) bool { return b != 0 }) {
		t.Fatal("timer eviction did not zero the snapshot")
	}

	// Drain eviction, and acquire blocks eviction until release.
	snap, _, _ := c.get(ctx, key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil })
	if !snap.acquire() {
		t.Fatal("acquire")
	}
	done := make(chan struct{})
	go func() { c.evict("g1"); close(done) }()
	select {
	case <-done:
		t.Fatal("eviction zeroed a snapshot in use")
	case <-time.After(50 * time.Millisecond):
	}
	snap.release()
	<-done
	if snap.acquire() {
		t.Fatal("acquire after drain eviction")
	}

	// A new epoch or server evicts the old entry and reads again.
	snap, _, _ = c.get(ctx, key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil })
	for _, k := range []tenantSnapshotKey{{group: "g1", epoch: "e2", serverUUID: "u1"}, {group: "g1", epoch: "e2", serverUUID: "u2"}} {
		if _, ran, _ := c.get(ctx, k, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil }); !ran {
			t.Fatalf("%v served from another key's entry", k)
		}
	}
	if !snap.evicted {
		t.Fatal("the old epoch's snapshot was kept")
	}

	// Dial/read-only/uuid wait errors are cached for 2 s (the oversized
	// and mid-stream classes: TestSnapshotCacheTooLargeAndBackOff).
	key3 := tenantSnapshotKey{group: "g3", epoch: "e1", serverUUID: "u1"}
	var calls int
	failing := func(err error) func(context.Context) (*tenantSnapshot, error) {
		return func(context.Context) (*tenantSnapshot, error) { calls++; return nil, err }
	}
	cached := snapshotWait(snapshotOutcomeReadOnly, true, "read-only")
	_, _, _ = c.get(ctx, key3, failing(cached))
	if _, _, err := c.get(ctx, key3, failing(cached)); err != cached || calls != 1 {
		t.Fatalf("cached wait error: calls=%d err=%v", calls, err)
	}
	clock.add(tenantSnapshotErrorTTL)
	_, _, _ = c.get(ctx, key3, failing(cached))
	if calls != 2 {
		t.Fatal("wait error cached past its TTL")
	}

	// Shutdown evicts everything.
	snap, _, _ = c.get(ctx, tenantSnapshotKey{group: "g4", epoch: "e", serverUUID: "u"}, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil })
	c.evictAll()
	if !snap.evicted {
		t.Fatal("evictAll")
	}
}

// TestSnapshotCacheTooLargeAndBackOff (V3): an oversized group is read once
// per TTL, not once per flight, and a read that keeps breaking mid-stream
// is retried by one caller per back-off window (2 s doubling to 30 s), not
// by every requeue; success or another key resets the back-off.
func TestSnapshotCacheTooLargeAndBackOff(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	ctx := context.Background()
	var fills int
	failing := func(err error) func(context.Context) (*tenantSnapshot, error) {
		return func(context.Context) (*tenantSnapshot, error) { fills++; return nil, err }
	}

	// (a) Two sequential, non-overlapping flights: one fill, both too large.
	big := tenantSnapshotKey{group: "g-big", epoch: "e", serverUUID: "u"}
	for i := range 2 {
		if _, _, err := c.get(ctx, big, failing(errSnapshotTooLarge)); !errors.Is(err, errSnapshotTooLarge) {
			t.Fatalf("flight %d: %v", i, err)
		}
		clock.add(10 * time.Second)
	}
	if fills != 1 {
		t.Fatalf("an oversized group was read %d times inside the TTL", fills)
	}
	clock.add(tenantSnapshotTTL)
	_, _, _ = c.get(ctx, big, failing(errSnapshotTooLarge))
	if fills != 2 {
		t.Fatal("the oversized verdict outlived the TTL")
	}

	// (b) Mid-stream failures back off per group.
	k := tenantSnapshotKey{group: "g-slow", epoch: "e", serverUUID: "u"}
	broke := &snapshotWaitError{outcome: snapshotOutcomeError, err: errors.New("read schema privileges: i/o timeout")}
	fills = 0
	get := func() error { _, _, err := c.get(ctx, k, failing(broke)); return err }
	for i, window := range []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		if err := get(); !errors.Is(err, broke) {
			t.Fatalf("failure %d: %v", i, err)
		}
		if fills != i+1 {
			t.Fatalf("failure %d: %d fills", i, fills)
		}
		// Callers inside the window do not read.
		clock.add(window - time.Millisecond)
		if err := get(); !errors.Is(err, broke) || fills != i+1 {
			t.Fatalf("failure %d: a caller inside the %v back-off read again (fills %d)", i, window, fills)
		}
		clock.add(time.Millisecond)
	}
	// A success resets the streak: the next failure is held 2 s again.
	if _, _, err := c.get(ctx, k, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil }); err != nil {
		t.Fatal(err)
	}
	c.evict(k.group)
	fills = 0
	_ = get()
	clock.add(tenantSnapshotErrorTTL)
	_ = get()
	if fills != 2 {
		t.Fatalf("the back-off survived a successful read: fills %d", fills)
	}
	// Another epoch starts its own streak.
	_ = get() // streak 2 on e: 4 s
	k2 := tenantSnapshotKey{group: "g-slow", epoch: "e2", serverUUID: "u"}
	fills = 0
	_, _, _ = c.get(ctx, k2, failing(broke))
	clock.add(tenantSnapshotErrorTTL)
	_, _, _ = c.get(ctx, k2, failing(broke))
	if fills != 2 {
		t.Fatalf("a new epoch inherited the old epoch's back-off: fills %d", fills)
	}
}

// TestSnapshotCappedReadDoesNotDrain (V3): the privileges read is bounded on
// the server (LIMIT cap+1), and a read that trips a cap cancels its
// statement before closing it, so the driver abandons the rest of the
// result set instead of reading it.
func TestSnapshotCappedReadDoesNotDrain(t *testing.T) {
	saved := tenantSnapshotLimits
	t.Cleanup(func() { tenantSnapshotLimits = saved })
	tenantSnapshotLimits.scannedPrivilegeRows = 5

	s := newVFServer()
	s.schemas = [][3]string{{"db1", "utf8mb4", "utf8mb4_0900_ai_ci"}}
	s.users = []vfUser{{user: "app1", host: "%", plugin: "caching_sha2_password", auth: vfAuth("pw", 5000), expired: "N"}}
	for i := range 50 {
		s.grant(fmt.Sprintf("other%d", i), "%", "otherdb", "SELECT")
	}
	if _, err := readVF(t, s, cohortTenant("t1", "db1", "app1")); !errors.Is(err, errSnapshotTooLarge) {
		t.Fatalf("err = %v, want too large", err)
	}
	if !slices.Equal(s.privLimits, []int64{6}) {
		t.Fatalf("LIMIT arguments %v, want [6] (cap + 1)", s.privLimits)
	}

	// A server that ignores the bound: the cap still trips client-side, and
	// closing the capped result set drains nothing.
	s.ignorePrivLimit = true
	if _, err := readVF(t, s, cohortTenant("t1", "db1", "app1")); !errors.Is(err, errSnapshotTooLarge) {
		t.Fatalf("err = %v, want too large", err)
	}
	if n := s.drained.Load(); n != 0 {
		t.Fatalf("%d rows drained after the cap tripped", n)
	}
}

func TestSnapshotPartialRevokesOffHeldNotCached(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	key := tenantSnapshotKey{group: "g1", epoch: "e1", serverUUID: "u1"}
	release := make(chan struct{})
	var fills atomic.Int32
	fill := func(context.Context) (*tenantSnapshot, error) {
		fills.Add(1)
		<-release
		return nil, errSnapshotPartialRevokesOff
	}
	var owners, waiters atomic.Int32
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ran, err := c.get(context.Background(), key, fill)
			if !errors.Is(err, errSnapshotPartialRevokesOff) {
				t.Error(err)
			}
			if ran {
				owners.Add(1)
			} else {
				waiters.Add(1)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if owners.Load() != 1 || waiters.Load() != 5 || fills.Load() != 1 {
		t.Fatalf("owners=%d waiters=%d fills=%d: exactly one caller takes the full path", owners.Load(), waiters.Load(), fills.Load())
	}
	// No snapshot is kept, but the error is held (V22): a later flight
	// inside the error TTL waits instead of sending another tenant down
	// the full path while the owner enables the setting.
	clock.add(time.Second)
	if _, ran, err := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) {
		t.Fatal("a later flight read again while the owner enables partial_revokes")
		return nil, nil
	}); ran || !errors.Is(err, errSnapshotPartialRevokesOff) {
		t.Fatalf("later flight: ran=%v err=%v, want the held error and no ownership", ran, err)
	}
	// A confirmation on another key (an older authority) does not count;
	// the owner's on its own key does: the next caller reads at once.
	c.partialRevokesConfirmed(tenantSnapshotKey{group: "g1", epoch: "e0", serverUUID: "u1"})
	if _, ran, _ := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) {
		t.Fatal("another key's confirmation ended the hold")
		return nil, nil
	}); ran {
		t.Fatal("ran")
	}
	c.partialRevokesConfirmed(key)
	if _, ran, err := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil }); !ran || err != nil {
		t.Fatalf("after the owner confirmed ON: ran=%v err=%v", ran, err)
	}
	// Without a confirmation the hold lasts while the enabler's reconcile
	// can run (round 2: not a fixed 2 s), then errTTL after it ends.
	c.evict("g1")
	_, _, _ = c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return nil, errSnapshotPartialRevokesOff })
	notRead := func(context.Context) (*tenantSnapshot, error) {
		t.Fatal("read while the enabler runs")
		return nil, nil
	}
	clock.add(10 * time.Second)
	if _, ran, err := c.get(context.Background(), key, notRead); ran || !errors.Is(err, errSnapshotPartialRevokesOff) {
		t.Fatalf("hold ended while the enabler runs: ran=%v err=%v", ran, err)
	}
	attempt, held := c.partialRevokesHold(key)
	if !held {
		t.Fatal("no hold")
	}
	// An older enabler ending late (another attempt) leaves the hold alone.
	c.partialRevokesEnablerDone(key, attempt-1)
	clock.add(tenantSnapshotErrorTTL)
	if _, ran, _ := c.get(context.Background(), key, notRead); ran {
		t.Fatal("another attempt's end shortened the hold")
	}
	c.partialRevokesEnablerDone(key, attempt) // the enabler failed (SET GLOBAL refused)
	clock.add(tenantSnapshotErrorTTL - time.Millisecond)
	if _, ran, _ := c.get(context.Background(), key, notRead); ran {
		t.Fatal("no short hold after a failed enabler")
	}
	clock.add(time.Millisecond)
	if _, ran, _ := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil }); !ran {
		t.Fatal("the hold outlived errTTL after its enabler ended")
	}
	// A hold whose enabler never reports ends at the reconcile budget.
	c.evict("g1")
	_, _, _ = c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return nil, errSnapshotPartialRevokesOff })
	clock.add(mysqlDatabaseReconcileBudget)
	if _, ran, _ := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil }); !ran {
		t.Fatal("the hold outlived the reconcile budget")
	}
}

func TestSnapshotOverlappingMutationNotUsed(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	snap := testSnap(clock)
	if !c.usableFor(snap, "t1") {
		t.Fatal("no mutation: usable")
	}
	c.noteMutation("t1", clock.now().Add(-time.Second))
	if !c.usableFor(snap, "t1") {
		t.Fatal("a mutation before the snapshot started must not veto it")
	}
	c.noteMutation("t1", clock.now())
	if c.usableFor(snap, "t1") {
		t.Fatal("a mutation at the snapshot's start must veto it")
	}
	c.noteMutation("t2", clock.now().Add(time.Second))
	if c.usableFor(snap, "t2") || !c.usableFor(snap, "t3") {
		t.Fatal("per-tenant veto")
	}
}

func TestSnapshotCohortSeedsStaleTenants(t *testing.T) {
	ready := cohortTenant("ready-stale", "a", "u1")
	current := cohortTenant("ready-current", "b", "u2")
	current.Status.VerifiedEpoch = "epoch-2"
	failed := cohortTenant("failed", "c", "u3")
	failed.Status.Phase = v1beta1.MysqlDatabasePhaseFailed
	pnv := cohortTenant("pnv", "d", "u4")
	pnv.Status.Phase = v1beta1.MysqlDatabasePhasePending
	pnv.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Reason: v1beta1.ReasonPrimaryNotVerified}}
	c := buildTenantSnapshotCohort([]v1beta1.MysqlDatabase{ready, current, failed, pnv}, "epoch-2")
	if !slices.Equal(c.stale, []types.UID{"ready-stale", "pnv"}) {
		t.Fatalf("stale = %v", c.stale)
	}
}

// TestReadGroupSnapshotThroughAdminConnection drives the cache fill end to
// end: the group-indexed cohort List, openAdminConnection with the bulk
// dialer seam, one pinned session, and the wait classification of a dial
// failure.
func TestReadGroupSnapshotThroughAdminConnection(t *testing.T) {
	fg := mdbTestGroup()
	fg.UID = "group-uid-1"
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: "dc1", State: v1beta1.SiteStateWritable, ServerUUID: "uuid-iad-1"}}
	tenant := mdbTestCR(func(m *v1beta1.MysqlDatabase) {
		m.UID = "t1"
		m.Status.Phase = v1beta1.MysqlDatabasePhaseReady
		m.Status.OwnerUser = "acme_app"
	})
	other := mdbTestCR(func(m *v1beta1.MysqlDatabase) {
		m.Name, m.UID = "tenant-other-group", "t2"
		m.Spec.FailoverGroupRef.Name = "elsewhere"
		m.Spec.DatabaseName = "other_db"
	})
	r, _, _ := newMdbReconciler(t, fg, tenant, other, mdbTestOperatorSecret())
	s := newVFServer()
	s.schemas = [][3]string{{"acme_wms", "utf8mb4", "utf8mb4_0900_ai_ci"}, {"other_db", "utf8mb4", "c"}}
	s.users = []vfUser{{user: "acme_app", host: "%", plugin: "caching_sha2_password", auth: []byte("x"), expired: "N"}}
	var dials int
	r.OpenDB = func(user, _, addr, _ string) (*sql.DB, error) {
		dials++
		return s.db(), nil
	}
	if r.bulkDialer() == nil {
		t.Fatal("bulk dialer")
	}
	a := computeTenantAuthority(fg, time.Now())
	var cohort *tenantSnapshotCohort
	snap, err := r.readGroupSnapshot(context.Background(), fg, a, nil, func(c *tenantSnapshotCohort) { cohort = c })
	if err != nil {
		t.Fatal(err)
	}
	if dials != 1 || cohort == nil || len(cohort.tenants) != 1 || !slices.Equal(cohort.stale, []types.UID{"t1"}) {
		t.Fatalf("dials=%d cohort=%+v", dials, cohort)
	}
	if len(snap.schemas) != 1 || snap.account("acme_app", "%") == nil || snap.epoch != a.epoch {
		t.Fatalf("snapshot %+v", snap.stats)
	}

	r.OpenDB = func(string, string, string, string) (*sql.DB, error) { return nil, errors.New("connection refused") }
	_, err = r.readGroupSnapshot(context.Background(), fg, a, nil, nil)
	var wait *snapshotWaitError
	if !errors.As(err, &wait) || !wait.cached {
		t.Fatalf("dial failure must be a cached wait: %v", err)
	}
}

// TestSnapshotReadEndsWithTheReconciler (V18): a read runs detached from
// the reconcile that started it, but not past the reconciler's lifetime:
// shutdown cancels it instead of letting it hold a worker for up to the
// 45 s snapshot deadline.
func TestSnapshotReadEndsWithTheReconciler(t *testing.T) {
	r := &MysqlDatabaseReconciler{}
	st := r.state()
	started := make(chan struct{})
	done := make(chan error, 1)
	reqCtx, reqCancel := context.WithCancel(context.Background())
	go func() {
		_, _, err := st.snapshots.get(reqCtx, tenantSnapshotKey{group: "g", epoch: "e", serverUUID: "u"}, func(fctx context.Context) (*tenantSnapshot, error) {
			close(started)
			<-fctx.Done()
			return nil, fctx.Err()
		})
		done <- err
	}()
	<-started
	reqCancel() // the caller's own cancellation does not end the shared read
	select {
	case err := <-done:
		t.Fatalf("the read ended with its caller: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	start := time.Now()
	st.shutdown()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want the read cancelled", err)
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("the read outlived shutdown by %v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not cancel the read")
	}
}

// TestNoteMutationPrunesOncePerTTL (V25): a repair wave of 5,000 tenants
// inside one TTL scans the mutation map once, not on every call, and
// expired entries are still pruned on the next scan.
func TestNoteMutationPrunesOncePerTTL(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	for i := range 5000 {
		c.noteMutation(types.UID(fmt.Sprintf("t%d", i)), clock.now())
		if i%100 == 0 {
			clock.add(time.Second / 10) // 5 s in all, inside one TTL
		}
	}
	if c.prunes != 1 {
		t.Fatalf("%d prunes for one wave inside a TTL, want 1", c.prunes)
	}
	clock.add(3 * tenantSnapshotTTL)
	c.noteMutation("late", clock.now())
	if c.prunes != 2 || len(c.lastMutation) != 1 {
		t.Fatalf("prunes %d, %d entries left; want the expired wave pruned", c.prunes, len(c.lastMutation))
	}
}

// TestSnapshotGetAfterReadsFresh (round 2): a caller that wrote after the
// cached read started gets a fresh read; other callers keep the cache
// until the fresh read replaces it.
func TestSnapshotGetAfterReadsFresh(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	key := tenantSnapshotKey{group: "g", epoch: "e", serverUUID: "u"}
	fills := 0
	fill := func(context.Context) (*tenantSnapshot, error) { fills++; return testSnap(clock), nil }
	first, _, _ := c.get(context.Background(), key, fill)
	clock.add(2 * time.Second)
	wrote := clock.now()
	if s, ran, _ := c.get(context.Background(), key, fill); s != first || ran {
		t.Fatal("another tenant did not get the cached read")
	}
	clock.add(3 * time.Second)
	fresh, ran, err := c.getAfter(context.Background(), key, wrote, fill)
	if err != nil || !ran || fresh == first || !fresh.startedAt.After(wrote) || fills != 2 {
		t.Fatalf("ran %v fills %d err %v: want a fresh read for the writer", ran, fills, err)
	}
	if s, ran, _ := c.getAfter(context.Background(), key, wrote, fill); s != fresh || ran {
		t.Fatal("the fresh read was not reused")
	}
}

// TestSnapshotFailedRefreshEvictsOlderEvidence (round 3): a cached snapshot
// exists; a forced refresh (a tenant that wrote since) finds the server
// contradicting it (another server_uuid, read-only, partial_revokes OFF)
// or fails. Nothing may then be certified from the older snapshot: another
// tenant's ordinary lookup gets the failure (a wait), not the old read.
func TestSnapshotFailedRefreshEvictsOlderEvidence(t *testing.T) {
	for name, failure := range map[string]error{
		"server_uuid mismatch": snapshotWait(snapshotOutcomeServerUUIDMismatch, true, "another server"),
		"read-only":            snapshotWait(snapshotOutcomeReadOnly, true, "read-only"),
		"partial_revokes off":  errSnapshotPartialRevokesOff,
		"broke mid-stream":     &snapshotWaitError{outcome: snapshotOutcomeError, err: errors.New("i/o timeout")},
	} {
		t.Run(name, func(t *testing.T) {
			clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
			c, _ := newTestSnapshotCache(clock)
			key := tenantSnapshotKey{group: "g", epoch: "e", serverUUID: "u"}
			old, _, err := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil })
			if err != nil {
				t.Fatal(err)
			}
			clock.add(2 * time.Second)
			wrote := clock.now()
			clock.add(time.Second)
			if _, ran, _ := c.getAfter(context.Background(), key, wrote, func(context.Context) (*tenantSnapshot, error) { return nil, failure }); !ran {
				t.Fatal("no refresh")
			}
			snap, ran, err := c.get(context.Background(), key, func(context.Context) (*tenantSnapshot, error) { return nil, failure })
			if snap == old || err == nil {
				t.Fatalf("another tenant got the older snapshot after a contradicting refresh (ran %v err %v)", ran, err)
			}
			if !old.evicted {
				t.Fatal("the older snapshot was not evicted")
			}
		})
	}
}

// TestSnapshotLateOlderKeyTouchesNothing (round 4, L2): a read for an epoch
// the group has moved past finishes late. Its store (a success or a
// failure) and its lookups must not evict the current epoch's snapshot or
// replace or drop the current epoch's partial_revokes hold; a late caller
// of the old epoch reads nothing and waits.
func TestSnapshotLateOlderKeyTouchesNothing(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	c, _ := newTestSnapshotCache(clock)
	ctx := context.Background()
	old := tenantSnapshotKey{group: "g", epoch: "E1", serverUUID: "u"}
	cur := tenantSnapshotKey{group: "g", epoch: "E2", serverUUID: "u"}
	if !c.noteAuthority("g", tk("E1", 10)) || !c.noteAuthority("g", tk("E2", 20)) {
		t.Fatal("admission")
	}
	if c.noteAuthority("g", tk("E1", 10)) {
		t.Fatal("an older authority was admitted after a newer one")
	}

	// E2 holds partial_revokes OFF while its enabler runs.
	_, _, _ = c.get(ctx, cur, func(context.Context) (*tenantSnapshot, error) { return nil, errSnapshotPartialRevokesOff })
	attempt, held := c.partialRevokesHold(cur)
	if !held {
		t.Fatal("no hold")
	}
	c.store(old, testSnap(clock), nil)
	c.store(old, nil, snapshotWait(snapshotOutcomeReadOnly, true, "read-only"))
	c.contradicted(old, snapshotWait(snapshotOutcomeServerUUIDMismatch, true, "other"))
	if a, ok := c.partialRevokesHold(cur); !ok || a != attempt {
		t.Fatal("a late store of the older epoch dropped or replaced the current hold")
	}
	if _, ran, err := c.get(ctx, old, func(context.Context) (*tenantSnapshot, error) {
		t.Fatal("a late caller of the older epoch read")
		return nil, nil
	}); ran || !errors.Is(err, errSnapshotAuthorityMoved) {
		t.Fatalf("late caller: ran %v err %v, want a wait", ran, err)
	}

	// With a current snapshot cached, the same late calls leave it alone.
	c.partialRevokesConfirmed(cur)
	snap, _, err := c.get(ctx, cur, func(context.Context) (*tenantSnapshot, error) { return testSnap(clock), nil })
	if err != nil {
		t.Fatal(err)
	}
	c.store(old, nil, &snapshotWaitError{outcome: snapshotOutcomeError, err: errors.New("broke")})
	c.store(old, testSnap(clock), nil)
	_, _, _ = c.get(ctx, old, nil)
	if got, ran, _ := c.get(ctx, cur, nil); got != snap || ran || snap.evicted {
		t.Fatal("a late older-epoch call evicted the current snapshot")
	}
}
