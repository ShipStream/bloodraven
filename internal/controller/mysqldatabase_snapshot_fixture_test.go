package controller

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

// snapStatic is a read-only MySQL whose answers to the snapshot's
// statements are built before anything is measured, so they are baseline,
// not snapshot heap. Every value is []byte, as the MySQL text protocol
// returns them: the snapshot's string conversions copy them exactly as they
// copy go-sql-driver's buffers. The estimator calibration and the snapshot
// micro-benchmark (tenantsnapshot_bench_test.go) read through it.
type snapStatic struct {
	uuid     string
	lcn      int
	now      int64
	charsets [][]driver.Value
	schemata [][]driver.Value
	grantor  []driver.Value
	managed  map[string][][]driver.Value
	granted  map[string][][]driver.Value
	privs    [][]driver.Value

	// delay is slept before each statement answers (the site-loss test
	// overlaps reads with it).
	delay time.Duration
	// failOn makes a statement containing it fail.
	failOn string
	// clock, when set, is when a read starts (the cache tests' clock).
	clock func() time.Time
	// queries counts statements.
	queries atomic.Int64
}

func (s *snapStatic) db() *sql.DB { return sql.OpenDB(snapStaticConnector{s}) }

type snapStaticConnector struct{ s *snapStatic }

func (c snapStaticConnector) Connect(context.Context) (driver.Conn, error) {
	return snapStaticConn(c), nil
}
func (c snapStaticConnector) Driver() driver.Driver { return nil }

type snapStaticConn struct{ s *snapStatic }

func (snapStaticConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare not supported")
}
func (snapStaticConn) Close() error              { return nil }
func (snapStaticConn) Begin() (driver.Tx, error) { return nil, errors.New("tx not supported") }

// serverValue answers one select item of snapshotServerQuery by name, so
// the server's row follows the statement's column list.
func (s *snapStatic) serverValue(item string) driver.Value {
	item = strings.TrimSpace(item)
	switch {
	case item == "@@server_uuid":
		return []byte(s.uuid)
	case strings.HasSuffix(item, "partial_revokes"):
		return []byte("1")
	case strings.HasSuffix(item, "lower_case_table_names"):
		return []byte(strconv.Itoa(s.lcn))
	case strings.HasSuffix(item, "default_collation_for_utf8mb4"):
		return []byte("utf8mb4_0900_ai_ci")
	case strings.HasSuffix(item, "sql_mode"):
		return []byte("ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES")
	case item == "UNIX_TIMESTAMP()":
		return []byte(strconv.FormatInt(s.now, 10))
	}
	return []byte("0")
}

func (c snapStaticConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	s := c.s
	s.queries.Add(1)
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.failOn != "" && strings.Contains(q, s.failOn) {
		return nil, errors.New("snapStatic: connection reset")
	}
	byUser := func(m map[string][][]driver.Value) [][]driver.Value {
		var rows [][]driver.Value
		for _, a := range args {
			rows = append(rows, m[a.Value.(string)]...)
		}
		return rows
	}
	switch {
	case q == snapshotServerQuery:
		items := strings.Split(strings.TrimPrefix(q, "SELECT "), ", ")
		row := make([]driver.Value, len(items))
		for i, item := range items {
			row[i] = s.serverValue(item)
		}
		return &snapStaticRows{n: len(row), data: [][]driver.Value{row}}, nil
	case q == snapshotCharsetsQuery:
		return &snapStaticRows{n: 2, data: s.charsets}, nil
	case q == snapshotSchemataQuery:
		return &snapStaticRows{n: 3, data: s.schemata}, nil
	case q == tenantGrantorRestrictionsQuery:
		return &snapStaticRows{n: 3, data: [][]driver.Value{s.grantor}}, nil
	case strings.HasPrefix(q, snapshotManagedAccountsPrefix):
		return &snapStaticRows{n: 10, data: byUser(s.managed)}, nil
	case strings.HasPrefix(q, snapshotGrantedAccountsPrefix):
		return &snapStaticRows{n: 3, data: byUser(s.granted)}, nil
	case q == snapshotPrivilegesQuery:
		return &snapStaticRows{n: 3, data: s.privs, ctx: ctx}, nil
	}
	return nil, fmt.Errorf("snapStatic: unexpected query %q", q)
}

type snapStaticRows struct {
	n    int
	data [][]driver.Value
	i    int
	ctx  context.Context
}

func (r *snapStaticRows) Columns() []string { return make([]string, r.n) }
func (r *snapStaticRows) Close() error      { return nil }
func (r *snapStaticRows) Next(dest []driver.Value) error {
	if r.ctx != nil && r.ctx.Err() != nil {
		return r.ctx.Err()
	}
	if r.i >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.i])
	r.i++
	return nil
}

// snapFixture describes a group for the snapshot tests and benchmarks.
// snapFixture describes a group for the snapshot tests and benchmarks.
type snapFixture struct {
	tenants int
	// usersEvery: every usersEvery-th tenant has one users[] principal on
	// two hosts (0: none).
	usersEvery int
	// grantsEvery: every grantsEvery-th tenant grants SELECT to the shared
	// principal (1: every tenant; 0: none).
	grantsEvery int
	// sharedRestrictions: restrictions the shared principal holds on
	// cohort schemas (the real spelling of the first that many tenants'
	// schemas: the repair only reviews those, so they are no drift).
	sharedRestrictions int
	// noiseRestrictions: restrictions every managed account holds on
	// schemas outside the cohort.
	noiseRestrictions int
	// grantorRestrictions: restrictions the operator account holds on
	// schemas outside the cohort.
	grantorRestrictions int
	lcn                 int
	// hashRounds > 0 stores real caching_sha2_password hashes of the
	// declared passwords (5000 is the least MySQL writes), so verifyTenant
	// can verify them; 0 stores hash-shaped strings that do not verify.
	hashRounds int
	// prefix names the group's tenants (distinct groups, distinct names).
	prefix string
}

const snapSharedPrincipal = "maester"

func (f snapFixture) name(i int) string {
	p := f.prefix
	if p == "" {
		p = "tenant"
	}
	return fmt.Sprintf("%s_%05d", p, i)
}

func snapRestrictionsJSON(dbs []string) []byte {
	type r struct {
		Database   string
		Privileges []string
	}
	out := make([]r, len(dbs))
	for i, db := range dbs {
		out[i] = r{Database: db, Privileges: []string{"DELETE", "DROP"}}
	}
	b, err := json.Marshal(out)
	if err != nil {
		panic(err)
	}
	return b
}

// build returns the group's tenants (Ready, records settled, a receipt for
// an older epoch), what each declares (as verifyTenant takes it) and a
// server holding exactly that state: every tenant verifies.
func (f snapFixture) build() ([]v1beta1.MysqlDatabase, []tenantDesired, *snapStatic) {
	s := &snapStatic{
		uuid:    "uuid-snap-1",
		lcn:     f.lcn,
		now:     1_800_000_000,
		managed: make(map[string][][]driver.Value),
		granted: make(map[string][][]driver.Value),
	}
	for _, cs := range [][2]string{{"utf8mb4", "utf8mb4_0900_ai_ci"}, {"latin1", "latin1_swedish_ci"}, {"utf8mb3", "utf8mb3_general_ci"}, {"ascii", "ascii_general_ci"}} {
		s.charsets = append(s.charsets, []driver.Value{[]byte(cs[0]), []byte(cs[1])})
	}
	noise := make([]string, f.noiseRestrictions)
	for i := range noise {
		noise[i] = fmt.Sprintf("other_schema_%06d", i)
	}
	grantorNoise := make([]string, f.grantorRestrictions)
	for i := range grantorNoise {
		grantorNoise[i] = fmt.Sprintf("admin_only_%04d", i)
	}
	s.grantor = []driver.Value{[]byte("bloodraven"), []byte("%"), snapRestrictionsJSON(grantorNoise)}
	noiseJSON := snapRestrictionsJSON(noise)
	auth := func(user, host, password string) []byte {
		if f.hashRounds == 0 {
			return []byte(fmt.Sprintf("$A$005$%-20.20s%043d", user, len(host)))
		}
		sum := sha256.Sum256([]byte(user + "@" + host))
		salt := make([]byte, cachingsha2.SaltLength)
		for i := range salt {
			if salt[i] = 0x21 + sum[i]%94; salt[i] == '$' {
				salt[i] = '%'
			}
		}
		return cachingsha2.Hash(password, salt, f.hashRounds)
	}
	privRow := func(grantee, schema string, privs ...string) {
		for _, p := range privs {
			s.privs = append(s.privs, []driver.Value{[]byte(grantee), []byte(schema), []byte(p)})
		}
	}
	managedRow := func(user, host, password string) []driver.Value {
		return []driver.Value{[]byte(user), []byte(host), []byte("caching_sha2_password"), auth(user, host, password), []byte("N"), nil,
			[]byte(strconv.FormatInt(s.now-86400, 10)), []byte("0"), []byte("0"), noiseJSON}
	}
	userPrivileges := []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert, v1beta1.PrivilegeUpdate, v1beta1.PrivilegeDelete}
	userHosts := []string{"10.0.%", "192.168.1.0/24"}
	items := make([]v1beta1.MysqlDatabase, f.tenants)
	desired := make([]tenantDesired, f.tenants)
	var sharedDBs []string
	for i := range f.tenants {
		db := f.name(i)
		owner := db + "_own"
		m := &items[i]
		m.UID = types.UID(fmt.Sprintf("%s-uid-%05d", f.prefix, i))
		m.Name = db
		m.Spec.DatabaseName = db
		var users []tenantUserInput
		if f.usersEvery > 0 && i%f.usersEvery == 0 {
			entry := v1beta1.MysqlDatabaseUser{SecretName: db + "-rw", Privileges: userPrivileges}
			users = append(users, tenantUserInput{entry: entry, username: db + "_rw", password: "rw-" + db, hosts: userHosts})
		}
		if f.grantsEvery > 0 && i%f.grantsEvery == 0 {
			m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: snapSharedPrincipal, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
		}
		in := newTenantDesired(m, owner, "own-"+db, defaultHosts, users)
		var ledger []v1beta1.MysqlDatabaseUserState
		for _, u := range in.users {
			ledger = append(ledger, readyUserState(u.secretName, u.username, u.hosts))
		}
		stampReadyRecords(&m.Status, owner, defaultHosts, appliedGrantsFor(owner, m.Spec.Grants), ledger)
		m.Status.Phase = v1beta1.MysqlDatabasePhaseReady
		m.Status.ObservedGeneration = m.Generation
		m.Status.LastAppliedHash = fmt.Sprintf("%032x", i)
		m.Status.VerifiedEpoch = "epoch-old"
		in.status = &m.Status
		desired[i] = in

		s.schemata = append(s.schemata, []driver.Value{[]byte(db), []byte("utf8mb4"), []byte("utf8mb4_0900_ai_ci")})
		s.managed[owner] = append(s.managed[owner], managedRow(owner, tenantUserHost, in.owner.password))
		privRow(mysqlAccount{user: owner, host: tenantUserHost}.String(), db, schemaPrivilegeNames...)
		for _, u := range in.users {
			for _, h := range u.hosts {
				s.managed[u.username] = append(s.managed[u.username], managedRow(u.username, h, u.password))
				privRow(mysqlAccount{user: u.username, host: h}.String(), db, "SELECT", "INSERT", "UPDATE", "DELETE")
			}
		}
		if len(m.Spec.Grants) > 0 {
			privRow(mysqlAccount{user: snapSharedPrincipal, host: tenantUserHost}.String(), db, "SELECT")
		}
		if i < f.sharedRestrictions {
			sharedDBs = append(sharedDBs, db)
		}
	}
	shared := snapRestrictionsJSON(append(sharedDBs, noise...))
	s.granted[snapSharedPrincipal] = [][]driver.Value{{[]byte(snapSharedPrincipal), []byte(tenantUserHost), shared}}
	// Rows of other groups' schemas that the read scans and drops.
	for i := range f.tenants / 2 {
		privRow(fmt.Sprintf("'other_%d'@'%%'", i), fmt.Sprintf("other_db_%d", i), "SELECT")
	}
	return items, desired, s
}

// read reads the fixture's snapshot from s, charging res.
func (f snapFixture) read(ctx context.Context, s *snapStatic, items []v1beta1.MysqlDatabase, group types.UID, res *snapshotReservation) (*tenantSnapshot, error) {
	db := s.db()
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	cohort := buildTenantSnapshotCohort(items, "epoch-new")
	startedAt := time.Unix(s.now, 0)
	if s.clock != nil {
		startedAt = s.clock()
	}
	return readTenantSnapshotCharged(ctx, conn, cohort, group, "epoch-new", s.uuid, startedAt, res)
}
