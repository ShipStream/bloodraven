package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// Native tests of tenant verification (opt-in, BLOODRAVEN_MYSQL_NATIVE_TEST=1,
// docker). They drive the real reconciler against real mysql:9.7 servers
// through its production dialers (OpenDB is nil): the interactive dial
// settings for the apply and the bulk-read settings (30 s read timeout, one
// pooled session) for the verification snapshot. The only substitution is
// the network address: a dial to a site's internal Service address is
// routed to that site's container (routeServiceAddresses). The
// caching_sha2_password side
// (real logins against the stored hashes, wrong-password pairing, special
// characters, two hosts, 5k and 10k rounds) is
// TestTenantVerifyNativeCachingSHA2Vectors.

const verifyNativeGroup = "vn"

type verifyNative struct {
	t       *testing.T
	env     *lagNativeEnv
	servers map[string]*lagNativeServer
	addrs   map[string]string
	c       client.Client
	r       *MysqlDatabaseReconciler
}

func newVerifyNative(t *testing.T, sites ...string) *verifyNative {
	t.Helper()
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native tenant verification test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE")
	if image == "" {
		image = defaultMySQLImage
	}
	v := &verifyNative{t: t, env: newLagNativeEnv(t, docker, image), servers: map[string]*lagNativeServer{}, addrs: map[string]string{}}
	for i, site := range sites {
		v.servers[site] = v.env.start(site, i+1)
	}
	for _, site := range sites {
		v.servers[site].waitUp()
		v.addrs[site] = lagNativeAddr(t, v.servers[site])
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: verifyNativeGroup, Namespace: "ns", UID: "vn-group"},
		Spec:       v1beta1.MysqlFailoverGroupSpec{Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "op"}},
	}
	for i, site := range sites {
		fg.Spec.Sites = append(fg.Spec.Sites, v1beta1.SiteSpec{Name: site, ServerID: int64(101 + i), Role: v1beta1.SiteRolePrimaryCandidate})
	}
	op := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "op", Namespace: "ns"},
		Data: map[string][]byte{"username": []byte("root"), "password": []byte(lagNativePassword)}}
	v.c = withMysqlDatabaseIndexes(fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.MysqlDatabase{}, &v1beta1.MysqlFailoverGroup{})).
		WithObjects(fg, op).Build()
	// OpenDB stays nil: the reconciler dials with openMySQL and
	// bulkDialer's openMySQLWith(bulkReadDialOptions), as in production.
	v.r = &MysqlDatabaseReconciler{Client: v.c, Scheme: scheme, Recorder: record.NewFakeRecorder(1024)}
	v.routeServiceAddresses()
	v.publish(sites[0], 1)
	return v
}

// routeServiceAddresses makes the MySQL driver's "tcp" dials to a site's
// internal Service address (the address openAdminConnection dials) reach
// that site's container, so the production dialers run unchanged with
// every dial option they set. Any other address is dialed as the driver
// would dial it. The registration is process-wide and removed when the
// test ends; tests that build a verifyNative must not run in parallel.
func (v *verifyNative) routeServiceAddresses() {
	routes := map[string]string{}
	for site, a := range v.addrs {
		routes[fmt.Sprintf("%s:%d", internalSiteServiceHost(verifyNativeGroup, site, "ns"), mysqlPort)] = a
	}
	mysqldriver.RegisterDialContext("tcp", func(ctx context.Context, addr string) (net.Conn, error) {
		if to, ok := routes[addr]; ok {
			addr = to
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
	v.t.Cleanup(func() { mysqldriver.DeregisterDialContext("tcp") })
}

// publish makes site the settled active site with the identity its server
// reports, as the topology manager would after a promotion.
func (v *verifyNative) publish(site string, generation int64) {
	v.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := v.c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: verifyNativeGroup}, &fg); err != nil {
		v.t.Fatal(err)
	}
	fg.Status.ActiveSite = site
	fg.Status.TopologyGeneration = generation
	fg.Status.Sites = nil
	for name, s := range v.servers {
		state := v1beta1.SiteStateReadOnly
		if name == site {
			state = v1beta1.SiteStateWritable
		}
		fg.Status.Sites = append(fg.Status.Sites, v1beta1.SiteStatus{Name: name, State: state, ServerUUID: s.query("SELECT @@server_uuid")})
	}
	at := metav1.NewTime(time.Now().Add(-time.Second))
	fg.Status.SetLastFailover(&at, site, "")
	fg.Status.SetLastFailoverSequence(generation)
	if err := v.c.Status().Update(context.Background(), &fg); err != nil {
		v.t.Fatal(err)
	}
}

// verifyNativeTenant is one tenant: an owner on '%' and '10.%', a users[]
// entry on the same hosts with limits, and a grants[] principal.
type verifyNativeTenant struct {
	name, db, owner, ownerPass, user, userPass, grantee string
}

func verifyNativeTenantN(i int) verifyNativeTenant {
	return verifyNativeTenant{
		name: fmt.Sprintf("t%02d", i), db: fmt.Sprintf("vn_db_%02d", i),
		owner: fmt.Sprintf("vn_own_%02d", i), ownerPass: fmt.Sprintf(`own'er\pw-%02d`, i),
		user: fmt.Sprintf("vn_usr_%02d", i), userPass: fmt.Sprintf("usr-pw-%02d", i),
		grantee: "vn_reader",
	}
}

// create creates tn's Secrets and CR, with spec applied to the spec when
// set, and reconciles it to Ready on site.
func (v *verifyNative) create(tn verifyNativeTenant, site string, spec ...func(*v1beta1.MysqlDatabaseSpec)) {
	v.t.Helper()
	ctx := context.Background()
	s := v.servers[site]
	s.exec("CREATE USER IF NOT EXISTS 'vn_reader'@'%' IDENTIFIED BY 'reader-pw'")
	objs := []client.Object{
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: tn.name + "-owner", Namespace: "ns"},
			Data: map[string][]byte{"username": []byte(tn.owner), "password": []byte(tn.ownerPass)}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: tn.name + "-user", Namespace: "ns"},
			Data: map[string][]byte{"username": []byte(tn.user), "password": []byte(tn.userPass)}},
		&v1beta1.MysqlDatabase{
			ObjectMeta: metav1.ObjectMeta{Name: tn.name, Namespace: "ns", UID: types.UID("uid-" + tn.name), Generation: 1,
				Finalizers: []string{v1beta1.MysqlDatabaseFinalizer}},
			Spec: v1beta1.MysqlDatabaseSpec{
				FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: verifyNativeGroup},
				DatabaseName:     tn.db,
				Owner:            v1beta1.MysqlDatabaseOwner{SecretName: tn.name + "-owner", Hosts: []string{"%", "10.%"}},
				Users: []v1beta1.MysqlDatabaseUser{{SecretName: tn.name + "-user", Hosts: []string{"%", "10.%"},
					Privileges:     []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert},
					ResourceLimits: &v1beta1.MysqlUserResourceLimits{MaxUserConnections: 5, MaxQueriesPerHour: 100}}},
				Grants: []v1beta1.MysqlDatabaseGrant{{Username: tn.grantee, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}},
			},
		},
	}
	for _, f := range spec {
		f(&objs[2].(*v1beta1.MysqlDatabase).Spec)
	}
	for _, o := range objs {
		if err := v.c.Create(ctx, o); err != nil {
			v.t.Fatal(err)
		}
	}
	v.reconcileReady(tn)
}

func (v *verifyNative) get(tn verifyNativeTenant) *v1beta1.MysqlDatabase {
	v.t.Helper()
	var m v1beta1.MysqlDatabase
	if err := v.c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: tn.name}, &m); err != nil {
		v.t.Fatal(err)
	}
	return &m
}

func (v *verifyNative) reconcileReady(tn verifyNativeTenant) *v1beta1.MysqlDatabase {
	v.t.Helper()
	for range 5 {
		if _, err := v.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: tn.name}}); err != nil {
			v.t.Fatalf("reconcile %s: %v", tn.name, err)
		}
		if m := v.get(tn); m.Status.Phase == v1beta1.MysqlDatabasePhaseReady {
			return m
		}
	}
	m := v.get(tn)
	v.t.Fatalf("%s: phase %s: %s", tn.name, m.Status.Phase, m.Status.Message)
	return nil
}

// forceApply makes the next reconcile take the full path.
func (v *verifyNative) forceApply(tn verifyNativeTenant) {
	v.t.Helper()
	m := v.get(tn)
	m.Status.LastAppliedHash = "force-a-full-apply"
	if err := v.c.Status().Update(context.Background(), m); err != nil {
		v.t.Fatal(err)
	}
}

// verdict runs the verifier against a fresh snapshot of site.
func (v *verifyNative) verdict(tn verifyNativeTenant, site string) verifyResult {
	v.t.Helper()
	ctx := context.Background()
	m := v.get(tn)
	var owner, user corev1.Secret
	_ = v.c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: tn.name + "-owner"}, &owner)
	_ = v.c.Get(ctx, types.NamespacedName{Namespace: "ns", Name: tn.name + "-user"}, &user)
	users := []tenantUserInput{{entry: m.Spec.Users[0], username: string(user.Data["username"]), password: string(user.Data["password"]),
		hosts: m.Spec.Users[0].EffectiveHosts(), secret: &user}}
	s := v.servers[site]
	conn, err := s.db.Conn(ctx)
	if err != nil {
		v.t.Fatal(err)
	}
	defer conn.Close()
	snap, err := readTenantSnapshot(ctx, conn, buildTenantSnapshotCohort([]v1beta1.MysqlDatabase{*m}, "x"), "vn-group", "x",
		s.query("SELECT @@server_uuid"), time.Now())
	if err != nil {
		v.t.Fatalf("snapshot: %v", err)
	}
	defer snap.zero()
	res, err := verifyTenant(ctx, snap, newTenantDesired(m, string(owner.Data["username"]), string(owner.Data["password"]), m.Spec.Owner.EffectiveHosts(), users))
	if err != nil {
		v.t.Fatal(err)
	}
	return res
}

// digest is the tenant's normalised ACL/DD state: schema defaults, every
// account row's plugin, expiry, limits and restrictions, whether its
// password is past its lifetime (the account's password_lifetime, or
// @@default_password_lifetime when it has none), and every explicit schema
// privilege on any spelling. Stored hashes and password_last_changed are
// excluded: every IDENTIFIED BY salts anew and renews the age, also when
// nothing the contract covers changes.
func (v *verifyNative) digest(tn verifyNativeTenant, site string) string {
	v.t.Helper()
	s := v.servers[site]
	ctx := context.Background()
	var b strings.Builder
	rows := func(q string, args ...any) {
		r, err := s.db.QueryContext(ctx, q, args...)
		if err != nil {
			v.t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		cols, _ := r.Columns()
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		for r.Next() {
			if err := r.Scan(ptrs...); err != nil {
				v.t.Fatal(err)
			}
			for _, x := range vals {
				b.WriteString(x.String + "|")
			}
			b.WriteString("\n")
		}
	}
	rows("SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?", tn.db)
	rows("SELECT User, Host, plugin, password_expired, max_user_connections, max_questions, "+
		"COALESCE(JSON_EXTRACT(User_attributes, '$.Restrictions'), JSON_ARRAY()), "+
		"COALESCE(password_last_changed <= NOW() - INTERVAL COALESCE(password_lifetime, @@GLOBAL.default_password_lifetime) DAY "+
		"AND COALESCE(password_lifetime, @@GLOBAL.default_password_lifetime) > 0, 0) AS aged "+
		"FROM mysql.user WHERE User IN (?, ?, ?) ORDER BY User, Host",
		tn.owner, tn.user, tn.grantee)
	rows("SELECT GRANTEE, TABLE_SCHEMA, PRIVILEGE_TYPE FROM information_schema.SCHEMA_PRIVILEGES WHERE TABLE_SCHEMA IN (?, ?) ORDER BY 1, 2, 3",
		tn.db, strings.ReplaceAll(tn.db, "_", `\_`))
	return b.String()
}

func (v *verifyNative) login(site, user, password string) error {
	return cachingSHA2Login(context.Background(), v.addrs[site], user, password)
}

func comCounts(t *testing.T, s *lagNativeServer) map[string]int64 {
	t.Helper()
	r, err := s.db.QueryContext(context.Background(), "SHOW GLOBAL STATUS LIKE 'Com_%'")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	out := map[string]int64{}
	for r.Next() {
		var k, val string
		if err := r.Scan(&k, &val); err != nil {
			t.Fatal(err)
		}
		n, _ := strconv.ParseInt(val, 10, 64)
		out[k] = n
	}
	return out
}

// verifyNativeWrites are the Com_ counters of statements that change ACL or
// data dictionary state.
var verifyNativeWrites = []string{"Com_create_user", "Com_alter_user", "Com_drop_user", "Com_grant", "Com_revoke",
	"Com_create_db", "Com_alter_db", "Com_drop_db", "Com_set_option"}

func writesBetween(before, after map[string]int64) int64 {
	var n int64
	for _, k := range verifyNativeWrites {
		if k == "Com_set_option" {
			continue // the driver's session setup
		}
		n += after[k] - before[k]
	}
	return n
}

// TestTenantVerifyNativeEquivalence runs its own list of single faults
// against a real server: for every case the verdict must match what a full
// apply does, in both directions. verified => the apply changes nothing
// (normalised state unchanged, the Secret's password already logs in);
// drift => the apply changes something (a drift verdict the apply leaves
// unchanged would be repaired again at every failover). It also pins the
// server facts the verifier rests on: GRANT ALL ON db.* yields the 18
// privileges, a schema without a collation gets
// @@default_collation_for_utf8mb4, `utf8` (and a `utf8_*` collation) is
// stored as utf8mb3, re-verification after ALTER USER (a new salt) still
// proves the password, password age under default_password_lifetime, the
// legacy-restriction mirror, and that a restriction on the real schema is
// left alone by both.
func TestTenantVerifyNativeEquivalence(t *testing.T) {
	v := newVerifyNative(t, "iad")
	s := v.servers["iad"]
	type fault struct {
		name  string
		spec  func(*v1beta1.MysqlDatabaseSpec) // the tenant's spec, when not the default
		apply func(tn verifyNativeTenant)
		// premise, when set, checks after apply that the server is in
		// the state the case describes.
		premise func(tn verifyNativeTenant) error
		repair  bool // the full apply changes state the contract covers
		undo    func()
	}
	schemaDefault := func(column string, want string) func(verifyNativeTenant) error {
		return func(tn verifyNativeTenant) error {
			if got := s.query(fmt.Sprintf("SELECT %s FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = '%s'", column, tn.db)); got != want {
				return fmt.Errorf("%s is %q, want %q", column, got, want)
			}
			return nil
		}
	}
	q := func(format string, args ...any) { s.exec(fmt.Sprintf(format, args...)) }
	cases := []fault{
		{name: "healthy", apply: func(verifyNativeTenant) {}},
		{name: "healthy after a re-salting ALTER USER", apply: func(tn verifyNativeTenant) {
			q("ALTER USER '%s'@'%%' IDENTIFIED BY '%s'", tn.user, tn.userPass)
		}},
		{name: "unrelated account and schema", apply: func(tn verifyNativeTenant) {
			q("CREATE USER IF NOT EXISTS 'vn_other'@'%%' IDENTIFIED BY 'x'")
			q("CREATE DATABASE IF NOT EXISTS vn_other_db")
		}},
		{name: "privilege revoked", repair: true, apply: func(tn verifyNativeTenant) {
			q("REVOKE INSERT ON `%s`.* FROM '%s'@'10.%%'", tn.db, tn.user)
		}},
		{name: "extra privilege", repair: true, apply: func(tn verifyNativeTenant) {
			q("GRANT DELETE ON `%s`.* TO '%s'@'%%'", tn.db, tn.user)
		}},
		{name: "extra privilege on a grants[] principal", repair: true, apply: func(tn verifyNativeTenant) {
			q("GRANT UPDATE ON `%s`.* TO '%s'@'%%'", tn.db, tn.grantee)
		}},
		{name: "owner lost one of ALL", repair: true, apply: func(tn verifyNativeTenant) {
			q("REVOKE TRIGGER ON `%s`.* FROM '%s'@'%%'", tn.db, tn.owner)
		}},
		{name: "users[] host account dropped", repair: true, apply: func(tn verifyNativeTenant) {
			q("DROP USER '%s'@'10.%%'", tn.user)
		}},
		{name: "limits changed", repair: true, apply: func(tn verifyNativeTenant) {
			q("ALTER USER '%s'@'%%' WITH MAX_USER_CONNECTIONS 9", tn.user)
		}},
		{name: "collation changed", repair: true, apply: func(tn verifyNativeTenant) {
			q("ALTER DATABASE `%s` COLLATE utf8mb4_bin", tn.db)
		}},
		{name: "password changed", repair: true, apply: func(tn verifyNativeTenant) {
			// Both host accounts: the login oracle matches whichever host
			// pattern the test client's address falls under.
			q("ALTER USER '%s'@'%%' IDENTIFIED BY 'not-the-secret', '%s'@'10.%%' IDENTIFIED BY 'not-the-secret'", tn.owner, tn.owner)
		}},
		{name: "password expired", repair: true, apply: func(tn verifyNativeTenant) {
			q("ALTER USER '%s'@'%%' PASSWORD EXPIRE", tn.user)
		}},
		{name: "legacy escaped-spelling restriction", repair: true, apply: func(tn verifyNativeTenant) {
			q("GRANT SELECT ON *.* TO '%s'@'%%'", tn.owner)
			q("REVOKE SELECT ON `%s`.* FROM '%s'@'%%'", strings.ReplaceAll(tn.db, "_", `\_`), tn.owner)
		}, undo: func() {}},
		{name: "password at its lifetime", repair: true, apply: func(tn verifyNativeTenant) {
			q("SET GLOBAL default_password_lifetime = 1")
			q("UPDATE mysql.user SET password_last_changed = NOW() - INTERVAL 2 DAY WHERE User = '%s'", tn.owner)
			q("FLUSH PRIVILEGES")
		}, undo: func() { q("SET GLOBAL default_password_lifetime = 0") }},
		// MySQL stores the utf8 alias as utf8mb3 and utf8_* collations as
		// utf8mb3_*; the apply's ALTER DATABASE stores the same again, so
		// the verifier must not call it drift.
		{name: "utf8 stored as utf8mb3", spec: func(s *v1beta1.MysqlDatabaseSpec) { s.CharacterSet = "utf8" },
			apply: func(verifyNativeTenant) {}, premise: schemaDefault("DEFAULT_CHARACTER_SET_NAME", "utf8mb3")},
		{name: "utf8_general_ci stored as utf8mb3_general_ci",
			spec:  func(s *v1beta1.MysqlDatabaseSpec) { s.CharacterSet, s.Collation = "utf8", "utf8_general_ci" },
			apply: func(verifyNativeTenant) {}, premise: schemaDefault("DEFAULT_COLLATION_NAME", "utf8mb3_general_ci")},
		// A partial revoke on the tenant's real schema has no provenance:
		// the repair leaves it to its privilege owner (it only lifts
		// legacy escaped spellings), so the verifier must not flag it.
		{name: "real-schema restriction the repair leaves", apply: func(tn verifyNativeTenant) {
			q("GRANT UPDATE ON *.* TO '%s'@'%%'", tn.user)
			q("REVOKE UPDATE ON `%s`.* FROM '%s'@'%%'", tn.db, tn.user)
		}, premise: func(tn verifyNativeTenant) error {
			if got := s.query(fmt.Sprintf("SELECT JSON_EXTRACT(User_attributes, '$.Restrictions[0].Database') FROM mysql.user WHERE User = '%s' AND Host = '%%'", tn.user)); got != `"`+tn.db+`"` {
				return fmt.Errorf("the account's first restriction is on %s, want the real schema %s", got, tn.db)
			}
			return nil
		}},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tn := verifyNativeTenantN(i)
			if tc.spec != nil {
				v.create(tn, "iad", tc.spec)
			} else {
				v.create(tn, "iad")
			}
			if i == 0 {
				// Server facts the verifier rests on.
				if got := s.query(fmt.Sprintf("SELECT COUNT(*) FROM information_schema.SCHEMA_PRIVILEGES WHERE GRANTEE = '''%s''@''%%''' AND TABLE_SCHEMA = '%s'", tn.owner, tn.db)); got != "18" {
					t.Fatalf("GRANT ALL left %s schema privileges, want 18", got)
				}
				if got, want := s.query(fmt.Sprintf("SELECT DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = '%s'", tn.db)),
					s.query("SELECT @@GLOBAL.default_collation_for_utf8mb4"); got != want {
					t.Fatalf("schema collation %s, want @@default_collation_for_utf8mb4 %s", got, want)
				}
			}
			tc.apply(tn)
			if tc.undo != nil {
				defer tc.undo()
			}
			if tc.premise != nil {
				if err := tc.premise(tn); err != nil {
					t.Fatalf("test premise: %v", err)
				}
			}
			res := v.verdict(tn, "iad")
			before := v.digest(tn, "iad")
			loginBefore := v.login("iad", tn.owner, tn.ownerPass)
			changedBefore := s.query(fmt.Sprintf("SELECT UNIX_TIMESTAMP(password_last_changed) FROM mysql.user WHERE User = '%s' AND Host = '%%'", tn.owner))

			v.forceApply(tn)
			v.reconcileReady(tn)
			after := v.digest(tn, "iad")
			changedAfter := s.query(fmt.Sprintf("SELECT UNIX_TIMESTAMP(password_last_changed) FROM mysql.user WHERE User = '%s' AND Host = '%%'", tn.owner))
			if err := v.login("iad", tn.owner, tn.ownerPass); err != nil {
				t.Fatalf("after the apply the Secret's password does not log in: %v", err)
			}
			applyChanged := before != after || loginBefore != nil
			t.Logf("verdict %s %q; apply changed state: %v", res.verdict, res.findings, applyChanged)
			switch {
			case res.verdict == verdictVerified && applyChanged:
				t.Fatalf("FALSE VERIFIED: the apply changed state the verifier certified\nbefore:\n%s\nafter:\n%s\nlogin before: %v", before, after, loginBefore)
			case res.verdict == verdictVerified && tc.name == "password at its lifetime":
				t.Fatal("an aged password was verified")
			case tc.repair && res.verdict != verdictDrift:
				t.Fatalf("a fault the apply repairs was %s, want drift", res.verdict)
			case res.verdict == verdictDrift && !applyChanged:
				t.Fatalf("PERPETUAL DRIFT: drift verdict %q but the apply changed nothing, so every failover would repair it again\nstate:\n%s", res.findings, after)
			case !tc.repair && res.verdict != verdictVerified:
				t.Fatalf("a healthy tenant was %s: %q", res.verdict, res.findings)
			}
			if tc.name == "password at its lifetime" && changedAfter <= changedBefore {
				t.Fatalf("the apply did not renew password_last_changed (%s -> %s)", changedBefore, changedAfter)
			}
			if res := v.verdict(tn, "iad"); res.verdict != verdictVerified {
				t.Fatalf("after the apply the tenant is %s: %q", res.verdict, res.findings)
			}
		})
	}
}

// TestTenantFailoverVerifyNative: two real servers, iad replicating to
// pdx. A lossy promotion (pdx stopped receiving before t00's password
// rotation) is repaired on pdx — the rotated password logs in there — and
// the lossless tenants are verified with zero ACL or schema writes on pdx
// (Com_ counter deltas).
func TestTenantFailoverVerifyNative(t *testing.T) {
	v := newVerifyNative(t, "iad", "pdx")
	iad, pdx := v.servers["iad"], v.servers["pdx"]
	iad.exec("CREATE USER 'repl'@'%' IDENTIFIED BY '" + lagNativePassword + "'")
	iad.exec("GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'")
	pdx.replicateFrom(iad, 0)
	pdx.exec("SET GLOBAL super_read_only = ON")

	tenants := []verifyNativeTenant{verifyNativeTenantN(0), verifyNativeTenantN(1), verifyNativeTenantN(2)}
	for _, tn := range tenants {
		v.create(tn, "iad")
	}
	workloadWaitGTID(t, pdx, iad)

	// pdx misses t00's rotation.
	pdx.exec("STOP REPLICA")
	var owner corev1.Secret
	if err := v.c.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: tenants[0].name + "-owner"}, &owner); err != nil {
		t.Fatal(err)
	}
	owner.Data["password"] = []byte("rotated-pw")
	if err := v.c.Update(context.Background(), &owner); err != nil {
		t.Fatal(err)
	}
	v.reconcileReady(tenants[0])
	if err := v.login("pdx", tenants[0].owner, "rotated-pw"); err == nil {
		t.Fatal("test premise broken: pdx has the rotated password")
	}

	// Promote pdx.
	pdx.exec("RESET REPLICA ALL")
	pdx.exec("SET GLOBAL super_read_only = OFF")
	pdx.exec("SET GLOBAL read_only = OFF")
	pdx.exec("SET GLOBAL partial_revokes = ON")
	v.publish("pdx", 2)

	before := comCounts(t, pdx)
	for _, tn := range tenants[1:] {
		m := v.reconcileReady(tn)
		if m.Status.ActiveSite != "pdx" || m.Status.VerifiedEpoch == "" {
			t.Fatalf("%s: not verified on pdx: %q %q", tn.name, m.Status.ActiveSite, m.Status.VerifiedEpoch)
		}
	}
	if n := writesBetween(before, comCounts(t, pdx)); n != 0 {
		t.Fatalf("verifying lossless tenants wrote %d ACL/schema statements on the new primary", n)
	}

	before = comCounts(t, pdx)
	m := v.reconcileReady(tenants[0])
	if n := writesBetween(before, comCounts(t, pdx)); n == 0 {
		t.Fatal("the lossy tenant was not repaired")
	}
	if m.Status.ActiveSite != "pdx" {
		t.Fatal("receipt not on pdx after the repair")
	}
	if err := v.login("pdx", tenants[0].owner, "rotated-pw"); err != nil {
		t.Fatalf("the rotated password does not log in on the new primary: %v", err)
	}
}

// TestTenantPasswordPolicyNative characterises why the healthy path must
// not reassert passwords: under password_history or
// password_reuse_interval, ALTER USER ... IDENTIFIED BY <the same
// password> — what every re-apply issues — is refused (ER 3638), so a
// reapplying sweep would fail tenants at every failover. Verification
// issues no ALTER USER and verifies them.
func TestTenantPasswordPolicyNative(t *testing.T) {
	v := newVerifyNative(t, "iad")
	s := v.servers["iad"]
	for i, policy := range []string{"password_history = 1", "password_reuse_interval = 365"} {
		t.Run(policy, func(t *testing.T) {
			tn := verifyNativeTenantN(20 + i)
			v.create(tn, "iad")
			s.exec("SET GLOBAL " + policy)
			defer s.exec("SET GLOBAL password_history = 0")
			defer s.exec("SET GLOBAL password_reuse_interval = 0")
			stmts, err := renderOwnerUserStatements(tn.owner, tn.ownerPass, []string{"%", "10.%"})
			if err != nil {
				t.Fatal(err)
			}
			// A new password under the policy: the history now holds it.
			var myErr *mysqldriver.MySQLError
			_, err = s.db.ExecContext(context.Background(), stmts[1])
			switch {
			case err == nil:
				// Accepted once (the history did not hold it yet); the
				// second reassertion is what a later failover issues.
				_, err = s.db.ExecContext(context.Background(), stmts[1])
				if !errors.As(err, &myErr) || myErr.Number != 3638 {
					t.Fatalf("reasserting the same password under %s: %v, want error 3638", policy, err)
				}
			case errors.As(err, &myErr) && myErr.Number == 3638:
			default:
				t.Fatalf("reasserting the same password under %s: %v", policy, err)
			}
			if res := v.verdict(tn, "iad"); res.verdict != verdictVerified {
				t.Fatalf("verification under %s: %s %q", policy, res.verdict, res.findings)
			}
		})
	}
}
