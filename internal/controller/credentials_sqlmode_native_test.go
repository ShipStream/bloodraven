package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// Native tests of #398 (opt-in, BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker):
// passwords with a backslash on servers whose global sql_mode includes
// NO_BACKSLASH_ESCAPES. The reconcilers run with their production dialers
// (openMySQL and the snapshot's bulk dialer, both pinned through the DSN
// parameter); only the address is routed to the test's containers.

// nativeNoBackslashModes are global sql_mode values with the flag at the
// start, in the middle, at the end and alone: the pin removes it from each.
var nativeNoBackslashModes = []string{
	"NO_BACKSLASH_ESCAPES,STRICT_TRANS_TABLES",
	"STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES,NO_ENGINE_SUBSTITUTION",
	"STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES",
	"NO_BACKSLASH_ESCAPES",
}

func requireMySQLNative(t *testing.T) string {
	t.Helper()
	if os.Getenv("BLOODRAVEN_MYSQL_NATIVE_TEST") != "1" {
		t.Skip("opt-in native sql_mode test (BLOODRAVEN_MYSQL_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	return docker
}

func nativeMySQLImage() string {
	if image := os.Getenv("BLOODRAVEN_MYSQL_NATIVE_IMAGE"); image != "" {
		return image
	}
	return defaultMySQLImage
}

// unpinnedSession runs statements on one root session that keeps the
// server's global sql_mode, as every session of an operator before #398
// did.
func (s *lagNativeServer) unpinnedSession(statements ...string) {
	s.env.t.Helper()
	s.session(append([]string{"SET SESSION sql_mode = @@GLOBAL.sql_mode"}, statements...)...)
}

// pinnedSession runs statements on one root session pinned as the
// operator's sessions now are.
func (s *lagNativeServer) pinnedSession(statements ...string) {
	s.env.t.Helper()
	s.session(append([]string{mysql.SetSessionSQLModeStatement}, statements...)...)
}

// routeGroupAddresses makes the MySQL driver's dials to each group's
// internal Service address of a site reach that site's container, so the
// production dialers run unchanged. Process-wide; the tests that use it
// do not run in parallel.
func routeGroupAddresses(t *testing.T, namespace string, groups []string, servers map[string]*lagNativeServer) {
	t.Helper()
	routes := map[string]string{}
	for _, group := range groups {
		for site, s := range servers {
			routes[fmt.Sprintf("%s:%d", internalSiteServiceHost(group, site, namespace), mysqlPort)] = lagNativeAddr(t, s)
		}
	}
	mysqldriver.RegisterDialContext("tcp", func(ctx context.Context, addr string) (net.Conn, error) {
		if to, ok := routes[addr]; ok {
			addr = to
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
	t.Cleanup(func() { mysqldriver.DeregisterDialContext("tcp") })
}

// TestTenantPasswordNoBackslashEscapesNative: under each placement of
// NO_BACKSLASH_ESCAPES in the global sql_mode, a tenant whose owner and
// users[] passwords contain a backslash and a single quote is stored with
// the Secret's passwords: they log in and the doubled form does not, the
// verifier proves the stored hashes, a replica applying the binlogged
// statements accepts the same logins, and a second reconcile writes
// nothing.
func TestTenantPasswordNoBackslashEscapesNative(t *testing.T) {
	v := newVerifyNative(t, "iad", "pdx")
	iad, pdx := v.servers["iad"], v.servers["pdx"]
	iad.exec("CREATE USER 'repl'@'%' IDENTIFIED BY '" + lagNativePassword + "'")
	iad.exec("GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%'")
	pdx.replicateFrom(iad, 0)
	pdx.exec("SET GLOBAL super_read_only = ON")

	for i, mode := range nativeNoBackslashModes {
		t.Run(mode, func(t *testing.T) {
			for _, s := range []*lagNativeServer{iad, pdx} {
				s.exec("SET GLOBAL sql_mode = '" + mode + "'")
			}
			tn := verifyNativeTenantN(40 + i)
			tn.userPass = fmt.Sprintf(`us\er'pw-%02d`, 40+i)
			if !strings.Contains(tn.ownerPass, `\`) || !strings.Contains(tn.ownerPass, "'") {
				t.Fatalf("test premise broken: owner password %q", tn.ownerPass)
			}
			v.create(tn, "iad")
			workloadWaitGTID(t, pdx, iad)

			for _, site := range []string{"iad", "pdx"} {
				for _, acct := range [][2]string{{tn.owner, tn.ownerPass}, {tn.user, tn.userPass}} {
					if err := v.login(site, acct[0], acct[1]); err != nil {
						t.Fatalf("%s: %s does not log in with the Secret's password: %v", site, acct[0], err)
					}
					if err := v.login(site, acct[0], doubledBackslashes(acct[1])); err == nil {
						t.Fatalf("%s: %s logs in with the doubled password", site, acct[0])
					}
				}
			}
			if res := v.verdict(tn, "iad"); res.verdict != verdictVerified {
				t.Fatalf("verifier on iad: %s %q", res.verdict, res.findings)
			}
			before := comCounts(t, iad)
			v.reconcileReady(tn)
			if n := writesBetween(before, comCounts(t, iad)); n != 0 {
				t.Fatalf("a second reconcile wrote %d ACL/schema statements", n)
			}
		})
	}
	for _, s := range []*lagNativeServer{iad, pdx} {
		s.exec("SET GLOBAL sql_mode = DEFAULT")
	}
}

// TestTenantPasswordPolicyUnderPinNative: the pin removes one flag and
// nothing else, so the server's password policies still apply to the
// tenant path's statements: validate_password refuses a weak password and
// password_history refuses reusing one.
func TestTenantPasswordPolicyUnderPinNative(t *testing.T) {
	v := newVerifyNative(t, "iad")
	s := v.servers["iad"]
	s.exec("SET GLOBAL sql_mode = 'STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES'")
	s.exec("INSTALL COMPONENT 'file://component_validate_password'")
	t.Cleanup(func() { _, _ = s.db.Exec("UNINSTALL COMPONENT 'file://component_validate_password'") })
	s.exec("SET GLOBAL validate_password.policy = MEDIUM")

	db, err := openMySQL(context.Background(), "root", lagNativePassword, lagNativeAddr(t, s), "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var mode string
	if err := db.QueryRow("SELECT @@SESSION.sql_mode").Scan(&mode); err != nil || strings.Contains(mode, "NO_BACKSLASH_ESCAPES") {
		t.Fatalf("admin session sql_mode = %q, %v; want the pin", mode, err)
	}
	weak, err := renderOwnerUserStatements("vp_weak", `we\ak`, []string{"%"})
	if err != nil {
		t.Fatal(err)
	}
	var myErr *mysqldriver.MySQLError
	if _, err := db.Exec(weak[0]); !errors.As(err, &myErr) || myErr.Number != 1819 {
		t.Fatalf("a weak password under the pin: %v; want error 1819 from validate_password", err)
	}
	strong, err := renderOwnerUserStatements("vp_strong", `Str0ng\Pass'word-1`, []string{"%"})
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range strong {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("a strong password under the pin: %v", err)
		}
	}
	if err := v.login("iad", "vp_strong", `Str0ng\Pass'word-1`); err != nil {
		t.Fatalf("the Secret's password does not log in: %v", err)
	}
	s.exec("SET GLOBAL password_history = 1")
	defer s.exec("SET GLOBAL password_history = 0")
	// The first reassertion may be accepted (the history did not hold the
	// password yet); the second is what a reapply would issue.
	_, err = db.Exec(strong[1])
	if err == nil {
		_, err = db.Exec(strong[1])
	}
	if !errors.As(err, &myErr) || myErr.Number != 3638 {
		t.Fatalf("reusing the password under the pin and password_history: %v; want error 3638", err)
	}
}

const (
	encNativeNS       = "ns"
	encNativeOpPW     = "op-pw"
	encNativeReplPW   = `re\pl`
	encNativeRacePW   = `ra\ce`
	encNativeROPW     = `r\o`
	encNativeBKPW     = `b\k`
	encNativeMonPW    = "plain-mon"
	encNativeHandSet  = "set-by-hand"
	encNativeReplOpts = "REPLICATION SLAVE, REPLICATION CLIENT, BACKUP_ADMIN, CLONE_ADMIN"
)

// encNative is the credential encoding check against real servers.
type encNative struct {
	t   *testing.T
	c   ctrlclient.Client
	r   *MysqlFailoverGroupReconciler
	rec *record.FakeRecorder
}

func (e *encNative) group(name string) *v1beta1.MysqlFailoverGroup {
	e.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := e.c.Get(context.Background(), types.NamespacedName{Namespace: encNativeNS, Name: name}, &fg); err != nil {
		e.t.Fatal(err)
	}
	return &fg
}

// markRolesCurrent records the group's role pass as done for its current
// Secrets: an upgraded install whose Secrets did not change.
func (e *encNative) markRolesCurrent(name string) {
	e.t.Helper()
	fg := e.group(name)
	hash, err := e.r.computeCredentialHash(context.Background(), fg)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.r.setCredentialAnnotation(context.Background(), fg, v1beta1.CredentialHashAnnotation, hash); err != nil {
		e.t.Fatal(err)
	}
}

func (e *encNative) reconcile(name string) {
	e.t.Helper()
	if err := e.r.reconcileCredentials(context.Background(), e.group(name)); err != nil {
		e.t.Fatalf("reconcileCredentials(%s): %v", name, err)
	}
}

func (e *encNative) dropCheckpoint(name string) {
	e.t.Helper()
	fg := e.group(name)
	base := fg.DeepCopy()
	delete(fg.Annotations, v1beta1.CredentialEncodingCheckedAnnotation)
	if err := e.c.Patch(context.Background(), fg, metadataPatch(base)); err != nil {
		e.t.Fatal(err)
	}
}

func (e *encNative) events() []string {
	var out []string
	for {
		select {
		case ev := <-e.rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func globalStatus(t *testing.T, s *lagNativeServer, name string) string {
	t.Helper()
	var k, v string
	if err := s.db.QueryRow("SHOW GLOBAL STATUS LIKE '"+name+"'").Scan(&k, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// receiver returns the replica's receiver state and last error number.
func receiver(t *testing.T, s *lagNativeServer) (string, int) {
	t.Helper()
	var state string
	var errno int
	if err := s.db.QueryRow("SELECT SERVICE_STATE, LAST_ERROR_NUMBER FROM performance_schema.replication_connection_status").
		Scan(&state, &errno); err != nil {
		t.Fatal(err)
	}
	return state, errno
}

// waitReceiver waits until the replica's receiver state and last error
// satisfy cond.
func waitReceiver(t *testing.T, s *lagNativeServer, what string, timeout time.Duration, cond func(state string, errno int) bool) {
	t.Helper()
	lagNativeWait(t, s.alias+" receiver "+what, timeout, func() bool {
		state, errno := receiver(t, s)
		return cond(state, errno)
	})
}

func storedEncodingOn(t *testing.T, s *lagNativeServer, user, password string, replication bool) storedEncoding {
	t.Helper()
	st, err := readStoredEncoding(context.Background(), s.db, credentialEncodingAccount{user: user, password: password, replication: replication})
	if err != nil {
		t.Fatal(err)
	}
	return st.encoding
}

func loginNative(t *testing.T, s *lagNativeServer, user, password string) error {
	t.Helper()
	return cachingSHA2Login(context.Background(), lagNativeAddr(t, s), user, password)
}

// TestCredentialEncodingMigrationNative runs the one-time credential
// encoding check (credential_encoding.go) against mysql:9.7 servers whose
// global sql_mode includes NO_BACKSLASH_ESCAPES, with the accounts created
// as an operator before #398 created them (escapeSingleQuotes on unpinned
// sessions: backslashes stored doubled), and a replica channel that
// authenticated with the doubled replication password.
func TestCredentialEncodingMigrationNative(t *testing.T) {
	docker := requireMySQLNative(t)
	env := newLagNativeEnv(t, docker, nativeMySQLImage())
	mode := "--sql-mode=STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES,NO_ENGINE_SUBSTITUTION"
	iad, pdx, dfw := env.start("iad", 101, mode), env.start("pdx", 102, mode), env.start("dfw", 103, mode)
	for _, s := range []*lagNativeServer{iad, pdx, dfw} {
		s.waitUp()
	}
	ctx := context.Background()

	// The accounts, as the init script and reconcileRole of an older
	// operator left them.
	esc := escapeSingleQuotes
	iad.unpinnedSession(
		"CREATE USER 'bloodraven'@'%' IDENTIFIED BY '"+esc(encNativeOpPW)+"'",
		"GRANT ALL PRIVILEGES ON *.* TO 'bloodraven'@'%' WITH GRANT OPTION",
		"CREATE USER 'replicator'@'%' IDENTIFIED BY '"+esc(encNativeReplPW)+"'",
		"GRANT "+encNativeReplOpts+" ON *.* TO 'replicator'@'%'",
		"CREATE USER 'racer'@'%' IDENTIFIED BY '"+esc(encNativeRacePW)+"' FAILED_LOGIN_ATTEMPTS 3 PASSWORD_LOCK_TIME 1",
		"GRANT "+encNativeReplOpts+" ON *.* TO 'racer'@'%'",
		// A doubled role account under failed-login tracking: the check
		// must not lock it, so it makes no login attempt.
		"CREATE USER 'ro_user'@'%' IDENTIFIED BY '"+esc(encNativeROPW)+"' FAILED_LOGIN_ATTEMPTS 1 PASSWORD_LOCK_TIME 1",
		"GRANT SELECT, SHOW VIEW, SHOW DATABASES, PROCESS ON *.* TO 'ro_user'@'%'",
		"CREATE USER 'mon_user'@'%' IDENTIFIED BY '"+encNativeMonPW+"'",
		"GRANT PROCESS, REPLICATION CLIENT ON *.* TO 'mon_user'@'%'",
	)
	// A backslash account already stored as its Secret's (created on a
	// pinned session), under failed-login tracking: a login attempt by the
	// check with the wrong form would lock it.
	iad.pinnedSession(
		"CREATE USER 'bk_user'@'%' IDENTIFIED BY '"+esc(encNativeBKPW)+"' FAILED_LOGIN_ATTEMPTS 1 PASSWORD_LOCK_TIME 1",
		"GRANT SELECT, LOCK TABLES, SHOW VIEW, EVENT, TRIGGER, RELOAD, BACKUP_ADMIN, REPLICATION CLIENT ON *.* TO 'bk_user'@'%'",
	)
	if got := storedEncodingOn(t, iad, "replicator", encNativeReplPW, true); got != storedDoubled {
		t.Fatalf("test premise broken: the replication account is stored %v, not doubled", got)
	}
	// pdx replicates as the replication account with the doubled password,
	// as the older operator's CHANGE REPLICATION SOURCE sent it.
	pdx.unpinnedSession(fmt.Sprintf("CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s', SOURCE_USER='replicator', SOURCE_PASSWORD='%s', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1, SOURCE_CONNECT_RETRY=1",
		iad.alias, esc(encNativeReplPW)), "START REPLICA")
	workloadWaitGTID(t, pdx, iad)
	pdx.exec("SET GLOBAL super_read_only = ON")
	waitReceiver(t, pdx, "connected", 30*time.Second, func(state string, _ int) bool { return state == "ON" })

	// The groups. "cm" replicates as the dedicated replicator account;
	// "race" (used last) as racer.
	scheme := testScheme()
	secret := func(name string, data map[string]string) *corev1.Secret {
		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: encNativeNS, Name: name}, Data: map[string][]byte{}}
		for k, v := range data {
			s.Data[k] = []byte(v)
		}
		return s
	}
	group := func(name, opSecret string) *v1beta1.MysqlFailoverGroup {
		fg := &v1beta1.MysqlFailoverGroup{
			ObjectMeta: metav1.ObjectMeta{Namespace: encNativeNS, Name: name, UID: types.UID("uid-" + name)},
			Spec: v1beta1.MysqlFailoverGroupSpec{
				Credentials: v1beta1.CredentialsSpec{OperatorSecretName: opSecret},
				Sites: []v1beta1.SiteSpec{
					{Name: "iad", ServerID: 101, Role: v1beta1.SiteRolePrimaryCandidate},
					{Name: "pdx", ServerID: 102, Role: v1beta1.SiteRolePrimaryCandidate},
				},
			},
		}
		fg.Status.ActiveSite = "iad"
		return fg
	}
	cm := group("cm", "cm-op")
	cm.Spec.Credentials.ReadOnlySecretName = "cm-ro"
	cm.Spec.Credentials.BackupSecretName = "cm-bk"
	cm.Spec.Credentials.MonitorSecretName = "cm-mon"
	race := group("race", "race-op")
	objs := []ctrlclient.Object{cm, race,
		secret("cm-op", map[string]string{"username": "bloodraven", "password": encNativeOpPW, "MYSQL_ROOT_PASSWORD": lagNativePassword,
			replicationUserKey: "replicator", replicationPasswordKey: encNativeReplPW}),
		secret("cm-ro", map[string]string{"username": "ro_user", "password": encNativeROPW}),
		secret("cm-bk", map[string]string{"username": "bk_user", "password": encNativeBKPW}),
		secret("cm-mon", map[string]string{"username": "mon_user", "password": encNativeMonPW}),
		secret("race-op", map[string]string{"username": "bloodraven", "password": encNativeOpPW,
			replicationUserKey: "racer", replicationPasswordKey: encNativeRacePW}),
	}
	rec := record.NewFakeRecorder(64)
	c := withMysqlDatabaseIndexes(fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...)).Build()
	e := &encNative{t: t, c: c, rec: rec, r: &MysqlFailoverGroupReconciler{Client: c, Scheme: scheme, Recorder: rec}}
	routeGroupAddresses(t, encNativeNS, []string{"cm", "race"}, map[string]*lagNativeServer{"iad": iad, "pdx": pdx})

	// The repair, under password_history=1: the history holds only the
	// doubled forms, so setting the Secret's password is allowed, while
	// any ALTER of an unchanged account would be refused.
	iad.exec("SET GLOBAL password_history = 1")
	defer iad.exec("SET GLOBAL password_history = 0")
	changed := func(user string) string {
		return iad.query("SELECT CAST(password_last_changed AS CHAR) FROM mysql.user WHERE User = '" + user + "' AND Host = '%'")
	}
	monChanged, bkChanged := changed("mon_user"), changed("bk_user")
	altersBefore := globalStatus(t, iad, "Com_alter_user")
	abortedBefore := globalStatus(t, iad, "Aborted_connects")
	time.Sleep(1100 * time.Millisecond) // password_last_changed has one-second resolution

	e.markRolesCurrent("cm")
	e.reconcile("cm")

	t.Run("repairs only the doubled accounts", func(t *testing.T) {
		if got := e.group("cm").Annotations[v1beta1.CredentialEncodingCheckedAnnotation]; !strings.HasSuffix(got, "@iad") {
			t.Fatalf("checkpoint = %q; want it written for iad", got)
		}
		if a, b := altersBefore, globalStatus(t, iad, "Com_alter_user"); mustAtoi(t, b)-mustAtoi(t, a) != 2 {
			t.Fatalf("Com_alter_user went from %s to %s; want two repairs (ro_user, replicator)", a, b)
		}
		if changed("mon_user") != monChanged || changed("bk_user") != bkChanged {
			t.Fatal("an account that needed no repair was altered")
		}
		if a, b := abortedBefore, globalStatus(t, iad, "Aborted_connects"); a != b {
			t.Fatalf("Aborted_connects went from %s to %s: the check attempted a login", a, b)
		}
		for _, acct := range []struct {
			user, pw    string
			replication bool
		}{{"ro_user", encNativeROPW, false}, {"replicator", encNativeReplPW, true}, {"bk_user", encNativeBKPW, false}} {
			if got := storedEncodingOn(t, iad, acct.user, acct.pw, acct.replication); got != storedAsSecret {
				t.Fatalf("%s reads back as %v; want the Secret's password", acct.user, got)
			}
		}
		// The accounts under FAILED_LOGIN_ATTEMPTS 1 are not locked: the
		// Secret's password logs in. (Logins with a wrong form would lock
		// them, so none is tried.)
		for _, acct := range [][2]string{{"ro_user", encNativeROPW}, {"bk_user", encNativeBKPW}} {
			if err := loginNative(t, iad, acct[0], acct[1]); err != nil {
				t.Fatalf("%s: %v", acct[0], err)
			}
		}
		// The replication account authenticates with both forms.
		for _, pw := range []string{encNativeReplPW, doubledBackslashes(encNativeReplPW)} {
			if err := loginNative(t, iad, "replicator", pw); err != nil {
				t.Fatalf("replicator with %q: %v", pw, err)
			}
		}
		// The repair replicated, with the secondary password.
		workloadWaitGTID(t, pdx, iad)
		if got := storedEncodingOn(t, pdx, "replicator", encNativeReplPW, true); got != storedAsSecret {
			t.Fatalf("pdx: replicator reads back as %v", got)
		}
		if keys := pdx.query("SELECT JSON_KEYS(User_attributes) FROM mysql.user WHERE User = 'replicator' AND Host = '%'"); !strings.Contains(keys, "additional_password") {
			t.Fatalf("pdx: replicator has no secondary password: %s", keys)
		}
	})

	t.Run("the running channel survives the repair and reconnects", func(t *testing.T) {
		if state, errno := receiver(t, pdx); state != "ON" || errno != 0 {
			t.Fatalf("pdx receiver after the repair: %s, error %d", state, errno)
		}
		pdx.exec("STOP REPLICA IO_THREAD")
		pdx.exec("START REPLICA IO_THREAD")
		iad.exec("CREATE DATABASE IF NOT EXISTS reconnect_probe")
		workloadWaitGTID(t, pdx, iad)
		if state, errno := receiver(t, pdx); state != "ON" || errno != 0 {
			t.Fatalf("pdx receiver after a reconnect with the doubled password: %s, error %d", state, errno)
		}
	})

	t.Run("an interrupted check repeats no repair", func(t *testing.T) {
		e.dropCheckpoint("cm")
		before := globalStatus(t, iad, "Com_alter_user")
		e.reconcile("cm")
		if after := globalStatus(t, iad, "Com_alter_user"); after != before {
			t.Fatalf("Com_alter_user went from %s to %s; a repaired account must not be altered again", before, after)
		}
		if err := loginNative(t, iad, "replicator", doubledBackslashes(encNativeReplPW)); err != nil {
			t.Fatalf("the doubled secondary password was dropped: %v", err)
		}
		if ev := e.events(); len(ev) != 0 {
			t.Fatalf("events: %q", ev)
		}
	})

	// F2: the repair landed but the reconcile ended before it recorded
	// anything, while a changed Secret also left the role pass pending.
	// Under password_history=1 the restart must not set any role's
	// unchanged password again (ER 3638 on ro_user, whose Secret password
	// the repair entered into the history, on every reconcile), yet it
	// still applies the roles' grants.
	t.Run("an interrupted check with the role pass pending sets no password again", func(t *testing.T) {
		e.dropCheckpoint("cm")
		fg := e.group("cm")
		base := fg.DeepCopy()
		delete(fg.Annotations, v1beta1.CredentialHashAnnotation)
		if err := e.c.Patch(ctx, fg, metadataPatch(base)); err != nil {
			t.Fatal(err)
		}
		iad.exec("REVOKE REPLICATION CLIENT ON *.* FROM 'mon_user'@'%'")
		alters, aborted := globalStatus(t, iad, "Com_alter_user"), globalStatus(t, iad, "Aborted_connects")
		e.reconcile("cm")
		if after := globalStatus(t, iad, "Com_alter_user"); after != alters {
			t.Fatalf("Com_alter_user went from %s to %s; no account's password changed", alters, after)
		}
		if after := globalStatus(t, iad, "Aborted_connects"); after != aborted {
			t.Fatalf("Aborted_connects went from %s to %s: the role pass attempted a login", aborted, after)
		}
		if grants := iad.query("SHOW GRANTS FOR 'mon_user'@'%'"); !strings.Contains(grants, "REPLICATION CLIENT") {
			t.Fatalf("the role pass did not apply mon_user's grants: %s", grants)
		}
		if e.group("cm").Annotations[v1beta1.CredentialHashAnnotation] == "" {
			t.Fatal("the role pass was not recorded")
		}
		if err := loginNative(t, iad, "replicator", doubledBackslashes(encNativeReplPW)); err != nil {
			t.Fatalf("the doubled secondary password was dropped: %v", err)
		}
		if ev := e.events(); len(ev) != 0 {
			t.Fatalf("events: %q", ev)
		}
	})

	t.Run("a password changed by hand is a finding, not a write", func(t *testing.T) {
		iad.exec("ALTER USER 'ro_user'@'%' IDENTIFIED BY '" + encNativeHandSet + "'")
		e.dropCheckpoint("cm")
		before := globalStatus(t, iad, "Com_alter_user")
		e.reconcile("cm")
		if after := globalStatus(t, iad, "Com_alter_user"); after != before {
			t.Fatalf("Com_alter_user went from %s to %s; a finding must not write", before, after)
		}
		ev := e.events()
		if len(ev) != 1 || !strings.Contains(ev[0], v1beta1.EventCredentialEncodingNotRepaired) || !strings.Contains(ev[0], `"ro_user"`) {
			t.Fatalf("events = %q; want one CredentialEncodingNotRepaired for ro_user", ev)
		}
		e.reconcile("cm")
		if ev := e.events(); len(ev) != 0 {
			t.Fatalf("the finding was recorded again: %q", ev)
		}
		if err := loginNative(t, iad, "ro_user", encNativeHandSet); err != nil {
			t.Fatalf("the hand-set password no longer logs in: %v", err)
		}
	})

	// A re-point between the upgrade and the check: dfw is re-pointed by
	// the production (pinned) CHANGE REPLICATION SOURCE with the Secret's
	// password, which racer does not hold yet. Its IO thread's failed
	// attempts lock the account under FAILED_LOGIN_ATTEMPTS 3: that is
	// what the IO thread's own retries cost. The repair clears that
	// temporary lock, and the channel connects.
	t.Run("a re-point racing the check connects after the repair", func(t *testing.T) {
		if err := dfw.checker.ChangeReplicationSource(ctx, mysql.ReplicationSourceOpts{Host: iad.alias, User: "racer", Password: encNativeRacePW}); err != nil {
			t.Fatal(err)
		}
		dfw.exec("CHANGE REPLICATION SOURCE TO SOURCE_CONNECT_RETRY = 1, SOURCE_RETRY_COUNT = 86400")
		dfw.exec("START REPLICA")
		waitReceiver(t, dfw, "refused with 1045", 30*time.Second, func(_ string, errno int) bool { return errno == 1045 || errno == 3955 })
		waitReceiver(t, dfw, "locked out (3955)", 30*time.Second, func(_ string, errno int) bool { return errno == 3955 })
		e.markRolesCurrent("race")
		alters := globalStatus(t, iad, "Com_alter_user")
		e.reconcile("race")
		if got := storedEncodingOn(t, iad, "racer", encNativeRacePW, true); got != storedAsSecret {
			t.Fatalf("racer reads back as %v", got)
		}
		// F3: the password and the unlock are one statement (ALTER USER
		// ... RETAIN CURRENT PASSWORD ACCOUNT UNLOCK), atomic, so a lost
		// connection cannot leave the lock behind a finished check.
		if after := globalStatus(t, iad, "Com_alter_user"); mustAtoi(t, after)-mustAtoi(t, alters) != 1 {
			t.Fatalf("Com_alter_user went from %s to %s; want the repair and the unlock in one statement", alters, after)
		}
		if keys := iad.query("SELECT JSON_KEYS(User_attributes) FROM mysql.user WHERE User = 'racer' AND Host = '%'"); !strings.Contains(keys, "additional_password") {
			t.Fatalf("racer has no secondary password after the combined statement: %s", keys)
		}
		waitReceiver(t, dfw, "connected after the repair", 30*time.Second, func(state string, errno int) bool { return state == "ON" && errno == 0 })
		workloadWaitGTID(t, dfw, iad)
	})

	// A clone authenticates with the repaired replication account: the
	// pinned CLONE INSTANCE sends the Secret's password.
	t.Run("a clone authenticates with the repaired account", func(t *testing.T) {
		dfw.exec("STOP REPLICA")
		dfw.exec("RESET REPLICA ALL")
		for _, s := range []*lagNativeServer{iad, dfw} {
			if err := s.checker.EnsureClonePlugin(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if err := dfw.checker.SetCloneDonorList(ctx, iad.alias+":3306"); err != nil {
			t.Fatal(err)
		}
		err := dfw.checker.CloneInstance(ctx, "replicator", iad.alias, encNativeReplPW, false, 600)
		if err != nil && !isCloneConnectionDrop(err) {
			t.Fatalf("CLONE INSTANCE as the repaired replication account: %v", err)
		}
		// The recipient stops to install the clone; start it again.
		lagNativeWait(t, dfw.name+" to stop", 2*time.Minute, func() bool {
			out, _ := exec.Command(docker, "inspect", "-f", "{{.State.Running}}", dfw.name).Output()
			return strings.TrimSpace(string(out)) == "false"
		})
		_ = dfw.db.Close()
		_ = dfw.checker.Close()
		if out, err := exec.Command(docker, "start", dfw.name).CombinedOutput(); err != nil {
			t.Fatalf("docker start %s: %v %s", dfw.name, err, out)
		}
		dfw.waitUp()
		if st := dfw.query("SELECT STATE FROM performance_schema.clone_status"); st != "Completed" {
			t.Fatalf("clone_status = %q; want Completed", st)
		}
	})
}

func mustAtoi(t *testing.T, s string) int {
	t.Helper()
	var n int
	if _, err := fmt.Sscan(s, &n); err != nil {
		t.Fatalf("%q: %v", s, err)
	}
	return n
}
