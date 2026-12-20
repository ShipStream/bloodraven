package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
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
	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

const (
	encNamespace = "warehouse"
	encOpUser    = "bloodraven"
	encROUser    = "ro_user"
	encBkUser    = "bk_user"
	encRepl      = "replicator"
	encRootPW    = "root-pw"
)

// encHarness is a group whose credentials the reconciler checks against
// the fake MySQL model, on a server whose global sql_mode includes
// NO_BACKSLASH_ESCAPES: an upgraded install, whose accounts an older
// operator created with escapeSingleQuotes on unpinned sessions.
type encHarness struct {
	t      *testing.T
	server *fakemysql.Server
	c      ctrlclient.Client
	r      *MysqlFailoverGroupReconciler
	rec    *record.FakeRecorder
	logs   *bytes.Buffer
	open   openMySQLContextFunc
}

// encSecrets are the credential Secrets: the operator Secret's data
// (with MYSQL_ROOT_PASSWORD added) and the readonly and backup role
// passwords. An empty role password leaves that role unconfigured.
type encSecrets struct {
	operator map[string]string
	readonly string
	backup   string
}

func newEncHarness(t *testing.T, sec encSecrets) *encHarness {
	t.Helper()
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "orders", Namespace: encNamespace, UID: "fg-uid"},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: "op"},
			Sites: []v1beta1.SiteSpec{
				{Name: "dc1", ServerID: 101, Role: v1beta1.SiteRolePrimaryCandidate},
				{Name: "dc2", ServerID: 102, Role: v1beta1.SiteRolePrimaryCandidate},
			},
		},
	}
	fg.Status.ActiveSite = "dc1"
	opData := map[string][]byte{"MYSQL_ROOT_PASSWORD": []byte(encRootPW)}
	for k, v := range sec.operator {
		opData[k] = []byte(v)
	}
	objs := []ctrlclient.Object{fg, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: encNamespace, Name: "op"}, Data: opData}}
	if sec.readonly != "" {
		fg.Spec.Credentials.ReadOnlySecretName = "ro"
		objs = append(objs, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: encNamespace, Name: "ro"},
			Data: map[string][]byte{"username": []byte(encROUser), "password": []byte(sec.readonly)}})
	}
	if sec.backup != "" {
		fg.Spec.Credentials.BackupSecretName = "bk"
		objs = append(objs, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: encNamespace, Name: "bk"},
			Data: map[string][]byte{"username": []byte(encBkUser), "password": []byte(sec.backup)}})
	}
	server := fakemysql.NewServer("dc1")
	server.GlobalSQLMode = fakemysql.DefaultSQLMode + ",NO_BACKSLASH_ESCAPES"
	server.AddUser("root", encRootPW)
	rec := record.NewFakeRecorder(32)
	logs := &bytes.Buffer{}
	c := withMysqlDatabaseIndexes(fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(objs...)).Build()
	h := &encHarness{
		t: t, server: server, c: c, rec: rec, logs: logs,
		r: &MysqlFailoverGroupReconciler{Client: c, Scheme: testScheme(), Recorder: rec,
			Logger: slog.New(slog.NewJSONHandler(logs, nil))},
		open: openMySQLFunc(server.Dialer(AdminSessionInitStatements()...)).withContext(),
	}
	return h
}

func (h *encHarness) fg() *v1beta1.MysqlFailoverGroup {
	h.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := h.c.Get(context.Background(), types.NamespacedName{Namespace: encNamespace, Name: "orders"}, &fg); err != nil {
		h.t.Fatal(err)
	}
	return &fg
}

// markRolesCurrent records the role pass as done for the current Secrets,
// as an older operator left a group whose Secrets did not change since.
func (h *encHarness) markRolesCurrent() {
	h.t.Helper()
	fg := h.fg()
	hash, err := h.r.computeCredentialHash(context.Background(), fg)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.r.setCredentialAnnotation(context.Background(), fg, v1beta1.CredentialHashAnnotation, hash); err != nil {
		h.t.Fatal(err)
	}
}

func (h *encHarness) reconcile() error {
	h.t.Helper()
	return h.r.reconcileCredentialsWith(context.Background(), h.fg(), h.open)
}

func (h *encHarness) checkpoint() string {
	return h.fg().Annotations[v1beta1.CredentialEncodingCheckedAnnotation]
}

func (h *encHarness) wantCheckpoint() string {
	h.t.Helper()
	fg := h.fg()
	hash, err := h.r.computeCredentialHash(context.Background(), fg)
	if err != nil {
		h.t.Fatal(err)
	}
	return hash + "@" + fg.Status.ActiveSite
}

func (h *encHarness) events() []string {
	var out []string
	for {
		select {
		case e := <-h.rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// alters returns the ALTER USER statements run since statement n.
func (h *encHarness) alters(n int) []string {
	var out []string
	for _, s := range h.server.StatementsSince(n) {
		if strings.HasPrefix(s, "ALTER USER ") {
			out = append(out, s)
		}
	}
	return out
}

// login reports whether user authenticates with password.
func (h *encHarness) login(user, password string) bool {
	h.t.Helper()
	db, err := h.server.Dialer()(user, password, "dc1:3306", "")
	if err != nil {
		return false
	}
	_ = db.Close()
	return true
}

// TestCredentialEncodingMigrationDecision walks the check's decision table
// (credential_encoding.go) through reconcileCredentials, against the fake
// MySQL model with NO_BACKSLASH_ESCAPES in its global sql_mode.
func TestCredentialEncodingMigrationDecision(t *testing.T) {
	const pw = `r\o'pw`
	doubled := doubledBackslashes(pw)
	opPW := `op\pw`
	replPW := `re\pl`

	type outcome struct {
		err        bool
		alters     []string // exact ALTER USER statements, in order
		findings   []string // accounts with a CredentialEncodingNotRepaired Event
		checkpoint bool
	}
	cases := []struct {
		name  string
		sec   encSecrets
		seed  func(h *encHarness)
		want  outcome
		after func(t *testing.T, h *encHarness)
	}{
		{
			name: "stored as the Secret's: done, no write",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": opPW}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, opPW)
				h.server.AddUser(encROUser, pw)
			},
			want: outcome{checkpoint: true},
		},
		{
			name: "role account stored doubled: repaired without RETAIN",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, doubled)
			},
			want: outcome{checkpoint: true, alters: []string{`ALTER USER 'ro_user'@'%' IDENTIFIED BY 'r\\o''pw'`}},
			after: func(t *testing.T, h *encHarness) {
				if got, _ := h.server.PasswordOf(encROUser, "%"); got != pw {
					t.Fatalf("stored password = %q; want the Secret's", got)
				}
				if _, ok := h.server.SecondaryPasswordOf(encROUser, "%"); ok {
					t.Fatal("a role account kept a secondary password")
				}
				if !h.login(encROUser, pw) || h.login(encROUser, doubled) {
					t.Fatal("after the repair the Secret's password must log in and the doubled one must not")
				}
				if !strings.Contains(h.logs.String(), `"msg":"credential encoding repaired"`) ||
					!strings.Contains(h.logs.String(), `"retainedOldPassword":false`) {
					t.Fatalf("no repair log:\n%s", h.logs)
				}
			},
		},
		{
			name: "dedicated replication account stored doubled: repaired with RETAIN",
			sec: encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw",
				replicationUserKey: encRepl, replicationPasswordKey: replPW}},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encRepl, doubledBackslashes(replPW))
			},
			want: outcome{checkpoint: true, alters: []string{`ALTER USER 'replicator'@'%' IDENTIFIED BY 're\\pl' RETAIN CURRENT PASSWORD`}},
			after: func(t *testing.T, h *encHarness) {
				if got, _ := h.server.SecondaryPasswordOf(encRepl, "%"); got != doubledBackslashes(replPW) {
					t.Fatalf("secondary password = %q; want the doubled form the running channels use", got)
				}
				if !h.login(encRepl, replPW) || !h.login(encRepl, doubledBackslashes(replPW)) {
					t.Fatal("both the Secret's password and the doubled one must authenticate the replication account")
				}
			},
		},
		{
			name: "replication account under FAILED_LOGIN_ATTEMPTS: repaired and its temporary lock cleared",
			sec: encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw",
				replicationUserKey: encRepl, replicationPasswordKey: replPW}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encRepl, doubledBackslashes(replPW))
				h.server.AddUser(encROUser, doubled)
				for _, u := range []string{encRepl, encROUser} {
					if err := h.server.SetFailedLoginTracking(u, "%", true); err != nil {
						h.t.Fatal(err)
					}
				}
			},
			want: outcome{checkpoint: true, alters: []string{
				`ALTER USER 'ro_user'@'%' IDENTIFIED BY 'r\\o''pw'`,
				// One statement (F3): a connection lost after a separate
				// password statement left the lock in place while the
				// next pass found the Secret's password and finished.
				`ALTER USER 'replicator'@'%' IDENTIFIED BY 're\\pl' RETAIN CURRENT PASSWORD ACCOUNT UNLOCK`,
			}},
			after: func(t *testing.T, h *encHarness) {
				if got, _ := h.server.SecondaryPasswordOf(encRepl, "%"); got != doubledBackslashes(replPW) {
					t.Fatalf("secondary password = %q; want the doubled form", got)
				}
				if got, _ := h.server.PasswordOf(encRepl, "%"); got != replPW {
					t.Fatalf("stored password = %q; want the Secret's", got)
				}
				// Only the replication account: the pinned CHANGE
				// REPLICATION SOURCE is what could have locked it.
				if h.server.AccountUnlocks(encRepl, "%") != 1 || h.server.AccountUnlocks(encROUser, "%") != 0 {
					t.Fatal("ACCOUNT UNLOCK must reach the replication account only")
				}
				if !strings.Contains(h.logs.String(), `"accountUnlocked":true`) {
					t.Fatalf("the unlock is not logged:\n%s", h.logs)
				}
			},
		},
		{
			name: "replication account already repaired: no unlock",
			sec: encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw",
				replicationUserKey: encRepl, replicationPasswordKey: replPW}},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encRepl, replPW)
				if err := h.server.SetFailedLoginTracking(encRepl, "%", true); err != nil {
					h.t.Fatal(err)
				}
			},
			want: outcome{checkpoint: true},
		},
		{
			name: "operator account replicates and is stored doubled: admin session falls back to root, repaired with RETAIN",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": opPW}},
			seed: func(h *encHarness) { h.server.AddUser(encOpUser, doubledBackslashes(opPW)) },
			want: outcome{checkpoint: true, alters: []string{`ALTER USER 'bloodraven'@'%' IDENTIFIED BY 'op\\pw' RETAIN CURRENT PASSWORD`}},
			after: func(t *testing.T, h *encHarness) {
				if !h.login(encOpUser, opPW) || !h.login(encOpUser, doubledBackslashes(opPW)) {
					t.Fatal("the operator account must authenticate with both forms")
				}
				if !strings.Contains(h.logs.String(), `"role":"operator+replication"`) {
					t.Fatalf("the operator account is not reported as the replication account:\n%s", h.logs)
				}
			},
		},
		{
			name: "neither form: finding, no write",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, "changed-by-hand")
			},
			want: outcome{checkpoint: true, findings: []string{encROUser}},
			after: func(t *testing.T, h *encHarness) {
				if !strings.Contains(h.logs.String(), `"level":"WARN","msg":"credential encoding not repaired"`) {
					t.Fatalf("no WARN finding log:\n%s", h.logs)
				}
				// Recorded once: the next reconcile finds the check done.
				n := h.server.StatementCount()
				if err := h.reconcile(); err != nil {
					t.Fatal(err)
				}
				if ev := h.events(); len(ev) != 0 || h.server.StatementCount() != n {
					t.Fatalf("a finished check ran again: events %q", ev)
				}
			},
		},
		{
			name: "no account: finding",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) { h.server.AddUser(encOpUser, "op-pw") },
			want: outcome{checkpoint: true, findings: []string{encROUser}},
		},
		{
			name: "another plugin: finding",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, doubled)
				if err := h.server.SetPlugin(encROUser, "%", "mysql_native_password"); err != nil {
					h.t.Fatal(err)
				}
			},
			want: outcome{checkpoint: true, findings: []string{encROUser}},
		},
		{
			name: "rounds above the bound: finding",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, doubled)
				auth := cachingsha2.Hash(doubled, []byte("abcdefghijklmnopqrst"), (tenantMaxVerifiedRounds/cachingsha2.RoundsMultiplier+1)*cachingsha2.RoundsMultiplier)
				if err := h.server.SetAuthString(encROUser, "%", auth); err != nil {
					h.t.Fatal(err)
				}
			},
			want: outcome{checkpoint: true, findings: []string{encROUser}},
		},
		{
			name: "password longer than MySQL stores: finding",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: strings.Repeat(`a\`, 130)},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, "whatever")
			},
			want: outcome{checkpoint: true, findings: []string{encROUser}},
		},
		{
			name: "no backslash: never read or written",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: "plain", backup: "plain-too"},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, "changed-by-hand")
				h.server.AddUser(encBkUser, "plain-too")
			},
			want: outcome{checkpoint: true},
			after: func(t *testing.T, h *encHarness) {
				if d := h.server.Counters().Dials; d != 0 {
					t.Fatalf("%d dials; the check opens no session when no password has a backslash", d)
				}
			},
		},
		{
			name: "MySQL refuses the repair: finding",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, doubled)
				h.server.FailStatements("ALTER USER 'ro_user'", &mysqldriver.MySQLError{Number: 1819,
					Message: "Your password does not satisfy the current policy requirements"}, false)
			},
			want: outcome{checkpoint: true, findings: []string{encROUser}},
		},
		{
			name: "read fails: retry, no checkpoint",
			sec:  encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, doubled)
				h.server.FailQueries(encROUser, errors.New("broken pipe"))
			},
			want: outcome{err: true},
			after: func(t *testing.T, h *encHarness) {
				h.server.ClearFaults()
				if err := h.reconcile(); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if h.checkpoint() != h.wantCheckpoint() {
					t.Fatal("the retry did not finish the check")
				}
				if got, _ := h.server.PasswordOf(encROUser, "%"); got != pw {
					t.Fatalf("stored password after the retry = %q; want the Secret's", got)
				}
			},
		},
		{
			name: "repair lost mid-statement: retry finds it done",
			sec: encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw",
				replicationUserKey: encRepl, replicationPasswordKey: replPW}},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encRepl, doubledBackslashes(replPW))
				h.server.FailStatements("ALTER USER 'replicator'", mysqldriver.ErrInvalidConn, true)
			},
			want: outcome{err: true, alters: []string{`ALTER USER 'replicator'@'%' IDENTIFIED BY 're\\pl' RETAIN CURRENT PASSWORD`}},
			after: func(t *testing.T, h *encHarness) {
				h.server.ClearFaults()
				n := h.server.StatementCount()
				if err := h.reconcile(); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if got := h.alters(n); len(got) != 0 {
					t.Fatalf("the retry issued %q; a committed repair must not be repeated (a second RETAIN drops the doubled secondary)", got)
				}
				if got, _ := h.server.SecondaryPasswordOf(encRepl, "%"); got != doubledBackslashes(replPW) {
					t.Fatalf("secondary password = %q; want the doubled form", got)
				}
			},
		},
		{
			name: "replication keys half set: only the roles are checked",
			sec: encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw",
				replicationUserKey: encRepl}, readonly: pw},
			seed: func(h *encHarness) {
				h.server.AddUser(encOpUser, "op-pw")
				h.server.AddUser(encROUser, pw)
			},
			want: outcome{checkpoint: true},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newEncHarness(t, tc.sec)
			tc.seed(h)
			h.markRolesCurrent()
			err := h.reconcile()
			if (err != nil) != tc.want.err {
				t.Fatalf("reconcileCredentials() = %v; want error %v", err, tc.want.err)
			}
			if got := h.alters(0); !slices.Equal(got, tc.want.alters) {
				t.Fatalf("ALTER USER statements = %q; want %q", got, tc.want.alters)
			}
			for _, s := range h.server.Statements() {
				if strings.HasPrefix(s, "CREATE USER") || strings.HasPrefix(s, "GRANT ") {
					t.Fatalf("the role pass ran on unchanged Secrets: %q", s)
				}
			}
			if got := h.checkpoint() == h.wantCheckpoint(); got != tc.want.checkpoint {
				t.Fatalf("checkpoint written = %v (%q); want %v", got, h.checkpoint(), tc.want.checkpoint)
			}
			var findings []string
			for _, e := range h.events() {
				if !strings.Contains(e, v1beta1.EventCredentialEncodingNotRepaired) {
					continue
				}
				for _, u := range []string{encOpUser, encROUser, encBkUser, encRepl} {
					if strings.Contains(e, `"`+u+`"`) {
						findings = append(findings, u)
					}
				}
				for _, secret := range []string{pw, doubled, opPW, replPW} {
					if strings.Contains(e, secret) {
						t.Fatalf("event carries a password: %s", e)
					}
				}
			}
			if !slices.Equal(findings, tc.want.findings) {
				t.Fatalf("findings for %q; want %q", findings, tc.want.findings)
			}
			if tc.after != nil {
				tc.after(t, h)
			}
		})
	}
}

// A changed Secret is set by the role pass, so the check's pass before it
// repairs only what is proven doubled: the replication account keeps its
// doubled password as the secondary one even though the role pass also
// sets the operator account's password.
func TestCredentialEncodingAroundTheRolePass(t *testing.T) {
	opPW := `op\pw`
	h := newEncHarness(t, encSecrets{operator: map[string]string{"username": encOpUser, "password": opPW}, readonly: `new\ro`})
	h.server.AddUser(encOpUser, doubledBackslashes(opPW))
	h.server.AddUser(encROUser, `old\ro`)
	// The readonly Secret changed since the last role pass: the hash
	// annotation is stale.
	if err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`ALTER USER 'bloodraven'@'%' IDENTIFIED BY 'op\\pw' RETAIN CURRENT PASSWORD`,
		`ALTER USER 'ro_user'@'%' IDENTIFIED BY 'new\\ro'`,
	}
	if got := h.alters(0); !slices.Equal(got, want) {
		t.Fatalf("ALTER USER statements = %q; want %q: the role pass must leave the repaired operator account alone", got, want)
	}
	if got, _ := h.server.SecondaryPasswordOf(encOpUser, "%"); got != doubledBackslashes(opPW) {
		t.Fatalf("operator secondary password = %q; want the doubled form", got)
	}
	if got, _ := h.server.PasswordOf(encROUser, "%"); got != `new\ro` {
		t.Fatalf("readonly password = %q; want the new Secret's, stored as written", got)
	}
	if ev := h.events(); len(ev) != 0 {
		t.Fatalf("a changed Secret is not a finding: %q", ev)
	}
	if h.checkpoint() != h.wantCheckpoint() || h.fg().Annotations[v1beta1.CredentialHashAnnotation] == "" {
		t.Fatal("both the role pass and the check must be recorded")
	}
}

// After a failover the check reads the accounts back on the new primary
// (its server may not have received a repair); with the same Secrets on
// the same primary it does nothing.
func TestCredentialEncodingRerunsOnANewPrimary(t *testing.T) {
	h := newEncHarness(t, encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: `r\o`})
	h.server.AddUser(encOpUser, "op-pw")
	h.server.AddUser(encROUser, `r\o`)
	h.markRolesCurrent()
	if err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	queries := h.server.Counters().Queries
	if err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if got := h.server.Counters().Queries; got != queries {
		t.Fatalf("%d queries with the check current; want none", got-queries)
	}
	fg := h.fg()
	fg.Status.ActiveSite = "dc2"
	if err := h.c.Status().Update(context.Background(), fg); err != nil {
		if err := h.c.Update(context.Background(), fg); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if h.server.Counters().Queries == queries {
		t.Fatal("the check did not read the accounts back on the new primary")
	}
	if !strings.HasSuffix(h.checkpoint(), "@dc2") {
		t.Fatalf("checkpoint = %q; want it keyed by the new active site", h.checkpoint())
	}
}

// Without the session pin the fake stores a backslash password as an
// unpinned session under NO_BACKSLASH_ESCAPES does: doubled. This is the
// state the check exists to repair, and what the pin prevents.
func TestCredentialRolePassStoresTheSecretsPassword(t *testing.T) {
	for _, pinned := range []bool{true, false} {
		h := newEncHarness(t, encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: `r\o`})
		h.server.AddUser(encOpUser, "op-pw")
		if !pinned {
			h.open = openMySQLFunc(h.server.Dialer()).withContext()
		}
		err := h.reconcile()
		// Unpinned, the check's repair stores the doubled form again,
		// and its read-back refuses to call that a repair.
		if pinned && err != nil || !pinned && (err == nil || !strings.Contains(err.Error(), "does not read back")) {
			t.Fatalf("pinned=%v: reconcileCredentials() = %v", pinned, err)
		}
		got, _ := h.server.PasswordOf(encROUser, "%")
		switch {
		case pinned && got != `r\o`:
			t.Fatalf("pinned role pass stored %q; want the Secret's", got)
		case !pinned && got != `r\\o`:
			t.Fatalf("unpinned role pass stored %q; want the doubled form", got)
		}
	}
}

func TestCredentialEncodingAccounts(t *testing.T) {
	role := func(name, user, pass string) credentialRole {
		return credentialRole{name: name, secretName: user + "\x00" + pass}
	}
	roles := []credentialRole{role("operator", "op", `o\p`), role("readonly", "ro", "plain"), role("backup", "bk", `b\k`)}
	got := credentialEncodingAccounts(roles, map[string][]byte{"username": []byte("op"), "password": []byte(`o\p`)})
	want := []credentialEncodingAccount{
		{role: "operator+replication", user: "op", password: `o\p`, replication: true},
		{role: "backup", user: "bk", password: `b\k`},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("accounts = %+v; want %+v", got, want)
	}
	got = credentialEncodingAccounts(roles, map[string][]byte{"username": []byte("op"), "password": []byte(`o\p`),
		replicationUserKey: []byte("repl"), replicationPasswordKey: []byte(`r\p`)})
	want = []credentialEncodingAccount{
		{role: "operator", user: "op", password: `o\p`},
		{role: "backup", user: "bk", password: `b\k`},
		{role: "replication", user: "repl", password: `r\p`, replication: true},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("accounts = %+v; want %+v", got, want)
	}
}

// identifiedBy returns the ALTER USER ... IDENTIFIED BY statements run
// since statement n.
func (h *encHarness) identifiedBy(n int) []string {
	return slices.DeleteFunc(h.alters(n), func(s string) bool { return !strings.Contains(s, " IDENTIFIED BY ") })
}

// F2: the role pass sets a password only when the account does not already
// hold it. A reconcile interrupted after the check's repair and before it
// recorded anything (the role pass pending because another Secret changed)
// finds the repaired account holding the Secret's password: a second
// IDENTIFIED BY would be refused under password_history (ER 3638) on every
// reconcile, and for the replication account would be issued without
// RETAIN. Unchanged accounts of a role pass are left alone the same way,
// and the grants are applied either way.
func TestCredentialRolePassSkipsCurrentPasswords(t *testing.T) {
	opPW := `op\pw`
	h := newEncHarness(t, encSecrets{operator: map[string]string{"username": encOpUser, "password": opPW},
		readonly: "ro-pw", backup: "new-bk"})
	// The state the interrupted reconcile left: the operator account (the
	// replication account) repaired with RETAIN, nothing recorded.
	h.server.AddUser(encOpUser, opPW)
	h.server.SetSecondaryPassword(encOpUser, "%", doubledBackslashes(opPW))
	h.server.AddUser(encROUser, "ro-pw")
	h.server.AddUser(encBkUser, "old-bk") // the Secret that changed

	if err := h.reconcile(); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	want := []string{`ALTER USER 'bk_user'@'%' IDENTIFIED BY 'new-bk'`}
	if got := h.identifiedBy(0); !slices.Equal(got, want) {
		t.Fatalf("IDENTIFIED BY statements = %q; want only the changed account's %q", got, want)
	}
	if got, _ := h.server.SecondaryPasswordOf(encOpUser, "%"); got != doubledBackslashes(opPW) {
		t.Fatalf("operator secondary password = %q; want the doubled form the channels use", got)
	}
	for _, u := range []string{encOpUser, encROUser, encBkUser} {
		if len(h.server.GlobalPrivileges[fakemysql.AccountKey(u, "%")]) == 0 {
			t.Fatalf("%s got no grants: the role pass must still apply them", u)
		}
	}
	if h.fg().Annotations[v1beta1.CredentialHashAnnotation] == "" || h.checkpoint() != h.wantCheckpoint() {
		t.Fatal("the role pass and the check must both be recorded")
	}

	// An account that holds its password but whose password expired, by
	// flag or by lifetime, still gets IDENTIFIED BY: that is what renews it.
	for _, tc := range []struct {
		name string
		age  func()
	}{
		{"flagged expired", func() {
			if err := h.server.ExpirePassword(encROUser, "%"); err != nil {
				t.Fatal(err)
			}
		}},
		{"past its lifetime", func() {
			days := int64(30)
			if err := h.server.SetPasswordLifetime(encROUser, "%", &days); err != nil {
				t.Fatal(err)
			}
			if err := h.server.SetPasswordLastChanged(encROUser, "%", time.Now().Add(-31*24*time.Hour)); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.age()
			fg := h.fg()
			base := fg.DeepCopy()
			delete(fg.Annotations, v1beta1.CredentialHashAnnotation)
			if err := h.c.Patch(context.Background(), fg, metadataPatch(base)); err != nil {
				t.Fatal(err)
			}
			n := h.server.StatementCount()
			if err := h.reconcile(); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			want := []string{`ALTER USER 'ro_user'@'%' IDENTIFIED BY 'ro-pw'`}
			if got := h.identifiedBy(n); !slices.Equal(got, want) {
				t.Fatalf("IDENTIFIED BY statements = %q; want %q", got, want)
			}
		})
	}
}

// listSpy records every MysqlDatabase List the reconciler makes, with its
// options.
type listSpy struct {
	ctrlclient.Client
	lists []*ctrlclient.ListOptions
}

func (c *listSpy) List(ctx context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	if _, ok := list.(*v1beta1.MysqlDatabaseList); ok {
		o := &ctrlclient.ListOptions{}
		o.ApplyOptions(opts)
		c.lists = append(c.lists, o)
	}
	return c.Client.List(ctx, list, opts...)
}

// F16: a failover moves every group's encoding checkpoint to the new active
// site at once. A group whose roles are current and whose operator-managed
// passwords hold no backslash has nothing to read: the checkpoint is
// recorded without SQL and without listing tenants. When the claim check
// is needed, it lists only the group's tenants, through the cache index.
func TestCredentialEncodingCheckpointWithoutTenantScan(t *testing.T) {
	h := newEncHarness(t, encSecrets{operator: map[string]string{"username": encOpUser, "password": "op-pw"}, readonly: "ro-pw"})
	h.server.AddUser(encOpUser, "op-pw")
	h.server.AddUser(encROUser, "ro-pw")
	spy := &listSpy{Client: h.c}
	h.r.Client = spy
	h.markRolesCurrent()
	// A tenant of another group in the same namespace claims the readonly
	// username: not this group's tenant, so not a claim on its account.
	other := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: "elsewhere", Namespace: encNamespace},
		Spec: v1beta1.MysqlDatabaseSpec{FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "other"},
			DatabaseName: "other_db", Owner: v1beta1.MysqlDatabaseOwner{SecretName: "other-owner"}},
		Status: v1beta1.MysqlDatabaseStatus{OwnerUser: encROUser},
	}
	if err := h.c.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}

	statements := h.server.StatementCount()
	if err := h.reconcile(); err != nil {
		t.Fatal(err)
	}
	if h.checkpoint() != h.wantCheckpoint() {
		t.Fatalf("checkpoint = %q; want %q", h.checkpoint(), h.wantCheckpoint())
	}
	if len(spy.lists) != 0 {
		t.Fatalf("%d MysqlDatabase lists for a check with nothing to read; want none", len(spy.lists))
	}
	if h.server.StatementCount() != statements {
		t.Fatal("SQL ran for a check with nothing to read")
	}

	// A role pass needs the claim check: one list, of this group's tenants.
	fg := h.fg()
	base := fg.DeepCopy()
	delete(fg.Annotations, v1beta1.CredentialHashAnnotation)
	if err := h.c.Patch(context.Background(), fg, metadataPatch(base)); err != nil {
		t.Fatal(err)
	}
	if err := h.reconcile(); err != nil {
		t.Fatalf("reconcile: %v (another group's tenant must not block this group's role)", err)
	}
	if len(spy.lists) != 1 {
		t.Fatalf("%d MysqlDatabase lists for a role pass; want one", len(spy.lists))
	}
	got := spy.lists[0]
	if got.Namespace != encNamespace || got.FieldSelector == nil ||
		got.FieldSelector.String() != mdbFailoverGroupRefIndex+"=orders" {
		t.Fatalf("list options = namespace %q, fields %v; want this group's tenants through %s", got.Namespace, got.FieldSelector, mdbFailoverGroupRefIndex)
	}
}
