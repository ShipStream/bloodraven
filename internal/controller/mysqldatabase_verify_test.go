package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql/cachingsha2"
)

const (
	vfOwnerPass = "owner-pw"
	vfUserPass  = `rw'pw\x`
)

var vfSalt = []byte("abcdefghij0123456789")

func vfAuth(password string, rounds int) []byte {
	return cachingsha2.Hash(password, vfSalt, rounds)
}

// vfTenant is a settled, healthy tenant on a healthy server: owner app on
// two hosts, one users[] entry with limits and a password with a quote and
// a backslash, one grants[] principal.
type vfTenant struct {
	s     *vfServer
	mdb   *v1beta1.MysqlDatabase
	users []tenantUserInput
	hosts []string
	pass  string
	// listedHash, when set, is the tenant's lastAppliedHash as the cohort
	// List saw it, before a later re-apply.
	listedHash string
}

func newVFTenant() *vfTenant {
	s := newVFServer()
	s.schemas = [][3]string{{"app_db", "utf8mb4", "utf8mb4_0900_ai_ci"}}
	s.users = []vfUser{
		{user: "app", host: "%", plugin: "caching_sha2_password", auth: vfAuth(vfOwnerPass, 5000), expired: "N", lastChanged: int64(1_799_999_000)},
		{user: "app", host: "10.0.0.1", plugin: "caching_sha2_password", auth: vfAuth(vfOwnerPass, 10000), expired: "N", lastChanged: int64(1_799_999_000)},
		{user: "app_rw", host: "%", plugin: "caching_sha2_password", auth: vfAuth(vfUserPass, 5000), expired: "N", lastChanged: int64(1_799_999_000), maxConn: 5, maxQ: 100},
		{user: "reader", host: "%"},
		{user: "bloodraven", host: "%"},
	}
	s.grant("app", "%", "app_db", schemaPrivilegeNames...)
	s.grant("app", "10.0.0.1", "app_db", schemaPrivilegeNames...)
	s.grant("app_rw", "%", "app_db", "SELECT", "INSERT")
	s.grant("reader", "%", "app_db", "SELECT")

	entry := v1beta1.MysqlDatabaseUser{
		SecretName:     "rw",
		Privileges:     []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert},
		ResourceLimits: &v1beta1.MysqlUserResourceLimits{MaxUserConnections: 5, MaxQueriesPerHour: 100},
	}
	mdb := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "ns", UID: "t1"},
		Spec: v1beta1.MysqlDatabaseSpec{
			DatabaseName: "app_db",
			Owner:        v1beta1.MysqlDatabaseOwner{SecretName: "owner", Hosts: []string{"%", "10.0.0.1"}},
			Users:        []v1beta1.MysqlDatabaseUser{entry},
			Grants:       []v1beta1.MysqlDatabaseGrant{{Username: "reader", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}},
		},
		Status: v1beta1.MysqlDatabaseStatus{
			Phase:           v1beta1.MysqlDatabasePhaseReady,
			DatabaseCreated: true,
			OwnerUser:       "app",
			OwnerHosts:      []string{"%", "10.0.0.1"},
			AppliedGrants:   []string{"app", "reader"},
			AppliedUsers:    []v1beta1.MysqlDatabaseUserState{{SecretName: "rw", Username: "app_rw", Hosts: []string{"%"}}},
			LastAppliedHash: "hash-1",
			VerifiedEpoch:   "epoch-1",
		},
	}
	users := []tenantUserInput{{entry: entry, username: "app_rw", password: vfUserPass, hosts: []string{"%"}}}
	return &vfTenant{s: s, mdb: mdb, users: users, hosts: []string{"%", "10.0.0.1"}, pass: vfOwnerPass}
}

func (f *vfTenant) user(name, host string) *vfUser {
	for i := range f.s.users {
		if f.s.users[i].user == name && f.s.users[i].host == host {
			return &f.s.users[i]
		}
	}
	panic("no user " + name + "@" + host)
}

func (f *vfTenant) verify(t *testing.T) verifyResult {
	t.Helper()
	listed := f.mdb.DeepCopy()
	if f.listedHash != "" {
		listed.Status.LastAppliedHash = f.listedHash
	}
	snap, err := readVF(t, f.s, *listed)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if !snap.acquire() {
		t.Fatal("acquire")
	}
	defer snap.release()
	res, err := verifyTenant(context.Background(), snap, newTenantDesired(f.mdb, "app", f.pass, f.hosts, f.users))
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestVerifyTenantChecks(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*vfTenant)
		verdict tenantVerdict
		check   tenantVerifierCheck
	}{
		{"healthy", func(*vfTenant) {}, verdictVerified, ""},
		{"schema missing", func(f *vfTenant) { f.s.schemas = nil }, verdictDrift, checkSchemaPresent},
		{"character set", func(f *vfTenant) { f.s.schemas[0][1] = "latin1" }, verdictDrift, checkSchemaCharacterSet},
		{"default collation follows default_collation_for_utf8mb4", func(f *vfTenant) {
			f.s.defaultColl = "utf8mb4_general_ci"
		}, verdictDrift, checkSchemaCollation},
		{"explicit collation", func(f *vfTenant) {
			f.mdb.Spec.Collation = "utf8mb4_bin"
		}, verdictDrift, checkSchemaCollation},
		{"explicit collation held", func(f *vfTenant) {
			f.mdb.Spec.Collation = "UTF8MB4_0900_AI_CI"
		}, verdictVerified, ""},
		{"other charset default from CHARACTER_SETS", func(f *vfTenant) {
			f.mdb.Spec.CharacterSet = "latin1"
			f.s.schemas[0] = [3]string{"app_db", "latin1", "latin1_bin"}
		}, verdictDrift, checkSchemaCollation},
		// MySQL stores the utf8 alias as utf8mb3 (and utf8_* collations as
		// utf8mb3_*): the apply changes nothing, so neither is drift (V9).
		{"utf8 alias stored as utf8mb3", func(f *vfTenant) {
			f.mdb.Spec.CharacterSet = "utf8"
			f.s.schemas[0] = [3]string{"app_db", "utf8mb3", "utf8mb3_general_ci"}
		}, verdictVerified, ""},
		{"utf8_general_ci stored as utf8mb3_general_ci", func(f *vfTenant) {
			f.mdb.Spec.CharacterSet = "utf8"
			f.mdb.Spec.Collation = "utf8_general_ci"
			f.s.schemas[0] = [3]string{"app_db", "utf8mb3", "utf8mb3_general_ci"}
		}, verdictVerified, ""},
		{"utf8_bin stored as utf8mb3_general_ci", func(f *vfTenant) {
			f.mdb.Spec.CharacterSet = "utf8"
			f.mdb.Spec.Collation = "utf8_bin"
			f.s.schemas[0] = [3]string{"app_db", "utf8mb3", "utf8mb3_general_ci"}
		}, verdictDrift, checkSchemaCollation},
		{"utf8 stored as latin1", func(f *vfTenant) {
			f.mdb.Spec.CharacterSet = "utf8"
			f.s.schemas[0] = [3]string{"app_db", "latin1", "latin1_swedish_ci"}
		}, verdictDrift, checkSchemaCharacterSet},
		{"owner host missing", func(f *vfTenant) { f.s.users = slices.Delete(f.s.users, 1, 2) }, verdictDrift, checkAccountPresent},
		{"other plugin", func(f *vfTenant) { f.user("app", "%").plugin = "sha256_password" }, verdictInconclusive, checkAccountPlugin},
		{"wrong owner password", func(f *vfTenant) { f.user("app", "10.0.0.1").auth = vfAuth("rotated", 10000) }, verdictDrift, checkPassword},
		{"wrong users[] password", func(f *vfTenant) { f.user("app_rw", "%").auth = vfAuth(`rw'pw\\x`, 5000) }, verdictDrift, checkPassword},
		{"rounds above the cap", func(f *vfTenant) { f.user("app", "%").auth = vfAuth(vfOwnerPass, 60000) }, verdictInconclusive, checkPassword},
		{"malformed hash", func(f *vfTenant) { f.user("app", "%").auth = []byte("*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9") }, verdictInconclusive, checkPassword},
		{"expired", func(f *vfTenant) { f.user("app", "%").expired = "Y" }, verdictDrift, checkPasswordNotExpired},
		{"password at its default lifetime", func(f *vfTenant) {
			f.s.defaultLife = 1
			f.user("app", "%").lastChanged = f.s.now - 86400
		}, verdictDrift, checkPasswordAge},
		{"password within its default lifetime", func(f *vfTenant) { f.s.defaultLife = 1 }, verdictVerified, ""},
		{"account lifetime 0 overrides the default", func(f *vfTenant) {
			f.s.defaultLife = 1
			for i := range f.s.users {
				f.s.users[i].lifetime = int64(0)
				f.s.users[i].lastChanged = int64(0)
			}
		}, verdictVerified, ""},
		{"unknown age under a lifetime", func(f *vfTenant) {
			f.user("app_rw", "%").lifetime = int64(30)
			f.user("app_rw", "%").lastChanged = nil
		}, verdictInconclusive, checkPasswordAge},
		{"users[] limits", func(f *vfTenant) { f.user("app_rw", "%").maxQ = 0 }, verdictDrift, checkUserLimits},
		{"users[] limits cleared in spec", func(f *vfTenant) {
			f.users[0].entry.ResourceLimits = nil
			f.mdb.Spec.Users[0].ResourceLimits = nil
		}, verdictDrift, checkUserLimits},
		{"backslash password under NO_BACKSLASH_ESCAPES", func(f *vfTenant) {
			f.s.sessionMode = "STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"
		}, verdictDrift, checkPasswordUnverifiable},
		{"NO_BACKSLASH_ESCAPES without backslash passwords", func(f *vfTenant) {
			f.s.sessionMode = "NO_BACKSLASH_ESCAPES"
			f.users[0].password = "plain"
			f.user("app_rw", "%").auth = vfAuth("plain", 5000)
		}, verdictVerified, ""},
		{"grants[] principal missing", func(f *vfTenant) { f.s.users = slices.Delete(f.s.users, 3, 4) }, verdictDrift, checkGrantPrincipal},
		{"surplus privilege", func(f *vfTenant) { f.s.grant("app_rw", "%", "app_db", "DROP") }, verdictDrift, checkPrivilegesSurplus},
		{"surplus on a grants[] principal", func(f *vfTenant) { f.s.grant("reader", "%", "app_db", "EVENT") }, verdictDrift, checkPrivilegesSurplus},
		{"legacy spelling grant", func(f *vfTenant) { f.s.grant("app", "%", `app\_db`, "SELECT") }, verdictDrift, checkPrivilegesSurplus},
		{"missing privilege", func(f *vfTenant) {
			f.s.privs = slices.DeleteFunc(f.s.privs, func(p [3]string) bool { return p[0] == "'app_rw'@'%'" && p[2] == "INSERT" })
		}, verdictDrift, checkPrivilegesMissing},
		{"owner ALL missing one privilege", func(f *vfTenant) {
			f.s.privs = slices.DeleteFunc(f.s.privs, func(p [3]string) bool { return p[0] == "'app'@'10.0.0.1'" && p[2] == "TRIGGER" })
		}, verdictDrift, checkPrivilegesMissing},
		{"unsupported privilege", func(f *vfTenant) { f.s.grant("app_rw", "%", "app_db", "GRANT OPTION") }, verdictInconclusive, checkPrivilegesSurplus},
		{"liftable legacy restriction", func(f *vfTenant) {
			f.user("app_rw", "%").restrictions = `[{"Database":"app\\_db","Privileges":["SELECT"]}]`
		}, verdictDrift, checkRestrictions},
		{"real-schema restriction is not drift", func(f *vfTenant) {
			f.user("app_rw", "%").restrictions = `[{"Database":"app_db","Privileges":["SELECT"]}]`
		}, verdictVerified, ""},
		{"grantor-blocked restriction is not drift", func(f *vfTenant) {
			f.s.grantorRestrictions = `[{"Database":"app\\_db","Privileges":["DELETE"]}]`
			f.user("app_rw", "%").restrictions = `[{"Database":"app\\_db","Privileges":["SELECT"]}]`
		}, verdictVerified, ""},
		{"liftable restriction on a grants[] principal", func(f *vfTenant) {
			f.user("reader", "%").restrictions = `[{"Database":"app\\_db","Privileges":["SELECT"]}]`
		}, verdictDrift, checkRestrictions},
		{"tenant not in cohort hash", func(f *vfTenant) { f.listedHash = "listed-before-reapply" }, verdictInconclusive, checkCohort},
		{"pending owner rotation", func(f *vfTenant) { f.mdb.Status.PendingOwnerUser = "app2" }, verdictInconclusive, checkRecordsSettled},
		{"removed grants[] entry not yet revoked", func(f *vfTenant) {
			f.mdb.Status.AppliedGrants = []string{"app", "reader", "old"}
		}, verdictInconclusive, checkRecordsSettled},
		{"removed host not yet dropped", func(f *vfTenant) {
			f.mdb.Status.OwnerHosts = []string{"%", "10.0.0.1", "10.0.0.2"}
		}, verdictInconclusive, checkRecordsSettled},
		{"legacy status without ownerHosts on default hosts", func(f *vfTenant) {
			f.mdb.Status.OwnerHosts = nil
			f.mdb.Spec.Owner.Hosts = nil
			f.hosts = defaultHosts
			f.s.users = slices.Delete(f.s.users, 1, 2)
		}, verdictVerified, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newVFTenant()
			tc.mutate(f)
			res := f.verify(t)
			if res.verdict != tc.verdict {
				t.Fatalf("verdict %s, want %s; findings %q", res.verdict, tc.verdict, res.findings)
			}
			if tc.check != "" && !slices.ContainsFunc(res.findings, func(s string) bool {
				return strings.HasPrefix(s, string(tc.check)+":") || strings.HasPrefix(s, string(tc.check)+" (")
			}) {
				t.Fatalf("no %s finding in %q", tc.check, res.findings)
			}
			if tc.verdict == verdictVerified && len(res.findings) != 0 {
				t.Fatalf("verified with findings %q", res.findings)
			}
			if tc.check == checkPasswordUnverifiable && len(res.passwordUnverifiable) == 0 {
				t.Fatal("passwordUnverifiable not reported")
			}
		})
	}
}

func TestVerifyTenantFoldsNamesOnLowerCaseServers(t *testing.T) {
	f := newVFTenant()
	f.s.lcn = 1
	f.mdb.Spec.DatabaseName = "App_DB"
	for i := range f.s.privs {
		f.s.privs[i][1] = strings.ToLower(f.s.privs[i][1])
	}
	f.s.schemas[0][0] = "app_db"
	if res := f.verify(t); res.verdict != verdictVerified {
		t.Fatalf("folded names: %s %q", res.verdict, res.findings)
	}
}

// TestVerifiedCleanMeansNoStatement is the unit form of the no-op property:
// on a verified tenant every revoke plan of the apply, run live, issues
// nothing.
func TestVerifiedCleanMeansNoStatement(t *testing.T) {
	f := newVFTenant()
	if res := f.verify(t); res.verdict != verdictVerified {
		t.Fatal(res.findings)
	}
	db := f.s.db()
	defer db.Close()
	forms := grantDatabaseSpellings(f.mdb.Spec.DatabaseName)
	check := func(user string, hosts []string, privs []v1beta1.MysqlPrivilege) {
		plans, err := planSchemaRevokes("k", forms, user, hosts, privs)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range plans {
			if err := p.run(context.Background(), db, func(stmt string) error {
				t.Errorf("verified tenant, but the apply revokes: %s", stmt)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	check("app", f.hosts, f.mdb.Spec.EffectiveOwnerPrivileges())
	check("app_rw", f.users[0].hosts, f.users[0].entry.Privileges)
	check("reader", defaultHosts, f.mdb.Spec.Grants[0].Privileges)
}

func TestVerifierErrorsCarryNoAuthBytes(t *testing.T) {
	f := newVFTenant()
	f.user("app", "%").auth = vfAuth("not-the-password", 5000)
	f.user("app_rw", "%").expired = "Y"
	f.s.sessionMode = "NO_BACKSLASH_ESCAPES"
	f.s.grant("app_rw", "%", "app_db", "DROP")
	res := f.verify(t)
	if res.verdict != verdictDrift {
		t.Fatal(res.verdict)
	}
	secrets := []string{vfOwnerPass, vfUserPass, "not-the-password", string(vfSalt)}
	for _, u := range f.s.users {
		if len(u.auth) > 0 {
			secrets = append(secrets, string(u.auth), string(u.auth[len(u.auth)-43:]))
		}
	}
	out := strings.Join(append(res.findings, res.passwordUnverifiable...), "\n")
	for _, s := range secrets {
		if strings.Contains(out, s) {
			t.Fatalf("finding carries credential material %q:\n%s", s, out)
		}
	}
	// The principal never prints its password, whatever the verb.
	p := newTenantDesired(f.mdb, "app", vfOwnerPass, f.hosts, f.users).users[0]
	for _, s := range []string{sprintAll(p)} {
		if strings.Contains(s, vfUserPass) {
			t.Fatalf("desired principal printed its password: %s", s)
		}
	}
	// A failing snapshot read reports no auth bytes either.
	f.s.failOn = "SCHEMA_PRIVILEGES"
	f.s.failErr = errors.New("broken pipe")
	if _, err := readVF(t, f.s, *f.mdb); err == nil {
		t.Fatal("expected an error")
	} else {
		for _, s := range secrets {
			if strings.Contains(err.Error(), s) {
				t.Fatalf("snapshot error carries credential material: %v", err)
			}
		}
	}
	// Events name accounts and checks only.
	rec := record.NewFakeRecorder(4)
	r := &MysqlDatabaseReconciler{Recorder: rec}
	r.eventTenantRepairedAfterFailover(f.mdb, "iad", res.findings)
	r.eventTenantPasswordUnverifiable(f.mdb, res.passwordUnverifiable)
	close(rec.Events)
	for ev := range rec.Events {
		for _, s := range secrets {
			if strings.Contains(ev, s) {
				t.Fatalf("event carries credential material: %s", ev)
			}
		}
	}
}

func sprintAll(v any) string {
	var b bytes.Buffer
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		b.WriteString(fmt.Sprintf(verb, v))
		b.WriteByte('\n')
	}
	return b.String()
}

func TestHashSemaphore(t *testing.T) {
	saved := tenantPasswordVerifier
	t.Cleanup(func() { tenantPasswordVerifier = saved })
	var inFlight, peak atomic.Int32
	tenantPasswordVerifier = func(auth []byte, password string) (bool, error) {
		n := inFlight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		inFlight.Add(-1)
		return saved(auth, password)
	}
	f := newVFTenant()
	snap, err := readVF(t, f.s, *f.mdb)
	if err != nil {
		t.Fatal(err)
	}
	in := newTenantDesired(f.mdb, "app", f.pass, f.hosts, f.users)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if res, err := verifyTenant(context.Background(), snap, in); err != nil || res.verdict != verdictVerified {
				t.Errorf("%v %v %q", err, res.verdict, res.findings)
			}
		}()
	}
	wg.Wait()
	if peak.Load() != tenantHashConcurrency {
		t.Fatalf("peak concurrent hashes %d, want %d", peak.Load(), tenantHashConcurrency)
	}

	// A canceled wait for a slot is an error, not a verdict.
	tenantHashSlots <- struct{}{}
	defer func() { <-tenantHashSlots }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := verifyTenant(ctx, snap, in); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled slot wait: %v", err)
	}
}

func TestLiftableRestrictionsMatchesRepair(t *testing.T) {
	cases := []struct {
		name    string
		lcn     int64
		grantor string
		users   []vfUser
	}{
		{"legacy spelling lifted", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["SELECT","INSERT"]}]`}}},
		{"real schema warned only", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app_db","Privileges":["SELECT"]}]`}}},
		{"other schema ignored", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"zzz","Privileges":["SELECT"]}]`}}},
		{"grantor blocked", 0, `[{"Database":"app\\_db","Privileges":["SELECT"]}]`, []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["SELECT"]}]`}}},
		{"grantor real-schema restriction does not block", 0, `[{"Database":"app_db","Privileges":["SELECT"]}]`, []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["SELECT"]}]`}}},
		{"invalid privilege not lifted", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["SUPER"]}]`}}},
		{"empty privileges", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":[]}]`}}},
		{"undecodable account", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `{`}}},
		{"undecodable grantor", 0, `{`, []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["SELECT"]}]`}}},
		{"folded spelling", 1, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"APP\\_DB","Privileges":["SELECT"]}]`}}},
		{"case differs without folding", 0, "[]", []vfUser{{user: "app", host: "%", restrictions: `[{"Database":"APP\\_DB","Privileges":["SELECT"]}]`}}},
		{"grantor's own account recorded", 0, "[]", []vfUser{{user: "bloodraven", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["SELECT"]}]`}}},
		{"grants[] principal", 0, "[]", []vfUser{{user: "app", host: "%"}, {user: "reader", host: "%", restrictions: `[{"Database":"app\\_db","Privileges":["DELETE"]}]`}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newVFServer()
			s.lcn = tc.lcn
			s.grantorRestrictions = tc.grantor
			s.users = tc.users
			for i := range s.users {
				s.users[i].plugin = "caching_sha2_password"
				s.users[i].expired = "N"
			}
			mdb := &v1beta1.MysqlDatabase{}
			mdb.UID = "t1"
			mdb.Spec.DatabaseName = "app_db"
			mdb.Status.DatabaseCreated = true
			mdb.Status.OwnerUser = tc.users[0].user
			mdb.Status.AppliedGrants = []string{tc.users[0].user}
			for _, u := range tc.users[1:] {
				mdb.Spec.Grants = append(mdb.Spec.Grants, v1beta1.MysqlDatabaseGrant{Username: u.user})
				mdb.Status.AppliedGrants = append(mdb.Status.AppliedGrants, u.user)
			}

			// The repair, live.
			db := s.db()
			defer db.Close()
			r := &MysqlDatabaseReconciler{Recorder: record.NewFakeRecorder(64)}
			r.repairTenantRestrictions(context.Background(), db, mdb)
			repaired := slices.Clone(s.execs)

			// The verifier's decision, from the snapshot.
			snap, err := readVF(t, s, *mdb)
			if err != nil {
				t.Fatal(err)
			}
			var lifted []string
			if !snap.grantorRestrictionsUndecodable {
				scope, _ := newTenantRestrictionScope(mdb.Spec.DatabaseName, snap.grantorRestrictions, snap.lowerCaseTableNames)
				for _, account := range recordedTenantAccounts(&mdb.Status) {
					a := snap.accounts[account]
					if a == nil || a.restrictionsUndecodable {
						continue
					}
					self := account.user == snap.grantor.user && account.host == strings.ToLower(snap.grantor.host)
					lifted = append(lifted, liftableRestrictions(scope, snap.grantor, account, a.restrictions, self)...)
				}
			}
			if !slices.Equal(repaired, lifted) {
				t.Fatalf("repair issued %q, verifier would lift %q", repaired, lifted)
			}
		})
	}
}

func TestClassifyTenantStatement(t *testing.T) {
	must := func(stmts []string, err error) []string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return stmts
	}
	one := func(s string, err error) []string { return must([]string{s}, err) }
	hosts := []string{"%", "10.0.0.1"}
	want := map[tenantStatementShape][]string{
		shapeCreateDatabase: one(renderCreateDatabase("app_db", "utf8mb4", "")),
		shapeAlterDatabase:  one(renderAlterDatabase("app_db", "utf8mb4", "utf8mb4_bin")),
		shapeCreateUser:     must(renderOwnerUserStatements("app", "p", hosts))[:1],
		// A password that spells the limits clause must not fool the
		// classifier.
		shapeAlterUserPassword:     must(renderOwnerUserStatements("app", "x' WITH MAX_USER_CONNECTIONS 1 MAX_QUERIES_PER_HOUR 1", hosts))[1:],
		shapeAlterUserLimits:       must(renderTenantUserStatements("k", "rw", `p\'`, hosts, nil))[1:],
		shapeGrantSchema:           one(renderGrant("k", []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}, "app_db", "rw", hosts)),
		shapeRevokeSchema:          one(renderSchemaRevoke("k", []string{"DROP"}, `app\_db`, "rw", hosts)),
		shapeDropUser:              one(renderDropUser("k", "rw", hosts)),
		shapeEnablePartialRevokes:  {"SET GLOBAL partial_revokes = ON"},
		shapeAccountExists:         {grantUserExistsQuery},
		shapeSchemaExists:          {schemaExistsQuery},
		shapeReadSchemaPrivileges:  {schemaGrantPrivilegesQuery},
		shapeReadPartialRevokes:    {partialRevokesQuery},
		shapeReadGrantorRestrict:   {tenantGrantorRestrictionsQuery},
		shapeReadTenantRestrict:    {tenantRestrictionsQuery},
		shapeReadLowerCaseNames:    {"SELECT @@GLOBAL.lower_case_table_names"},
		shapeReadServerIdentityRow: {tenantServerIdentityQuery},
	}
	scope, _ := newTenantRestrictionScope("app_db", nil, 0)
	lift := scope.decide(mysqlAccount{"rw", "%"}, tenantRestriction{Database: `app\_db`, Privileges: []string{"SELECT"}}, false)
	want[shapeLiftRestriction] = []string{lift.stmt}

	for shape, stmts := range want {
		for _, stmt := range stmts {
			got, ok := classifyTenantStatement(stmt)
			if !ok || got != shape {
				t.Errorf("%q classified as %q (%v), want %q", stmt, got, ok, shape)
			}
		}
	}
	for shape, checks := range tenantVerifierChecks {
		if len(checks) == 0 {
			t.Errorf("shape %q maps to no check", shape)
		}
		if _, ok := want[shape]; !ok {
			t.Errorf("shape %q has no classification case", shape)
		}
	}
	for _, unknown := range []string{"DROP DATABASE IF EXISTS `x`", "SELECT 1", "FLUSH PRIVILEGES"} {
		if shape, ok := classifyTenantStatement(unknown); ok {
			t.Errorf("%q classified as %q", unknown, shape)
		}
	}

	// V10: a new clause on a registered statement is a new post-condition
	// the verifier does not check, so it must be unmapped, not classified
	// by its prefix. Malformed statements are unmapped, never a panic.
	ownerStmts := must(renderOwnerUserStatements("app", "p", hosts))
	userStmts := must(renderTenantUserStatements("k", "rw", "p", hosts, nil))
	grant := want[shapeGrantSchema][0]
	revoke := want[shapeRevokeSchema][0]
	for _, extended := range []string{
		ownerStmts[0] + " REQUIRE SSL",
		ownerStmts[0] + " PASSWORD EXPIRE NEVER",
		ownerStmts[1] + " ACCOUNT UNLOCK",
		ownerStmts[1] + " PASSWORD EXPIRE NEVER",
		userStmts[1] + " ACCOUNT LOCK",
		grant + " WITH GRANT OPTION",
		want[shapeLiftRestriction][0] + " WITH GRANT OPTION",
		revoke + " AND MORE",
		want[shapeCreateDatabase][0] + " ENCRYPTION 'Y'",
		want[shapeAlterDatabase][0] + " READ ONLY 1",
		want[shapeDropUser][0] + ", root",
		"GRANT SELECT ON *.* TO 'rw'@'%'",
		"GRANT SUPER ON `app_db`.* TO 'rw'@'%'",
		"GRANT SELECT,.* TO 'x'",        // GRANT without ON: panicked before
		"GRANT SELECT ON `app_db`.* TO", // no account
		"ALTER USER 'app'@'%' IDENTIFIED BY 'unterminated",
		"CREATE USER IF NOT EXISTS 'app'@'%'",
	} {
		if shape, ok := classifyTenantStatement(extended); ok {
			t.Errorf("%q classified as %q; a statement with an unregistered clause must be unmapped", extended, shape)
		}
	}
	// TenantStatementCoverage reports an unmapped statement, never panics.
	if _, _, ok := TenantStatementCoverage("GRANT SELECT,.* TO 'x'"); ok {
		t.Error("malformed GRANT covered")
	}
}

func TestWriteAheadIsPresentationOnly(t *testing.T) {
	before := newVFTenant().mdb.Status
	before.Conditions = []metav1.Condition{
		{Type: "Other", Status: metav1.ConditionTrue},
		{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonDatabaseReconciled, LastTransitionTime: metav1.NewTime(time.Unix(1, 0))},
	}
	writeAhead := func(st *v1beta1.MysqlDatabaseStatus) {
		st.Phase = v1beta1.MysqlDatabasePhaseApplying
		st.Message = "applying"
		st.ObservedGeneration = 9
		setCondition(&st.Conditions, metav1.Condition{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonApplying, LastTransitionTime: metav1.Now()})
	}
	cases := []struct {
		name   string
		mutate func(*v1beta1.MysqlDatabaseStatus)
		want   bool
	}{
		{"presentation only", func(*v1beta1.MysqlDatabaseStatus) {}, true},
		{"ledger change", func(st *v1beta1.MysqlDatabaseStatus) { st.AppliedUsers[0].PendingUsername = "rw2" }, false},
		{"pending owner", func(st *v1beta1.MysqlDatabaseStatus) { st.PendingOwnerUser = "app2" }, false},
		{"owner hosts", func(st *v1beta1.MysqlDatabaseStatus) { st.OwnerHosts = append(st.OwnerHosts, "h") }, false},
		{"databaseCreatedTime", func(st *v1beta1.MysqlDatabaseStatus) { t := metav1.Now(); st.DatabaseCreatedTime = &t }, false},
		{"databaseCreated withdrawn", func(st *v1beta1.MysqlDatabaseStatus) { st.DatabaseCreated = false }, false},
		{"another condition", func(st *v1beta1.MysqlDatabaseStatus) { st.Conditions[0].Status = metav1.ConditionFalse }, false},
		// Any field not named by the allowlist counts, including ones
		// added later: the receipt fields stand in for such a field here.
		{"receipt field", func(st *v1beta1.MysqlDatabaseStatus) { st.VerifiedEpoch = "x" }, false},
		{"verified time", func(st *v1beta1.MysqlDatabaseStatus) { t := metav1.Now(); st.VerifiedTime = &t }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			after := before.DeepCopy()
			writeAhead(after)
			tc.mutate(after)
			if got := writeAheadIsPresentationOnly(&before, after); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTenantVerificationBound(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	fg := epochTestGroup()
	a := computeTenantAuthority(fg, now)
	record := a.record.LastFailover // one hour before epochTestNow
	receipt := func(at time.Time) *v1beta1.MysqlDatabaseStatus {
		t := metav1.NewTime(at)
		return &v1beta1.MysqlDatabaseStatus{VerifiedTime: &t}
	}
	firstSeen := now.Add(-time.Minute)

	// Receipt older than the record: qualifying.
	if an := tenantVerificationAnchor(receipt(record.Add(-time.Hour)), a, false, "", firstSeen); !an.qualifying || !an.at.Equal(record) {
		t.Fatalf("stale receipt anchor %+v", an)
	}
	// Receipt newer than the record: process first sight.
	if an := tenantVerificationAnchor(receipt(record.Add(time.Minute)), a, false, "", firstSeen); an.qualifying || !an.at.Equal(firstSeen) {
		t.Fatalf("fresh receipt anchor %+v", an)
	}
	// Legacy on the active site: not anchored to a months-old record.
	if an := tenantVerificationAnchor(&v1beta1.MysqlDatabaseStatus{}, a, true, "iad", firstSeen); an.qualifying {
		t.Fatalf("legacy same-site anchor %+v", an)
	}
	// Legacy on another site: the record qualifies.
	if an := tenantVerificationAnchor(&v1beta1.MysqlDatabaseStatus{}, a, true, "pdx", firstSeen); !an.qualifying {
		t.Fatalf("legacy other-site anchor %+v", an)
	}

	q := verificationAnchor{at: now.Add(-20 * time.Minute), qualifying: true}
	cases := []struct {
		name               string
		anchor             verificationAnchor
		firstSeen          time.Time
		attempted          bool
		overdue, byCeiling bool
	}{
		{"within the bound", verificationAnchor{at: now.Add(-4 * time.Minute)}, now.Add(-4 * time.Minute), true, false, false},
		{"past the bound", verificationAnchor{at: now.Add(-6 * time.Minute)}, now.Add(-6 * time.Minute), true, true, false},
		{"past the bound inside the grace", q, now.Add(-30 * time.Second), false, false, false},
		{"ceiling after a first attempt, inside the grace", q, now.Add(-30 * time.Second), true, true, true},
		{"no ceiling before the first attempt", q, now.Add(-30 * time.Second), false, false, false},
		{"no ceiling without a qualifying record", verificationAnchor{at: now.Add(-30 * time.Second)}, now.Add(-30 * time.Second), true, false, false},
		{"bound after the grace from a stale record", q, now.Add(-2 * time.Minute), false, true, false},
	}
	for _, tc := range cases {
		overdue, byCeiling := tenantVerificationOverdue(now, tc.anchor, tc.firstSeen, tc.attempted)
		if overdue != tc.overdue || byCeiling != tc.byCeiling {
			t.Errorf("%s: overdue=%v ceiling=%v, want %v/%v", tc.name, overdue, byCeiling, tc.overdue, tc.byCeiling)
		}
	}

	c := newTenantVerifyClock()
	c.jitter = func() float64 { return 0.5 }
	if got := c.epochFirstSeen("g", "e1", now); !got.Equal(now) {
		t.Fatal(got)
	}
	if got := c.epochFirstSeen("g", "e1", now.Add(time.Hour)); !got.Equal(now) {
		t.Fatal("first sight moved")
	}
	c.epochFirstSeen("g", "e2", now.Add(time.Hour))
	if len(c.firstSeen) != 1 {
		t.Fatal("older epochs of the group must be forgotten")
	}
	var waits []time.Duration
	for range 6 {
		waits = append(waits, c.nextWait("t1"))
	}
	wantWaits := []time.Duration{3500 * time.Millisecond, 7 * time.Second, 14 * time.Second, 28 * time.Second, 30 * time.Second, 30 * time.Second}
	if !slices.Equal(waits, wantWaits) {
		t.Fatalf("waits %v, want %v", waits, wantWaits)
	}
	c.clearWait("t1")
	if c.nextWait("t1") != 3500*time.Millisecond {
		t.Fatal("clearWait")
	}
	if msg := primaryNotVerifiedMessage("app_db", "g", "iad", now, "the primary is still read-only"); !strings.Contains(msg, "since 2027-01-15T08:00:00Z") {
		t.Fatal(msg)
	}
}

func TestTenantSweepTracker(t *testing.T) {
	var drained []string
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	tr := newTenantSweepTracker(clock.now, func(g types.UID) { drained = append(drained, string(g)) })
	log := logr.Discard()
	tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a", "b", "c"})
	tr.resolve(log, "g1", "e1", "a", sweepVerified)
	tr.resolve(log, "g1", "e1", "a", sweepVerified) // twice: no effect
	tr.resolve(log, "g1", "e0", "b", sweepVerified) // other epoch: no effect
	tr.resolve(log, "g1", "e1", "b", sweepNotVerified)
	tr.resolve(log, "g1", "e1", "c", sweepRepaired)
	if len(drained) != 0 {
		t.Fatal("drained with a not-verified tenant pending")
	}
	if s := tr.sweeps["g1"]; s == nil || len(s.pending) != 1 || s.verified != 1 || s.repaired != 1 || len(s.notVerified) != 1 {
		t.Fatalf("sweep %+v", tr.sweeps["g1"])
	}
	tr.resolve(log, "g1", "e1", "b", sweepVerified)
	if s := tr.sweeps["g1"]; !slices.Equal(drained, []string{"g1"}) || s == nil || !s.summarized || len(s.pending) != 0 {
		t.Fatalf("drain: %v %+v", drained, s)
	}
	// A newer epoch supersedes an undrained sweep.
	tr.seed(log, "ns", "g", "g1", "e2", []types.UID{"a"})
	tr.seed(log, "ns", "g", "g1", "e3", []types.UID{"a", "b"})
	if s := tr.sweeps["g1"]; s.epoch != "e3" || len(s.pending) != 2 {
		t.Fatalf("superseded: %+v", s)
	}
	tr.resolve(log, "g1", "e3", "a", sweepLeft)
	tr.resolve(log, "g1", "e3", "b", sweepLeft)
	if len(drained) != 2 {
		t.Fatal("tenants that left the sweep must drain it")
	}
	tr.seed(log, "ns", "g", "g1", "e4", []types.UID{"a"})
	tr.forget("ns", "g", "g1")
	if tr.sweeps["g1"] != nil {
		t.Fatal("forget")
	}
}

// sweepGauge records what a tracker publishes.
type sweepGauge struct {
	mu   sync.Mutex
	last map[string]int
}

func (g *sweepGauge) publish(namespace, name string, n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.last == nil {
		g.last = map[string]int{}
	}
	g.last[namespace+"/"+name] = n
}

func (g *sweepGauge) get(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.last[key]
}

// countSummaries is a logr sink that counts `tenant failover sweep complete`.
type countSummaries struct {
	logr.LogSink
	n *atomic.Int32
}

func (c countSummaries) Enabled(int) bool { return true }
func (c countSummaries) Info(_ int, msg string, _ ...any) {
	if msg == "tenant failover sweep complete" {
		c.n.Add(1)
	}
}
func (c countSummaries) WithValues(...any) logr.LogSink { return c }
func (c countSummaries) WithName(string) logr.LogSink   { return c }
func (c countSummaries) Init(logr.RuntimeInfo)          {}
func (c countSummaries) Error(error, string, ...any)    {}

func newCountingLogger() (logr.Logger, *atomic.Int32) {
	n := &atomic.Int32{}
	return logr.New(countSummaries{n: n}), n
}

// TestTenantSweepTrackerAccounting (V7, V8, V15): a deleted tenant leaves
// its sweep; a drained epoch is not re-seeded from a lagging cohort and is
// summarised once; a tenant waiting on an unsettled authority is counted;
// a drift whose repair hit weather stays unverified and resolves as
// repaired.
func TestTenantSweepTrackerAccounting(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}

	t.Run("deleted tenant leaves", func(t *testing.T) {
		g := &sweepGauge{}
		tr := newTenantSweepTracker(clock.now, nil)
		tr.publish = g.publish
		log, summaries := newCountingLogger()
		tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a", "b"})
		tr.leave(log, "b") // forgetTenant on deletion
		tr.resolve(log, "g1", "e1", "a", sweepVerified)
		if g.get("ns/g") != 0 || summaries.Load() != 1 {
			t.Fatalf("gauge %d, summaries %d; want 0 and 1", g.get("ns/g"), summaries.Load())
		}
	})

	t.Run("drained epoch is not re-seeded", func(t *testing.T) {
		g := &sweepGauge{}
		tr := newTenantSweepTracker(clock.now, nil)
		tr.publish = g.publish
		log, summaries := newCountingLogger()
		tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a", "b"})
		tr.resolve(log, "g1", "e1", "a", sweepVerified)
		tr.resolve(log, "g1", "e1", "b", sweepInconclusive)
		// A later read of the same epoch from a cache that has not seen
		// a's and b's receipts yet, plus a new stale tenant c.
		tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a", "b", "c"})
		if g.get("ns/g") != 1 {
			t.Fatalf("gauge %d, want 1 (only c)", g.get("ns/g"))
		}
		tr.resolve(log, "g1", "e1", "c", sweepVerified)
		if g.get("ns/g") != 0 || summaries.Load() != 1 {
			t.Fatalf("gauge %d, summaries %d; want 0 and one summary per epoch", g.get("ns/g"), summaries.Load())
		}
		// A receipt seen by the peer watch resolves a tenant seeded late.
		tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"d"})
		tr.observeReceipt(log, "ns", "g", "d", "e1")
		if g.get("ns/g") != 0 {
			t.Fatal("observeReceipt did not resolve")
		}
	})

	t.Run("unsettled waits are counted", func(t *testing.T) {
		g := &sweepGauge{}
		tr := newTenantSweepTracker(clock.now, nil)
		tr.publish = g.publish
		log := logr.Discard()
		for _, uid := range []types.UID{"a", "b", "c", "a"} {
			tr.enter(log, "ns", "g", "g1", "e1", uid)
		}
		tr.resolve(log, "g1", "e1", "b", sweepNotVerified)
		if g.get("ns/g") != 3 {
			t.Fatalf("gauge %d, want 3", g.get("ns/g"))
		}
	})

	t.Run("drift owed through weather", func(t *testing.T) {
		g := &sweepGauge{}
		tr := newTenantSweepTracker(clock.now, nil)
		tr.publish = g.publish
		log := logr.Discard()
		tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a"})
		tr.markDrift(log, "ns", "g", "g1", "e1", "a", []string{"password: x"})
		tr.leaveUnlessDrifted(log, "a")
		if s := tr.sweeps["g1"]; g.get("ns/g") != 1 || !s.pending["a"] || s.drift["a"] == nil {
			t.Fatal("a drifted tenant left the sweep on weather")
		}
		if f, ok := tr.announceDrift("g1", "e1", "a"); !ok || !slices.Equal(f, []string{"password: x"}) {
			t.Fatalf("announce %v %v", f, ok)
		}
		if _, ok := tr.announceDrift("g1", "e1", "a"); ok {
			t.Fatal("announced twice")
		}
		tr.resolve(log, "g1", "e1", "a", sweepVerified) // verified after an unbound repair
		if s := tr.sweeps["g1"]; s.repaired != 1 || s.verified != 0 || g.get("ns/g") != 0 {
			t.Fatalf("sweep %+v", s)
		}
	})
}

// TestTenantSweepGaugeLastWriteWins (V7): the last two tenants resolved
// concurrently leave the gauge at 0, even when the first publication is
// slow: publications happen under the tracker's lock.
func TestTenantSweepGaugeLastWriteWins(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	for range 1000 {
		tr := newTenantSweepTracker(clock.now, nil)
		g := &sweepGauge{}
		var slow atomic.Bool
		tr.publish = func(namespace, name string, n int) {
			if n == 1 && slow.CompareAndSwap(false, true) {
				time.Sleep(50 * time.Microsecond)
			}
			g.publish(namespace, name, n)
		}
		log := logr.Discard()
		tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a", "b"})
		var wg sync.WaitGroup
		for _, uid := range []types.UID{"a", "b"} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				tr.resolve(log, "g1", "e1", uid, sweepVerified)
			}()
		}
		wg.Wait()
		if got := g.get("ns/g"); got != 0 {
			t.Fatalf("gauge ended at %d with the sweep drained", got)
		}
	}
}

// TestGroupDeletionForgetsSweepState (V7): deleting a group drops its
// sweep, its snapshot (zeroed) and every tenant-sweep metric series, and
// still wakes its tenants.
func TestGroupDeletionForgetsSweepState(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	r := &MysqlDatabaseReconciler{Now: clock.now}
	st := r.state()
	fg := &v1beta1.MysqlFailoverGroup{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-del", Name: "g-del", UID: "uid-g-del"}}
	st.sweeps.seed(logr.Discard(), fg.Namespace, fg.Name, fg.UID, "e1", []types.UID{"a"})
	snap := testSnap(clock)
	st.snapshots.afterFunc = func(time.Duration, func()) func() bool { return func() bool { return true } }
	st.snapshots.store(tenantSnapshotKey{group: fg.UID, epoch: "e1", serverUUID: "u"}, snap, nil)
	st.clock.epochFirstSeen(fg.UID, "e1", clock.now())
	metrics.MysqlDatabaseVerificationsTotal.WithLabelValues(fg.Namespace, fg.Name, "verified").Inc()
	metrics.MysqlDatabaseSnapshotDurationSeconds.WithLabelValues(fg.Namespace, fg.Name).Observe(1)
	metrics.SetMysqlDatabaseSnapshotRows(fg.Namespace, fg.Name, 1, 1, 1, 1)
	metrics.MysqlDatabasePeerWakesDeferredTotal.WithLabelValues(fg.Namespace, fg.Name).Inc()

	if !r.groupWatchPredicate().Delete(event.DeleteEvent{Object: fg}) {
		t.Fatal("a group deletion must still wake its tenants")
	}
	if len(st.sweeps.sweeps) != 0 || !snap.evicted || len(st.clock.firstSeen) != 0 {
		t.Fatalf("state kept: sweeps %d, snapshot evicted %v, firstSeen %d", len(st.sweeps.sweeps), snap.evicted, len(st.clock.firstSeen))
	}
	labels := map[string]string{"namespace": fg.Namespace, "group": fg.Name}
	for name, n := range map[string]int{
		"verifications": metrics.MysqlDatabaseVerificationsTotal.DeletePartialMatch(labels),
		"unverified":    metrics.MysqlDatabaseUnverified.DeletePartialMatch(labels),
		"duration":      metrics.MysqlDatabaseSnapshotDurationSeconds.DeletePartialMatch(labels),
		"rows":          metrics.MysqlDatabaseSnapshotRows.DeletePartialMatch(labels),
		"deferred":      metrics.MysqlDatabasePeerWakesDeferredTotal.DeletePartialMatch(labels),
	} {
		if n != 0 {
			t.Errorf("%d %s series left for the deleted group", n, name)
		}
	}
}

// TestReadyStampSettlesRecords (V11): the records a successful apply's Ready
// stamp writes are exactly what verification calls settled, for an owner
// on several hosts (one mixed case), users[] entries and grants[]. If the
// two drifted apart, every such tenant would be inconclusive (re-applied)
// at every failover while staying Ready, which no other test would see.
func TestReadyStampSettlesRecords(t *testing.T) {
	mdb := &v1beta1.MysqlDatabase{}
	mdb.Spec.DatabaseName = "app_db"
	mdb.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
	ownerHosts := []string{"%", "FE80::1", "%"}
	users := []tenantUserInput{
		{entry: v1beta1.MysqlDatabaseUser{SecretName: "rw"}, username: "app_rw", password: "p", hosts: []string{"%", "10.0.0.%"}},
		{entry: v1beta1.MysqlDatabaseUser{SecretName: "ro"}, username: "app_ro", password: "q", hosts: []string{"%"}},
	}
	stampReadyRecords(&mdb.Status, "app", ownerHosts, appliedGrantsFor("app", mdb.Spec.Grants), readyAppliedUsers(users))
	in := newTenantDesired(mdb, "app", "pw", ownerHosts, users)
	if why := tenantRecordsUnsettled(in); why != "" {
		t.Fatalf("a Ready stamp's records are unsettled: %s", why)
	}

	// The checks still bite: a host whose case differs from the spec is
	// work for the apply's retirement paths, which compare exactly.
	for name, mutate := range map[string]func(st *v1beta1.MysqlDatabaseStatus){
		"host case":       func(st *v1beta1.MysqlDatabaseStatus) { st.OwnerHosts[1] = "fe80::1" },
		"extra grant":     func(st *v1beta1.MysqlDatabaseStatus) { st.AppliedGrants = append(st.AppliedGrants, "other") },
		"pending ledger":  func(st *v1beta1.MysqlDatabaseStatus) { st.AppliedUsers[0].PendingUsername = "app_rw2" },
		"ledger host":     func(st *v1beta1.MysqlDatabaseStatus) { st.AppliedUsers[1].Hosts = []string{"%", "h"} },
		"owner rotation":  func(st *v1beta1.MysqlDatabaseStatus) { st.PendingOwnerUser = "app2" },
		"schema unrecord": func(st *v1beta1.MysqlDatabaseStatus) { st.DatabaseCreated = false },
	} {
		m := mdb.DeepCopy()
		mutate(&m.Status)
		if why := tenantRecordsUnsettled(newTenantDesired(m, "app", "pw", ownerHosts, users)); why == "" {
			t.Errorf("%s: records called settled", name)
		}
	}
}

// TestPasswordAgeJudgedAtVerificationTime (V19): a snapshot certifies
// tenants for up to a TTL after its read, so password age is judged at the
// read's server time carried forward plus a TTL of margin: a password that
// reaches its lifetime 30 s after the read is drift (the apply renews it),
// also when the verification runs right at the read; one with more than
// the margin left is verified.
func TestPasswordAgeJudgedAtVerificationTime(t *testing.T) {
	for _, tc := range []struct {
		name        string
		expiresIn   time.Duration // after the read
		verifyAfter time.Duration
		want        tenantVerdict
	}{
		{"expires 30 s after the read, verified at once", 30 * time.Second, 0, verdictDrift},
		{"expires 30 s after the read, verified 40 s later", 30 * time.Second, 40 * time.Second, verdictDrift},
		{"expires in 5 minutes, verified at once", 5 * time.Minute, 0, verdictVerified},
		{"expires in 2 minutes, verified 90 s later", 2 * time.Minute, 90 * time.Second, verdictDrift},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newVFTenant()
			f.s.defaultLife = 1 // one day
			expiry := f.s.now + int64(tc.expiresIn/time.Second)
			for i := range f.s.users {
				f.s.users[i].lastChanged = expiry - 86400
			}
			snap, err := readVF(t, f.s, *f.mdb)
			if err != nil {
				t.Fatal(err)
			}
			readAt := snap.startedAt
			snap.now = func() time.Time { return readAt.Add(tc.verifyAfter) }
			if !snap.acquire() {
				t.Fatal("evicted")
			}
			res, err := verifyTenant(context.Background(), snap, newTenantDesired(f.mdb, "app", f.pass, f.hosts, f.users))
			snap.release()
			if err != nil {
				t.Fatal(err)
			}
			if res.verdict != tc.want {
				t.Fatalf("verdict %v (%v), want %v", res.verdict, res.findings, tc.want)
			}
		})
	}
}

// TestOverlongPasswordIsNotHashed (V21): a password over MySQL's 256-byte
// caching_sha2_password limit is inconclusive without a hash computation
// (whose cost grows with the square of its length, under the one slot).
func TestOverlongPasswordIsNotHashed(t *testing.T) {
	var calls atomic.Int32
	saved := tenantPasswordVerifier
	tenantPasswordVerifier = func(auth []byte, password string) (bool, error) {
		calls.Add(1)
		return saved(auth, password)
	}
	t.Cleanup(func() { tenantPasswordVerifier = saved })

	f := newVFTenant()
	f.users[0].password = strings.Repeat("x", tenantMaxVerifiedPasswordLen+1)
	res := f.verify(t)
	if res.verdict != verdictInconclusive || !slices.ContainsFunc(res.findings, func(s string) bool {
		return strings.HasPrefix(s, string(checkPassword)+" (inconclusive)") && strings.Contains(s, "app_rw")
	}) {
		t.Fatalf("verdict %v %q, want inconclusive on app_rw's password", res.verdict, res.findings)
	}
	// The owner's two accounts are hashed; app_rw's is not.
	if n := calls.Load(); n != 2 {
		t.Fatalf("%d hash computations, want 2 (the owner's accounts only)", n)
	}
	f.users[0].password = strings.Repeat("x", tenantMaxVerifiedPasswordLen)
	calls.Store(0)
	if res := f.verify(t); res.verdict != verdictDrift || calls.Load() != 3 {
		t.Fatalf("a 256-byte password: verdict %v after %d hashes, want drift (wrong password) after 3", res.verdict, calls.Load())
	}
}

// TestTenantSweepIgnoresRetiredEpochs (round 2): a worker that computed its
// authority before a promotion and calls in for the old epoch afterwards
// (its snapshot finished late) does not replace the newer sweep: its
// pending tenants, drift findings and single summary are kept.
func TestTenantSweepIgnoresRetiredEpochs(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	tr := newTenantSweepTracker(clock.now, nil)
	g := &sweepGauge{}
	tr.publish = g.publish
	log, summaries := newCountingLogger()
	tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a"})
	tr.seed(log, "ns", "g", "g1", "e2", []types.UID{"a", "b"}) // e1 superseded (one partial summary)
	tr.markDrift(log, "ns", "g", "g1", "e2", "b", []string{"password: b"})
	before := summaries.Load()

	tr.markDrift(log, "ns", "g", "g1", "e1", "a", []string{"stale"})
	tr.enter(log, "ns", "g", "g1", "e1", "c")
	tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"d"})
	s := tr.sweeps["g1"]
	if s.epoch != "e2" || len(s.pending) != 2 || s.drift["b"] == nil || g.get("ns/g") != 2 || summaries.Load() != before {
		t.Fatalf("a retired epoch replaced the sweep: epoch %s pending %v drift %v gauge %d summaries %d->%d",
			s.epoch, s.pending, s.drift, g.get("ns/g"), before, summaries.Load())
	}
	if f, ok := tr.announceDrift("g1", "e2", "b"); !ok || f[0] != "password: b" {
		t.Fatal("the newer sweep's drift findings were lost")
	}
}

// TestEpochFirstSeenIgnoresRetiredEpochs (round 2): a late wait under an
// epoch a newer one replaced does not reset the newer epoch's first sight.
func TestEpochFirstSeenIgnoresRetiredEpochs(t *testing.T) {
	c := newTenantVerifyClock()
	t0 := time.Unix(1_800_000_000, 0)
	c.epochFirstSeen("g", "e1", t0)
	c.epochFirstSeen("g", "e2", t0.Add(time.Minute))
	if got := c.epochFirstSeen("g", "e1", t0.Add(4*time.Minute)); !got.Equal(t0.Add(4 * time.Minute)) {
		t.Fatalf("a retired epoch got %v", got)
	}
	if got := c.epochFirstSeen("g", "e2", t0.Add(5*time.Minute)); !got.Equal(t0.Add(time.Minute)) {
		t.Fatalf("the current epoch's first sight moved to %v", got)
	}
}

// TestTenantSweepLeftTenantComesBack (round 2, Opus N3): a tenant that left
// the sweep (its Secret briefly missing) and returns to verification on the
// same epoch is unverified again; only a final outcome keeps it out.
func TestTenantSweepLeftTenantComesBack(t *testing.T) {
	clock := &vfClock{t: time.Unix(1_800_000_000, 0)}
	tr := newTenantSweepTracker(clock.now, nil)
	g := &sweepGauge{}
	tr.publish = g.publish
	log := logr.Discard()
	tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a", "b"})
	tr.leave(log, "a")
	tr.enter(log, "ns", "g", "g1", "e1", "a")
	if g.get("ns/g") != 2 {
		t.Fatalf("gauge %d, want 2: the returning tenant is unverified again", g.get("ns/g"))
	}
	tr.resolve(log, "g1", "e1", "b", sweepVerified)
	tr.enter(log, "ns", "g", "g1", "e1", "b")
	if g.get("ns/g") != 1 {
		t.Fatalf("gauge %d, want 1: a verified tenant is not re-added", g.get("ns/g"))
	}
	// A deleted tenant is gone for good: a lagging cohort cannot re-add it.
	tr.gone(log, "a")
	tr.seed(log, "ns", "g", "g1", "e1", []types.UID{"a"})
	if g.get("ns/g") != 0 {
		t.Fatalf("gauge %d, want 0: a deleted tenant came back", g.get("ns/g"))
	}
}
