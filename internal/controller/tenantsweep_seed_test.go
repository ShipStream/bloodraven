package controller

// Seeding for the tenant-sweep benchmark (tenantsweep_bench_test.go, build
// tag tenantbench) and its fidelity check, which runs in the default suite.
//
// The benchmark cannot reconcile thousands of tenants to Ready before every
// run, so it writes each tenant's Ready status directly (seedReadyStatus)
// and loads the matching MySQL state into the fake servers
// (fakemysql.Server.SeedTenant). TestTenantSweepSeedFidelity is what makes
// that honest: it reconciles a mixed set of tenants through the real
// reconciler and requires the seeded status and the seeded MySQL state to
// be identical to what the reconciler produced. When the Ready stamp or the
// hash changes, this test fails until seedReadyStatus follows.
//
// Every identifier here starts with "bench" (or is seedReadyStatus) so the
// benchmark's CPU profile can tell harness frames from operator frames.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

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
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

const (
	benchGroupName          = "bench"
	benchSiteA              = "dc1"
	benchSiteB              = "dc2"
	benchOperatorSecretName = "mysql-operator"
	benchOperatorUser       = "operator"
	benchOperatorPass       = "bench-operator-pw"
	// benchSharedPrincipal is the group-level principal the grants[]
	// tenants grant onto; it exists on every server before any tenant.
	benchSharedPrincipal = "maester"
	benchSharedPass      = "bench-maester-pw"
)

// benchTenantKind is the fixture mix: 70% owner only, 20% owner plus one
// users[] entry on two hosts with limits, 10% owner plus one grants[]
// entry.
type benchTenantKind int

const (
	benchOwnerOnly benchTenantKind = iota
	benchWithUser
	benchWithGrant
)

func (k benchTenantKind) String() string {
	return [...]string{"owner", "owner+user", "owner+grant"}[k]
}

// benchUserHosts are the hosts of every users[] principal: a wildcard and
// a CIDR, so multi-host statements and host-pattern accounts are exercised.
var benchUserHosts = []string{"10.0.%", "192.168.1.0/24"}

// benchTenant is one fixture tenant: the CR, its Secrets, and the MySQL
// state it promises.
type benchTenant struct {
	Index    int
	Kind     benchTenantKind
	Name     string
	Database string

	OwnerSecret string
	OwnerUser   string
	OwnerPass   string

	UserSecret string
	UserName   string
	UserPass   string
	UserPrivs  []v1beta1.MysqlPrivilege
	UserLimits v1beta1.MysqlUserResourceLimits

	GrantPrivs []v1beta1.MysqlPrivilege
	OwnerPrivs []v1beta1.MysqlPrivilege
}

// benchFixtures returns n tenants. The kind of each tenant and every
// password come from seed, so a run is reproducible.
func benchFixtures(n int, seed uint64) []*benchTenant {
	rng := rand.New(rand.NewPCG(seed, 0x7e5a))
	out := make([]*benchTenant, n)
	for i := range n {
		out[i] = benchNewTenant(i, rng)
	}
	return out
}

func benchNewTenant(i int, rng *rand.Rand) *benchTenant {
	kind := benchOwnerOnly
	switch r := rng.IntN(10); {
	case r >= 9:
		kind = benchWithGrant
	case r >= 7:
		kind = benchWithUser
	}
	t := &benchTenant{
		Index:       i,
		Kind:        kind,
		Name:        fmt.Sprintf("tenant-%05d", i),
		Database:    fmt.Sprintf("tenant_%05d", i),
		OwnerSecret: fmt.Sprintf("tenant-%05d-owner", i),
		OwnerUser:   fmt.Sprintf("t%05d_app", i),
		OwnerPass:   benchPassword(rng),
		OwnerPrivs:  []v1beta1.MysqlPrivilege{v1beta1.PrivilegeAllPrivileges},
	}
	switch kind {
	case benchWithUser:
		t.UserSecret = fmt.Sprintf("tenant-%05d-reader", i)
		t.UserName = fmt.Sprintf("t%05d_ro", i)
		t.UserPass = benchPassword(rng)
		t.UserPrivs = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeShowView, v1beta1.PrivilegeExecute}
		t.UserLimits = v1beta1.MysqlUserResourceLimits{MaxUserConnections: 10, MaxQueriesPerHour: 5000}
	case benchWithGrant:
		t.GrantPrivs = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}
	}
	return t
}

func benchPassword(rng *rand.Rand) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, 24)
	for i := range b {
		b[i] = alphabet[rng.IntN(len(alphabet))]
	}
	return string(b)
}

// benchSecret is a tenant credential Secret.
func benchSecret(ns, name, username, password string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Data:       map[string][]byte{"username": []byte(username), "password": []byte(password)},
	}
}

// Secrets returns the tenant's credential Secrets.
func (t *benchTenant) Secrets(ns string) []*corev1.Secret {
	out := []*corev1.Secret{benchSecret(ns, t.OwnerSecret, t.OwnerUser, t.OwnerPass)}
	if t.Kind == benchWithUser {
		out = append(out, benchSecret(ns, t.UserSecret, t.UserName, t.UserPass))
	}
	return out
}

// CR returns the tenant's MysqlDatabase with the finalizer already in
// place and every field the API server would default spelled out, so the
// fake client and envtest hold the same object.
func (t *benchTenant) CR(ns string) *v1beta1.MysqlDatabase {
	mdb := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{
			Name:       t.Name,
			Namespace:  ns,
			Finalizers: []string{v1beta1.MysqlDatabaseFinalizer},
		},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: benchGroupName},
			DatabaseName:     t.Database,
			CharacterSet:     "utf8mb4",
			DeletionPolicy:   v1beta1.DeletionPolicyRetain,
			Owner: v1beta1.MysqlDatabaseOwner{
				SecretName: t.OwnerSecret,
				Privileges: slices.Clone(t.OwnerPrivs),
			},
		},
	}
	switch t.Kind {
	case benchWithUser:
		limits := t.UserLimits
		mdb.Spec.Users = []v1beta1.MysqlDatabaseUser{{
			SecretName:     t.UserSecret,
			Privileges:     slices.Clone(t.UserPrivs),
			ResourceLimits: &limits,
			Hosts:          slices.Clone(benchUserHosts),
		}}
	case benchWithGrant:
		mdb.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: benchSharedPrincipal, Privileges: slices.Clone(t.GrantPrivs)}}
	}
	return mdb
}

func benchPrivilegeStrings(privs []v1beta1.MysqlPrivilege) []string {
	out := make([]string, len(privs))
	for i, p := range privs {
		out[i] = string(p)
	}
	return out
}

// Desired is the MySQL state the tenant promises, for the fake's oracle.
// It is written from the CRD's documented contract (owner on '%' unless
// hosts say otherwise, users[] limits rendered as given, grants[] at '%'),
// not from the reconciler.
func (t *benchTenant) Desired() fakemysql.Tenant {
	d := fakemysql.Tenant{
		Database:     t.Database,
		CharacterSet: "utf8mb4",
		Owner: fakemysql.Principal{
			Username:   t.OwnerUser,
			Password:   t.OwnerPass,
			Privileges: benchPrivilegeStrings(t.OwnerPrivs),
		},
	}
	switch t.Kind {
	case benchWithUser:
		d.Users = []fakemysql.Principal{{
			Username:   t.UserName,
			Password:   t.UserPass,
			Hosts:      slices.Clone(benchUserHosts),
			Privileges: benchPrivilegeStrings(t.UserPrivs),
			Limits: &fakemysql.Limits{
				MaxUserConnections: t.UserLimits.MaxUserConnections,
				MaxQueriesPerHour:  t.UserLimits.MaxQueriesPerHour,
			},
		}}
	case benchWithGrant:
		d.Grants = []fakemysql.Grant{{Username: benchSharedPrincipal, Privileges: benchPrivilegeStrings(t.GrantPrivs)}}
	}
	return d
}

// benchOperatorSecret is the group's operator credential.
func benchOperatorSecret(ns string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: benchOperatorSecretName, Namespace: ns},
		Data: map[string][]byte{
			"username":            []byte(benchOperatorUser),
			"password":            []byte(benchOperatorPass),
			"MYSQL_ROOT_PASSWORD": []byte("bench-root-pw"),
		},
	}
}

// benchGroup is the two-site group every tenant lives on, with the spec
// fields the CRD requires. Status is set by the caller.
func benchGroup(ns string) *v1beta1.MysqlFailoverGroup {
	site := func(name string, id int64) v1beta1.SiteSpec {
		return v1beta1.SiteSpec{
			Name:              name,
			LoadBalancerIP:    fmt.Sprintf("203.0.113.%d", id-100),
			ServerID:          id,
			Role:              v1beta1.SiteRolePrimaryCandidate,
			Zone:              "bench-" + name,
			TaintNodeSelector: map[string]string{"bloodraven.shipstream.io/site.bench": name},
			Storage:           v1beta1.StorageSpec{StorageClassName: "standard", Size: "10Gi"},
		}
	}
	return &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: benchGroupName, Namespace: ns},
		Spec: v1beta1.MysqlFailoverGroupSpec{
			Image:       "mysql:9.7",
			Sites:       []v1beta1.SiteSpec{site(benchSiteA, 101), site(benchSiteB, 102)},
			Credentials: v1beta1.CredentialsSpec{OperatorSecretName: benchOperatorSecretName},
			DNS:         v1beta1.DNSSpec{Hostname: "bench.example.com", TTLSeconds: 60},
		},
	}
}

// benchNewServer returns a fake server as a group's site holds it before
// any tenant: the operator credential, the shared grants[] principal, and
// partial_revokes ON (which the first apply on a site turns on for good).
func benchNewServer(c *fakemysql.Cluster, name string) *fakemysql.Server {
	s := c.AddServer(name)
	s.AddUser(benchOperatorUser, benchOperatorPass)
	s.AddUser(benchSharedPrincipal, benchSharedPass)
	s.Mu.Lock()
	s.PartialRevokes = true
	s.Mu.Unlock()
	return s
}

// benchSiteAddr is the address the reconciler dials for a site.
func benchSiteAddr(ns, site string) string {
	return fmt.Sprintf("%s:%d", internalSiteServiceHost(benchGroupName, site, ns), mysqlPort)
}

// seedReadyStatus returns the status the reconciler's Ready stamp writes
// for mdb on this commit: the full-path stamp after a successful apply on
// fg's active site, with the receipt (verifiedEpoch, verifiedTime) of fg's
// authority when it is settled. ownerSecret and userSecrets must be the
// stored objects (their UID and resourceVersion are hashed); userSecrets
// is keyed by Secret name. createdAt stands in for
// status.databaseCreatedTime and status.verifiedTime, which the reconciler
// takes from the clock.
func seedReadyStatus(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, userSecrets map[string]*corev1.Secret,
	fg *v1beta1.MysqlFailoverGroup, createdAt metav1.Time) (v1beta1.MysqlDatabaseStatus, error) {
	st, users, err := seedReadyStatusBase(mdb, ownerSecret, userSecrets, fg, createdAt)
	if err != nil {
		return st, err
	}
	if st.LastAppliedHash, err = computeDatabaseHash(mdb, ownerSecret, users, fg); err != nil {
		return st, err
	}
	if a := computeTenantAuthority(fg, createdAt.Time); a.settled {
		st.VerifiedEpoch = a.epoch
		verified := createdAt
		st.VerifiedTime = &verified
	}
	return st, nil
}

// seedLegacyReadyStatus is the Ready stamp of a release before verified
// sweeps (render version 5): the 16-digit hash that includes the active
// site, and no receipt. The upgrade scenario (S7) seeds it.
func seedLegacyReadyStatus(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, userSecrets map[string]*corev1.Secret,
	fg *v1beta1.MysqlFailoverGroup, createdAt metav1.Time) (v1beta1.MysqlDatabaseStatus, error) {
	st, users, err := seedReadyStatusBase(mdb, ownerSecret, userSecrets, fg, createdAt)
	if err != nil {
		return st, err
	}
	st.LastAppliedHash, err = computeLegacyDatabaseHashV5(mdb, ownerSecret, users, fg, fg.Status.ActiveSite)
	return st, err
}

func seedReadyStatusBase(mdb *v1beta1.MysqlDatabase, ownerSecret *corev1.Secret, userSecrets map[string]*corev1.Secret,
	fg *v1beta1.MysqlFailoverGroup, createdAt metav1.Time) (v1beta1.MysqlDatabaseStatus, []tenantUserInput, error) {
	users := make([]tenantUserInput, 0, len(mdb.Spec.Users))
	for _, entry := range mdb.Spec.Users {
		secret := userSecrets[entry.SecretName]
		if secret == nil {
			return v1beta1.MysqlDatabaseStatus{}, nil, fmt.Errorf("users[] Secret %q not supplied", entry.SecretName)
		}
		users = append(users, tenantUserInput{
			entry:    entry,
			username: string(secret.Data["username"]),
			password: string(secret.Data["password"]),
			hosts:    entry.EffectiveHosts(),
			secret:   secret,
		})
	}
	ownerUser := string(ownerSecret.Data["username"])
	applied := []string{ownerUser}
	for _, g := range mdb.Spec.Grants {
		applied = append(applied, g.Username)
	}
	createdTime := metav1.NewTime(schemaCreatedTime(createdAt.Time).Time)
	message := fmt.Sprintf("database %s ready on site %s", mdb.Spec.DatabaseName, fg.Status.ActiveSite)
	return v1beta1.MysqlDatabaseStatus{
		Phase:               v1beta1.MysqlDatabasePhaseReady,
		ObservedGeneration:  mdb.Generation,
		DatabaseCreated:     true,
		DatabaseCreatedTime: &createdTime,
		OwnerUser:           ownerUser,
		OwnerHosts:          unionHosts(nil, mdb.Spec.Owner.EffectiveHosts()),
		AppliedGrants:       applied,
		AppliedUsers:        readyAppliedUsers(users),
		ActiveSite:          fg.Status.ActiveSite,
		Message:             message,
		Conditions: []metav1.Condition{{
			Type:               v1beta1.ConditionReady,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: mdb.Generation,
			LastTransitionTime: createdAt,
			Reason:             v1beta1.ReasonDatabaseReconciled,
			Message:            message,
		}},
	}, users, nil
}

// benchStatusWithoutTimes blanks the clock-derived fields of a status, the
// only ones seedReadyStatus cannot reproduce.
func benchStatusWithoutTimes(st v1beta1.MysqlDatabaseStatus) v1beta1.MysqlDatabaseStatus {
	out := *st.DeepCopy()
	if out.DatabaseCreatedTime != nil {
		out.DatabaseCreatedTime = &metav1.Time{}
	}
	if out.VerifiedTime != nil {
		out.VerifiedTime = &metav1.Time{}
	}
	for i := range out.Conditions {
		out.Conditions[i].LastTransitionTime = metav1.Time{}
	}
	return out
}

// TestTenantSweepSeedFidelity reconciles a mixed set of tenants to Ready
// through the real reconciler, then requires seedReadyStatus to produce
// the identical status (timestamps excluded) and SeedTenant to produce an
// identical fake MySQL (SemanticDigest). BENCH_FIDELITY_TENANTS overrides
// the default 20.
func TestTenantSweepSeedFidelity(t *testing.T) {
	n := 20
	if v := os.Getenv("BENCH_FIDELITY_TENANTS"); v != "" {
		var err error
		if n, err = strconv.Atoi(v); err != nil || n < 1 {
			t.Fatalf("BENCH_FIDELITY_TENANTS=%q", v)
		}
	}
	const ns = "fidelity"
	tenants := benchFixtures(n, 1)
	kinds := map[benchTenantKind]int{}
	for _, tn := range tenants {
		kinds[tn.Kind]++
	}
	if n >= 20 && (kinds[benchWithUser] == 0 || kinds[benchWithGrant] == 0) {
		t.Fatalf("fixture mix %v lacks a kind; the fidelity check would not cover it", kinds)
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cluster := fakemysql.NewCluster()
	applied := benchNewServer(cluster, "applied")
	cluster.Route(benchSiteAddr(ns, benchSiteA), applied)

	// A settled authority, so the reconciled tenants carry receipts and
	// the seeded ones must too.
	fg := benchGroup(ns)
	fg.Status.ActiveSite = benchSiteA
	fg.Status.TopologyGeneration = 1
	fg.Status.Sites = []v1beta1.SiteStatus{{Name: benchSiteA, State: v1beta1.SiteStateWritable, ServerUUID: applied.ServerUUID}}
	objs := []client.Object{fg, benchOperatorSecret(ns)}
	for _, tn := range tenants {
		cr := tn.CR(ns)
		cr.Generation = 1
		objs = append(objs, cr)
		for _, s := range tn.Secrets(ns) {
			objs = append(objs, s)
		}
	}
	c := withMysqlDatabaseIndexes(fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.MysqlDatabase{}, &v1beta1.MysqlFailoverGroup{})).
		WithObjects(objs...).
		Build()

	r := &MysqlDatabaseReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(1024), OpenDB: cluster.Dialer()}

	ctx := context.Background()
	for _, tn := range tenants {
		key := types.NamespacedName{Namespace: ns, Name: tn.Name}
		for attempt := 0; ; attempt++ {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatalf("reconcile %s: %v", tn.Name, err)
			}
			var got v1beta1.MysqlDatabase
			if err := c.Get(ctx, key, &got); err != nil {
				t.Fatal(err)
			}
			if got.Status.Phase == v1beta1.MysqlDatabasePhaseReady {
				break
			}
			if attempt == 3 {
				t.Fatalf("%s did not reach Ready: phase %q, %s", tn.Name, got.Status.Phase, got.Status.Message)
			}
		}
	}

	var storedFG v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, client.ObjectKeyFromObject(fg), &storedFG); err != nil {
		t.Fatal(err)
	}
	seeded := benchNewServer(cluster, "seeded")
	now := metav1.NewTime(time.Now())
	for _, tn := range tenants {
		var got v1beta1.MysqlDatabase
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: tn.Name}, &got); err != nil {
			t.Fatal(err)
		}
		secrets := map[string]*corev1.Secret{}
		for _, s := range tn.Secrets(ns) {
			var stored corev1.Secret
			if err := c.Get(ctx, client.ObjectKeyFromObject(s), &stored); err != nil {
				t.Fatal(err)
			}
			secrets[s.Name] = &stored
		}
		want, err := seedReadyStatus(&got, secrets[tn.OwnerSecret], secrets, &storedFG, now)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status.VerifiedEpoch == "" {
			t.Errorf("%s: the reconciled tenant has no receipt; the fidelity check would not cover it", tn.Name)
		}
		if gotNorm, wantNorm := benchStatusWithoutTimes(got.Status), benchStatusWithoutTimes(want); !reflect.DeepEqual(gotNorm, wantNorm) {
			t.Errorf("%s (%s): seeded status differs from the reconciled one\nreconciled: %+v\nseeded:     %+v", tn.Name, tn.Kind, gotNorm, wantNorm)
		}
		if err := applied.AssertTenant(tn.Desired()); err != nil {
			t.Errorf("%s: the reconciled tenant fails the contract oracle: %v", tn.Name, err)
		}
		if err := seeded.SeedTenant(tn.Desired()); err != nil {
			t.Fatal(err)
		}
	}
	if a, s := applied.SemanticDigest(), seeded.SemanticDigest(); a != s {
		t.Fatalf("seeded MySQL state differs from the reconciled one (digest %s vs %s)", s, a)
	}
}
