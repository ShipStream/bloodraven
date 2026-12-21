package component

import (
	"context"
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// Regression tests of the verified failover sweep's review fixes
// (reviews/validated-findings V1-V25), against the real reconciler and the
// two-site fake.

const sweepUserSecretName = "acme-rw"

// usersTenantObjects is verifyObjects with one users[] entry ('%' host).
func usersTenantObjects(mutate ...func(*v1beta1.MysqlDatabase)) []client.Object {
	userSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: sweepUserSecretName, Namespace: mdbNamespace},
		Data:       map[string][]byte{"username": []byte("acme_rw"), "password": []byte("rw-pw-1")},
	}
	withUsers := func(m *v1beta1.MysqlDatabase) {
		m.Spec.Users = []v1beta1.MysqlDatabaseUser{{SecretName: sweepUserSecretName,
			Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
	}
	return append(verifyObjects(append([]func(*v1beta1.MysqlDatabase){withUsers}, mutate...)...), userSecret)
}

// failSchemaDDL makes the apply's first statement (CREATE or ALTER
// DATABASE) fail with a connection error that did not apply it.
func failSchemaDDL(s *fakemysql.Server) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.StatementFault = func(stmt string) (bool, error) {
		if strings.HasPrefix(stmt, "CREATE DATABASE") || strings.HasPrefix(stmt, "ALTER DATABASE") {
			return false, mysqldriver.ErrInvalidConn
		}
		return false, nil
	}
}

// TestMysqlDatabaseInconclusiveReapplyWithdrawsAbsentAccount (V2): an
// inconclusive verification (here partial_revokes OFF on the new primary,
// which the snapshot reports without any per-tenant check) of a tenant
// whose users[] account the lossy primary lost. The preflight proves the
// account absent, so the write-ahead stamp is not skipped: when the apply
// then fails transiently before creating it, the failure withdraws the
// ledger record instead of leaving the status attributing an account that
// does not exist.
func TestMysqlDatabaseInconclusiveReapplyWithdrawsAbsentAccount(t *testing.T) {
	h := newMdbVerifyHarness(t, usersTenantObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.Mu.Lock()
	dc2.PartialRevokes = false
	dc2.Mu.Unlock()
	dc2.RemoveUser("acme_rw")
	failSchemaDDL(dc2)
	h.resetPatches()
	h.promote("dc2")
	h.reconcile()

	mdb := h.get()
	if got := h.patchPhases(); len(got) == 0 || got[0] != "Applying" {
		t.Fatalf("patches %v, want the write-ahead stamp (Applying) first", got)
	}
	c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady)
	if mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending || c == nil || c.Reason != v1beta1.ReasonPrimaryUnavailable {
		t.Fatalf("phase %s reason %+v, want Pending/PrimaryUnavailable", mdb.Status.Phase, c)
	}
	for _, u := range mdb.Status.AppliedUsers {
		if u.Username == "acme_rw" || u.PendingUsername == "acme_rw" {
			t.Fatalf("the ledger still attributes the absent account: %+v", mdb.Status.AppliedUsers)
		}
	}
	if dc2.HasUser("acme_rw") {
		t.Fatal("test premise broken: the failed apply created the account")
	}

	// The primary recovers: the next apply re-creates and records it.
	dc2.ClearFaults()
	h.reconcile()
	mdb = h.requireReady()
	if len(mdb.Status.AppliedUsers) != 1 || mdb.Status.AppliedUsers[0].Username != "acme_rw" || !dc2.HasUser("acme_rw") {
		t.Fatalf("not repaired: ledger %+v", mdb.Status.AppliedUsers)
	}
}

// TestMysqlDatabaseInconclusiveReapplyKeepsReadyWhenComplete (V2): the
// same inconclusive re-apply with every recorded account present keeps the
// write-ahead skip, so a transient failure is a wait with Ready kept.
func TestMysqlDatabaseInconclusiveReapplyKeepsReadyWhenComplete(t *testing.T) {
	h := newMdbVerifyHarness(t, usersTenantObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.Mu.Lock()
	dc2.PartialRevokes = false
	dc2.Mu.Unlock()
	failSchemaDDL(dc2)
	h.resetPatches()
	h.promote("dc2")
	if res := h.reconcile(); res.RequeueAfter == 0 {
		t.Fatal("a transient failure of an inconclusive re-apply scheduled no retry")
	}
	mdb := h.requireReady()
	if got := h.patchPhases(); len(got) != 0 {
		t.Fatalf("patches %v, want none (the stamp is presentation only)", got)
	}
	if len(mdb.Status.AppliedUsers) != 1 || mdb.Status.AppliedUsers[0].Username != "acme_rw" {
		t.Fatalf("ledger changed: %+v", mdb.Status.AppliedUsers)
	}
}

// blockSnapshot makes s's next snapshot read stop at its first query until
// the returned release is called; started is closed when it stops.
func blockSnapshot(s *fakemysql.Server) (started <-chan struct{}, release func()) {
	hit, gate := make(chan struct{}), make(chan struct{})
	var once sync.Once
	s.Mu.Lock()
	s.QueryFault = func(query string, _ []driver.NamedValue) error {
		if strings.HasPrefix(query, "SELECT @@server_uuid, @@GLOBAL.super_read_only") {
			once.Do(func() { close(hit); <-gate })
		}
		return nil
	}
	s.Mu.Unlock()
	return hit, func() { close(gate) }
}

// TestMysqlDatabaseVerifyRechecksGroupBeforeFullPath (V4): a drift verdict
// reached on a snapshot during which the group entered a fence (a planned
// failover's Fencing, an in-place restore) or the tenant's spec changed
// must not run the full path on the state read before the snapshot: no
// SQL statement, no status write, a requeue.
func TestMysqlDatabaseVerifyRechecksGroupBeforeFullPath(t *testing.T) {
	for _, tc := range []struct {
		name   string
		during func(h *mdbVerifyHarness)
		wait   bool // a verification wait rather than a plain requeue
	}{
		{"planned failover fence", func(h *mdbVerifyHarness) {
			fg := h.group()
			fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseFencing}
			h.writeGroup(fg)
		}, true},
		{"in-place restore", func(h *mdbVerifyHarness) {
			fg := h.group()
			fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{}
			if err := h.client.Update(context.Background(), fg); err != nil {
				h.t.Fatal(err)
			}
		}, true},
		{"spec change", func(h *mdbVerifyHarness) {
			h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
		}, false},
		// Round 2: the gates before the skip ran on the reads before the
		// snapshot; a terminating group or moved inputs restart them.
		{"group terminating", func(h *mdbVerifyHarness) {
			fg := h.group()
			fg.Finalizers = []string{"test.bloodraven/hold"}
			if err := h.client.Update(context.Background(), fg); err != nil {
				h.t.Fatal(err)
			}
			if err := h.client.Delete(context.Background(), h.group()); err != nil {
				h.t.Fatal(err)
			}
		}, false},
		{"reserved username moved", func(h *mdbVerifyHarness) {
			var op corev1.Secret
			if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: "mysql-operator"}, &op); err != nil {
				h.t.Fatal(err)
			}
			op.Data["username"] = []byte(mdbOwnerUser) // the operator credential now names the tenant's owner
			if err := h.client.Update(context.Background(), &op); err != nil {
				h.t.Fatal(err)
			}
		}, false},
		{"owner Secret rotated", func(h *mdbVerifyHarness) {
			var owner corev1.Secret
			if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: mdbOwnerSecretName}, &owner); err != nil {
				h.t.Fatal(err)
			}
			owner.Data["password"] = []byte("rotated-during-verification")
			if err := h.client.Update(context.Background(), &owner); err != nil {
				h.t.Fatal(err)
			}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newMdbVerifyHarness(t, verifyObjects()...)
			h.readyAndApplied()
			dc2 := h.servers["dc2"]
			dc2.SeedGrantRow(mdbDatabase, mdbOwnerUser, "%", "SELECT") // drift
			h.promote("dc2")
			started, release := blockSnapshot(dc2)
			h.resetPatches()
			before := dc2.StatementCount()

			type result struct {
				res ctrl.Result
				err error
			}
			done := make(chan result, 1)
			go func() {
				res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: mdbNamespace, Name: mdbName}})
				done <- result{res, err}
			}()
			<-started
			tc.during(h)
			release()
			out := <-done
			if out.err != nil {
				t.Fatal(out.err)
			}
			if n := dc2.StatementCount() - before; n != 0 {
				t.Fatalf("%d SQL statements after the group or tenant moved during verification", n)
			}
			if got := h.patchPhases(); len(got) != 0 {
				t.Fatalf("status patches %v, want none", got)
			}
			if !out.res.Requeue && out.res.RequeueAfter == 0 {
				t.Fatal("no requeue")
			}
			if tc.wait && out.res.RequeueAfter == 0 {
				t.Fatalf("result %+v, want a verification wait", out.res)
			}
		})
	}
}

// failNthQuery makes the nth execution (1-based) of exactly query fail
// with a connection error.
func failNthQuery(s *fakemysql.Server, query string, nth int) {
	var n atomic.Int32
	s.Mu.Lock()
	s.QueryFault = func(q string, _ []driver.NamedValue) error {
		if q == query && int(n.Add(1)) == nth {
			return mysqldriver.ErrInvalidConn
		}
		return nil
	}
	s.Mu.Unlock()
}

func unverifiedGauge() float64 {
	return testutil.ToFloat64(metrics.MysqlDatabaseUnverified.WithLabelValues(mdbNamespace, mdbGroupName))
}

// TestMysqlDatabaseUnadvancedReceiptRequeues (V6): a drift repair whose
// closing server_uuid read fails is stamped Ready without a receipt. It
// must requeue itself (nothing else wakes a Ready tenant) and stay in the
// sweep's unverified set; the next reconcile verifies it read-only and
// drains the sweep.
func TestMysqlDatabaseUnadvancedReceiptRequeues(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.SeedGrantRow(mdbDatabase, mdbOwnerUser, "%", "SELECT") // drift
	failNthQuery(dc2, "SELECT @@server_uuid", 2)               // the full path's closing read
	h.promote("dc2")

	res := h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.VerifiedEpoch != "" {
		t.Fatal("the receipt advanced without the closing server_uuid read")
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("result %+v, want a requeue", res)
	}
	if g := unverifiedGauge(); g != 1 {
		t.Fatalf("unverified gauge %v, want 1 until the tenant has a receipt", g)
	}

	// The retry runs at the delay it asked for, well inside the snapshot
	// TTL. The cached snapshot predates the repair, so the retry reads a
	// fresh one (round 2) instead of re-applying on old evidence: under a
	// password-reuse policy (password_history), the re-apply's
	// ALTER USER ... IDENTIFIED BY with the unchanged password would be
	// refused (ER 3638) and turn the repaired tenant Failed.
	dc2.ClearFaults()
	dc2.Mu.Lock()
	dc2.StatementFault = func(stmt string) (bool, error) {
		if strings.HasPrefix(stmt, "ALTER USER") {
			return false, &mysqldriver.MySQLError{Number: 3638, Message: "Cannot use these credentials for 'acme_app@%' because they contradict the password history policy"}
		}
		return false, nil
	}
	dc2.Mu.Unlock()
	h.clock.advance(res.RequeueAfter)
	base := dc2.Counters()
	h.reconcile()
	mdb = h.requireReady()
	if mdb.Status.VerifiedEpoch == "" || mdb.Status.ActiveSite != "dc2" {
		t.Fatal("the next reconcile did not verify")
	}
	if d := dc2.Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("the follow-up re-applied instead of verifying: %+v", d)
	}
	if g := unverifiedGauge(); g != 0 {
		t.Fatalf("unverified gauge %v after the receipt, want 0", g)
	}
}

// summarySink is a logr sink that records the key/values of every
// `tenant failover sweep complete` line.
type summarySink struct {
	mu   *sync.Mutex
	seen *[]map[string]any
	kv   []any
}

func (s summarySink) Init(logr.RuntimeInfo)        {}
func (s summarySink) Enabled(int) bool             { return true }
func (s summarySink) Error(error, string, ...any)  {}
func (s summarySink) WithName(string) logr.LogSink { return s }
func (s summarySink) WithValues(kv ...any) logr.LogSink {
	s.kv = append(slices.Clone(s.kv), kv...)
	return s
}
func (s summarySink) Info(_ int, msg string, kv ...any) {
	if msg != "tenant failover sweep complete" {
		return
	}
	m := map[string]any{}
	all := append(slices.Clone(s.kv), kv...)
	for i := 0; i+1 < len(all); i += 2 {
		m[fmt.Sprint(all[i])] = all[i+1]
	}
	s.mu.Lock()
	*s.seen = append(*s.seen, m)
	s.mu.Unlock()
}

type summaryLog struct {
	mu   sync.Mutex
	seen []map[string]any
}

func (l *summaryLog) ctx() context.Context {
	return logr.NewContext(context.Background(), logr.New(summarySink{mu: &l.mu, seen: &l.seen}))
}

func (l *summaryLog) summaries() []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}

func (h *mdbVerifyHarness) reconcileCtx(ctx context.Context, name string) ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: mdbNamespace, Name: name}})
	if err != nil {
		h.t.Fatalf("Reconcile(%s) error = %v", name, err)
	}
	return res
}

// threeTenantObjects is three owner-only tenants on the group.
func threeTenantObjects() ([]client.Object, []string) {
	names := []string{mdbName, mdbVerifySecondary, "tenant-gamma"}
	var objs []client.Object
	for i, name := range names {
		secret := mdbOwnerSecret()
		secret.Name = fmt.Sprintf("owner-%d", i)
		secret.Data = map[string][]byte{"username": []byte(fmt.Sprintf("owner_%d", i)), "password": []byte("pw")}
		objs = append(objs, secret, withUID(mdbCR(func(m *v1beta1.MysqlDatabase) {
			m.Name = name
			m.Spec.DatabaseName = fmt.Sprintf("db_%d", i)
			m.Spec.Owner.SecretName = secret.Name
			m.CreationTimestamp = metav1.NewTime(time.Unix(int64(1000+i), 0))
		})))
	}
	return append(objs, mdbGroup("dc1"), mdbOperatorSecret()), names
}

// TestMysqlDatabaseSweepCountsUnsettledWaits (V8): tenants waiting on an
// authority that never settles (the promoted site published ReadOnly) are
// unverified from their first wait, stay counted when the bound parks them
// PrimaryNotVerified, and drain to 0 with one summary once it settles.
func TestMysqlDatabaseSweepCountsUnsettledWaits(t *testing.T) {
	objs, names := threeTenantObjects()
	h := newMdbVerifyHarness(t, objs...)
	h.settle()
	for _, n := range names {
		h.reconcileName(n)
	}
	h.replicate("dc1", "dc2")
	h.promote("dc2")
	fg := h.group()
	fg.Status.Sites[1].State = v1beta1.SiteStateReadOnly
	h.writeGroup(fg)

	logs := &summaryLog{}
	for _, n := range names {
		h.reconcileCtx(logs.ctx(), n)
	}
	if g := unverifiedGauge(); g != 3 {
		t.Fatalf("gauge %v after the first waits, want 3", g)
	}
	h.clock.advance(6 * time.Minute)
	for _, n := range names {
		h.reconcileCtx(logs.ctx(), n)
		mdb := h.getName(n)
		if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); c == nil || c.Reason != v1beta1.ReasonPrimaryNotVerified {
			t.Fatalf("%s: %+v, want PrimaryNotVerified past the bound", n, c)
		}
	}
	if g := unverifiedGauge(); g != 3 {
		t.Fatalf("gauge %v with three tenants parked, want 3", g)
	}

	h.settle()
	for _, n := range names {
		h.reconcileCtx(logs.ctx(), n)
		if mdb := h.getName(n); mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
			t.Fatalf("%s: %s after the primary settled", n, mdb.Status.Phase)
		}
	}
	if g := unverifiedGauge(); g != 0 {
		t.Fatalf("gauge %v after the sweep, want 0", g)
	}
	sums := logs.summaries()
	if len(sums) != 1 || sums[0]["verified"] != 3 || sums[0]["notVerified"] != 3 {
		t.Fatalf("summaries %v, want one with verified=3 notVerified=3", sums)
	}
}

// TestMysqlDatabaseDeletedTenantLeavesSweep (V7): a tenant deleted
// (deletionPolicy Retain) after the sweep counted it no longer holds the
// unverified gauge up: the other tenant's verification drains it.
func TestMysqlDatabaseDeletedTenantLeavesSweep(t *testing.T) {
	objs, names := threeTenantObjects()
	h := newMdbVerifyHarness(t, objs...)
	h.settle()
	for _, n := range names {
		h.reconcileName(n)
	}
	h.replicate("dc1", "dc2")
	h.clock.advance(time.Second)
	h.promote("dc2")
	logs := &summaryLog{}
	h.reconcileCtx(logs.ctx(), names[0]) // reads the snapshot, seeds all three
	if g := unverifiedGauge(); g != 2 {
		t.Fatalf("gauge %v, want 2 after one of three verified", g)
	}
	for _, n := range names[1:2] {
		if err := h.client.Delete(context.Background(), h.getName(n)); err != nil {
			t.Fatal(err)
		}
		h.reconcileCtx(logs.ctx(), n) // the deletion branch (Retain)
	}
	h.reconcileCtx(logs.ctx(), names[2])
	if g := unverifiedGauge(); g != 0 {
		t.Fatalf("gauge %v after the remaining tenant verified, want 0", g)
	}
	if sums := logs.summaries(); len(sums) != 1 || sums[0]["verified"] != 2 {
		t.Fatalf("summaries %v, want one with verified=2", sums)
	}
}

// TestMysqlDatabaseDriftRepairSurvivesWeather (V15): a drift verdict whose
// first repair fails with a connection error, then succeeds: exactly one
// TenantRepairedAfterFailover Event, the sweep reports repaired=1, and the
// gauge drains.
func TestMysqlDatabaseDriftRepairSurvivesWeather(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.SeedGrantRow(mdbDatabase, mdbOwnerUser, "%", "SELECT") // drift
	failSchemaDDL(dc2)
	h.promote("dc2")
	logs := &summaryLog{}
	h.reconcileCtx(logs.ctx(), mdbName)
	mdb := h.get()
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending || c == nil || c.Reason != v1beta1.ReasonPrimaryUnavailable {
		t.Fatalf("phase %s %+v, want Pending/PrimaryUnavailable after the failed repair", mdb.Status.Phase, c)
	}
	if g := unverifiedGauge(); g != 1 {
		t.Fatalf("gauge %v, want 1: the drift is not repaired yet", g)
	}
	dc2.ClearFaults()
	h.reconcileCtx(logs.ctx(), mdbName)
	h.requireReady()
	if err := dc2.AssertTenant(ownerTenant()); err != nil {
		t.Fatal(err)
	}
	n := 0
	for {
		select {
		case e := <-h.rec.Events:
			if strings.Contains(e, " "+v1beta1.EventTenantRepairedAfterFailover+" ") {
				n++
			}
			continue
		default:
		}
		break
	}
	if n != 1 {
		t.Fatalf("%d TenantRepairedAfterFailover events, want 1", n)
	}
	if g := unverifiedGauge(); g != 0 {
		t.Fatalf("gauge %v, want 0", g)
	}
	if sums := logs.summaries(); len(sums) != 1 || sums[0]["repaired"] != 1 {
		t.Fatalf("summaries %v, want one with repaired=1", sums)
	}
}

// The users[]-and-grants[] tenant of the V11 tests: an owner on two hosts
// (one spelled in mixed case), a users[] entry with limits on two hosts, a
// grants[] entry for a shared principal.
const (
	richOwnerHost = "FE80::1" // an IPv6 literal, in upper case
	richGrantee   = "maester"
)

func richTenantObjects() []client.Object {
	userSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: sweepUserSecretName, Namespace: mdbNamespace},
		Data:       map[string][]byte{"username": []byte("acme_rw"), "password": []byte(`rw'p\w`)},
	}
	return append(verifyObjects(func(m *v1beta1.MysqlDatabase) {
		m.Spec.Owner.Hosts = []string{"%", richOwnerHost}
		m.Spec.Users = []v1beta1.MysqlDatabaseUser{{SecretName: sweepUserSecretName,
			Hosts:          []string{"%", "10.0.0.%"},
			Privileges:     []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert},
			ResourceLimits: &v1beta1.MysqlUserResourceLimits{MaxUserConnections: 3, MaxQueriesPerHour: 100}}}
		m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: richGrantee, Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
	}), userSecret)
}

func richTenant() fakemysql.Tenant {
	t := ownerTenant()
	// The model stores hosts as MySQL compares them, case-folded.
	t.Owner.Hosts = []string{"%", strings.ToLower(richOwnerHost)}
	t.Users = []fakemysql.Principal{{Username: "acme_rw", Password: `rw'p\w`, Hosts: []string{"%", "10.0.0.%"},
		Privileges: []string{"SELECT", "INSERT"}, Limits: &fakemysql.Limits{MaxUserConnections: 3, MaxQueriesPerHour: 100}}}
	t.Grants = []fakemysql.Grant{{Username: richGrantee, Privileges: []string{"SELECT"}}}
	return t
}

// newRichHarness brings the rich tenant to Ready with a receipt on dc1 and
// replicates it to dc2.
func newRichHarness(t *testing.T) *mdbVerifyHarness {
	t.Helper()
	h := newMdbVerifyHarness(t, richTenantObjects()...)
	for _, s := range h.servers {
		s.AddUser(richGrantee, "m") // a shared principal, created out of band on every site
	}
	h.readyAndApplied()
	if err := h.servers["dc2"].AssertTenant(richTenant()); err != nil {
		t.Fatalf("test premise broken: %v", err)
	}
	return h
}

func verificationsCount(result string) float64 {
	return testutil.ToFloat64(metrics.MysqlDatabaseVerificationsTotal.WithLabelValues(mdbNamespace, mdbGroupName, result))
}

// TestMysqlDatabaseVerifiesUsersAndGrants (V11): a tenant with users[] and
// grants[] goes through the real Ready stamp and is verified after a
// lossless failover: verified (not inconclusive), no SQL write, one patch.
func TestMysqlDatabaseVerifiesUsersAndGrants(t *testing.T) {
	h := newRichHarness(t)
	dc2 := h.servers["dc2"]
	base := dc2.Counters()
	verified, inconclusive := verificationsCount("verified"), verificationsCount("inconclusive")
	h.resetPatches()
	h.promote("dc2")
	h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.ActiveSite != "dc2" || mdb.Status.VerifiedEpoch == "" {
		t.Fatalf("not verified on dc2: %q %q", mdb.Status.ActiveSite, mdb.Status.VerifiedEpoch)
	}
	if got := verificationsCount("verified") - verified; got != 1 {
		t.Fatalf("verified +%v (inconclusive +%v), want +1", got, verificationsCount("inconclusive")-inconclusive)
	}
	if d := dc2.Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("verification wrote: %+v", d)
	}
	if got := h.patchPhases(); !slices.Equal(got, []string{"Ready"}) {
		t.Fatalf("patches %v, want one Ready patch", got)
	}
}

// TestMysqlDatabaseVerifyCatalogue (V11): one fault per post-condition the
// verifier checks, applied on the new primary of the rich tenant. Each is
// found (drift: Applying then Ready and repaired; inconclusive: Ready kept
// through the re-apply; a missing grants[] principal: Failed, the apply
// never creates one) and the repair restores the declared state.
func TestMysqlDatabaseVerifyCatalogue(t *testing.T) {
	type outcome int
	const (
		drift outcome = iota
		inconclusive
		failed
	)
	cases := []struct {
		name  string
		fault func(h *mdbVerifyHarness, s *fakemysql.Server)
		want  outcome
	}{
		{"schema missing", func(_ *mdbVerifyHarness, s *fakemysql.Server) { s.DropDatabase(mdbDatabase) }, drift},
		{"character set", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.AddDatabase(mdbDatabase, "latin1", "latin1_swedish_ci")
		}, drift},
		{"collation", func(_ *mdbVerifyHarness, s *fakemysql.Server) { s.AddDatabase(mdbDatabase, "utf8mb4", "utf8mb4_bin") }, drift},
		{"owner account missing on one host", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.RemoveAccount(mdbOwnerUser, richOwnerHost)
		}, drift},
		{"users[] account missing on one host", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.RemoveAccount("acme_rw", "10.0.0.%")
		}, drift},
		{"password", func(t *mdbVerifyHarness, s *fakemysql.Server) {
			if err := s.SetPasswordWithoutStatement(mdbOwnerUser, "%", "changed-by-hand"); err != nil {
				t.t.Fatal(err)
			}
		}, drift},
		{"expired", func(t *mdbVerifyHarness, s *fakemysql.Server) {
			if err := s.ExpirePassword("acme_rw", "%"); err != nil {
				t.t.Fatal(err)
			}
		}, drift},
		{"password past its lifetime", func(h *mdbVerifyHarness, s *fakemysql.Server) {
			s.Mu.Lock()
			s.DefaultPasswordLifetime = 1
			s.Mu.Unlock()
			if err := s.SetPasswordLastChanged(mdbOwnerUser, richOwnerHost, h.clock.now().Add(-48*time.Hour)); err != nil {
				h.t.Fatal(err)
			}
		}, drift},
		{"limits", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.Mu.Lock()
			s.ResourceLimits[fakemysql.AccountKey("acme_rw", "%")] = "1/1"
			s.Mu.Unlock()
		}, drift},
		{"missing privilege", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.SeedGrantRow(mdbDatabase, "acme_rw", "10.0.0.%", "SELECT")
		}, drift},
		{"surplus privilege", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.SeedGrantRow(mdbDatabase, richGrantee, "%", "SELECT", "DELETE")
		}, drift},
		{"legacy escaped restriction", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.Mu.Lock()
			s.GlobalPrivileges[fakemysql.AccountKey("acme_rw", "%")] = []string{"SELECT", "UPDATE"}
			s.Restrictions[`acme\_wms`] = map[string][]string{fakemysql.AccountKey("acme_rw", "%"): {"UPDATE"}}
			s.Mu.Unlock()
		}, drift},
		{"partial_revokes off", func(_ *mdbVerifyHarness, s *fakemysql.Server) {
			s.Mu.Lock()
			s.PartialRevokes = false
			s.Mu.Unlock()
		}, inconclusive},
		{"grants[] principal missing", func(_ *mdbVerifyHarness, s *fakemysql.Server) { s.RemoveUser(richGrantee) }, failed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newRichHarness(t)
			dc2 := h.servers["dc2"]
			tc.fault(h, dc2)
			h.resetPatches()
			h.promote("dc2")
			h.reconcile()
			mdb := h.get()
			patches := h.patchPhases()
			switch tc.want {
			case failed:
				c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady)
				if mdb.Status.Phase != v1beta1.MysqlDatabasePhaseFailed || c == nil || c.Reason != v1beta1.ReasonGrantUserMissing {
					t.Fatalf("phase %s %+v, want Failed/GrantUserMissing", mdb.Status.Phase, c)
				}
				return
			case drift:
				if !slices.Contains(patches, "Applying") || !h.sawEvent(v1beta1.EventTenantRepairedAfterFailover) {
					t.Fatalf("patches %v: a drift repair must be honest (Applying) and announced", patches)
				}
			case inconclusive:
				if slices.Contains(patches, "Applying") || slices.Contains(patches, "Pending") {
					t.Fatalf("patches %v: an inconclusive re-apply must keep Ready", patches)
				}
			}
			if mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady || mdb.Status.ActiveSite != "dc2" || mdb.Status.VerifiedEpoch == "" {
				t.Fatalf("phase %s site %q epoch %q, want Ready with a receipt on dc2", mdb.Status.Phase, mdb.Status.ActiveSite, mdb.Status.VerifiedEpoch)
			}
			if err := dc2.AssertTenant(richTenant()); err != nil {
				t.Fatalf("not repaired: %v", err)
			}
		})
	}
}

// TestMysqlDatabaseReadyTransitions pins the Ready state table (plan 4.9,
// with the V1 planned write pause and the V6 unbound stamp): for each
// situation, the phase and reason the tenant ends in, the status patches
// written, and whether any SQL write ran.
func TestMysqlDatabaseReadyTransitions(t *testing.T) {
	type row struct {
		name    string
		prepare func(h *mdbVerifyHarness) // after readyAndApplied, before measuring
		act     func(h *mdbVerifyHarness) ctrl.Result
		phase   v1beta1.MysqlDatabasePhase
		reason  string
		patches []string
		writes  bool
		// receipt: status.verifiedEpoch names the group's current epoch
		// (a non-Ready phase keeps the receipt of the last apply; the
		// phase is what says the tenant is not Ready).
		receipt bool
		requeue bool
	}
	once := func(h *mdbVerifyHarness) ctrl.Result { return h.reconcile() }
	ready, pending, failed := v1beta1.MysqlDatabasePhaseReady, v1beta1.MysqlDatabasePhasePending, v1beta1.MysqlDatabasePhaseFailed
	rows := []row{
		{name: "receipt current", act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, receipt: true},
		{name: "stale receipt verified", prepare: func(h *mdbVerifyHarness) { h.promote("dc2") }, act: once,
			phase: ready, reason: v1beta1.ReasonDatabaseReconciled, patches: []string{"Ready"}, receipt: true},
		{name: "wait within the bound", prepare: func(h *mdbVerifyHarness) {
			h.servers["dc2"].SetSuperReadOnly(true)
			h.promote("dc2")
		}, act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, requeue: true},
		{name: "past the bound", prepare: func(h *mdbVerifyHarness) {
			h.servers["dc2"].SetSuperReadOnly(true)
			h.promote("dc2")
			h.reconcile()
			h.clock.advance(6 * time.Minute)
		}, act: once, phase: pending, reason: v1beta1.ReasonPrimaryNotVerified, patches: []string{"Pending"}, requeue: true},
		{name: "planned write pause", prepare: func(h *mdbVerifyHarness) {
			h.pauseWrites("dc1", "maintenance handoff of dc1 to dc2", nil)
		}, act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, requeue: true},
		{name: "inconclusive", prepare: func(h *mdbVerifyHarness) {
			if err := h.servers["dc2"].SetPlugin(mdbOwnerUser, "%", "sha256_password"); err != nil {
				h.t.Fatal(err)
			}
			h.promote("dc2")
		}, act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, patches: []string{"Ready"}, writes: true, receipt: true},
		{name: "drift", prepare: func(h *mdbVerifyHarness) {
			h.servers["dc2"].SeedGrantRow(mdbDatabase, mdbOwnerUser, "%", "SELECT")
			h.promote("dc2")
		}, act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, patches: []string{"Applying", "Ready"}, writes: true, receipt: true},
		{name: "spec change", prepare: func(h *mdbVerifyHarness) {
			h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
		}, act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, patches: []string{"Applying", "Ready"}, writes: true, receipt: true},
		{name: "planned fence with work", prepare: func(h *mdbVerifyHarness) {
			fg := h.group()
			fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseDraining}
			h.writeGroup(fg)
			h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
		}, act: once, phase: pending, reason: v1beta1.ReasonPlannedFailoverInProgress, patches: []string{"Pending"}, receipt: true, requeue: true},
		{name: "restore fence", prepare: func(h *mdbVerifyHarness) {
			fg := h.group()
			fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{}
			if err := h.client.Update(context.Background(), fg); err != nil {
				h.t.Fatal(err)
			}
		}, act: once, phase: pending, reason: v1beta1.ReasonRestoreInProgress, patches: []string{"Pending"}, receipt: true, requeue: true},
		{name: "no active site (outage)", prepare: func(h *mdbVerifyHarness) {
			fg := h.group()
			fg.Status.ActiveSite = ""
			h.writeGroup(fg)
		}, act: once, phase: pending, reason: v1beta1.ReasonNoActiveSite, patches: []string{"Pending"}, requeue: true},
		{name: "grants[] principal missing", prepare: func(h *mdbVerifyHarness) {
			h.update(func(m *v1beta1.MysqlDatabase) {
				m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "nobody", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}}
			})
		}, act: once, phase: failed, reason: v1beta1.ReasonGrantUserMissing, patches: []string{"Applying", "Failed"}, writes: true, receipt: true, requeue: true},
		{name: "transient error during a drift repair", prepare: func(h *mdbVerifyHarness) {
			h.servers["dc2"].SeedGrantRow(mdbDatabase, mdbOwnerUser, "%", "SELECT")
			failSchemaDDL(h.servers["dc2"])
			h.promote("dc2")
		}, act: once, phase: pending, reason: v1beta1.ReasonPrimaryUnavailable, patches: []string{"Applying", "Pending"}, writes: true, requeue: true},
		{name: "apply not bound to the authority", prepare: func(h *mdbVerifyHarness) {
			h.servers["dc2"].SeedGrantRow(mdbDatabase, mdbOwnerUser, "%", "SELECT")
			failNthQuery(h.servers["dc2"], "SELECT @@server_uuid", 2)
			h.promote("dc2")
		}, act: once, phase: ready, reason: v1beta1.ReasonDatabaseReconciled, patches: []string{"Applying", "Ready"}, writes: true, requeue: true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			h := newMdbVerifyHarness(t, verifyObjects()...)
			h.readyAndApplied()
			if r.prepare != nil {
				r.prepare(h)
			}
			h.resetPatches()
			base1, base2 := h.servers["dc1"].Counters(), h.servers["dc2"].Counters()
			res := r.act(h)
			mdb := h.get()
			c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady)
			if mdb.Status.Phase != r.phase || c == nil || c.Reason != r.reason {
				t.Fatalf("phase %s reason %+v, want %s/%s", mdb.Status.Phase, c, r.phase, r.reason)
			}
			if got := h.patchPhases(); !slices.Equal(got, r.patches) {
				t.Fatalf("status patches %v, want %v", got, r.patches)
			}
			writes := h.servers["dc1"].Counters().Sub(base1).ExecAttempts + h.servers["dc2"].Counters().Sub(base2).ExecAttempts
			if (writes > 0) != r.writes {
				t.Fatalf("%d SQL writes, want writes=%v", writes, r.writes)
			}
			epoch := controller.TenantEpochForTest(h.group(), h.clock.now())
			if got := mdb.Status.VerifiedEpoch != "" && mdb.Status.VerifiedEpoch == epoch; got != r.receipt {
				t.Fatalf("receipt for the current epoch = %v (%q vs %q), want %v", got, mdb.Status.VerifiedEpoch, epoch, r.receipt)
			}
			if got := res.RequeueAfter > 0 || res.Requeue; got != r.requeue {
				t.Fatalf("result %+v, want requeue=%v", res, r.requeue)
			}
		})
	}
}

// TestMysqlDatabasePartialRevokesEnablerPerEpoch (V22): while the tenant
// whose snapshot saw partial_revokes=0 is still enabling it (its SET
// GLOBAL is slow, here longer than the error TTL), another tenant's later
// flight waits instead of taking
// the full path too: exactly one full path, one SET GLOBAL.
func TestMysqlDatabasePartialRevokesEnablerPerEpoch(t *testing.T) {
	objs, names := threeTenantObjects()
	h := newMdbVerifyHarness(t, objs...)
	h.settle()
	for _, n := range names[:2] {
		h.reconcileName(n)
	}
	h.replicate("dc1", "dc2")
	h.clock.advance(time.Second)
	dc2 := h.servers["dc2"]
	dc2.Mu.Lock()
	dc2.PartialRevokes = false
	dc2.Mu.Unlock()
	entered, gate := make(chan struct{}), make(chan struct{})
	var sets atomic.Int32
	dc2.Mu.Lock()
	dc2.StatementFault = func(stmt string) (bool, error) {
		if strings.HasPrefix(stmt, "SET GLOBAL partial_revokes") && sets.Add(1) == 1 {
			close(entered)
			<-gate
		}
		return false, nil
	}
	dc2.Mu.Unlock()
	h.promote("dc2")

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: mdbNamespace, Name: names[0]}}); err != nil {
			t.Error(err)
		}
	}()
	<-entered
	// Well past the 2 s error TTL: the hold lasts as long as the enabler's
	// reconcile, not a fixed window (round 2).
	h.clock.advance(10 * time.Second)
	before := dc2.StatementCount()
	res := h.reconcileName(names[1])
	if res.RequeueAfter == 0 {
		t.Fatalf("result %+v: the second tenant must wait for the enabler", res)
	}
	if n := dc2.StatementCount() - before; n != 0 {
		t.Fatalf("the second tenant ran %d statements while the first enabled partial_revokes", n)
	}
	close(gate)
	<-done
	if n := sets.Load(); n != 1 {
		t.Fatalf("%d SET GLOBAL partial_revokes, want 1", n)
	}
	// Once enabled, the waiting tenant verifies read-only.
	base := dc2.Counters()
	h.reconcileName(names[1])
	if mdb := h.getName(names[1]); mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady || mdb.Status.ActiveSite != "dc2" {
		t.Fatalf("%s: %s on %q", names[1], mdb.Status.Phase, mdb.Status.ActiveSite)
	}
	if d := dc2.Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("the second tenant re-applied: %+v", d)
	}
}

// TestMysqlDatabaseSecondPauseStartsItsOwnBound (round 2, Opus N1): the
// first sight of one planned write pause does not carry into the next.
// After a pause in which the tenant waited, and an exit it verified without
// waiting, a second pause minutes later keeps the tenant Ready.
func TestMysqlDatabaseSecondPauseStartsItsOwnBound(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.pauseWrites("dc1", "maintenance handoff of dc1 to dc2", nil)
	h.reconcile() // waits: the pause's first sight is recorded
	h.clock.advance(30 * time.Second)
	h.servers["dc1"].SetSuperReadOnly(false)
	h.resumeWrites("dc2", nil)
	h.reconcile() // verified at once, no wait
	if mdb := h.requireReady(); mdb.Status.ActiveSite != "dc2" {
		t.Fatal("not verified after the first pause")
	}
	h.replicate("dc2", "dc1")

	h.clock.advance(10 * time.Minute)
	h.pauseWrites("dc2", "maintenance handoff of dc2 to dc1", nil)
	h.reconcile()
	mdb := h.get()
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady {
		t.Fatalf("phase %s %+v: the second pause inherited the first one's bound", mdb.Status.Phase, c)
	}
}

// TestMysqlDatabaseFullPathContradictionEvictsSnapshot (round 4, M1): a
// snapshot of the new primary is cached; a tenant's full path then finds
// that primary contradicting it (another server_uuid, group status not yet
// updated; or partial_revokes OFF and SET GLOBAL refused). Another tenant
// with a stale receipt must not be certified from the cached snapshot.
func TestMysqlDatabaseFullPathContradictionEvictsSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name       string
		heldWait   bool // the other tenant waits without reading
		contradict func(s *fakemysql.Server)
	}{
		{"another server answers", true, func(s *fakemysql.Server) {
			s.Mu.Lock()
			s.ServerUUID = "99999999-0000-0000-0000-000000000000"
			s.Mu.Unlock()
		}},
		{"partial_revokes cannot be enabled", false, func(s *fakemysql.Server) {
			s.Mu.Lock()
			s.PartialRevokes = false
			s.StatementFault = func(stmt string) (bool, error) {
				if strings.HasPrefix(stmt, "SET GLOBAL partial_revokes") {
					return false, &mysqldriver.MySQLError{Number: 1227, Message: "Access denied; you need (at least one of) the SYSTEM_VARIABLES_ADMIN privilege(s)"}
				}
				return false, nil
			}
			s.Mu.Unlock()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objs, names := threeTenantObjects()
			h := newMdbVerifyHarness(t, objs...)
			h.settle()
			for _, n := range names {
				h.reconcileName(n)
			}
			h.replicate("dc1", "dc2")
			h.clock.advance(time.Second)
			h.promote("dc2")
			epoch := controller.TenantEpochForTest(h.group(), h.clock.now())
			h.reconcileName(names[1]) // verified: the snapshot is cached
			if h.getName(names[1]).Status.VerifiedEpoch != epoch {
				t.Fatal("test premise broken: no verified tenant")
			}
			tc.contradict(h.servers["dc2"])
			h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" }) // names[0]: full path
			h.clock.advance(time.Second)
			h.reconcileName(names[0])
			if mdb := h.getName(names[0]); mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending {
				t.Fatalf("test premise broken: the full path ended %s", mdb.Status.Phase)
			}
			base := h.servers["dc2"].Counters()
			res := h.reconcileName(names[2])
			if mdb := h.getName(names[2]); mdb.Status.VerifiedEpoch == epoch {
				t.Fatal("a tenant was certified from a snapshot the primary had contradicted")
			}
			if tc.heldWait {
				if d := h.servers["dc2"].Counters().Sub(base); d.Dials != 0 || res.RequeueAfter == 0 {
					t.Fatalf("dc2 %+v result %+v: the other tenant must wait on the held mismatch without reading", d, res)
				}
			}
		})
	}
}
