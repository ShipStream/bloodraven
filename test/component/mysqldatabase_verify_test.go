package component

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// The verified failover sweep (#390) end to end: the real reconciler
// against two fake servers, one per site, routed by the sites' internal
// Service addresses, with replication and lossy promotions modelled by
// fakemysql.Cluster.

const mdbVerifySecondary = "tenant-beta"

// mdbVerifyHarness is the two-site harness. h.server is dc1's server, so
// the single-server helpers keep working against the first primary.
type mdbVerifyHarness struct {
	*mdbHarness
	cluster *fakemysql.Cluster
	servers map[string]*fakemysql.Server
	clock   *verifyClock

	mu sync.Mutex
	// patches records the phase of every MysqlDatabase status patch.
	patches []string
	seq     int64
}

type verifyClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *verifyClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *verifyClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func siteAddr(site string) string {
	return fmt.Sprintf("mysql-%s-%s-internal.%s.svc.cluster.local:3306", mdbGroupName, site, mdbNamespace)
}

func newMdbVerifyHarness(t *testing.T, objs ...client.Object) *mdbVerifyHarness {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h := &mdbVerifyHarness{
		cluster: fakemysql.NewCluster(),
		servers: map[string]*fakemysql.Server{},
		clock:   &verifyClock{t: time.Now().UTC().Truncate(time.Second)},
	}
	for _, site := range []string{"dc1", "dc2"} {
		s := h.cluster.AddServer(site)
		s.AddUser("operator", "op-pw")
		// partial_revokes is the group's configuration on every site.
		s.PartialRevokes = true
		s.HashRounds = 5000
		s.Now = h.clock.now
		h.cluster.Route(siteAddr(site), s)
		h.servers[site] = s
	}

	builder := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1beta1.MysqlDatabase{}, &v1beta1.MysqlFailoverGroup{})
	if err := controller.RegisterMysqlDatabaseIndexes(context.Background(), fakeBuilderIndexer{builder}); err != nil {
		t.Fatal(err)
	}
	c := builder.WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if mdb, ok := obj.(*v1beta1.MysqlDatabase); ok && sub == "status" {
				h.mu.Lock()
				h.patches = append(h.patches, string(mdb.Status.Phase))
				h.mu.Unlock()
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	}).Build()
	rec := record.NewFakeRecorder(200)
	h.mdbHarness = &mdbHarness{
		t: t, client: c, rec: rec,
		server: &fakeSQLServer{Server: h.servers["dc1"]},
		r: &controller.MysqlDatabaseReconciler{
			Client: c, Scheme: scheme, Recorder: rec,
			OpenDB: h.cluster.Dialer(), Now: h.clock.now,
		},
	}
	return h
}

// restart replaces the reconciler with a new one (a new operator process
// or leader): no snapshots, no first-seen times, no wait counters.
func (h *mdbVerifyHarness) restart() {
	h.r = &controller.MysqlDatabaseReconciler{
		Client: h.r.Client, Scheme: h.r.Scheme, Recorder: h.r.Recorder,
		OpenDB: h.cluster.Dialer(), Now: h.clock.now,
	}
}

func (h *mdbVerifyHarness) group() *v1beta1.MysqlFailoverGroup {
	h.t.Helper()
	var fg v1beta1.MysqlFailoverGroup
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: mdbGroupName}, &fg); err != nil {
		h.t.Fatal(err)
	}
	return &fg
}

func (h *mdbVerifyHarness) writeGroup(fg *v1beta1.MysqlFailoverGroup) {
	h.t.Helper()
	if err := h.client.Status().Update(context.Background(), fg); err != nil {
		h.t.Fatal(err)
	}
}

// settle publishes the group's current state as the operator's poll would:
// every site's server_uuid, the active site Writable.
func (h *mdbVerifyHarness) settle() {
	h.t.Helper()
	fg := h.group()
	h.setSites(fg)
	h.writeGroup(fg)
}

func (h *mdbVerifyHarness) setSites(fg *v1beta1.MysqlFailoverGroup) {
	fg.Status.Sites = nil
	for _, site := range []string{"dc1", "dc2"} {
		state := v1beta1.SiteStateReadOnly
		if site == fg.Status.ActiveSite {
			state = v1beta1.SiteStateWritable
		}
		h.servers[site].Mu.Lock()
		uuid := h.servers[site].ServerUUID
		h.servers[site].Mu.Unlock()
		fg.Status.Sites = append(fg.Status.Sites, v1beta1.SiteStatus{Name: site, State: state, ServerUUID: uuid})
	}
}

// promote publishes site as the new primary: the active site, the next
// topology generation and failover record, the sites' identities.
func (h *mdbVerifyHarness) promote(site string) {
	h.t.Helper()
	// A promotion takes time: everything before it happened earlier.
	h.clock.advance(time.Second)
	fg := h.group()
	h.seq++
	fg.Status.ActiveSite = site
	fg.Status.TopologyGeneration++
	at := metav1.NewTime(h.clock.now())
	fg.Status.SetLastFailover(&at, site, "")
	fg.Status.SetLastFailoverSequence(fg.Status.LastFailoverSequence() + 1)
	h.setSites(fg)
	h.writeGroup(fg)
}

func (h *mdbVerifyHarness) replicate(from, to string) {
	h.t.Helper()
	if err := h.cluster.Replicate(from, to, -1); err != nil {
		h.t.Fatal(err)
	}
}

func (h *mdbVerifyHarness) reconcileName(name string) ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: mdbNamespace, Name: name}})
	if err != nil {
		h.t.Fatalf("Reconcile(%s) error = %v", name, err)
	}
	return res
}

func (h *mdbVerifyHarness) getName(name string) *v1beta1.MysqlDatabase {
	h.t.Helper()
	var out v1beta1.MysqlDatabase
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: name}, &out); err != nil {
		h.t.Fatal(err)
	}
	return &out
}

func (h *mdbVerifyHarness) patchPhases() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.patches)
}

func (h *mdbVerifyHarness) resetPatches() {
	h.mu.Lock()
	h.patches = nil
	h.mu.Unlock()
}

func (h *mdbVerifyHarness) epoch() string { return h.get().Status.VerifiedEpoch }

// readyAndApplied brings the tenant to Ready on dc1 with a receipt and
// replicates everything to dc2.
func (h *mdbVerifyHarness) readyAndApplied() *v1beta1.MysqlDatabase {
	h.t.Helper()
	h.settle()
	h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.VerifiedEpoch == "" {
		h.t.Fatalf("an apply on a settled authority stamped no receipt")
	}
	h.replicate("dc1", "dc2")
	h.clock.advance(time.Second)
	return mdb
}

func ownerTenant() fakemysql.Tenant {
	return fakemysql.Tenant{
		Database: mdbDatabase, CharacterSet: "utf8mb4", Collation: "utf8mb4_unicode_ci",
		Owner: fakemysql.Principal{Username: mdbOwnerUser, Password: mdbOwnerPass, Privileges: []string{"ALL PRIVILEGES"}},
	}
}

func verifyObjects(mutate ...func(*v1beta1.MysqlDatabase)) []client.Object {
	return []client.Object{withUID(mdbCR(mutate...)), mdbGroup("dc1"), mdbOperatorSecret(), mdbOwnerSecret()}
}

// withUID gives a CR the UID the API server would: the fake client
// assigns none, and verification keys tenants by UID.
func withUID(m *v1beta1.MysqlDatabase) *v1beta1.MysqlDatabase {
	m.UID = types.UID("uid-" + m.Name)
	return m
}

// TestMysqlDatabaseVerifiesAfterFailover: after a lossless failover the
// tenant is verified on the new primary with one snapshot read, zero SQL
// writes and one status patch, and stays Ready throughout. A second
// reconcile is current: no dial at all.
func TestMysqlDatabaseVerifiesAfterFailover(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	before := h.readyAndApplied()
	dc2 := h.servers["dc2"]
	base := dc2.Counters()
	h.resetPatches()

	h.promote("dc2")
	h.reconcile()

	mdb := h.requireReady()
	if mdb.Status.ActiveSite != "dc2" || mdb.Status.VerifiedEpoch == "" || mdb.Status.VerifiedEpoch == before.Status.VerifiedEpoch {
		t.Fatalf("receipt not advanced to dc2: site %q epoch %q (was %q)", mdb.Status.ActiveSite, mdb.Status.VerifiedEpoch, before.Status.VerifiedEpoch)
	}
	if !strings.Contains(mdb.Status.Message, "verified on site dc2") {
		t.Fatalf("message %q", mdb.Status.Message)
	}
	d := dc2.Counters().Sub(base)
	if d.ExecAttempts != 0 || d.Mutations != 0 {
		t.Fatalf("verification wrote to the new primary: %+v", d)
	}
	if d.Dials != 1 {
		t.Fatalf("dials = %d, want one snapshot session", d.Dials)
	}
	if got := h.patchPhases(); !slices.Equal(got, []string{"Ready"}) {
		t.Fatalf("status patches %v, want exactly one Ready patch", got)
	}
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); c == nil || !c.LastTransitionTime.Equal(&meta.FindStatusCondition(before.Status.Conditions, v1beta1.ConditionReady).LastTransitionTime) {
		t.Fatal("the Ready condition's transition time moved on a verification")
	}
	if err := dc2.AssertTenant(ownerTenant()); err != nil {
		t.Fatal(err)
	}

	base = dc2.Counters()
	h.reconcile()
	if d := dc2.Counters().Sub(base); d.Dials != 0 || d.Queries != 0 {
		t.Fatalf("a current tenant touched MySQL: %+v", d)
	}
}

// TestMysqlDatabaseRepairsLossyFailover: the new primary lost the
// tenant's last password rotation; the verifier finds the stale password,
// the full path repairs it, and the repair is announced.
func TestMysqlDatabaseRepairsLossyFailover(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc1 := h.servers["dc1"]

	logBefore := dc1.LogLen()
	h.setOwnerPassword("owner-pw-2")
	h.reconcile()
	h.requireReady()
	lost := dc1.LogLen() - logBefore
	if lost == 0 {
		t.Fatal("test premise broken: the rotation wrote nothing")
	}
	if _, err := h.cluster.Promote("dc1", "dc2", lost); err != nil {
		t.Fatal(err)
	}
	if pw, _ := h.servers["dc2"].PasswordOf(mdbOwnerUser, "%"); pw != mdbOwnerPass {
		t.Fatalf("test premise broken: dc2 has password %q", pw)
	}
	h.promote("dc2")
	h.reconcile()

	mdb := h.requireReady()
	if pw, _ := h.servers["dc2"].PasswordOf(mdbOwnerUser, "%"); pw != "owner-pw-2" {
		t.Fatalf("lossy failover not repaired: dc2 password %q", pw)
	}
	if mdb.Status.ActiveSite != "dc2" || mdb.Status.VerifiedEpoch == "" {
		t.Fatalf("receipt after repair: %q %q", mdb.Status.ActiveSite, mdb.Status.VerifiedEpoch)
	}
	if !h.sawEvent(v1beta1.EventTenantRepairedAfterFailover) {
		t.Fatal("no TenantRepairedAfterFailover event")
	}
	if got := h.patchPhases(); !slices.Contains(got, "Applying") {
		t.Fatalf("a drift repair must be honest (Applying), patches %v", got)
	}
	want := ownerTenant()
	want.Owner.Password = "owner-pw-2"
	if err := h.servers["dc2"].AssertTenant(want); err != nil {
		t.Fatal(err)
	}
}

// TestMysqlDatabaseOutOfBandDriftHealedAtFailover: a grant dropped by hand
// on the replica is found at the failover and restored.
func TestMysqlDatabaseOutOfBandDriftHealedAtFailover(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.Mu.Lock()
	row := mdbDatabase
	dc2.Mu.Unlock()
	if _, ok := dc2.GrantRow(row, mdbOwnerUser, "%"); !ok {
		t.Fatal("test premise broken: no owner grant on dc2")
	}
	dc2.SeedGrantRow(row, mdbOwnerUser, "%", "SELECT")
	h.promote("dc2")
	h.reconcile()
	h.requireReady()
	if err := dc2.AssertTenant(ownerTenant()); err != nil {
		t.Fatalf("drift not healed: %v", err)
	}
}

// TestMysqlDatabaseVerificationWaitsWithoutWrites: a new primary that is
// still read-only is a wait: no status write, no SQL write, Ready kept,
// a short jittered requeue that backs off.
func TestMysqlDatabaseVerificationWaitsWithoutWrites(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.servers["dc2"].SetSuperReadOnly(true)
	h.resetPatches()
	h.promote("dc2")

	first := h.reconcile()
	second := h.reconcile()
	if len(h.patchPhases()) != 0 {
		t.Fatalf("a wait wrote status: %v", h.patchPhases())
	}
	if mdb := h.requireReady(); mdb.Status.ActiveSite != "dc1" {
		t.Fatalf("a wait advanced the receipt to %q", mdb.Status.ActiveSite)
	}
	// Each wait draws its own jitter, so only the documented ranges are
	// pinned here (the exact doubling is pinned with an injected jitter in
	// TestTenantVerificationBound): [2s,5s), then [4s,10s).
	if first.RequeueAfter < 2*time.Second || first.RequeueAfter >= 5*time.Second ||
		second.RequeueAfter < 4*time.Second || second.RequeueAfter >= 10*time.Second {
		t.Fatalf("waits %v then %v, want [2s,5s) then [4s,10s)", first.RequeueAfter, second.RequeueAfter)
	}
	if n := h.servers["dc2"].StatementCount(); n != 0 {
		t.Fatalf("%d statements on a read-only primary", n)
	}

	// The primary turns writable: verified, Ready unchanged.
	h.servers["dc2"].SetSuperReadOnly(false)
	h.clock.advance(3 * time.Second) // past the wait-error cache
	h.reconcile()
	if mdb := h.requireReady(); mdb.Status.ActiveSite != "dc2" {
		t.Fatal("not verified once the primary became writable")
	}
}

// TestMysqlDatabaseVerificationBoundGoesPending: past the 5-minute bound
// (anchored to the failover record that invalidated the receipt), after
// the startup grace, the tenant reports Pending/PrimaryNotVerified.
func TestMysqlDatabaseVerificationBoundGoesPending(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.servers["dc2"].SetSuperReadOnly(true)
	h.promote("dc2")
	h.reconcile()
	h.clock.advance(4 * time.Minute)
	h.reconcile()
	h.requireReady()
	h.clock.advance(2 * time.Minute)
	h.reconcile()
	mdb := h.get()
	c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady)
	if mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending || c == nil || c.Reason != v1beta1.ReasonPrimaryNotVerified {
		t.Fatalf("phase %s reason %+v, want Pending/PrimaryNotVerified", mdb.Status.Phase, c)
	}
	if !strings.Contains(mdb.Status.Message, "cannot verify database "+mdbDatabase) {
		t.Fatalf("message %q", mdb.Status.Message)
	}
}

// TestMysqlDatabasePrimaryNotVerifiedRecoversCheaply: a tenant parked by
// the bound stays verify-eligible: when the primary answers it returns to
// Ready with one patch and no SQL write.
func TestMysqlDatabasePrimaryNotVerifiedRecoversCheaply(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.SetSuperReadOnly(true)
	h.promote("dc2")
	h.reconcile()
	h.clock.advance(6 * time.Minute)
	h.reconcile()
	if h.get().Status.Phase != v1beta1.MysqlDatabasePhasePending {
		t.Fatal("test premise broken: not parked")
	}
	dc2.SetSuperReadOnly(false)
	h.clock.advance(3 * time.Second)
	base := dc2.Counters()
	h.resetPatches()
	h.reconcile()
	h.requireReady()
	if d := dc2.Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("recovery re-applied: %+v", d)
	}
	if got := h.patchPhases(); !slices.Equal(got, []string{"Ready"}) {
		t.Fatalf("patches %v, want one Ready patch", got)
	}
}

// TestMysqlDatabaseVerificationCeilingAfterFirstAttempt: a restarted
// process past the 15-minute ceiling does not flip a tenant before it has
// attempted a snapshot (an unsettled authority attempts none); once it
// has, the ceiling applies even inside the startup grace.
func TestMysqlDatabaseVerificationCeilingAfterFirstAttempt(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc2 := h.servers["dc2"]
	dc2.SetSuperReadOnly(true)
	h.promote("dc2")
	// The new primary is not published as Writable yet: unsettled.
	fg := h.group()
	fg.Status.Sites[1].State = v1beta1.SiteStateReadOnly
	h.writeGroup(fg)

	h.clock.advance(16 * time.Minute)
	h.restart()
	h.reconcile()
	h.requireReady()

	h.settle() // published Writable, but the server is still read-only
	h.reconcile()
	mdb := h.get()
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); c == nil || c.Reason != v1beta1.ReasonPrimaryNotVerified {
		t.Fatalf("ceiling not enforced after the first attempt: %+v", c)
	}
}

// TestMysqlDatabaseVerificationBoundSurvivesRestarts: restarts inside the
// startup grace keep resetting the in-process bound, but not the ceiling,
// which runs from the qualifying failover record.
func TestMysqlDatabaseVerificationBoundSurvivesRestarts(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.servers["dc2"].SetSuperReadOnly(true)
	h.promote("dc2")
	for range 3 {
		h.clock.advance(5 * time.Minute)
		h.restart()
		h.reconcile()
		h.clock.advance(30 * time.Second)
		h.reconcile()
	}
	// 16.5 minutes after the record, each process only 30 s old.
	if c := meta.FindStatusCondition(h.get().Status.Conditions, v1beta1.ConditionReady); c == nil || c.Reason != v1beta1.ReasonPrimaryNotVerified {
		t.Fatalf("restarts kept the tenant Ready past the ceiling: %+v", c)
	}
}

// TestMysqlDatabaseStaleRecordDoesNotFireCeiling: a receipt newer than a
// months-old failover record, then an epoch change without a record (a
// reclone of the active site) and a failing snapshot: the tenant stays
// Ready through the grace and the 5-minute bound from this process's first
// sight of the epoch.
func TestMysqlDatabaseStaleRecordDoesNotFireCeiling(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	fg := h.group()
	old := metav1.NewTime(h.clock.now().Add(-90 * 24 * time.Hour))
	fg.Status.SetLastFailover(&old, "dc1", "")
	fg.Status.SetLastFailoverSequence(1)
	h.writeGroup(fg)
	h.readyAndApplied()

	dc1 := h.servers["dc1"]
	dc1.Mu.Lock()
	dc1.ServerUUID = "11111111-2222-3333-4444-555555555555"
	dc1.SuperReadOnly = true
	dc1.Mu.Unlock()
	h.settle()
	h.reconcile()
	h.clock.advance(4 * time.Minute)
	h.reconcile()
	h.requireReady()
	h.clock.advance(2 * time.Minute)
	h.reconcile()
	if c := meta.FindStatusCondition(h.get().Status.Conditions, v1beta1.ConditionReady); c == nil || c.Reason != v1beta1.ReasonPrimaryNotVerified {
		t.Fatalf("the in-process bound did not apply: %+v", c)
	}
}

// pauseWrites publishes what the poll publishes once the source of a
// planned write pause is fenced: no writable site, so no active site, and
// Ready False/PlannedWritePause naming the operation.
func (h *mdbVerifyHarness) pauseWrites(source, what string, mutate func(*v1beta1.MysqlFailoverGroup)) {
	h.t.Helper()
	h.servers[source].SetSuperReadOnly(true)
	fg := h.group()
	if mutate != nil {
		mutate(fg)
	}
	fg.Status.ActiveSite = ""
	for i := range fg.Status.Sites {
		fg.Status.Sites[i].State = v1beta1.SiteStateReadOnly
	}
	meta.SetStatusCondition(&fg.Status.Conditions, metav1.Condition{
		Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: v1beta1.ReasonPlannedWritePause, Message: what,
		LastTransitionTime: metav1.NewTime(h.clock.now()),
	})
	h.writeGroup(fg)
}

// resumeWrites publishes the end of a pause: the promoted site Writable
// (promote), Ready True again.
func (h *mdbVerifyHarness) resumeWrites(target string, mutate func(*v1beta1.MysqlFailoverGroup)) {
	h.t.Helper()
	h.promote(target)
	fg := h.group()
	if mutate != nil {
		mutate(fg)
	}
	meta.SetStatusCondition(&fg.Status.Conditions, metav1.Condition{
		Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy, Message: "healthy",
	})
	h.writeGroup(fg)
}

// TestMysqlDatabaseStaysReadyThroughPlannedFailover drives a planned
// switchover's real status sequence: the run enters Fencing, the poll
// publishes the fenced source ReadOnly and no active site with the group
// Ready False/PlannedWritePause, the run promotes, the poll publishes the
// target Writable with a new identity, generation and record, the run
// succeeds. The tenant is reconciled at every step (as a resync would). It
// stays Ready throughout with its receipt intact until the fence lifts,
// writes one status patch (the receipt on the new epoch), and runs no SQL
// statement on either server: nothing is even dialled while the pause
// holds. The ordered update's maintenance handoff (no planned-failover
// status, only the group's PlannedWritePause) behaves the same.
func TestMysqlDatabaseStaysReadyThroughPlannedFailover(t *testing.T) {
	planned := func(phase v1beta1.PlannedFailoverPhase) func(*v1beta1.MysqlFailoverGroup) {
		return func(fg *v1beta1.MysqlFailoverGroup) {
			if fg.Status.PlannedFailover == nil {
				fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{}
			}
			fg.Status.PlannedFailover.Phase = phase
		}
	}
	for _, tc := range []struct {
		name      string
		what      string
		enter     func(*v1beta1.MysqlFailoverGroup) // before the poll fences the source
		promoting func(*v1beta1.MysqlFailoverGroup) // still inside the pause
		exit      func(*v1beta1.MysqlFailoverGroup) // with the target published
	}{
		{"planned failover", "planned failover run-1 from dc1 to dc2",
			planned(v1beta1.PlannedFailoverPhaseFencing), planned(v1beta1.PlannedFailoverPhasePromoting),
			planned(v1beta1.PlannedFailoverPhaseSucceeded)},
		{"maintenance handoff", "maintenance handoff of dc1 to dc2", nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newMdbVerifyHarness(t, verifyObjects()...)
			before := h.readyAndApplied()
			h.resetPatches()
			dc1, dc2 := h.servers["dc1"], h.servers["dc2"]
			base1, base2 := dc1.Counters(), dc2.Counters()
			stmts1, stmts2 := dc1.StatementCount(), dc2.StatementCount()

			requireUntouched := func(step string) {
				t.Helper()
				mdb := h.requireReady()
				if mdb.Status.VerifiedEpoch != before.Status.VerifiedEpoch || mdb.Status.ActiveSite != "dc1" {
					t.Fatalf("%s: receipt moved to %q on %q", step, mdb.Status.VerifiedEpoch, mdb.Status.ActiveSite)
				}
				if got := h.patchPhases(); len(got) != 0 {
					t.Fatalf("%s: status patches %v, want none inside the pause", step, got)
				}
				if d1, d2 := dc1.Counters().Sub(base1), dc2.Counters().Sub(base2); d1.Dials != 0 || d2.Dials != 0 {
					t.Fatalf("%s: dialled MySQL inside the pause: dc1 %+v dc2 %+v", step, d1, d2)
				}
			}

			if tc.enter != nil {
				fg := h.group()
				tc.enter(fg)
				h.writeGroup(fg)
				if res := h.reconcile(); res.RequeueAfter != 0 {
					t.Fatalf("a current tenant inside the fence requeued: %+v", res)
				}
				requireUntouched("fence entered")
			}

			h.pauseWrites("dc1", tc.what, nil)
			if res := h.reconcile(); res.RequeueAfter == 0 {
				t.Fatal("a tenant waiting out the pause scheduled no retry")
			}
			requireUntouched("source fenced, no active site")
			h.clock.advance(10 * time.Second)
			h.reconcile()
			requireUntouched("pause continues")

			if tc.promoting != nil {
				// The target is published under the fence.
				h.promote("dc2")
				fg := h.group()
				tc.promoting(fg)
				meta.SetStatusCondition(&fg.Status.Conditions, metav1.Condition{
					Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse,
					Reason: v1beta1.ReasonPlannedWritePause, Message: tc.what,
				})
				h.writeGroup(fg)
				h.reconcile()
				requireUntouched("target published under the fence")
				fg = h.group()
				tc.exit(fg)
				meta.SetStatusCondition(&fg.Status.Conditions, metav1.Condition{
					Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy, Message: "healthy",
				})
				h.writeGroup(fg)
			} else {
				h.resumeWrites("dc2", tc.exit)
			}
			h.reconcile()

			mdb := h.requireReady()
			if mdb.Status.ActiveSite != "dc2" || mdb.Status.VerifiedEpoch == "" || mdb.Status.VerifiedEpoch == before.Status.VerifiedEpoch {
				t.Fatalf("not verified on the new primary after the pause: site %q epoch %q", mdb.Status.ActiveSite, mdb.Status.VerifiedEpoch)
			}
			if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); c == nil ||
				!c.LastTransitionTime.Equal(&meta.FindStatusCondition(before.Status.Conditions, v1beta1.ConditionReady).LastTransitionTime) {
				t.Fatal("Ready transitioned during the planned pause")
			}
			if got := h.patchPhases(); !slices.Equal(got, []string{"Ready"}) {
				t.Fatalf("patches %v, want exactly one Ready patch", got)
			}
			if n1, n2 := dc1.StatementCount()-stmts1, dc2.StatementCount()-stmts2; n1 != 0 || n2 != 0 {
				t.Fatalf("SQL statements through a planned pause: dc1 %d, dc2 %d", n1, n2)
			}
			if d := dc2.Counters().Sub(base2); d.ExecAttempts != 0 || d.Dials != 1 {
				t.Fatalf("dc2 %+v, want one snapshot session and no writes", d)
			}
		})
	}
}

// TestMysqlDatabaseNoActiveSiteWithoutPauseGoesPending: the same empty
// active site without a planned write pause is an outage, not
// maintenance: the tenant reports Pending/NoActiveSite, as before.
func TestMysqlDatabaseNoActiveSiteWithoutPauseGoesPending(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.servers["dc1"].SetSuperReadOnly(true)
	fg := h.group()
	fg.Status.ActiveSite = ""
	fg.Status.Sites[0].State = v1beta1.SiteStateUnreachable
	meta.SetStatusCondition(&fg.Status.Conditions, metav1.Condition{
		Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse,
		Reason: v1beta1.ReasonNoWritablePrimary, Message: "No site is writable",
	})
	h.writeGroup(fg)
	h.reconcile()
	mdb := h.get()
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending ||
		c == nil || c.Reason != v1beta1.ReasonNoActiveSite {
		t.Fatalf("phase %s reason %+v, want Pending/NoActiveSite", mdb.Status.Phase, c)
	}
}

// TestMysqlDatabaseSpecChangeDuringHandoffPauseWaits: a tenant with real
// work inside a maintenance handoff's pause goes Pending/PlannedWritePause
// and runs no SQL, then applies once the pause ends.
func TestMysqlDatabaseSpecChangeDuringHandoffPauseWaits(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.pauseWrites("dc1", "maintenance handoff of dc1 to dc2", nil)
	h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
	dc1, dc2 := h.servers["dc1"], h.servers["dc2"]
	n1, n2 := dc1.StatementCount(), dc2.StatementCount()
	if res := h.reconcile(); res.RequeueAfter == 0 {
		t.Fatal("no retry scheduled")
	}
	mdb := h.get()
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending ||
		c == nil || c.Reason != v1beta1.ReasonPlannedWritePause || !strings.Contains(c.Message, "maintenance handoff") {
		t.Fatalf("phase %s reason %+v, want Pending/PlannedWritePause naming the handoff", mdb.Status.Phase, c)
	}
	if dc1.StatementCount() != n1 || dc2.StatementCount() != n2 {
		t.Fatal("SQL inside the pause")
	}
	h.resumeWrites("dc2", nil)
	h.reconcile()
	h.requireReady()
	if got, _ := dc2.Database(mdbDatabase); got != "utf8mb4/utf8mb4_bin" {
		t.Fatalf("spec change not applied after the pause: %q", got)
	}
}

// TestMysqlDatabaseSpecChangeDuringPlannedFailoverWaits replaces the old
// "Pending during planned failover": a tenant with real work to do (here a
// spec change) goes Pending and runs no SQL while the fence is up, and
// applies after.
func TestMysqlDatabaseSpecChangeDuringPlannedFailoverWaits(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	fg := h.group()
	fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseDraining}
	h.writeGroup(fg)
	h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
	before := h.server.StatementCount()

	res := h.reconcile()
	mdb := h.get()
	if mdb.Status.Phase != v1beta1.MysqlDatabasePhasePending || res.RequeueAfter == 0 {
		t.Fatalf("phase %s, want Pending with a requeue", mdb.Status.Phase)
	}
	if c := meta.FindStatusCondition(mdb.Status.Conditions, v1beta1.ConditionReady); c == nil || c.Reason != v1beta1.ReasonPlannedFailoverInProgress {
		t.Fatalf("reason %+v", c)
	}
	if n := h.server.StatementCount() - before; n != 0 {
		t.Fatalf("%d statements inside the fence", n)
	}
	fg = h.group()
	fg.Status.PlannedFailover.Phase = v1beta1.PlannedFailoverPhaseSucceeded
	h.writeGroup(fg)
	h.reconcile()
	h.requireReady()
	if got, _ := h.server.Database(mdbDatabase); got != "utf8mb4/utf8mb4_bin" {
		t.Fatalf("spec change not applied after the fence: %q", got)
	}
}

// TestMysqlDatabaseABAFailbackReverifies: A -> B -> A where the tenant
// reconciler never saw B: the epoch still moved, so the tenant is verified
// against A again instead of trusting the receipt from A's earlier
// incarnation.
func TestMysqlDatabaseABAFailbackReverifies(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	first := h.readyAndApplied().Status.VerifiedEpoch
	h.promote("dc2")
	h.promote("dc1")
	base := h.servers["dc1"].Counters()
	h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.VerifiedEpoch == first {
		t.Fatal("A->B->A kept the old receipt")
	}
	if d := h.servers["dc1"].Counters().Sub(base); d.Dials != 1 || d.ExecAttempts != 0 {
		t.Fatalf("failback not verified read-only: %+v", d)
	}
}

// TestMysqlDatabaseRecloneFailbackReverifies: failing back onto a
// recloned server (new server_uuid) that lost the tenant entirely: the
// verifier finds it missing and the full path re-creates it.
func TestMysqlDatabaseRecloneFailbackReverifies(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	h.promote("dc2")
	h.reconcile()
	h.requireReady()

	// dc1 is recloned from an empty source: a new identity, no tenant.
	fresh := fakemysql.NewServer("dc1-recloned")
	fresh.AddUser("operator", "op-pw")
	fresh.PartialRevokes = true
	fresh.HashRounds = 5000
	fresh.Now = h.clock.now
	h.cluster.Route(siteAddr("dc1"), fresh)
	h.servers["dc1"] = fresh
	h.promote("dc1")
	h.reconcile()
	h.requireReady()
	if err := fresh.AssertTenant(ownerTenant()); err != nil {
		t.Fatalf("recloned failback not repaired: %v", err)
	}
}

// TestMysqlDatabaseSameSiteRestoreInvalidatesReceipt: a completed in-place
// restore on the same site changes the receipt's epoch (and the inputs
// hash): the tenant is checked against the restored primary.
func TestMysqlDatabaseSameSiteRestoreInvalidatesReceipt(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc1 := h.servers["dc1"]
	dc1.RemoveUser(mdbOwnerUser) // the restored dump predates the tenant's owner
	fg := h.group()
	fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceSucceeded, ConfirmTokenUsed: "2026-12-01T00:00:00Z"}
	h.writeGroup(fg)
	h.reconcile()
	h.requireReady()
	if err := dc1.AssertTenant(ownerTenant()); err != nil {
		t.Fatalf("restore not re-checked: %v", err)
	}
}

// TestMysqlDatabaseInconclusiveKeepsReady: an account on a plugin the
// verifier cannot judge is re-applied, but the re-apply keeps Ready: no
// Applying patch, because the write-ahead stamp would be presentation
// only.
func TestMysqlDatabaseInconclusiveKeepsReady(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	if err := h.servers["dc2"].SetPlugin(mdbOwnerUser, "%", "sha256_password"); err != nil {
		t.Fatal(err)
	}
	h.resetPatches()
	base := h.servers["dc2"].Counters()
	h.promote("dc2")
	h.reconcile()
	mdb := h.requireReady()
	if d := h.servers["dc2"].Counters().Sub(base); d.ExecAttempts == 0 {
		t.Fatal("an inconclusive verification did not re-apply")
	}
	if got := h.patchPhases(); slices.Contains(got, "Applying") || slices.Contains(got, "Pending") {
		t.Fatalf("an inconclusive re-apply left Ready: patches %v", got)
	}
	if mdb.Status.ActiveSite != "dc2" || mdb.Status.VerifiedEpoch == "" {
		t.Fatal("the re-apply did not bind the receipt")
	}
}

// TestMysqlDatabaseFullApplyBindsServerUUID: a server swap in the middle
// of a full apply (the session answered as another server by the end) does
// not advance the receipt; the next reconcile verifies.
func TestMysqlDatabaseFullApplyBindsServerUUID(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc1 := h.servers["dc1"]
	var once sync.Once
	dc1.StatementFault = func(stmt string) (bool, error) {
		once.Do(func() {
			dc1.Mu.Lock()
			dc1.ServerUUID = "99999999-0000-0000-0000-000000000000"
			dc1.Mu.Unlock()
		})
		return false, nil
	}
	h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Collation = "utf8mb4_bin" })
	res := h.reconcile()
	mdb := h.requireReady()
	if mdb.Status.VerifiedEpoch != "" {
		t.Fatal("the receipt advanced although the session answered as another server")
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("result %+v: a Ready tenant without a receipt must requeue itself", res)
	}
	dc1.StatementFault = nil
	h.settle()
	// The retry comes after the apply (its requeue): the read it takes then
	// started after the apply's last statement, so it can certify it.
	h.clock.advance(res.RequeueAfter)
	base := dc1.Counters()
	h.reconcile()
	if mdb := h.requireReady(); mdb.Status.VerifiedEpoch == "" {
		t.Fatal("the next reconcile did not verify")
	}
	if d := dc1.Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("the next reconcile re-applied instead of verifying: %+v", d)
	}
}

// TestMysqlDatabaseSnapshotSharedAcrossTenants: three tenants verified
// after one failover share one snapshot session.
func TestMysqlDatabaseSnapshotSharedAcrossTenants(t *testing.T) {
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
	objs = append(objs, mdbGroup("dc1"), mdbOperatorSecret())
	h := newMdbVerifyHarness(t, objs...)
	h.settle()
	for _, n := range names {
		h.reconcileName(n)
	}
	h.replicate("dc1", "dc2")
	h.clock.advance(time.Second)
	h.promote("dc2")
	base := h.servers["dc2"].Counters()
	for _, n := range names {
		h.reconcileName(n)
		if mdb := h.getName(n); mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady || mdb.Status.ActiveSite != "dc2" {
			t.Fatalf("%s: %s on %q", n, mdb.Status.Phase, mdb.Status.ActiveSite)
		}
	}
	if d := h.servers["dc2"].Counters().Sub(base); d.Dials != 1 || d.ExecAttempts != 0 {
		t.Fatalf("three tenants cost %+v, want one dial and no writes", d)
	}
}

// TestMysqlDatabasePartialRevokesOffEnablesOnce: a new primary with
// partial_revokes=0: the tenant whose snapshot saw it takes the full path
// (whose requirePartialRevokes enables the setting); the next tenant's
// snapshot sees ON and verifies. Exactly one full apply.
func TestMysqlDatabasePartialRevokesOffEnablesOnce(t *testing.T) {
	secret := mdbOwnerSecret()
	secret.Name = "beta-owner"
	secret.Data = map[string][]byte{"username": []byte("beta_app"), "password": []byte("pw")}
	beta := withUID(mdbCR(func(m *v1beta1.MysqlDatabase) {
		m.Name = mdbVerifySecondary
		m.Spec.DatabaseName = "beta_db"
		m.Spec.Owner.SecretName = secret.Name
		m.CreationTimestamp = metav1.NewTime(time.Unix(5000, 0))
	}))
	h := newMdbVerifyHarness(t, append(verifyObjects(), secret, beta)...)
	h.settle()
	h.reconcileName(mdbName)
	h.reconcileName(mdbVerifySecondary)
	h.replicate("dc1", "dc2")
	h.clock.advance(time.Second)
	dc2 := h.servers["dc2"]
	dc2.Mu.Lock()
	dc2.PartialRevokes = false
	dc2.Mu.Unlock()
	h.promote("dc2")

	before := dc2.StatementCount()
	h.reconcileName(mdbName)
	firstWrites := dc2.StatementCount() - before
	h.reconcileName(mdbVerifySecondary)
	if total := dc2.StatementCount() - before; firstWrites == 0 || total != firstWrites {
		t.Fatalf("statements: first tenant %d, total %d; want exactly one full apply", firstWrites, total)
	}
	for _, n := range []string{mdbName, mdbVerifySecondary} {
		if mdb := h.getName(n); mdb.Status.Phase != v1beta1.MysqlDatabasePhaseReady || mdb.Status.ActiveSite != "dc2" {
			t.Fatalf("%s: %s on %q", n, mdb.Status.Phase, mdb.Status.ActiveSite)
		}
	}
}

// TestMysqlDatabaseLegacyReadyTenantIsVerifiedNotReapplied: a tenant
// stamped by a release without receipts (16-digit hash including the
// active site) is verified at upgrade, not re-applied, and migrated to the
// new hash and a receipt in one patch.
func TestMysqlDatabaseLegacyReadyTenantIsVerifiedNotReapplied(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	mdb := h.get()
	var owner corev1.Secret
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: mdbOwnerSecretName}, &owner); err != nil {
		t.Fatal(err)
	}
	legacy := legacyHashV5(t, mdb, &owner, h.group(), "dc1")
	mdb.Status.LastAppliedHash = legacy
	mdb.Status.VerifiedEpoch = ""
	mdb.Status.VerifiedTime = nil
	if err := h.client.Status().Update(context.Background(), mdb); err != nil {
		t.Fatal(err)
	}
	h.restart()
	h.resetPatches()
	base := h.servers["dc1"].Counters()
	h.reconcile()
	got := h.requireReady()
	if len(got.Status.LastAppliedHash) != 32 || got.Status.VerifiedEpoch == "" {
		t.Fatalf("legacy tenant not migrated: hash %q epoch %q", got.Status.LastAppliedHash, got.Status.VerifiedEpoch)
	}
	if d := h.servers["dc1"].Counters().Sub(base); d.ExecAttempts != 0 {
		t.Fatalf("a legacy Ready tenant was re-applied: %+v", d)
	}
	if p := h.patchPhases(); len(p) != 1 {
		t.Fatalf("patches %v, want one", p)
	}
}

// TestLossyFailoverResurrectedRotationIsAKnownGap pins today's behaviour
// (D5): a lossy promotion that lost a completed owner rotation's DROP
// leaves the old account on the new primary; the sweep verifies the
// declared state and does not drop it. The follow-up (durable retirement
// records) turns this red on purpose.
func TestLossyFailoverResurrectedRotationIsAKnownGap(t *testing.T) {
	h := newMdbVerifyHarness(t, verifyObjects()...)
	h.readyAndApplied()
	dc1 := h.servers["dc1"]
	var s corev1.Secret
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: mdbNamespace, Name: mdbOwnerSecretName}, &s); err != nil {
		t.Fatal(err)
	}
	s.Data["username"] = []byte("acme_app2")
	if err := h.client.Update(context.Background(), &s); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	h.requireReady()
	if dc1.HasUser(mdbOwnerUser) {
		t.Fatal("test premise broken: the rotation did not drop the old owner")
	}
	// Lose only the final DROP USER.
	if _, err := h.cluster.Promote("dc1", "dc2", 1); err != nil {
		t.Fatal(err)
	}
	h.promote("dc2")
	h.reconcile()
	h.requireReady()
	if !h.servers["dc2"].HasUser(mdbOwnerUser) {
		t.Fatal("the resurrected old owner is gone: the known gap was closed; update this test and the docs")
	}
}

// TestApplyStatementsCoveredByVerifier runs full applies over a fixture
// matrix (owner on two hosts, users[] with limits, grants[], a narrowing,
// a legacy escaped restriction, partial_revokes off, a rotation) and
// requires every statement they emit to map to a registered verifier
// check: an unmapped shape fails here, so a new kind of apply statement
// cannot ship without a decision about what verification proves for it.
func TestApplyStatementsCoveredByVerifier(t *testing.T) {
	userSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "acme-rw", Namespace: mdbNamespace},
		Data:       map[string][]byte{"username": []byte("acme_rw"), "password": []byte(`rw'p\w`)},
	}
	h := newMdbVerifyHarness(t, append(verifyObjects(func(m *v1beta1.MysqlDatabase) {
		m.Spec.Owner.Hosts = []string{"%", "10.0.0.0/255.0.0.0"}
		m.Spec.Users = []v1beta1.MysqlDatabaseUser{{SecretName: "acme-rw",
			Privileges:     []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert},
			ResourceLimits: &v1beta1.MysqlUserResourceLimits{MaxUserConnections: 3}}}
		m.Spec.Grants = []v1beta1.MysqlDatabaseGrant{{Username: "maester", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeDelete}}}
	}), userSecret)...)
	dc1 := h.servers["dc1"]
	dc1.AddUser("maester", "m")
	dc1.Mu.Lock()
	dc1.PartialRevokes = false
	dc1.Mu.Unlock()
	h.settle()
	h.reconcile()
	h.requireReady()
	// A narrowing (surplus revoke), a legacy escaped restriction, a rotation.
	dc1.SeedGrantRow(`acme\_wms`, mdbOwnerUser, "%", "SELECT")
	dc1.Mu.Lock()
	dc1.GlobalPrivileges[fakemysql.AccountKey("acme_rw", "%")] = []string{"SELECT", "UPDATE"}
	dc1.Restrictions[`acme\_wms`] = map[string][]string{fakemysql.AccountKey("acme_rw", "%"): {"UPDATE"}}
	dc1.Mu.Unlock()
	h.update(func(m *v1beta1.MysqlDatabase) {
		m.Spec.Grants[0].Privileges = []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}
	})
	h.reconcile()
	h.requireReady()
	h.setOwnerPassword("owner-pw-9")
	h.reconcile()
	h.requireReady()
	// Removing the users[] entry revokes and drops its account.
	h.update(func(m *v1beta1.MysqlDatabase) { m.Spec.Users = nil })
	h.reconcile()
	h.requireReady()

	seen := map[string]bool{}
	for _, stmt := range dc1.Statements() {
		shape, checks, ok := controller.TenantStatementCoverage(stmt)
		if !ok {
			t.Errorf("the apply emitted a statement the verifier registry does not cover: %q", stmt)
			continue
		}
		seen[shape] = true
		if len(checks) == 0 {
			t.Errorf("%q maps to shape %q with no check", stmt, shape)
		}
	}
	for _, want := range []string{
		"CREATE DATABASE", "ALTER DATABASE",
		"CREATE USER IF NOT EXISTS ... IDENTIFIED BY",
		"ALTER USER ... IDENTIFIED BY",
		"ALTER USER ... IDENTIFIED BY ... WITH MAX_USER_CONNECTIONS ... MAX_QUERIES_PER_HOUR",
		"GRANT ... ON db.*", "GRANT ... ON legacy spelling (restriction lift)",
		"REVOKE IF EXISTS ... ON db.*", "SET GLOBAL partial_revokes = ON", "DROP USER IF EXISTS",
	} {
		if !seen[want] {
			t.Errorf("the matrix never exercised %q; seen %v", want, seen)
		}
	}
}

// TestVerifiedCleanMeansApplyIsNoOp: for a set of server states the
// verifier certifies, a forced full apply changes nothing the tenant's
// contract covers (the semantic digest of schemas, accounts, passwords,
// grants and limits is unchanged).
func TestVerifiedCleanMeansApplyIsNoOp(t *testing.T) {
	extras := map[string]func(*fakemysql.Server){
		"plain":             func(*fakemysql.Server) {},
		"unrelated account": func(s *fakemysql.Server) { s.AddUser("someone", "x") },
		"unrelated schema":  func(s *fakemysql.Server) { s.AddDatabase("other_db", "latin1", "latin1_bin") },
		"grant on another schema": func(s *fakemysql.Server) {
			s.AddDatabase("other_db", "utf8mb4", "")
			s.SeedGrantRow("other_db", mdbOwnerUser, "%", "SELECT")
		},
	}
	for name, extra := range extras {
		t.Run(name, func(t *testing.T) {
			h := newMdbVerifyHarness(t, verifyObjects()...)
			h.readyAndApplied()
			dc2 := h.servers["dc2"]
			extra(dc2)
			h.promote("dc2")
			base := dc2.Counters()
			h.reconcile()
			if d := dc2.Counters().Sub(base); d.ExecAttempts != 0 {
				t.Fatalf("a state the contract is indifferent to was not certified (re-applied): %+v", d)
			}
			digest := dc2.SemanticDigest()
			mdb := h.get()
			mdb.Status.LastAppliedHash = "force-a-full-apply"
			if err := h.client.Status().Update(context.Background(), mdb); err != nil {
				t.Fatal(err)
			}
			h.reconcile()
			h.requireReady()
			if after := dc2.SemanticDigest(); after != digest {
				t.Fatal("a full apply changed a state the verifier certified")
			}
		})
	}
}

// legacyHashV5 is the lastAppliedHash a release before verified sweeps
// stamped: a copy of the frozen algorithm (controller's
// computeLegacyDatabaseHashV5, pinned there by golden values), here so a
// component test can seed a legacy Ready tenant.
func legacyHashV5(t *testing.T, mdb *v1beta1.MysqlDatabase, owner *corev1.Secret, fg *v1beta1.MysqlFailoverGroup, site string) string {
	t.Helper()
	h := sha256.New()
	fmt.Fprintf(h, "render=%s\n", "5")
	spec, err := json.Marshal(mdb.Spec)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(h, "spec=%s\n", spec)
	fmt.Fprintf(h, "activeSite=%s\n", site)
	fmt.Fprintf(h, "secret=%s/%s\n", owner.UID, owner.ResourceVersion)
	fmt.Fprintf(h, "group=%s\n", fg.UID)
	if fg.Status.RestoreInPlace != nil {
		fmt.Fprintf(h, "restore=%s\n", fg.Status.RestoreInPlace.ConfirmTokenUsed)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}
