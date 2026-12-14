package controller

import (
	"context"
	"database/sql"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/testing/fakemysql"
)

// contestedAbandonedFixture: tenant-acme's owner Secret now names a user an
// older sibling has recorded (a siblingRecord conflict), while its status
// still records an abandoned rotation target that the conflict branch
// would retire through MySQL.
func contestedAbandonedFixture(fg *v1beta1.MysqlFailoverGroup) []client.Object {
	mdb := mdbTestCR(func(m *v1beta1.MysqlDatabase) {
		m.CreationTimestamp = metav1.NewTime(time.Unix(2000, 0))
		m.Status = v1beta1.MysqlDatabaseStatus{
			Phase:            v1beta1.MysqlDatabasePhaseFailed,
			DatabaseCreated:  true,
			OwnerUser:        "acme_old",
			PendingOwnerUser: "acme_mid",
		}
	})
	sibling := mdbTestCR(func(m *v1beta1.MysqlDatabase) {
		m.Name = "tenant-older"
		m.CreationTimestamp = metav1.NewTime(time.Unix(1000, 0))
		m.Spec.DatabaseName = "older_db"
		m.Spec.Owner.SecretName = "older-owner"
		m.Status = v1beta1.MysqlDatabaseStatus{Phase: v1beta1.MysqlDatabasePhaseReady, DatabaseCreated: true, OwnerUser: "acme_app"}
	})
	return []client.Object{mdb, sibling, fg, mdbTestOwnerSecret(), mdbTestOperatorSecret()}
}

// TestContestedAbandonedRotationDuringPlannedFailoverRunsNoSQL: the
// arbitration branch runs before the skip, and its retirement of abandoned
// rotation targets opens MySQL and drops. Inside a planned failover's
// fence it must not: the tenant goes Pending/PlannedFailoverInProgress
// (what it got when the fence gate ran first) and the tripwire dialer is
// never called. Outside the fence the same state does reach MySQL, which
// proves the fixture exercises the retirement.
func TestContestedAbandonedRotationDuringPlannedFailoverRunsNoSQL(t *testing.T) {
	fenced := mdbTestGroup()
	fenced.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseDraining}
	r, c, _ := newMdbReconciler(t, contestedAbandonedFixture(fenced)...)
	if _, err := r.Reconcile(context.Background(), mdbRequest()); err != nil {
		t.Fatal(err)
	}
	got := getMdb(t, c)
	if cond := readyCondition(got); got.Status.Phase != v1beta1.MysqlDatabasePhasePending || cond == nil || cond.Reason != v1beta1.ReasonPlannedFailoverInProgress {
		t.Fatalf("phase %s condition %+v, want Pending/PlannedFailoverInProgress", got.Status.Phase, cond)
	}

	// Control: without the fence the retirement dials.
	r, _, _ = newMdbReconciler(t, contestedAbandonedFixture(mdbTestGroup())...)
	dialed := false
	r.OpenDB = func(string, string, string, string) (*sql.DB, error) {
		dialed = true
		return nil, errTestDialRefused
	}
	if _, err := r.Reconcile(context.Background(), mdbRequest()); err != nil {
		t.Fatal(err)
	}
	if !dialed {
		t.Fatal("test premise broken: the conflict branch did not try to retire the abandoned target")
	}
}

// TestTenantSkipOutcomes pins the three-way skip on its inputs.
func TestTenantSkipOutcomes(t *testing.T) {
	a := tenantAuthority{epoch: "e2", site: "dc2", settled: true}
	ready := func(mutate func(*v1beta1.MysqlDatabaseStatus)) *v1beta1.MysqlDatabaseStatus {
		st := &v1beta1.MysqlDatabaseStatus{Phase: v1beta1.MysqlDatabasePhaseReady, ObservedGeneration: 1, LastAppliedHash: "h", VerifiedEpoch: "e2"}
		if mutate != nil {
			mutate(st)
		}
		return st
	}
	pnv := func(st *v1beta1.MysqlDatabaseStatus) {
		st.Phase = v1beta1.MysqlDatabasePhasePending
		st.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonPrimaryNotVerified}}
	}
	cases := []struct {
		name      string
		st        *v1beta1.MysqlDatabaseStatus
		contested bool
		hash      string
		legacy    bool
		want      tenantSkipOutcome
	}{
		{"current", ready(nil), false, "h", false, skipCurrent},
		{"stale receipt", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.VerifiedEpoch = "e1" }), false, "h", false, skipVerify},
		{"no receipt", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.VerifiedEpoch = "" }), false, "h", false, skipVerify},
		{"legacy hash", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.VerifiedEpoch, st.LastAppliedHash = "", "0123456789abcdef" }), false, "h", true, skipVerify},
		{"inputs changed", ready(nil), false, "h2", false, skipApply},
		{"contested", ready(nil), true, "h", false, skipApply},
		{"generation moved", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.ObservedGeneration = 0 }), false, "h", false, skipApply},
		{"PrimaryNotVerified stays verify-eligible", ready(pnv), false, "h", false, skipVerify},
		{"other Pending", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.Phase = v1beta1.MysqlDatabasePhasePending }), false, "h", false, skipApply},
		{"Failed", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.Phase = v1beta1.MysqlDatabasePhaseFailed }), false, "h", false, skipApply},
		{"Applying", ready(func(st *v1beta1.MysqlDatabaseStatus) { st.Phase = v1beta1.MysqlDatabasePhaseApplying }), false, "h", false, skipApply},
	}
	for _, tc := range cases {
		if got := tenantSkip(tc.st, 1, tc.contested, tc.hash, tc.legacy, a); got != tc.want {
			t.Errorf("%s: outcome %d, want %d", tc.name, got, tc.want)
		}
	}
}

// TestStartUUIDMismatchIsNoMutation (V20): a full path that stops at the
// bound server_uuid check issued no statement, so it must not mark the
// tenant's group snapshots unusable (which would turn its next cheap
// verification into a re-apply). A path that gets past the check does.
func TestStartUUIDMismatchIsNoMutation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		groupUUID func(server string) string
		marked    bool
	}{
		{"another server answers", func(string) string { return "11111111-2222-3333-4444-555555555555" }, false},
		{"the bound server answers", func(server string) string { return server }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := fakemysql.NewServer("dc1")
			server.AddUser("operator", "op-pw")
			server.PartialRevokes = true
			fg := mdbTestGroup()
			fg.UID = "g-uid"
			fg.Status.Sites = []v1beta1.SiteStatus{{Name: "dc1", State: v1beta1.SiteStateWritable, ServerUUID: tc.groupUUID(server.ServerUUID)}}
			cr := mdbTestCR(func(m *v1beta1.MysqlDatabase) { m.UID = "t-uid" })
			r, _, _ := newMdbReconciler(t, cr, fg, mdbTestOwnerSecret(), mdbTestOperatorSecret())
			r.OpenDB = server.Dialer()
			if _, err := r.Reconcile(context.Background(), mdbRequest()); err != nil {
				t.Fatal(err)
			}
			st := r.state()
			st.snapshots.mu.Lock()
			_, marked := st.snapshots.lastMutation["t-uid"]
			st.snapshots.mu.Unlock()
			if marked != tc.marked {
				t.Fatalf("mutation recorded = %v, want %v", marked, tc.marked)
			}
		})
	}
}

// TestRecheckWaitsUnderTheFreshAuthority (round 2, N2): when a promotion
// lands while a snapshot is read, the tenant waits under the group's
// current epoch. Waiting under the snapshot's old epoch re-recorded that
// epoch's first sight and dropped the current one's, restarting the
// current epoch's bound for every waiting tenant.
func TestRecheckWaitsUnderTheFreshAuthority(t *testing.T) {
	now := time.Unix(1_900_000_000, 0)
	old := mdbTestGroup()
	old.UID = "g-uid"
	old.Status.Sites = []v1beta1.SiteStatus{
		{Name: "dc1", State: v1beta1.SiteStateWritable, ServerUUID: "u1"},
		{Name: "dc2", State: v1beta1.SiteStateReadOnly, ServerUUID: "u2"},
	}
	fresh := old.DeepCopy()
	fresh.Status.ActiveSite = "dc2"
	fresh.Status.TopologyGeneration++
	fresh.Status.Sites[0].State, fresh.Status.Sites[1].State = v1beta1.SiteStateReadOnly, v1beta1.SiteStateWritable
	cr := mdbTestCR(func(m *v1beta1.MysqlDatabase) { m.UID = "t-uid" })
	r, _, _ := newMdbReconciler(t, cr, fresh, mdbTestOwnerSecret(), mdbTestOperatorSecret())
	r.Now = func() time.Time { return now }
	a := computeTenantAuthority(old, now)
	fa := computeTenantAuthority(fresh, now)
	if a.epoch == fa.epoch || !fa.settled {
		t.Fatal("test premise broken")
	}
	st := r.state()
	st.clock.epochFirstSeen(fresh.UID, fa.epoch, now.Add(-4*time.Minute)) // others have waited on it for 4 minutes
	_, res, done, err := r.recheckAfterVerification(context.Background(), cr, old, a, verifyInputs{},
		func(*v1beta1.MysqlFailoverGroup) (bool, error) { return false, nil })
	if err != nil || !done || res.RequeueAfter == 0 {
		t.Fatalf("done %v res %+v err %v, want a wait", done, res, err)
	}
	st.clock.mu.Lock()
	defer st.clock.mu.Unlock()
	if got, ok := st.clock.firstSeen[tenantEpochKey{group: fresh.UID, epoch: fa.epoch}]; !ok || !got.Equal(now.Add(-4*time.Minute)) {
		t.Fatalf("the current epoch's first sight was reset: %v %v", got, ok)
	}
	if _, ok := st.clock.firstSeen[tenantEpochKey{group: fresh.UID, epoch: a.epoch}]; ok {
		t.Fatal("the wait was recorded under the snapshot's old epoch")
	}
}
