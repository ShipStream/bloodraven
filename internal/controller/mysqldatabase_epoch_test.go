package controller

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

var epochTestNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// epochTestGroup is a settled two-site group: iad active and writable,
// with a numbered failover record.
func epochTestGroup() *v1beta1.MysqlFailoverGroup {
	fg := &v1beta1.MysqlFailoverGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "g", Namespace: "ns", UID: types.UID("group-uid-1")},
		Spec: v1beta1.MysqlFailoverGroupSpec{Sites: []v1beta1.SiteSpec{
			{Name: "iad"}, {Name: "pdx"},
		}},
		Status: v1beta1.MysqlFailoverGroupStatus{
			ActiveSite:         "iad",
			TopologyGeneration: 7,
			Sites: []v1beta1.SiteStatus{
				{Name: "iad", State: v1beta1.SiteStateWritable, ServerUUID: "uuid-iad-1"},
				{Name: "pdx", State: v1beta1.SiteStateReadOnly, ServerUUID: "uuid-pdx-1"},
			},
		},
	}
	at := metav1.NewTime(epochTestNow.Add(-time.Hour))
	fg.Status.SetLastFailover(&at, "iad", "")
	fg.Status.SetLastFailoverSequence(3)
	return fg
}

func setActive(fg *v1beta1.MysqlFailoverGroup, site string, gen, seq int64, at time.Time) {
	fg.Status.ActiveSite = site
	fg.Status.TopologyGeneration = gen
	for i := range fg.Status.Sites {
		if fg.Status.Sites[i].Name == site {
			fg.Status.Sites[i].State = v1beta1.SiteStateWritable
		} else {
			fg.Status.Sites[i].State = v1beta1.SiteStateReadOnly
		}
	}
	t := metav1.NewTime(at)
	fg.Status.SetLastFailover(&t, site, "")
	fg.Status.SetLastFailoverSequence(seq)
}

func setServerUUID(fg *v1beta1.MysqlFailoverGroup, site, uuid string) {
	for i := range fg.Status.Sites {
		if fg.Status.Sites[i].Name == site {
			fg.Status.Sites[i].ServerUUID = uuid
		}
	}
}

func TestTenantAuthorityEpoch(t *testing.T) {
	base := epochTestGroup()
	a := computeTenantAuthority(base, epochTestNow)
	if !a.settled || !a.published || a.why != "" {
		t.Fatalf("base group: settled=%v published=%v why=%q", a.settled, a.published, a.why)
	}
	if len(a.epoch) != 32 || a.site != "iad" || a.serverUUID != "uuid-iad-1" {
		t.Fatalf("base authority = %+v", a)
	}

	seen := map[string]string{a.epoch: "base"}
	distinct := func(name string, fg *v1beta1.MysqlFailoverGroup) {
		t.Helper()
		e := computeTenantAuthority(fg, epochTestNow).epoch
		if prev, dup := seen[e]; dup {
			t.Errorf("%s has the same epoch as %s", name, prev)
		}
		seen[e] = name
	}

	// A->B->A with B coalesced away: the tenant reconciler never saw B,
	// the group is back on iad with the same server, yet the epoch moved.
	aba := epochTestGroup()
	setActive(aba, "pdx", 8, 4, epochTestNow.Add(-30*time.Minute))
	setActive(aba, "iad", 9, 5, epochTestNow.Add(-10*time.Minute))
	distinct("A->B->A", aba)

	// Failback onto a recloned server (same site, same record numbering
	// apart from the new server identity).
	recloned := epochTestGroup()
	setServerUUID(recloned, "iad", "uuid-iad-2")
	distinct("recloned", recloned)

	// Same-site in-place restore.
	restored := epochTestGroup()
	restored.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{ConfirmTokenUsed: "2026-12-01T10:00:00Z"}
	distinct("restoreInPlace", restored)
	restored2 := restored.DeepCopy()
	restored2.Status.RestoreInPlace.ConfirmTokenUsed = "2026-12-01T11:00:00Z"
	distinct("second restoreInPlace", restored2)

	// initFromBackup completion identity.
	initRestore := epochTestGroup()
	done := metav1.NewTime(epochTestNow.Add(-2 * time.Hour))
	initRestore.Status.Restore = &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhaseSucceeded, JobUID: "job-1", CompletionTime: &done}
	distinct("initFromBackup", initRestore)

	// Recreated group.
	recreated := epochTestGroup()
	recreated.UID = "group-uid-2"
	distinct("recreated", recreated)

	// Legacy unnumbered records: time and target identify the promotion.
	legacy1 := epochTestGroup()
	legacy1.Status.LastFailover.Sequence = 0
	distinct("legacy record", legacy1)
	legacy2 := legacy1.DeepCopy()
	at := metav1.NewTime(epochTestNow.Add(-20 * time.Minute))
	legacy2.Status.SetLastFailover(&at, "iad", "")
	distinct("second legacy record", legacy2)

	// Heartbeat fields do not change the epoch.
	beat := epochTestGroup()
	seenAt := metav1.NewTime(epochTestNow)
	lag := int64(4)
	for i := range beat.Status.Sites {
		beat.Status.Sites[i].LastSeenTime = &seenAt
		beat.Status.Sites[i].GtidExecuted = "uuid:1-100"
		beat.Status.Sites[i].SecondsBehindSource = &lag
	}
	beat.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}}
	beat.Status.LastFailover.PromotionGtidExecuted = "uuid:1-90"
	if e := computeTenantAuthority(beat, epochTestNow).epoch; e != a.epoch {
		t.Error("heartbeat fields changed the epoch")
	}
}

func TestTenantAuthoritySettled(t *testing.T) {
	cases := []struct {
		name      string
		mutate    func(*v1beta1.MysqlFailoverGroup)
		published bool
		settled   bool
	}{
		{"settled", func(*v1beta1.MysqlFailoverGroup) {}, true, true},
		{"no active site", func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.ActiveSite = "" }, false, false},
		{"no server uuid", func(fg *v1beta1.MysqlFailoverGroup) { setServerUUID(fg, "iad", "") }, false, false},
		{"not writable", func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.Sites[0].State = v1beta1.SiteStateUnreachable }, false, false},
		{"unpublished promotion", func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Annotations = map[string]string{
				v1beta1.LastFailoverAnnotation:       epochTestNow.Add(-time.Minute).Format(time.RFC3339),
				v1beta1.LastFailoverTargetAnnotation: "pdx",
			}
		}, false, false},
		{"planned fence", func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseFencing}
		}, true, false},
		{"restore fence", func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{}
			fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{Phase: v1beta1.RestoreInPlaceRestoring}
		}, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fg := epochTestGroup()
			tc.mutate(fg)
			a := computeTenantAuthority(fg, epochTestNow)
			if a.published != tc.published || a.settled != tc.settled {
				t.Fatalf("published=%v settled=%v (why %q), want %v/%v", a.published, a.settled, a.why, tc.published, tc.settled)
			}
			if !a.settled && a.why == "" {
				t.Error("an unsettled authority must say why")
			}
		})
	}
}

func TestTenantAuthorityChangedPredicate(t *testing.T) {
	p := tenantAuthorityChangedPredicate(func() time.Time { return epochTestNow })
	planned := func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{Phase: v1beta1.PlannedFailoverPhaseFencing}
	}
	// The poll's view of a planned write pause: the fenced source is
	// read-only, so no site is writable and no active site is published,
	// and Ready says why.
	paused := func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Status.ActiveSite = ""
		for i := range fg.Status.Sites {
			fg.Status.Sites[i].State = v1beta1.SiteStateReadOnly
		}
		fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse,
			Reason: v1beta1.ReasonPlannedWritePause, Message: "maintenance handoff"}}
	}
	both := func(fs ...func(*v1beta1.MysqlFailoverGroup)) func(*v1beta1.MysqlFailoverGroup) {
		return func(fg *v1beta1.MysqlFailoverGroup) {
			for _, f := range fs {
				f(fg)
			}
		}
	}
	promoted := func(fg *v1beta1.MysqlFailoverGroup) { setActive(fg, "pdx", 8, 4, epochTestNow.Add(-time.Minute)) }
	healthy := func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1beta1.ReasonHealthy}}
	}
	outage := func(fg *v1beta1.MysqlFailoverGroup) {
		fg.Status.ActiveSite = ""
		fg.Status.Sites[0].State = v1beta1.SiteStateUnreachable
		fg.Status.Conditions = []metav1.Condition{{Type: v1beta1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1beta1.ReasonNoWritablePrimary}}
	}
	cases := []struct {
		name     string
		old, new func(*v1beta1.MysqlFailoverGroup)
		fire     bool
	}{
		{"handoff pause entered (no active site)", nil, paused, false},
		{"planned run's source fenced (no active site)", planned, both(planned, paused), false},
		{"target published under the planned fence", both(planned, paused), both(planned, paused, promoted), false},
		{"planned fence lifted with the target published", both(planned, paused, promoted), both(promoted, healthy), true},
		{"handoff pause ended on the promoted site", paused, both(promoted, healthy), true},
		{"handoff pause ended on the same site", paused, healthy, true},
		{"outage: active site lost without a pause", nil, outage, true},
		// A handoff that publishes the promoted site inside the pause and
		// clears the pause in a separate write: the first write does not
		// fire, the second must (it changes neither epoch nor published).
		{"handoff publishes the target inside the pause", paused, both(paused, promoted), false},
		{"handoff clears the pause after publishing the target", both(paused, promoted), both(promoted, healthy), true},
		{"heartbeat only", nil, func(fg *v1beta1.MysqlFailoverGroup) {
			now := metav1.NewTime(epochTestNow)
			fg.Status.Sites[0].LastSeenTime = &now
			fg.Status.Sites[1].GtidExecuted = "x:1-9"
			fg.Status.ObservedGeneration++
		}, false},
		{"promotion", nil, func(fg *v1beta1.MysqlFailoverGroup) {
			setActive(fg, "pdx", 8, 4, epochTestNow.Add(-time.Minute))
		}, true},
		{"reclone of the active site", nil, func(fg *v1beta1.MysqlFailoverGroup) { setServerUUID(fg, "iad", "uuid-iad-2") }, true},
		{"active site becomes writable (settles)", func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Status.Sites[0].State = v1beta1.SiteStateReadOnly
		}, nil, true},
		{"replica state change", nil, func(fg *v1beta1.MysqlFailoverGroup) { fg.Status.Sites[1].State = v1beta1.SiteStateUnreachable }, false},
		{"planned fence entered", nil, planned, false},
		{"planned fence left", planned, nil, true},
		{"restore fence entered", nil, func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.RestoreInPlace = &v1beta1.RestoreInPlaceSpec{}
		}, true},
		{"reserved secret change", nil, func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.Credentials.AppSecretName = "app-secret"
		}, true},
		{"out-of-band record of another target", nil, func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Annotations = map[string]string{
				v1beta1.LastFailoverAnnotation:       epochTestNow.Add(-time.Minute).Format(time.RFC3339),
				v1beta1.LastFailoverTargetAnnotation: "pdx",
			}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldFG, newFG := epochTestGroup(), epochTestGroup()
			if tc.old != nil {
				tc.old(oldFG)
			}
			if tc.new != nil {
				tc.new(newFG)
			}
			if got := p.Update(event.UpdateEvent{ObjectOld: oldFG, ObjectNew: newFG}); got != tc.fire {
				t.Fatalf("fired=%v, want %v", got, tc.fire)
			}
		})
	}
}

// legacyHashFixture builds the inputs of the 7fda38a6 hash.
func legacyHashFixture(withUsers, withRestore bool) (*v1beta1.MysqlDatabase, *corev1.Secret, []tenantUserInput, *v1beta1.MysqlFailoverGroup) {
	mdb := &v1beta1.MysqlDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "ns", UID: "mdb-uid"},
		Spec: v1beta1.MysqlDatabaseSpec{
			FailoverGroupRef: v1beta1.LocalFailoverGroupRef{Name: "g"},
			DatabaseName:     "app_db",
			Owner:            v1beta1.MysqlDatabaseOwner{SecretName: "owner"},
			Grants:           []v1beta1.MysqlDatabaseGrant{{Username: "reader", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect}}},
		},
	}
	owner := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "owner", UID: "owner-uid", ResourceVersion: "41"}}
	var users []tenantUserInput
	if withUsers {
		entry := v1beta1.MysqlDatabaseUser{SecretName: "rw", Privileges: []v1beta1.MysqlPrivilege{v1beta1.PrivilegeSelect, v1beta1.PrivilegeInsert}}
		mdb.Spec.Users = []v1beta1.MysqlDatabaseUser{entry}
		users = []tenantUserInput{{
			entry: entry, username: "app_rw", password: "pw", hosts: defaultHosts,
			secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "rw", UID: "rw-uid", ResourceVersion: "7"}},
		}}
	}
	fg := epochTestGroup()
	if withRestore {
		fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{ConfirmTokenUsed: "2026-11-01T00:00:00Z"}
	}
	return mdb, owner, users, fg
}

// TestLegacyDatabaseHashV5Golden pins computeLegacyDatabaseHashV5 to values
// captured from release 7fda38a6's computeDatabaseHash on this fixture
// matrix. A failure means the frozen function changed: legacy Ready tenants
// would then be re-applied at upgrade instead of verified.
func TestLegacyDatabaseHashV5Golden(t *testing.T) {
	golden := map[string]string{
		"owner/iad":               "00d7ec24d281a163",
		"owner/pdx":               "ad8c71ae52a78550",
		"owner+users/iad":         "060587c57c9be94a",
		"owner+restore/iad":       "bec16c5c7490f0b3",
		"owner+users+restore/pdx": "858b81ee880e34b3",
	}
	cases := map[string]struct {
		users, restore bool
		site           string
	}{
		"owner/iad":               {false, false, "iad"},
		"owner/pdx":               {false, false, "pdx"},
		"owner+users/iad":         {true, false, "iad"},
		"owner+restore/iad":       {false, true, "iad"},
		"owner+users+restore/pdx": {true, true, "pdx"},
	}
	for name, tc := range cases {
		mdb, owner, users, fg := legacyHashFixture(tc.users, tc.restore)
		got, err := computeLegacyDatabaseHashV5(mdb, owner, users, fg, tc.site)
		if err != nil {
			t.Fatal(err)
		}
		if got != golden[name] {
			t.Errorf("%s: legacy hash %s, want %s", name, got, golden[name])
		}
	}
}

func TestLegacyHashRecognition(t *testing.T) {
	mdb, owner, users, fg := legacyHashFixture(true, false)
	stamp := func(site string) {
		h, err := computeLegacyDatabaseHashV5(mdb, owner, users, fg, site)
		if err != nil {
			t.Fatal(err)
		}
		mdb.Status.LastAppliedHash = h
	}

	// Recorded site first.
	stamp("pdx")
	mdb.Status.ActiveSite = "pdx"
	if site, ok, _ := legacyHashMatch(mdb, owner, users, fg); !ok || site != "pdx" {
		t.Fatalf("recorded site: %q %v", site, ok)
	}
	// A recorded site that left spec still matches.
	fg2 := fg.DeepCopy()
	fg2.Spec.Sites = fg2.Spec.Sites[:1]
	if site, ok, _ := legacyHashMatch(mdb, owner, users, fg2); !ok || site != "pdx" {
		t.Fatalf("recorded site outside spec: %q %v", site, ok)
	}
	// No recorded site: every spec site is tried.
	mdb.Status.ActiveSite = ""
	if site, ok, _ := legacyHashMatch(mdb, owner, users, fg); !ok || site != "pdx" {
		t.Fatalf("spec sites: %q %v", site, ok)
	}

	// Wrong inputs are rejected.
	reject := func(name string, f func()) {
		t.Helper()
		m2, o2, u2, g2 := mdb.DeepCopy(), owner.DeepCopy(), users, fg.DeepCopy()
		mdb, owner, fg = m2, o2, g2
		f()
		if _, ok, _ := legacyHashMatch(mdb, owner, u2, fg); ok {
			t.Errorf("%s: legacy hash still matched", name)
		}
	}
	saved := *mdb.DeepCopy()
	reject("spec change", func() { mdb.Spec.DatabaseName = "other" })
	*mdb = saved
	reject("owner secret revision", func() { owner.ResourceVersion = "42" })
	owner.ResourceVersion = "41"
	reject("recreated group", func() { fg.UID = "other" })
	fg.UID = "group-uid-1"
	reject("restore completed", func() {
		fg.Status.RestoreInPlace = &v1beta1.RestoreInPlaceStatus{ConfirmTokenUsed: "2026-12-01T00:00:00Z"}
	})
	fg.Status.RestoreInPlace = nil
	reject("site not in spec and not recorded", func() { fg.Spec.Sites = fg.Spec.Sites[:1] })
	fg.Spec.Sites = epochTestGroup().Spec.Sites
	reject("receipt present", func() { mdb.Status.VerifiedEpoch = "e" })
	mdb.Status.VerifiedEpoch = ""

	// The new hash is 32 hex digits and never a legacy value.
	h, err := computeTenantInputsHash(mdb, owner, users, fg)
	if err != nil || len(h) != 32 {
		t.Fatalf("inputs hash %q, %v", h, err)
	}
	fg3 := fg.DeepCopy()
	setActive(fg3, "pdx", 9, 9, epochTestNow)
	if h2, _ := computeTenantInputsHash(mdb, owner, users, fg3); h2 != h {
		t.Error("the inputs hash depends on the active site")
	}
}
