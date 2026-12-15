package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/state"
)

// --- the seal gate's predicate --------------------------------------

func TestInnoDBMasterKeyGate(t *testing.T) {
	yes, no := new(true), new(false)
	otherUUID := []byte(`{"version":"1.0","elements":[{"data_id":"INNODBKey-uuid-a-1"},{"data_id":"MySQLReplicationKey_uuid-b_1"}]}`)
	ownUUID := []byte(`{"version":"1.0","elements":[{"data_id":"INNODBKey-uuid-b-1"}]}`)
	tests := []struct {
		name     string
		reported bool
		verdict  *bool
		uuid     string
		escrowed []byte
		want     bool
		why      string
	}{
		{"default coverage, usable", true, yes, "uuid-b", defaultCoverageKeyring("uuid-b"), true, ""},
		{"binlog key only, sidecar says not usable", true, no, "uuid-b", binlogOnlyKeyring("uuid-b"), false, "no usable InnoDB master key"},
		{"sidecar says not usable although bytes hold a key", true, no, "uuid-b", otherUUID, false, "no usable InnoDB master key"},
		{"usable verdict but the escrow holds no key", true, yes, "uuid-b", binlogOnlyKeyring("uuid-b"), false, "escrowed keyring holds none"},
		{"usable verdict, clone recipient with a donor-uuid key", true, yes, "uuid-b", otherUUID, true, ""},
		{"usable verdict, unparseable escrow", true, yes, "uuid-b", []byte("not json"), false, "cannot be read"},
		// F2: a sidecar that reports the verdict and cannot tell right
		// now blocks, whatever the bytes hold: a previous identity's key
		// is exactly what a bytes check would wrongly accept.
		{"reported unknown, previous identity's key", true, nil, "", otherUUID, false, "waiting for the sidecar to determine"},
		{"reported unknown, own key", true, nil, "uuid-b", ownUUID, false, "waiting for the sidecar to determine"},
		// A sidecar that predates the verdict: any InnoDB master key in
		// the bytes (the documented upgrade-window residual).
		{"old sidecar, any key", false, nil, "", otherUUID, true, ""},
		{"old sidecar, binlog key only", false, nil, "", binlogOnlyKeyring("x"), false, "holds no InnoDB master key"},
		{"old sidecar, unparseable escrow", false, nil, "", []byte("real-keyring"), false, "cannot be read"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			live := &mysql.KeyringStatus{InnoDBMasterKey: tt.verdict, ServerUUID: tt.uuid, InnoDBMasterKeyReported: tt.reported}
			ok, why := innodbMasterKeyGate(live, tt.escrowed)
			if ok != tt.want || !strings.Contains(why, tt.why) {
				t.Fatalf("gate = %v, %q; want %v with %q", ok, why, tt.want, tt.why)
			}
		})
	}
}

func TestSealedSiteKeyless(t *testing.T) {
	keyless, keyed := binlogOnlyKeyring("dc2"), defaultCoverageKeyring("dc2")
	for _, tc := range []struct {
		name                string
		live                *mysql.KeyringStatus
		bytes               []byte
		wantKeyless, wantOK bool
	}{
		{"no live view", nil, keyless, false, false},
		{"reported unknown", &mysql.KeyringStatus{InnoDBMasterKeyReported: true}, keyless, false, false},
		{"reported keyless", &mysql.KeyringStatus{InnoDBMasterKeyReported: true, InnoDBMasterKey: new(false)}, keyed, true, true},
		{"reported usable", &mysql.KeyringStatus{InnoDBMasterKeyReported: true, InnoDBMasterKey: new(true)}, keyless, false, true},
		{"old sidecar, no key in bytes", &mysql.KeyringStatus{}, keyless, true, true},
		{"old sidecar, key in bytes", &mysql.KeyringStatus{}, keyed, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k, ok := sealedSiteKeyless(tc.bytes, tc.live)
			if k != tc.wantKeyless || ok != tc.wantOK {
				t.Fatalf("sealedSiteKeyless = %v, %v; want %v, %v", k, ok, tc.wantKeyless, tc.wantOK)
			}
		})
	}
}

// --- the seal gate in the reconcile pass ----------------------------

// keyLive is a live keyring view whose sidecar reports the InnoDB master
// key verdict usable (nil: a sidecar that predates the field).
func keyLive(raw []byte, readOnly bool, usable *bool) *mysql.KeyringStatus {
	s := liveKeyring(keyringDigest(raw), readOnly)
	s.InnoDBMasterKey = usable
	s.InnoDBMasterKeyReported = usable != nil
	return s
}

// healthyPoll is the cross-site evaluation of a poll that observed one
// healthy writable primary: key creation's window is open.
var healthyPoll = state.CrossSiteAction{Reason: state.ReasonHealthy}

// gateRunner returns a runner with a registered manager for fg.
func gateRunner(t *testing.T, fg *v1beta1.MysqlFailoverGroup) (*TopologyManagerRunner, *TopologyManager) {
	t.Helper()
	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	runner.registerManager(FailoverGroupNamespacedName(fg), &managedTopology{tm: tm})
	return runner, tm
}

// bootstrapping marks fg's sites as unsealed for their first escrow, as a
// group that is serving holds them (a group with an active site and no
// encryption status is an adoption the reconciler refuses).
func bootstrapping(fg *v1beta1.MysqlFailoverGroup, sites ...string) {
	st := &v1beta1.EncryptionAtRestStatus{}
	for _, s := range sites {
		st.Sites = append(st.Sites, v1beta1.SiteEncryptionStatus{
			Name: s, Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonBootstrap,
		})
	}
	fg.Status.EncryptionAtRest = st
}

func requestedFollowerKeys(tm *TopologyManager) []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.followerKeyRequestedSitesLocked()
}

// createRequests are follower key creation requests for sites.
func createRequests(sites ...string) []followerKeyRequest {
	reqs := make([]followerKeyRequest, 0, len(sites))
	for _, site := range sites {
		reqs = append(reqs, followerKeyRequest{Site: site, Kind: followerKeyCreate})
	}
	return reqs
}

// A follower whose keyring holds only the binary log key (coverage with
// redoLog and undoLog off) is escrowed but not sealed, the operator is
// asked to create its key, and it seals once its escrowed keyring holds
// one; the request is then withdrawn.
func TestReconcileEncryption_SealGateHoldsKeylessFollowerUntilItHasAKey(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	bootstrapping(fg, "dc1", "dc2")
	primaryKeys, keyless := defaultCoverageKeyring("dc1"), binlogOnlyKeyring("dc2")
	live := map[string]*mysql.KeyringStatus{
		"dc1": keyLive(primaryKeys, false, new(true)),
		"dc2": keyLive(keyless, false, new(false)),
	}
	r, c := encReconciler(t, scriptedKeyring(live), fg, unsealedDeployment(fg, "dc1"), unsealedDeployment(fg, "dc2"))
	runner, tm := gateRunner(t, fg)
	r.Runner = runner
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for site, raw := range map[string][]byte{"dc1": primaryKeys, "dc2": keyless} {
		if _, err := store.put(ctx, fg, site, raw); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if s := siteStatus(fg, "dc1"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc1 = %s (%s), want Escrowed: a site with a key is not delayed", s.Phase, s.Message)
	}
	s := siteStatus(fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseUnsealed || !strings.Contains(s.Message, masterKeyGateMarker) ||
		!strings.Contains(s.Message, "the operator is creating it on this follower") {
		t.Fatalf("dc2 = %s (%s), want Unsealed and held for its InnoDB master key", s.Phase, s.Message)
	}
	if fg.SiteKeyringSealed("dc2") {
		t.Fatal("dc2 renders the sealed keyring without an InnoDB master key")
	}
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("follower key requests = %v, want [dc2]", got)
	}

	// The manager's attempt failed: the message says so.
	tm.recordFollowerMasterKeyOutcome("dc2", mysql.FollowerMasterKeyResult{}, errors.New("access denied"))
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if s := siteStatus(fg, "dc2"); !strings.Contains(s.Message, "last attempt to create it on this follower failed: access denied") {
		t.Fatalf("dc2 message = %q, want the failed attempt", s.Message)
	}

	// The key exists; the sidecar escrows the new keyring.
	withKey := defaultCoverageKeyring("dc2")
	live["dc2"] = keyLive(withKey, false, new(true))
	if _, err := store.put(ctx, fg, "dc2", withKey); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed || s.KeyringVersion != 2 {
		t.Fatalf("dc2 = %s v%d (%s), want Escrowed v2", s.Phase, s.KeyringVersion, s.Message)
	}
	if got := requestedFollowerKeys(tm); len(got) != 0 {
		t.Fatalf("follower key requests = %v after dc2 got its key, want none", got)
	}
}

// The default path: with the default coverage every site has its key from
// its first start, so the gate seals on the first pass that matches the
// escrow, whether or not the sidecar reports the verdict, and asks the
// topology manager for nothing.
func TestReconcileEncryption_SealGateDoesNotDelayDefaultCoverage(t *testing.T) {
	for _, verdict := range []*bool{new(true), nil} {
		t.Run(fmt.Sprintf("verdict=%v", verdict != nil), func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			bootstrapping(fg, "dc1", "dc2")
			raw := map[string][]byte{"dc1": defaultCoverageKeyring("dc1"), "dc2": defaultCoverageKeyring("dc2")}
			r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{
				"dc1": keyLive(raw["dc1"], false, verdict),
				"dc2": keyLive(raw["dc2"], false, verdict),
			}), fg, unsealedDeployment(fg, "dc1"), unsealedDeployment(fg, "dc2"))
			runner, tm := gateRunner(t, fg)
			r.Runner = runner
			store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
			for site, b := range raw {
				if _, err := store.put(ctx, fg, site, b); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			for _, site := range []string{"dc1", "dc2"} {
				if s := siteStatus(fg, site); s.Phase != v1beta1.KeyringPhaseEscrowed || !fg.SiteKeyringSealed(site) {
					t.Fatalf("%s = %s (%s), want Escrowed on the first pass", site, s.Phase, s.Message)
				}
			}
			if got := requestedFollowerKeys(tm); len(got) != 0 {
				t.Fatalf("follower key requests = %v, want none", got)
			}
		})
	}
}

// The active primary's key is its sidecar's job: the gate holds it, and
// asks the topology manager for nothing.
func TestReconcileEncryption_SealGateLeavesThePrimaryToItsSidecar(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	bootstrapping(fg, "dc1")
	keyless := binlogOnlyKeyring("dc1")
	r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{
		"dc1": keyLive(keyless, false, new(false)),
	}), fg, unsealedDeployment(fg, "dc1"))
	runner, tm := gateRunner(t, fg)
	r.Runner = runner
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(ctx, fg, "dc1", keyless); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(fg, "dc1"); s.Phase != v1beta1.KeyringPhaseUnsealed || !strings.Contains(s.Message, "the sidecar creates the primary's key") {
		t.Fatalf("dc1 = %s (%s), want held for its sidecar", s.Phase, s.Message)
	}
	if got := requestedFollowerKeys(tm); len(got) != 0 {
		t.Fatalf("follower key requests = %v, want none for the primary", got)
	}
}

// A site an abandoned clone left on the writable keyring is resealed by the
// ordered update; the gate does not hold it (the sealed check reports it if
// it lacks a key).
func TestReconcileEncryption_SealGateExemptsCloneAbandoned(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	keyless := binlogOnlyKeyring("dc2")
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonCloneAbandoned},
	}}
	r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{
		"dc2": keyLive(keyless, false, new(false)),
	}), fg, unsealedDeployment(fg, "dc2"))
	runner, tm := gateRunner(t, fg)
	r.Runner = runner
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(ctx, fg, "dc2", keyless); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %s (%s), want Escrowed: CloneAbandoned is exempt", s.Phase, s.Message)
	}
	// F12: exempt from the seal, but the follower still gets its key
	// before the ordered update reseals it, and keeps the request while
	// Escrowed with its pod on the writable keyring.
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("follower key requests = %v, want [dc2]", got)
	}
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %s (%s) on the second pass, want Escrowed", s.Phase, s.Message)
	}
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("follower key requests on the Escrowed pass = %v, want [dc2]", got)
	}
}

// A site held past keyring.escrowTimeout goes Failed and raises the
// timeout Warning, keeps the writable rendering, and still seals once its
// key appears.
func TestReconcileEncryption_SealGateDeadlineFailsThenRecovers(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{EscrowTimeout: &metav1.Duration{Duration: time.Second}}
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonBootstrap, UnsealTime: &old},
	}}
	keyless := binlogOnlyKeyring("dc2")
	live := map[string]*mysql.KeyringStatus{"dc2": keyLive(keyless, false, new(false))}
	r, c := encReconciler(t, scriptedKeyring(live), fg, unsealedDeployment(fg, "dc2"))
	rec := record.NewFakeRecorder(20)
	r.Recorder = rec
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(ctx, fg, "dc2", keyless); err != nil {
		t.Fatal(err)
	}
	requeue, err := r.reconcileEncryptionAtRest(ctx, fg)
	if err != nil {
		t.Fatal(err)
	}
	s := siteStatus(fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseFailed || !strings.Contains(s.Message, masterKeyGateMarker) {
		t.Fatalf("dc2 = %s (%s), want Failed naming the missing key", s.Phase, s.Message)
	}
	if fg.SiteKeyringSealed("dc2") {
		t.Fatal("a Failed unsealed site must keep the writable rendering")
	}
	if requeue == 0 {
		t.Fatal("a held site must be requeued")
	}
	if events := drainEvents(rec); !slices.ContainsFunc(events, func(e string) bool {
		return strings.HasPrefix(e, "Warning "+v1beta1.EventKeyringEscrowTimedOut+" ")
	}) {
		t.Fatalf("events = %q, want %s", events, v1beta1.EventKeyringEscrowTimedOut)
	}

	withKey := defaultCoverageKeyring("dc2")
	live["dc2"] = keyLive(withKey, false, new(true))
	if _, err := store.put(ctx, fg, "dc2", withKey); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %s (%s), want Escrowed once it has a key", s.Phase, s.Message)
	}
}

// A site that reached Escrowed without a key (under an operator release
// without the gate) goes back to Unsealed while its seal roll has not
// happened; a CloneAbandoned one is left to the ordered update.
func TestReconcileEncryption_EscrowedKeylessSiteRewindsBeforeItsSealRoll(t *testing.T) {
	for _, reason := range []v1beta1.KeyringUnsealReason{v1beta1.UnsealReasonBootstrap, v1beta1.UnsealReasonCloneAbandoned} {
		t.Run(string(reason), func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			keyless := binlogOnlyKeyring("dc2")
			fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
				{Name: "dc2", Phase: v1beta1.KeyringPhaseEscrowed, UnsealReason: reason,
					KeyringSecret: "mysql-lion-dc2-keyring-v1", KeyringVersion: 1, KeyringDigest: keyringDigest(keyless)},
			}}
			r, _ := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{
				"dc2": keyLive(keyless, false, new(false)),
			}), fg, unsealedDeployment(fg, "dc2"))
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			s := siteStatus(fg, "dc2")
			if reason == v1beta1.UnsealReasonCloneAbandoned {
				if s.Phase != v1beta1.KeyringPhaseEscrowed {
					t.Fatalf("dc2 = %s (%s), want Escrowed kept for the ordered update", s.Phase, s.Message)
				}
				return
			}
			if s.Phase != v1beta1.KeyringPhaseUnsealed || !strings.Contains(s.Message, "no usable InnoDB master key") {
				t.Fatalf("dc2 = %s (%s), want Unsealed until it has a key", s.Phase, s.Message)
			}
			if fg.SiteKeyringSealed("dc2") {
				t.Fatal("dc2 still renders the sealed keyring")
			}
		})
	}
}

// --- detection of sealed sites without a key ------------------------

func TestReconcileEncryption_ReportsSealedSiteWithoutMasterKey(t *testing.T) {
	keyless, keyed := binlogOnlyKeyring("dc2"), defaultCoverageKeyring("dc2")
	tests := []struct {
		name    string
		sealed  []byte
		verdict *bool
		want    bool
	}{
		{"sidecar reports no usable key", keyless, new(false), true},
		{"old sidecar, sealed bytes hold no InnoDB key", keyless, nil, true},
		{"sidecar reports a usable key", keyed, new(true), false},
		{"old sidecar, sealed bytes hold a key", keyed, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
				{Name: "dc2", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-lion-dc2-keyring-v1",
					KeyringVersion: 1, KeyringDigest: keyringDigest(tt.sealed), Message: "sealed against mysql-lion-dc2-keyring-v1"},
			}}
			live := map[string]*mysql.KeyringStatus{"dc2": keyLive(tt.sealed, true, tt.verdict)}
			r, c := encReconciler(t, scriptedKeyring(live), fg, sealedDeployment(fg, "dc2", "mysql-lion-dc2-keyring-v1"))
			rec := record.NewFakeRecorder(20)
			r.Recorder = rec
			store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
			if _, err := store.put(ctx, fg, "dc2", tt.sealed); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { metrics.DeleteKeyringSiteMetrics(fg.Namespace, fg.Name, "dc2") })

			missingEvents := func() int {
				n := 0
				for _, e := range drainEvents(rec) {
					if strings.HasPrefix(e, "Warning "+v1beta1.EventKeyringMissingInnoDBMasterKey+" ") {
						n++
					}
				}
				return n
			}
			gauge := func() float64 {
				return testutil.ToFloat64(metrics.KeyringInnoDBMasterKeyMissing.WithLabelValues(fg.Namespace, fg.Name, "dc2"))
			}
			// Two passes, and one with the sidecar unreachable: one Event
			// per transition, and the verdict is kept while it cannot be
			// read again.
			for range 2 {
				if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
					t.Fatal(err)
				}
			}
			delete(live, "dc2")
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			s := siteStatus(fg, "dc2")
			if s.Phase != v1beta1.KeyringPhaseSealed {
				t.Fatalf("dc2 = %s (%s), want Sealed kept", s.Phase, s.Message)
			}
			wantEvents, wantGauge := 0, 0.0
			if tt.want {
				wantEvents, wantGauge = 1, 1
			}
			if got := missingEvents(); got != wantEvents {
				t.Fatalf("%s Events = %d, want %d", v1beta1.EventKeyringMissingInnoDBMasterKey, got, wantEvents)
			}
			if got := gauge(); got != wantGauge {
				t.Fatalf("missing-key gauge = %v, want %v", got, wantGauge)
			}
			if siteMissingInnoDBMasterKey(s) != tt.want {
				t.Fatalf("dc2 message = %q, missing-key note want %v", s.Message, tt.want)
			}
			if !tt.want {
				return
			}

			// Rotated: the site has a key now, and the note clears.
			live["dc2"] = keyLive(tt.sealed, true, new(true))
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			if s := siteStatus(fg, "dc2"); siteMissingInnoDBMasterKey(s) || gauge() != 0 {
				t.Fatalf("dc2 message %q, gauge %v after it got a key; want the note cleared and 0", s.Message, gauge())
			}
		})
	}
}

// A deferred rotation of a sealed keyless site rewrites its message every
// pass; the missing-key note must survive it, or the Event repeats on
// every requeue.
func TestReconcileEncryption_MissingKeyNoteSurvivesDeferredRotation(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	fg.Status.UpdatePhase = "Updating"
	fg.Annotations = map[string]string{v1beta1.RotateKeyringAnnotation: "dc2"}
	keyless := binlogOnlyKeyring("dc2")
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-lion-dc2-keyring-v1",
			KeyringVersion: 1, KeyringDigest: keyringDigest(keyless)},
	}}
	r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{
		"dc2": keyLive(keyless, true, new(false)),
	}), fg, sealedDeployment(fg, "dc2", "mysql-lion-dc2-keyring-v1"))
	rec := record.NewFakeRecorder(50)
	r.Recorder = rec
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(ctx, fg, "dc2", keyless); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { metrics.DeleteKeyringSiteMetrics(fg.Namespace, fg.Name, "dc2") })
	for range 3 {
		if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	for _, e := range drainEvents(rec) {
		if strings.HasPrefix(e, "Warning "+v1beta1.EventKeyringMissingInnoDBMasterKey+" ") {
			n++
		}
	}
	s := siteStatus(fg, "dc2")
	if n != 1 || !siteMissingInnoDBMasterKey(s) || !strings.Contains(s.Message, rotationDeferredNote) {
		t.Fatalf("events = %d, message = %q; want one Event and both notes", n, s.Message)
	}
}

// --- the topology manager's key creation ----------------------------

// keyMySQL is a site checker that can create a follower's InnoDB master
// key. Each call records whether the follower-mutation gate was held and
// how many times super_read_only had been set before it.
type keyMySQL struct {
	*mockMySQL
	tm *TopologyManager

	mu       sync.Mutex
	calls    int
	gateHeld []bool
	sroSetsB []int
	results  []keyResult
	// bounds records how long each call's context had left.
	bounds []time.Duration
	// hook, when set, runs inside each call (still in the gate).
	hook func()
}

type keyResult struct {
	res mysql.FollowerMasterKeyResult
	err error
}

func (k *keyMySQL) EnsureFollowerInnoDBMasterKey(ctx context.Context) (mysql.FollowerMasterKeyResult, error) {
	k.mockMySQL.mu.Lock()
	sroSets := k.mockMySQL.superReadOnlyCalls
	k.mockMySQL.mu.Unlock()
	k.mu.Lock()
	hook := k.hook
	k.mu.Unlock()
	if hook != nil {
		hook()
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.calls++
	k.gateHeld = append(k.gateHeld, k.tm != nil && k.tm.followerMutationGate.busy())
	k.sroSetsB = append(k.sroSetsB, sroSets)
	deadline, ok := ctx.Deadline()
	if !ok {
		return mysql.FollowerMasterKeyResult{}, errors.New("unbounded call")
	}
	k.bounds = append(k.bounds, time.Until(deadline))
	if len(k.results) == 0 {
		return mysql.FollowerMasterKeyResult{ServerUUID: "uuid-dc2", Created: true, FenceLifted: true, FenceRestored: true}, nil
	}
	r := k.results[0]
	k.results = k.results[1:]
	return r.res, r.err
}

func (k *keyMySQL) callCount() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.calls
}

// masterKeyTopology builds a manager whose dc1 is the writable primary and
// dc2 a healthy read-only replica, both able to create keys.
func masterKeyTopology(t *testing.T) (*TopologyManager, *keyMySQL, *keyMySQL) {
	t.Helper()
	healthy := &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}
	dc1 := &keyMySQL{mockMySQL: &mockMySQL{readOnly: false}}
	dc2 := &keyMySQL{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, replicaStatusVal: healthy}}
	cfg := testTopologyConfig()
	cfg.Namespace = "keys-" + strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-")
	tm := NewTopologyManager(cfg, []mysql.Checker{dc1, dc2}, NewFailoverController(testLogger()), nil, nil, BootstrapConfig{},
		newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	tm.failoverCooldown = 0
	dc1.tm, dc2.tm = tm, tm
	now := tm.clock.Now()
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[0].lastSeen = state.StateWritable, now
	tm.sites[1].state, tm.sites[1].lastSeen = state.StateReadOnly, now
	tm.sites[1].sourceConvergenceState = sourceConvergenceConverged
	tm.lastActiveSite = "dc1"
	tm.mu.Unlock()
	t.Cleanup(func() {
		metrics.KeyringInnoDBMasterKeyCreationsTotal.DeletePartialMatch(map[string]string{"namespace": cfg.Namespace})
	})
	return tm, dc1, dc2
}

// The poll creates a requested follower's key once, inside the
// follower-mutation gate and bounded, and counts it.
func TestPoll_CreatesRequestedFollowerMasterKeyUnderTheGate(t *testing.T) {
	tm, dc1, dc2 := masterKeyTopology(t)
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	tm.Poll(context.Background())

	if got := dc2.callCount(); got != 1 {
		t.Fatalf("dc2 key creations = %d, want 1", got)
	}
	if !dc2.gateHeld[0] {
		t.Fatal("the key was created outside the follower-mutation gate")
	}
	if dc1.callCount() != 0 {
		t.Fatal("the primary was asked to create a follower key")
	}
	if got := testutil.ToFloat64(metrics.KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues(tm.cfg.Namespace, "lion", "dc2", "success")); got != 1 {
		t.Fatalf("creations{outcome=success} = %v, want 1", got)
	}

	// Withdrawn: nothing more.
	tm.SetFollowerKeyRequests(nil)
	tm.Poll(context.Background())
	if got := dc2.callCount(); got != 1 {
		t.Fatalf("dc2 key creations after withdrawal = %d, want 1", got)
	}
}

// Every flow that owns the sites keeps the key creation out: the
// handoffs the gate suppresses, and the site states it must not touch.
func TestEnsureFollowerMasterKeys_StaysOutOfOtherFlows(t *testing.T) {
	conds := append([]struct {
		name  string
		set   func(tm *TopologyManager)
		clear func(tm *TopologyManager)
	}{}, handoffConditions...)
	conds = append(conds,
		struct {
			name  string
			set   func(tm *TopologyManager)
			clear func(tm *TopologyManager)
		}{"clone into the site", func(tm *TopologyManager) {
			tm.bootstrapRecipient, tm.bootstrapPhase = "dc2", BootstrapPhaseCloning
		}, func(tm *TopologyManager) { tm.bootstrapRecipient, tm.bootstrapPhase = "", "" }},
		struct {
			name  string
			set   func(tm *TopologyManager)
			clear func(tm *TopologyManager)
		}{"site held for a clone", func(tm *TopologyManager) { tm.cloneHeldSites = []string{"dc2"} },
			func(tm *TopologyManager) { tm.cloneHeldSites = nil }},
		struct {
			name  string
			set   func(tm *TopologyManager)
			clear func(tm *TopologyManager)
		}{"old primary under recovery", func(tm *TopologyManager) {
			tm.recovery["dc2"] = &siteRecovery{state: v1beta1.RecoveryStateInProgress}
		}, func(tm *TopologyManager) { delete(tm.recovery, "dc2") }},
		struct {
			name  string
			set   func(tm *TopologyManager)
			clear func(tm *TopologyManager)
		}{"site unreachable", func(tm *TopologyManager) { tm.sites[1].probeFailed = true },
			func(tm *TopologyManager) { tm.sites[1].probeFailed = false }},
		struct {
			name  string
			set   func(tm *TopologyManager)
			clear func(tm *TopologyManager)
		}{"site observed writable", func(tm *TopologyManager) { tm.sites[1].state = state.StateWritable },
			func(tm *TopologyManager) { tm.sites[1].state = state.StateReadOnly }},
		struct {
			name  string
			set   func(tm *TopologyManager)
			clear func(tm *TopologyManager)
		}{"site recorded as the active site", func(tm *TopologyManager) { tm.lastActiveSite = "dc2" },
			func(tm *TopologyManager) { tm.lastActiveSite = "dc1" }},
	)
	for _, tc := range conds {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, dc2 := masterKeyTopology(t)
			tm.SetFollowerKeyRequests(createRequests("dc2"))
			tm.mu.Lock()
			tc.set(tm)
			tm.mu.Unlock()
			tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
			if got := dc2.callCount(); got != 0 {
				t.Fatalf("key creations while %s = %d, want 0", tc.name, got)
			}
			tm.mu.Lock()
			tc.clear(tm)
			tm.mu.Unlock()
			tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
			if got := dc2.callCount(); got != 1 {
				t.Fatalf("key creations once %s ended = %d, want 1", tc.name, got)
			}
		})
	}
}

// The active primary is never a target, even when requested.
func TestEnsureFollowerMasterKeys_NeverOnTheActivePrimary(t *testing.T) {
	tm, dc1, _ := masterKeyTopology(t)
	tm.SetFollowerKeyRequests(createRequests("dc1"))
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if got := dc1.callCount(); got != 0 {
		t.Fatalf("key creations on the active primary = %d, want 0", got)
	}
}

// A failed attempt is counted, reported to the reconciler, and retried
// after the delay, not every poll.
func TestEnsureFollowerMasterKeys_FailureBacksOff(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	dc2.results = []keyResult{{err: mysql.ErrKeyringSealed}}
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if got := dc2.callCount(); got != 1 {
		t.Fatalf("attempts within the retry delay = %d, want 1", got)
	}
	if got := tm.FollowerKeyError("dc2"); !strings.Contains(got, "read-only") {
		t.Fatalf("last error = %q", got)
	}
	if got := testutil.ToFloat64(metrics.KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues(tm.cfg.Namespace, "lion", "dc2", "failure")); got != 1 {
		t.Fatalf("creations{outcome=failure} = %v, want 1", got)
	}
	tm.mu.Lock()
	tm.followerMasterKey.retryAt["dc2"] = time.Time{}
	tm.mu.Unlock()
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if got := dc2.callCount(); got != 2 {
		t.Fatalf("attempts after the retry delay = %d, want 2", got)
	}
	if got := tm.FollowerKeyError("dc2"); got != "" {
		t.Fatalf("last error after a success = %q, want none", got)
	}
}

// A fence the key creation could not confirm restored is restored on the
// next poll before anything else is done to the site, and no key is
// created there until it is.
func TestPoll_RestoresAnUnconfirmedFollowerFenceFirst(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	dc2.results = []keyResult{
		{res: mysql.FollowerMasterKeyResult{ServerUUID: "uuid-dc2", Created: true, FenceLifted: true},
			err: fmt.Errorf("%w: connection reset", mysql.ErrFenceNotRestored)},
		{res: mysql.FollowerMasterKeyResult{ServerUUID: "uuid-dc2"}},
	}
	dc2.mockMySQL.mu.Lock()
	dc2.mockMySQL.superReadOnly = false // what the lost restore left behind
	dc2.mockMySQL.mu.Unlock()
	tm.SetFollowerKeyRequests(createRequests("dc2"))

	tm.Poll(context.Background())
	if !tm.followerFenceOwed("dc2") {
		t.Fatal("an unconfirmed fence restore was not recorded")
	}
	if got := tm.FollowerKeyError("dc2"); got != "" {
		t.Fatalf("a created key is not a failure; last error = %q", got)
	}

	tm.Poll(context.Background())
	if tm.followerFenceOwed("dc2") {
		t.Fatal("the fence is still owed after a poll that could restore it")
	}
	dc2.mockMySQL.mu.Lock()
	sro, sets := dc2.mockMySQL.superReadOnly, dc2.mockMySQL.superReadOnlyCalls
	dc2.mockMySQL.mu.Unlock()
	if !sro || sets != 1 {
		t.Fatalf("super_read_only = %v after %d sets, want ON after 1", sro, sets)
	}
	if got := dc2.callCount(); got != 2 || dc2.sroSetsB[1] != 1 {
		t.Fatalf("calls = %d, super_read_only sets before the second = %v; want the fence restored first", got, dc2.sroSetsB)
	}
}

// A site promoted while its fence was owed is released from the
// obligation: its promotion owns its fence.
func TestRestoreOwedFollowerFences_DropsAPromotedSite(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	tm.mu.Lock()
	tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {}}
	tm.sites[0].state = state.StateReadOnly
	tm.sites[1].state = state.StateWritable
	tm.mu.Unlock()
	tm.restoreOwedFollowerFences(context.Background())
	if tm.followerFenceOwed("dc2") {
		t.Fatal("the promoted site still owes a fence")
	}
	dc2.mockMySQL.mu.Lock()
	sets := dc2.mockMySQL.superReadOnlyCalls
	dc2.mockMySQL.mu.Unlock()
	if sets != 0 {
		t.Fatalf("super_read_only set %d times on the new primary, want 0", sets)
	}
}

// A checker without the method (fakes, the DST model) is skipped.
func TestEnsureFollowerMasterKeys_SkipsCheckersWithoutTheMethod(t *testing.T) {
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[1].state = state.StateWritable, state.StateReadOnly
	tm.mu.Unlock()
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if tm.followerMutationGate.busy() {
		t.Fatal("the gate was left held")
	}
}

// --- runner plumbing -------------------------------------------------

func TestRunner_FollowerMasterKeySitesReachEveryManager(t *testing.T) {
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "lion"}
	var nilRunner *TopologyManagerRunner
	nilRunner.SetFollowerKeyRequests(nn, "", createRequests("dc2"))
	if nilRunner.FollowerKeyState(nn, "dc2").Running {
		t.Fatal("a nil runner reports a running manager")
	}

	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	runner.SetFollowerKeyRequests(nn, "", createRequests("dc2"))
	if runner.FollowerKeyState(nn, "dc2").Running {
		t.Fatal("no manager is registered yet")
	}
	first, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	runner.registerManager(nn, &managedTopology{tm: first})
	if got := requestedFollowerKeys(first); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("a manager registered after the request got %v, want [dc2]", got)
	}
	first.recordFollowerMasterKeyOutcome("dc2", mysql.FollowerMasterKeyResult{}, errors.New("boom"))
	if st := runner.FollowerKeyState(nn, "dc2"); !st.Running || st.LastError != "boom" {
		t.Fatalf("state = %+v; want running with the last error", st)
	}

	runner.SetFollowerKeyRequests(nn, "", nil)
	if got := requestedFollowerKeys(first); len(got) != 0 {
		t.Fatalf("withdrawal did not reach the running manager: %v", got)
	}
	if st := runner.FollowerKeyState(nn, "dc2"); st.LastError != "" {
		t.Fatalf("a withdrawn site keeps its last error %q", st.LastError)
	}
}

// --- review round 1 (F1-F14) -----------------------------------------

func countWarnings(events []string, reason string) int {
	n := 0
	for _, e := range events {
		if strings.HasPrefix(e, "Warning "+reason+" ") {
			n++
		}
	}
	return n
}

// F1: a clone recipient after NotifyCloneComplete (Unsealed, no reason,
// its pre-clone escrow recorded) that the seal gate holds past
// keyring.escrowTimeout must not go Failed: Failed with a KeyringSecret
// and no reason renders the sealed keyring, against the stale pre-clone
// escrow, and drops the site out of the follower key requests. It reports
// the timeout once, keeps its writable rendering and its request, and
// seals once its key appears.
func TestReconcileEncryption_SealGateTimeoutKeepsAPostCloneSiteWritable(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{EscrowTimeout: &metav1.Duration{Duration: time.Second}}
	preClone := defaultCoverageKeyring("previous-uuid")
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
		Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealTime: &old, Message: "clone bootstrap finished; resealing",
		KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(preClone),
	}}}
	keyless := binlogOnlyKeyring("dc2")
	live := map[string]*mysql.KeyringStatus{"dc2": keyLive(keyless, false, new(false))}
	r, c := encReconciler(t, scriptedKeyring(live), fg, unsealedDeployment(fg, "dc2"))
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for _, raw := range [][]byte{preClone, keyless} {
		if _, err := store.put(ctx, fg, "dc2", raw); err != nil {
			t.Fatal(err)
		}
	}
	runner, tm := gateRunner(t, fg)
	r.Runner = runner
	rec := record.NewFakeRecorder(50)
	r.Recorder = rec

	for pass := 1; pass <= 2; pass++ {
		if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
			t.Fatal(err)
		}
		s := siteStatus(fg, "dc2")
		if s.Phase != v1beta1.KeyringPhaseUnsealed || fg.SiteKeyringSealed("dc2") {
			t.Fatalf("pass %d: dc2 = %s (%s), sealed rendering %v; want Unsealed on the writable keyring",
				pass, s.Phase, s.Message, fg.SiteKeyringSealed("dc2"))
		}
		if !strings.HasPrefix(s.Message, escrowTimedOutPrefix) || !strings.Contains(s.Message, masterKeyGateMarker) {
			t.Fatalf("pass %d: dc2 message = %q, want the timeout and the missing key", pass, s.Message)
		}
		if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
			t.Fatalf("pass %d: follower key requests = %v, want [dc2]", pass, got)
		}
	}
	if n := countWarnings(drainEvents(rec), v1beta1.EventKeyringEscrowTimedOut); n != 1 {
		t.Fatalf("%s Events over two passes = %d, want 1", v1beta1.EventKeyringEscrowTimedOut, n)
	}

	withKey := defaultCoverageKeyring("dc2")
	cur, err := store.put(ctx, fg, "dc2", withKey)
	if err != nil {
		t.Fatal(err)
	}
	live["dc2"] = keyLive(withKey, false, new(true))
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed || s.KeyringSecret != cur.Name {
		t.Fatalf("dc2 = %s against %s (%s), want Escrowed against %s", s.Phase, s.KeyringSecret, s.Message, cur.Name)
	}
}

// F1, the predicate: a site that would render sealed if Failed keeps its
// phase; any other site still goes Failed.
func TestCheckEscrowDeadline_NeverFailsASiteIntoTheSealedRendering(t *testing.T) {
	fg := encTestFG()
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{EscrowTimeout: &metav1.Duration{Duration: time.Second}}
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	for _, tc := range []struct {
		name   string
		secret string
		reason v1beta1.KeyringUnsealReason
		want   v1beta1.SiteKeyringPhase
	}{
		{"recorded escrow, no reason", "mysql-lion-dc2-keyring-v1", "", v1beta1.KeyringPhaseUnsealed},
		{"recorded escrow, bootstrap", "mysql-lion-dc2-keyring-v1", v1beta1.UnsealReasonBootstrap, v1beta1.KeyringPhaseFailed},
		{"recorded escrow, rotation", "mysql-lion-dc2-keyring-v1", v1beta1.UnsealReasonRotation, v1beta1.KeyringPhaseFailed},
		{"no escrow, no reason", "", "", v1beta1.KeyringPhaseFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &v1beta1.SiteEncryptionStatus{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealTime: &old,
				KeyringSecret: tc.secret, UnsealReason: tc.reason, Message: "waiting"}
			checkEscrowDeadline(fg, s)
			if s.Phase != tc.want || !strings.HasPrefix(s.Message, escrowTimedOutPrefix) {
				t.Fatalf("phase %s (%s), want %s with the timeout", s.Phase, s.Message, tc.want)
			}
		})
	}
}

// F2: the Escrowed rewind before the seal roll runs the seal gate on the
// escrow it would seal, not only on an explicit "no key": a sidecar that
// predates the verdict is judged on the bytes, and one that cannot tell
// right now holds the seal too.
func TestReconcileEncryption_EscrowedRewindRunsTheSealGateOnTheRecordedEscrow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		escrow  []byte
		live    func(raw []byte) *mysql.KeyringStatus
		rewinds bool
	}{
		{"old sidecar, binlog keys only", binlogOnlyKeyring("dc2"), func(raw []byte) *mysql.KeyringStatus { return keyLive(raw, false, nil) }, true},
		{"old sidecar, InnoDB key", defaultCoverageKeyring("dc2"), func(raw []byte) *mysql.KeyringStatus { return keyLive(raw, false, nil) }, false},
		{"sidecar cannot tell yet", defaultCoverageKeyring("dc2"), func(raw []byte) *mysql.KeyringStatus {
			s := keyLive(raw, false, nil)
			s.InnoDBMasterKeyReported = true
			return s
		}, true},
		{"sidecar says usable", defaultCoverageKeyring("dc2"), func(raw []byte) *mysql.KeyringStatus { return keyLive(raw, false, new(true)) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
				{Name: "dc2", Phase: v1beta1.KeyringPhaseEscrowed, UnsealReason: v1beta1.UnsealReasonBootstrap,
					KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(tc.escrow)},
			}}
			r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{"dc2": tc.live(tc.escrow)}), fg, unsealedDeployment(fg, "dc2"))
			store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
			if _, err := store.put(ctx, fg, "dc2", tc.escrow); err != nil {
				t.Fatal(err)
			}
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			s := siteStatus(fg, "dc2")
			if got := s.Phase == v1beta1.KeyringPhaseUnsealed; got != tc.rewinds {
				t.Fatalf("dc2 = %s (%s); rewound %v, want %v", s.Phase, s.Message, got, tc.rewinds)
			}
		})
	}
}

// A rotation that reached Escrowed is not rewound by the seal gate while
// its sidecar cannot tell (its rotation stored the server's own key):
// rewound, it would wait for a rotation away from the escrow it has just
// recorded, forever.
func TestReconcileEncryption_EscrowedRotationIsNotRewoundByTheSealGate(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	rotated := defaultCoverageKeyring("dc2")
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseEscrowed, UnsealReason: v1beta1.UnsealReasonRotation,
			KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(rotated)},
	}}
	live := keyLive(rotated, false, nil)
	live.InnoDBMasterKeyReported, live.RotateDone = true, true
	r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{"dc2": live}), fg, unsealedDeployment(fg, "dc2"))
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(ctx, fg, "dc2", rotated); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseEscrowed {
		t.Fatalf("dc2 = %s (%s), want Escrowed kept", s.Phase, s.Message)
	}
}

// F5: a follower whose coverage writes no key at start keeps an empty
// keyring, which is never escrowed: it is asked for its key from the
// empty-digest wait. The primary is its sidecar's.
func TestReconcileEncryption_EmptyKeyringFollowerIsAskedForItsKey(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	bootstrapping(fg, "dc1", "dc2")
	empty := func() *mysql.KeyringStatus {
		s := liveKeyring("", false)
		s.InnoDBMasterKeyReported, s.InnoDBMasterKey = true, new(false)
		return s
	}
	r, _ := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{"dc1": empty(), "dc2": empty()}),
		fg, unsealedDeployment(fg, "dc1"), unsealedDeployment(fg, "dc2"))
	runner, tm := gateRunner(t, fg)
	r.Runner = runner
	if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
		t.Fatal(err)
	}
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("follower key requests = %v, want [dc2]", got)
	}
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseUnsealed || !strings.Contains(s.Message, "has no InnoDB master key") {
		t.Fatalf("dc2 = %s (%s)", s.Phase, s.Message)
	}
}

// F6: a sidecar that predates the verdict cannot bootstrap a non-empty
// keyring, and the operator upgrade's roll brings the one that can. While
// the gate holds such a site, the verified escrow is recorded (the next
// writable rendering is seeded from it, so the roll guard lets the roll
// through), the phase stays Unsealed, and nothing renders sealed, also
// past the deadline. A rotation keeps the escrow it rotates away from.
func TestReconcileEncryption_GateHoldOnAnOldSidecarRecordsTheVerifiedEscrow(t *testing.T) {
	for _, reason := range []v1beta1.KeyringUnsealReason{v1beta1.UnsealReasonBootstrap, v1beta1.UnsealReasonRotation} {
		t.Run(string(reason), func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{EscrowTimeout: &metav1.Duration{Duration: time.Second}}
			old := metav1.NewTime(time.Now().Add(-time.Hour))
			site := v1beta1.SiteEncryptionStatus{Name: "dc1", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: reason, UnsealTime: &old}
			var escrows [][]byte
			if reason == v1beta1.UnsealReasonRotation {
				prev := defaultCoverageKeyring("dc1-before")
				escrows = append(escrows, prev)
				site.KeyringSecret, site.KeyringVersion, site.KeyringDigest = v1beta1.KeyringSecretName(fg.Name, "dc1", 1), 1, keyringDigest(prev)
			}
			fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{site}}
			keyless := binlogOnlyKeyring("dc1")
			escrows = append(escrows, keyless)
			live := keyLive(keyless, false, nil) // an old sidecar: no verdict, no report flag
			live.RotateDone = true
			r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{"dc1": live}), fg, unsealedDeployment(fg, "dc1"))
			store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
			var cur escrowVersion
			for _, raw := range escrows {
				var err error
				if cur, err = store.put(ctx, fg, "dc1", raw); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
					t.Fatal(err)
				}
			}
			s := siteStatus(fg, "dc1")
			if reason == v1beta1.UnsealReasonRotation {
				// Not proven (no InnoDB master key outside the baseline):
				// the operator's rotation is awaited, on the writable
				// keyring, and the escrow it rotates away from is kept.
				if !strings.Contains(s.Message, FollowerRotationWaitMarker) || fg.SiteKeyringSealed("dc1") {
					t.Fatalf("dc1 = %s (%s), sealed rendering %v; want the rotation awaited on the writable keyring", s.Phase, s.Message, fg.SiteKeyringSealed("dc1"))
				}
				if s.KeyringSecret == cur.Name {
					t.Fatalf("a rotation's previous escrow was replaced by %s", cur.Name)
				}
				return
			}
			if !strings.Contains(s.Message, masterKeyGateMarker) || fg.SiteKeyringSealed("dc1") {
				t.Fatalf("dc1 = %s (%s), sealed rendering %v; want held on the writable keyring", s.Phase, s.Message, fg.SiteKeyringSealed("dc1"))
			}
			if s.Phase != v1beta1.KeyringPhaseUnsealed && s.Phase != v1beta1.KeyringPhaseFailed {
				t.Fatalf("dc1 = %s, want Unsealed or Failed (both render the writable keyring)", s.Phase)
			}
			if s.KeyringSecret != cur.Name || s.KeyringDigest != keyringDigest(keyless) || s.LastEscrowTime == nil ||
				siteEscrowSecretName(fg, "dc1") != cur.Name {
				t.Fatalf("dc1 escrow = %s %s (seed %q), want the verified %s recorded", s.KeyringSecret, s.KeyringDigest,
					siteEscrowSecretName(fg, "dc1"), cur.Name)
			}
		})
	}
}

// F14: a keyless sealed site that detours through Failed (a digest
// mismatch) and recovers keeps the missing-key note, so the Event is not
// raised a second time.
func TestReconcileEncryption_MissingKeyNoteSurvivesAFailedDetour(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	keyless := binlogOnlyKeyring("dc2")
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: "mysql-lion-dc2-keyring-v1",
			KeyringVersion: 1, KeyringDigest: keyringDigest(keyless)},
	}}
	live := map[string]*mysql.KeyringStatus{"dc2": keyLive(keyless, true, new(false))}
	r, c := encReconciler(t, scriptedKeyring(live), fg, sealedDeployment(fg, "dc2", "mysql-lion-dc2-keyring-v1"))
	rec := record.NewFakeRecorder(50)
	r.Recorder = rec
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	if _, err := store.put(ctx, fg, "dc2", keyless); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { metrics.DeleteKeyringSiteMetrics(fg.Namespace, fg.Name, "dc2") })
	reconcile := func() {
		t.Helper()
		if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	live["dc2"] = keyLive(binlogOnlyKeyring("other"), true, new(false))
	reconcile()
	if s := siteStatus(fg, "dc2"); s.Phase != v1beta1.KeyringPhaseFailed || !siteMissingInnoDBMasterKey(s) {
		t.Fatalf("dc2 = %s (%s), want Failed keeping the note", s.Phase, s.Message)
	}
	live["dc2"] = keyLive(keyless, true, new(false))
	reconcile()
	s := siteStatus(fg, "dc2")
	if s.Phase != v1beta1.KeyringPhaseSealed || !siteMissingInnoDBMasterKey(s) {
		t.Fatalf("dc2 = %s (%s), want Sealed again with the note", s.Phase, s.Message)
	}
	if n := countWarnings(drainEvents(rec), v1beta1.EventKeyringMissingInnoDBMasterKey); n != 1 {
		t.Fatalf("%s Events = %d over the detour, want 1", v1beta1.EventKeyringMissingInnoDBMasterKey, n)
	}
}

// F4: withdrawing a site's request waits for a creation already admitted
// on it, and the next poll does not attempt it.
func TestWithdrawFollowerMasterKey_WaitsForAnAdmittedCreation(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	runner.registerManager(nn, &managedTopology{tm: tm})
	runner.SetFollowerKeyRequests(nn, "", createRequests("dc2"))

	entered, unblock := make(chan struct{}), make(chan struct{})
	dc2.mu.Lock()
	dc2.hook = func() { close(entered); <-unblock }
	dc2.mu.Unlock()
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	}()
	<-entered
	dc2.mu.Lock()
	dc2.hook = nil
	dc2.mu.Unlock()

	// A bounded withdrawal gives up while the creation runs.
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	if err := runner.WithdrawFollowerKey(short, nn, "dc2", nil); err == nil {
		t.Fatal("the withdrawal returned while a creation was still running on dc2")
	}
	cancel()

	done := make(chan error, 1)
	go func() { done <- runner.WithdrawFollowerKey(context.Background(), nn, "dc2", nil) }()
	select {
	case err := <-done:
		t.Fatalf("the withdrawal returned (%v) while a creation was still running on dc2", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(unblock)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the withdrawal did not return after the creation ended")
	}
	<-polled

	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	if got := dc2.callCount(); got != 1 {
		t.Fatalf("key creations after the withdrawal = %d, want 1", got)
	}
	runner.mu.RLock()
	kept, _ := runner.followerKeyRequests[nn].forIncarnation("")
	runner.mu.RUnlock()
	if len(kept) != 0 {
		t.Fatalf("the runner still hands %v to new managers", kept)
	}
}

// F4: a section that copied the request list before the withdrawal skips
// the site inside the gate.
func TestEnsureFollowerMasterKeys_RechecksTheRequestInsideTheGate(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	tm.mu.Lock()
	target, _ := tm.followerMasterKeyTargetLocked("dc2")
	tm.mu.Unlock()
	if target == nil {
		t.Fatal("dc2 is not a target before the withdrawal")
	}
	if err := tm.withdrawFollowerKey(context.Background(), "dc2", nil); err != nil {
		t.Fatal(err)
	}
	tm.mu.Lock()
	target, _ = tm.followerMasterKeyTargetLocked("dc2")
	tm.mu.Unlock()
	if target != nil || dc2.callCount() != 0 {
		t.Fatal("a withdrawn site is still a target")
	}
}

// F4, the reconciler: a direct Deployment write (Recreate) that replaces
// a pod on the writable keyring waits for a key creation in flight on it
// before the roll guard samples the running keyring.
func TestReconcile_RecreateWaitsForAFollowerKeyCreationBeforeTheRollGuard(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Spec.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreate
	fg.Status.ActiveSite = "dc1"
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc1", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonBootstrap},
		{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonBootstrap},
	}}
	r, c := newReconciler(fg)
	sim := newKeyringPodSim(t, c, fg)
	r.keyringStatus = sim.fetch
	reconcileOnce(t, r)
	sim.startPod("dc1")
	sim.startPod("dc2")
	sim.setLive("dc1", []byte(emptyKeyringDocument+"\n"), false)
	sim.setLive("dc2", []byte(emptyKeyringDocument+"\n"), false)

	nn := client.ObjectKeyFromObject(fg)
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	runner.registerManager(nn, &managedTopology{tm: tm})
	r.Runner = runner
	// A key creation on dc2 is in flight: admitted and marked.
	release, ok := tm.beginFollowerMutation()
	if !ok {
		t.Fatal("could not admit the stand-in creation")
	}
	tm.mu.Lock()
	tm.followerMasterKey.inFlight = &followerKeyInFlight{site: "dc2"}
	tm.mu.Unlock()

	fresh := freshGroup(t, c, fg)
	fresh.Spec.PodAnnotations = map[string]string{"example.com/roll": "1"}
	if err := c.Update(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("reconcile returned (%v) while a key creation ran on dc2", err)
	case <-time.After(300 * time.Millisecond):
	}
	if got := siteDeployment(t, c, fg, "dc2").Spec.Template.Annotations["example.com/roll"]; got != "" {
		t.Fatal("dc2 was rolled while a key creation ran on it")
	}
	tm.mu.Lock()
	tm.followerMasterKey.inFlight = nil
	tm.mu.Unlock()
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reconcile did not finish after the creation ended")
	}
	if got := siteDeployment(t, c, fg, "dc2").Spec.Template.Annotations["example.com/roll"]; got != "1" {
		t.Fatal("dc2 was not rolled once the creation ended")
	}
}

// masterKeyTopology3 is masterKeyTopology with a second follower, dc3.
func masterKeyTopology3(t *testing.T) (*TopologyManager, *keyMySQL, *keyMySQL) {
	t.Helper()
	healthy := &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}
	dc1 := &keyMySQL{mockMySQL: &mockMySQL{readOnly: false}}
	dc2 := &keyMySQL{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, replicaStatusVal: healthy}}
	dc3 := &keyMySQL{mockMySQL: &mockMySQL{readOnly: true, superReadOnly: true, replicaStatusVal: healthy}}
	cfg := testTopologyConfig()
	cfg.Namespace = "keys-" + strings.ReplaceAll(strings.ToLower(t.Name()), "/", "-")
	cfg.Sites = append(cfg.Sites, SiteTopologyConfig{Name: "dc3", Zone: "lion-dc3", LoadBalancerIP: "3.3.3.3",
		Role: state.SiteRolePrimaryCandidate, TaintSelector: taintSelector("dc3"), Host: "mysql-dc3"})
	tm := NewTopologyManager(cfg, []mysql.Checker{dc1, dc2, dc3}, NewFailoverController(testLogger()), nil, nil, BootstrapConfig{},
		newMockTainter(), platform.NewHub(testLogger()), &mockDNS{}, testLogger())
	tm.failoverCooldown = 0
	dc1.tm, dc2.tm, dc3.tm = tm, tm, tm
	now := tm.clock.Now()
	tm.mu.Lock()
	tm.sites[0].state, tm.sites[0].lastSeen = state.StateWritable, now
	for i := 1; i < 3; i++ {
		tm.sites[i].state, tm.sites[i].lastSeen = state.StateReadOnly, now
		tm.sites[i].sourceConvergenceState = sourceConvergenceConverged
	}
	tm.lastActiveSite = "dc1"
	tm.mu.Unlock()
	t.Cleanup(func() {
		metrics.KeyringInnoDBMasterKeyCreationsTotal.DeletePartialMatch(map[string]string{"namespace": cfg.Namespace})
	})
	return tm, dc2, dc3
}

// F9: at most one site per poll, in turn, and each creation bounded by
// followerMasterKeyStatementTimeout.
func TestEnsureFollowerMasterKeys_OneSitePerPollInTurn(t *testing.T) {
	tm, dc2, dc3 := masterKeyTopology3(t)
	// Both keep answering "no-op" (the reconciler has not withdrawn
	// them yet): neither may starve the other.
	for _, k := range []*keyMySQL{dc2, dc3} {
		k.results = []keyResult{{res: mysql.FollowerMasterKeyResult{ServerUUID: "u"}}, {res: mysql.FollowerMasterKeyResult{ServerUUID: "u"}}}
	}
	tm.SetFollowerKeyRequests(createRequests("dc2", "dc3"))
	var got []int
	for range 4 {
		tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
		got = append(got, dc2.callCount()+dc3.callCount())
	}
	if !slices.Equal(got, []int{1, 2, 3, 4}) || dc2.callCount() != 2 || dc3.callCount() != 2 {
		t.Fatalf("attempts after each poll = %v (dc2 %d, dc3 %d), want one per poll, in turn", got, dc2.callCount(), dc3.callCount())
	}
	for _, b := range append(append([]time.Duration(nil), dc2.bounds...), dc3.bounds...) {
		if b > followerMasterKeyStatementTimeout {
			t.Fatalf("a creation had %v, want at most %v", b, followerMasterKeyStatementTimeout)
		}
	}
}

// F9: key creation is maintenance: it stays out of every poll with a
// failover, recovery or re-assert decision, or without exactly one
// healthy writable active site.
func TestEnsureFollowerMasterKeys_OnlyInAQuietPoll(t *testing.T) {
	for _, tc := range []struct {
		name       string
		action     state.CrossSiteAction
		reasserted bool
		set        func(tm *TopologyManager)
	}{
		{name: "promotion warranted", action: state.CrossSiteAction{Reason: state.ReasonNoPrimary, PromotionCandidates: []string{"dc2"}}},
		{name: "no primary", action: state.CrossSiteAction{Reason: state.ReasonNoPrimary}},
		{name: "split brain", action: state.CrossSiteAction{Reason: state.ReasonSplitBrain, SplitBrain: true}},
		{name: "fence pending", action: state.CrossSiteAction{Reason: state.ReasonHealthy, FenceSites: []string{"dc3"}}},
		{name: "re-asserted this poll", action: healthyPoll, reasserted: true},
		{name: "deferred cross-site decision", action: healthyPoll, set: func(tm *TopologyManager) { tm.crossSiteRetry = true }},
		{name: "primary's last probe failed", action: healthyPoll, set: func(tm *TopologyManager) { tm.sites[0].probeFailed = true }},
		{name: "primary failing", action: healthyPoll, set: func(tm *TopologyManager) { tm.sites[0].failCount = 1 }},
		{name: "old primary under recovery", action: healthyPoll, set: func(tm *TopologyManager) {
			tm.recovery["dc9"] = &siteRecovery{state: v1beta1.RecoveryStateInProgress}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, dc2 := masterKeyTopology(t)
			tm.SetFollowerKeyRequests(createRequests("dc2"))
			if tc.set != nil {
				tm.mu.Lock()
				tc.set(tm)
				tm.mu.Unlock()
			}
			tm.ensureFollowerMasterKeys(context.Background(), tc.action, tc.reasserted)
			if got := dc2.callCount(); got != 0 {
				t.Fatalf("key creations = %d, want 0", got)
			}
		})
	}
}

// hangingFence is a follower whose super_read_only writes do not return
// before their context ends.
type hangingFence struct {
	*keyMySQL
	sets int
}

func (h *hangingFence) SetSuperReadOnly(ctx context.Context, _ bool) error {
	h.sets++
	<-ctx.Done()
	return ctx.Err()
}

func (h *hangingFence) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(h), nil
}

// F9: an owed fence restore that times out is bounded and backs off
// instead of costing every poll its bound.
func TestRestoreOwedFollowerFences_BacksOffATimedOutRestore(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	h := &hangingFence{keyMySQL: dc2}
	tm.mu.Lock()
	tm.sites[1].mysql = h
	tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {}}
	tm.mu.Unlock()
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	tm.restoreOwedFollowerFences(expired)
	tm.restoreOwedFollowerFences(expired)
	if h.sets != 1 || !tm.followerFenceOwed("dc2") {
		t.Fatalf("restore attempts = %d, owed %v; want 1 attempt within the back-off and the fence still owed", h.sets, tm.followerFenceOwed("dc2"))
	}
	tm.mu.Lock()
	tm.followerMasterKey.fenceRetryAt["dc2"] = time.Time{}
	tm.mu.Unlock()
	tm.restoreOwedFollowerFences(expired)
	if h.sets != 2 {
		t.Fatalf("restore attempts after the back-off = %d, want 2", h.sets)
	}
}

// F3: a lost fence is owed before the follower-mutation gate is released,
// so a handoff admitted right after the section already sees it.
func TestEnsureFollowerMasterKeys_OwesALostFenceBeforeReleasingTheGate(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	dc2.results = []keyResult{{res: mysql.FollowerMasterKeyResult{Created: true, FenceLifted: true},
		err: fmt.Errorf("%w: connection reset", mysql.ErrFenceNotRestored)}}
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	owedAtHandoff := make(chan bool, 1)
	waiting := make(chan struct{})
	dc2.mu.Lock()
	dc2.hook = func() {
		go func() {
			_ = tm.admitTopologyHandoff(context.Background(), func() { owedAtHandoff <- tm.followerFenceOwed("dc2") })
		}()
		// Let the handoff park on the gate before the section ends.
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			tm.followerMutationGate.mu.Lock()
			pending := tm.followerMutationGate.pending
			tm.followerMutationGate.mu.Unlock()
			if pending > 0 {
				break
			}
		}
		close(waiting)
	}
	dc2.mu.Unlock()
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
	<-waiting
	select {
	case owed := <-owedAtHandoff:
		if !owed {
			t.Fatal("the handoff was admitted before the lost fence was owed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handoff was never admitted")
	}
}

// --- review round 2 (R1-R10) -----------------------------------------

// rollGuardHarness is a Recreate group whose dc2 runs the writable
// keyring from an empty document, with a topology manager asked to create
// dc2's InnoDB master key.
func rollGuardHarness(t *testing.T) (*MysqlFailoverGroupReconciler, client.Client, *keyringPodSim, *v1beta1.MysqlFailoverGroup, *TopologyManager) {
	t.Helper()
	fg := encTestFG()
	fg.Spec.UpdateStrategy.Type = v1beta1.UpdateStrategyRecreate
	fg.Status.ActiveSite = "dc1"
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc1", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonBootstrap},
		{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonBootstrap},
	}}
	r, c := newReconciler(fg)
	sim := newKeyringPodSim(t, c, fg)
	r.keyringStatus = sim.fetch
	reconcileOnce(t, r)
	sim.startPod("dc1")
	sim.startPod("dc2")
	sim.setLive("dc1", []byte(emptyKeyringDocument+"\n"), false)
	sim.setLive("dc2", []byte(emptyKeyringDocument+"\n"), false)
	tm, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	runner.registerManager(client.ObjectKeyFromObject(fg), &managedTopology{tm: tm})
	runner.SetFollowerKeyRequests(client.ObjectKeyFromObject(fg), "", createRequests("dc2"))
	r.Runner = runner
	return r, c, sim, freshGroup(t, c, fg), tm
}

// R1: a write that changes nothing the operator owns, over a live
// template the API server defaulted (so it never equals a render), and
// the paced rollout's dry run withdraw nothing.
func TestGuardSiteRoll_NoWithdrawWithoutAPodReplacingWrite(t *testing.T) {
	r, c, _, fg, tm := rollGuardHarness(t)
	r.Client = &dryRunCounter{Client: c} // defaults a dry run, as the API server does
	running := siteDeployment(t, c, fg, "dc2")
	running.Spec.Template.Spec.SchedulerName = "default-scheduler" // API-server defaulting
	running.Spec.Template.Spec.DNSPolicy = corev1.DNSClusterFirst
	render := siteDeployment(t, c, fg, "dc2")
	render.Spec.Template.Spec.SchedulerName, render.Spec.Template.Spec.DNSPolicy = "", ""
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, render, true); err != nil {
		t.Fatal(err)
	}
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("a no-op write over a defaulted template withdrew the request: %v", got)
	}

	replacing := render.DeepCopy()
	replacing.Spec.Template.Annotations[v1beta1.SpecHashAnnotation] = "another-hash"
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, replacing, false); err != nil {
		t.Fatal(err)
	}
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("the dry run withdrew the request: %v", got)
	}
}

// R1: a roll the guard refuses withdraws nothing: the key creation it
// withdrew could be what unblocks it.
func TestGuardSiteRoll_RefusedRollWithdrawsNothing(t *testing.T) {
	r, c, sim, fg, tm := rollGuardHarness(t)
	sim.setLive("dc2", binlogOnlyKeyring("dc2"), true) // keys in no escrow
	running := siteDeployment(t, c, fg, "dc2")
	next := running.DeepCopy()
	next.Spec.Template.Annotations[v1beta1.SpecHashAnnotation] = "another-hash"
	var refused *KeyringRollRefusedError
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, next, true); !errors.As(err, &refused) {
		t.Fatalf("err = %v, want the roll refused", err)
	}
	if got := requestedFollowerKeys(tm); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("a refused roll withdrew the request: %v", got)
	}
}

// R1: an allowed pod-replacing write withdraws the site's key creation,
// waits for one in flight, and runs the guard again: a key created before
// the drain is in no escrow, so the roll is refused after all.
func TestGuardSiteRoll_AllowedRollWithdrawsThenGuardsAgain(t *testing.T) {
	r, c, sim, fg, tm := rollGuardHarness(t)
	running := siteDeployment(t, c, fg, "dc2")
	next := running.DeepCopy()
	next.Spec.Template.Annotations[v1beta1.SpecHashAnnotation] = "another-hash"

	release, ok := tm.beginFollowerMutation()
	if !ok {
		t.Fatal("could not admit the stand-in creation")
	}
	tm.mu.Lock()
	tm.followerMasterKey.inFlight = &followerKeyInFlight{site: "dc2"}
	tm.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- r.guardSiteRoll(context.Background(), fg, "dc2", running, next, true) }()
	select {
	case err := <-done:
		t.Fatalf("the guard returned (%v) while a key creation ran on dc2", err)
	case <-time.After(200 * time.Millisecond):
	}
	// The creation stores its key, then ends.
	sim.setLive("dc2", defaultCoverageKeyring("dc2"), true)
	tm.mu.Lock()
	tm.followerMasterKey.inFlight = nil
	tm.mu.Unlock()
	release()
	var refused *KeyringRollRefusedError
	select {
	case err := <-done:
		if !errors.As(err, &refused) {
			t.Fatalf("err = %v, want the roll refused by the second guard", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the guard did not return after the creation ended")
	}
	if got := requestedFollowerKeys(tm); len(got) != 0 {
		t.Fatalf("follower key requests = %v after an allowed roll, want withdrawn", got)
	}
}

// R5: a settled recovery (RecoveryBlocked, RecloneRequired) on one site
// excludes only that site; a recovery in progress still holds key
// creation for the whole group.
func TestEnsureFollowerMasterKeys_SettledRecoveryExcludesOnlyItsSite(t *testing.T) {
	for _, tc := range []struct {
		state v1beta1.SiteRecoveryState
		dc3   bool
	}{
		{v1beta1.RecoveryStateBlocked, true},
		{v1beta1.RecoveryStateRecloneRequired, true},
		{v1beta1.RecoveryStateInProgress, false},
	} {
		t.Run(string(tc.state), func(t *testing.T) {
			tm, dc2, dc3 := masterKeyTopology3(t)
			tm.SetFollowerKeyRequests(createRequests("dc2", "dc3"))
			tm.mu.Lock()
			tm.recovery["dc2"] = &siteRecovery{state: tc.state}
			tm.mu.Unlock()
			for range 2 {
				tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)
			}
			if dc2.callCount() != 0 || (dc3.callCount() > 0) != tc.dc3 {
				t.Fatalf("key creations: dc2 %d, dc3 %d; want none on dc2, dc3 attempted %v", dc2.callCount(), dc3.callCount(), tc.dc3)
			}
		})
	}
}

// R6: a timed-out site the deadline keeps Unsealed raises the timeout
// Warning once, also when a pass in between could not reach its sidecar.
func TestReconcileEncryption_EscrowTimeoutWarnsOnceThroughATransientWait(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{EscrowTimeout: &metav1.Duration{Duration: time.Second}}
	preClone := defaultCoverageKeyring("previous-uuid")
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
		Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealTime: &old,
		KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(preClone),
	}}}
	keyless := binlogOnlyKeyring("dc2")
	live := map[string]*mysql.KeyringStatus{"dc2": keyLive(keyless, false, new(false))}
	r, c := encReconciler(t, scriptedKeyring(live), fg, unsealedDeployment(fg, "dc2"))
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for _, raw := range [][]byte{preClone, keyless} {
		if _, err := store.put(ctx, fg, "dc2", raw); err != nil {
			t.Fatal(err)
		}
	}
	rec := record.NewFakeRecorder(50)
	r.Recorder = rec
	reconcile := func() {
		t.Helper()
		if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	back := live["dc2"]
	delete(live, "dc2") // the sidecar is briefly unreachable
	reconcile()
	if s := siteStatus(fg, "dc2"); !strings.HasPrefix(s.Message, escrowTimedOutPrefix) || !strings.Contains(s.Message, "waiting for sidecar") {
		t.Fatalf("dc2 message during the wait = %q, want the timeout kept", s.Message)
	}
	live["dc2"] = back
	reconcile()
	if n := countWarnings(drainEvents(rec), v1beta1.EventKeyringEscrowTimedOut); n != 1 {
		t.Fatalf("%s Events = %d, want 1", v1beta1.EventKeyringEscrowTimedOut, n)
	}
}

// R9: an Escrowed site whose Deployment still renders the writable keyring
// and whose sidecar cannot be asked (no live pod) is judged on its
// recorded escrow alone: no InnoDB master key in it, no seal.
func TestReconcileEncryption_EscrowedRewindWithoutASidecarJudgesTheEscrow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		escrow  []byte
		rewinds bool
	}{
		{"binlog keys only", binlogOnlyKeyring("dc2"), true},
		{"InnoDB master key", defaultCoverageKeyring("dc2"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
				{Name: "dc2", Phase: v1beta1.KeyringPhaseEscrowed, UnsealReason: v1beta1.UnsealReasonBootstrap,
					KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(tc.escrow)},
			}}
			r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{}), fg, unsealedDeployment(fg, "dc2"))
			store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
			if _, err := store.put(ctx, fg, "dc2", tc.escrow); err != nil {
				t.Fatal(err)
			}
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			s := siteStatus(fg, "dc2")
			if got := s.Phase == v1beta1.KeyringPhaseUnsealed; got != tc.rewinds {
				t.Fatalf("dc2 = %s (%s); rewound %v, want %v", s.Phase, s.Message, got, tc.rewinds)
			}
			if fg.SiteKeyringSealed("dc2") == tc.rewinds {
				t.Fatalf("sealed rendering %v, want %v", fg.SiteKeyringSealed("dc2"), !tc.rewinds)
			}
		})
	}
}

// --- review round 3 (S1-S6) -----------------------------------------

// S5: an Escrowed site whose Deployment does not exist (a new one would
// render the sealed keyring at once) is judged on its recorded escrow:
// no InnoDB master key in it, back to Unsealed. Rotation keeps its
// exemption.
func TestReconcileEncryption_EscrowedSiteWithoutADeploymentJudgesTheEscrow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		escrow  []byte
		reason  v1beta1.KeyringUnsealReason
		rewinds bool
	}{
		{"binlog keys only", binlogOnlyKeyring("dc2"), v1beta1.UnsealReasonBootstrap, true},
		{"InnoDB master key", defaultCoverageKeyring("dc2"), v1beta1.UnsealReasonBootstrap, false},
		{"rotation", binlogOnlyKeyring("dc2"), v1beta1.UnsealReasonRotation, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fg := encTestFG()
			fg.Status.ActiveSite = "dc1"
			fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
				{Name: "dc2", Phase: v1beta1.KeyringPhaseEscrowed, UnsealReason: tc.reason,
					KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(tc.escrow)},
			}}
			r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{}), fg)
			store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
			if _, err := store.put(ctx, fg, "dc2", tc.escrow); err != nil {
				t.Fatal(err)
			}
			if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
				t.Fatal(err)
			}
			s := siteStatus(fg, "dc2")
			if got := s.Phase == v1beta1.KeyringPhaseUnsealed; got != tc.rewinds {
				t.Fatalf("dc2 = %s (%s); rewound %v, want %v", s.Phase, s.Message, got, tc.rewinds)
			}
		})
	}
}

// S6: an attempt the deadline kept Unsealed keeps the marker it timed out
// with when keyring.escrowTimeout changes, and raises its Warning once.
func TestReconcileEncryption_EscrowTimeoutMarkerOutlivesAChangedTimeout(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Status.ActiveSite = "dc1"
	fg.Spec.EncryptionAtRest.Keyring = &v1beta1.KeyringSpec{EscrowTimeout: &metav1.Duration{Duration: time.Second}}
	preClone := defaultCoverageKeyring("previous-uuid")
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{{
		Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealTime: &old,
		KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "dc2", 1), KeyringVersion: 1, KeyringDigest: keyringDigest(preClone),
	}}}
	keyless := binlogOnlyKeyring("dc2")
	r, c := encReconciler(t, scriptedKeyring(map[string]*mysql.KeyringStatus{"dc2": keyLive(keyless, false, new(false))}),
		fg, unsealedDeployment(fg, "dc2"))
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for _, raw := range [][]byte{preClone, keyless} {
		if _, err := store.put(ctx, fg, "dc2", raw); err != nil {
			t.Fatal(err)
		}
	}
	rec := record.NewFakeRecorder(50)
	r.Recorder = rec
	reconcile := func(timeout time.Duration) string {
		t.Helper()
		fg.Spec.EncryptionAtRest.Keyring.EscrowTimeout = &metav1.Duration{Duration: timeout}
		if _, err := r.reconcileEncryptionAtRest(ctx, fg); err != nil {
			t.Fatal(err)
		}
		return siteStatus(fg, "dc2").Message
	}
	reconcile(time.Second)
	if msg := reconcile(2 * time.Hour); !strings.HasPrefix(msg, escrowTimedOutPrefix+"1s: ") {
		t.Fatalf("message after the timeout was raised = %q, want the attempt's own marker kept", msg)
	}
	reconcile(time.Second)
	if n := countWarnings(drainEvents(rec), v1beta1.EventKeyringEscrowTimedOut); n != 1 {
		t.Fatalf("%s Events = %d, want 1", v1beta1.EventKeyringEscrowTimedOut, n)
	}
}

// dryRunCounter counts the server-side dry-run updates made through it.
type dryRunCounter struct {
	client.Client
	n int
}

// Update also applies, like the API server, the pod defaults the
// render leaves unset and the tests strip (schedulerName, dnsPolicy).
func (d *dryRunCounter) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	uo := &client.UpdateOptions{}
	uo.ApplyOptions(opts)
	if len(uo.DryRun) > 0 {
		d.n++
	}
	if dep, ok := obj.(*appsv1.Deployment); ok {
		spec := &dep.Spec.Template.Spec
		if spec.SchedulerName == "" {
			spec.SchedulerName = "default-scheduler"
		}
		if spec.DNSPolicy == "" {
			spec.DNSPolicy = corev1.DNSClusterFirst
		}
	}
	return d.Client.Update(ctx, obj, opts...)
}

// S1: a Recreate write that changes the template outside the operator's
// own inputs (an env var, a probe) still replaces the pod. For a site with
// a key creation requested, a server-side dry run confirms the change and
// the creation is drained before the write; a site without one makes no
// extra API call.
func TestGuardSiteRoll_TemplateOnlyChangeDrainsARequestedSite(t *testing.T) {
	r, c, _, fg, tm := rollGuardHarness(t)
	counter := &dryRunCounter{Client: c}
	r.Client = counter
	running := siteDeployment(t, c, fg, "dc2")
	next := running.DeepCopy()
	next.Spec.Template.Spec.Containers[0].Env = append(next.Spec.Template.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "NEW_RELEASE_ONLY", Value: "1"})
	if podReplacingWrite(running, next) {
		t.Fatal("the test change moves an operator-owned input")
	}
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, next, true); err != nil {
		t.Fatal(err)
	}
	if got := requestedFollowerKeys(tm); len(got) != 0 || counter.n != 1 {
		t.Fatalf("requests = %v after %d dry runs; want the request withdrawn after one dry run", got, counter.n)
	}

	// No request (the reconciler withdrew it above): no dry run at all.
	if err := r.guardSiteRoll(context.Background(), fg, "dc2", running, next, true); err != nil {
		t.Fatal(err)
	}
	if counter.n != 1 {
		t.Fatalf("dry runs = %d for a site without a key creation, want none more", counter.n)
	}
}

// fenceRestorer is a follower whose checker settles owed fences through
// RestoreFollowerFence, recording what it was asked.
type fenceRestorer struct {
	*keyMySQL
	asked []owedFence
	err   error
}

func (f *fenceRestorer) RestoreFollowerFence(_ context.Context, serverUUID string, sessionID uint64) error {
	f.asked = append(f.asked, owedFence{serverUUID: serverUUID, sessionID: sessionID})
	return f.err
}

// S3: the obligation a lost fence leaves carries the session that
// lowered it and its server, and is settled only by a restore that first
// shows that session gone (RestoreFollowerFence). A restore that cannot
// keeps the obligation.
func TestRestoreOwedFollowerFences_EndsTheLoweringSessionFirst(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	f := &fenceRestorer{keyMySQL: dc2, err: errors.New("session 42 not shown gone after KILL")}
	tm.mu.Lock()
	tm.sites[1].mysql = f
	tm.mu.Unlock()
	dc2.results = []keyResult{{res: mysql.FollowerMasterKeyResult{ServerUUID: "uuid-dc2", Created: true, FenceLifted: true, SessionID: 42},
		err: fmt.Errorf("%w: connection reset", mysql.ErrFenceNotRestored)}}
	tm.SetFollowerKeyRequests(createRequests("dc2"))
	tm.ensureFollowerMasterKeys(context.Background(), healthyPoll, false)

	tm.restoreOwedFollowerFences(context.Background())
	want := owedFence{serverUUID: "uuid-dc2", sessionID: 42}
	if len(f.asked) != 1 || f.asked[0] != want || !tm.followerFenceOwed("dc2") {
		t.Fatalf("asked %+v, owed %v; want one restore of %+v and the obligation kept", f.asked, tm.followerFenceOwed("dc2"), want)
	}
	f.err = nil
	tm.restoreOwedFollowerFences(context.Background())
	if len(f.asked) != 2 || f.asked[1] != want || tm.followerFenceOwed("dc2") {
		t.Fatalf("asked %+v, owed %v; want the obligation cleared by the second restore", f.asked, tm.followerFenceOwed("dc2"))
	}
}
