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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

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
		verdict  *bool
		uuid     string
		escrowed []byte
		want     bool
		why      string
	}{
		{"default coverage, usable", yes, "uuid-b", defaultCoverageKeyring("uuid-b"), true, ""},
		{"binlog key only, sidecar says not usable", no, "uuid-b", binlogOnlyKeyring("uuid-b"), false, "no usable InnoDB master key"},
		{"sidecar says not usable although bytes hold a key", no, "uuid-b", otherUUID, false, "no usable InnoDB master key"},
		{"usable verdict but the escrow holds no key", yes, "uuid-b", binlogOnlyKeyring("uuid-b"), false, "escrowed keyring holds none"},
		{"usable verdict, clone recipient with a donor-uuid key", yes, "uuid-b", otherUUID, true, ""},
		{"usable verdict, unparseable escrow", yes, "uuid-b", []byte("not json"), false, "cannot be read"},
		{"no verdict, own-uuid key", nil, "uuid-b", ownUUID, true, ""},
		{"no verdict, only another uuid's key", nil, "uuid-b", otherUUID, false, "no InnoDB master key of server uuid-b"},
		{"no verdict and no uuid (old sidecar), any key", nil, "", otherUUID, true, ""},
		{"no verdict and no uuid (old sidecar), binlog key only", nil, "", binlogOnlyKeyring("x"), false, "holds no InnoDB master key"},
		{"no verdict, unparseable escrow", nil, "", []byte("real-keyring"), false, "cannot be read"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			live := &mysql.KeyringStatus{InnoDBMasterKey: tt.verdict, ServerUUID: tt.uuid}
			ok, why := innodbMasterKeyGate(live, tt.escrowed)
			if ok != tt.want || !strings.Contains(why, tt.why) {
				t.Fatalf("gate = %v, %q; want %v with %q", ok, why, tt.want, tt.why)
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
	return s
}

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
	return append([]string(nil), tm.followerMasterKey.requested...)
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
	defer k.mu.Unlock()
	k.calls++
	k.gateHeld = append(k.gateHeld, k.tm != nil && k.tm.followerMutationGate.busy())
	k.sroSetsB = append(k.sroSetsB, sroSets)
	if _, ok := ctx.Deadline(); !ok {
		return mysql.FollowerMasterKeyResult{}, errors.New("unbounded call")
	}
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
	tm.SetFollowerMasterKeySites([]string{"dc2"})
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
	tm.SetFollowerMasterKeySites(nil)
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
			tm.SetFollowerMasterKeySites([]string{"dc2"})
			tm.mu.Lock()
			tc.set(tm)
			tm.mu.Unlock()
			tm.ensureFollowerMasterKeys(context.Background())
			if got := dc2.callCount(); got != 0 {
				t.Fatalf("key creations while %s = %d, want 0", tc.name, got)
			}
			tm.mu.Lock()
			tc.clear(tm)
			tm.mu.Unlock()
			tm.ensureFollowerMasterKeys(context.Background())
			if got := dc2.callCount(); got != 1 {
				t.Fatalf("key creations once %s ended = %d, want 1", tc.name, got)
			}
		})
	}
}

// The active primary is never a target, even when requested.
func TestEnsureFollowerMasterKeys_NeverOnTheActivePrimary(t *testing.T) {
	tm, dc1, _ := masterKeyTopology(t)
	tm.SetFollowerMasterKeySites([]string{"dc1"})
	tm.ensureFollowerMasterKeys(context.Background())
	if got := dc1.callCount(); got != 0 {
		t.Fatalf("key creations on the active primary = %d, want 0", got)
	}
}

// A failed attempt is counted, reported to the reconciler, and retried
// after the delay, not every poll.
func TestEnsureFollowerMasterKeys_FailureBacksOff(t *testing.T) {
	tm, _, dc2 := masterKeyTopology(t)
	dc2.results = []keyResult{{err: mysql.ErrKeyringSealed}}
	tm.SetFollowerMasterKeySites([]string{"dc2"})
	tm.ensureFollowerMasterKeys(context.Background())
	tm.ensureFollowerMasterKeys(context.Background())
	if got := dc2.callCount(); got != 1 {
		t.Fatalf("attempts within the retry delay = %d, want 1", got)
	}
	if got := tm.FollowerMasterKeyError("dc2"); !strings.Contains(got, "read-only") {
		t.Fatalf("last error = %q", got)
	}
	if got := testutil.ToFloat64(metrics.KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues(tm.cfg.Namespace, "lion", "dc2", "failure")); got != 1 {
		t.Fatalf("creations{outcome=failure} = %v, want 1", got)
	}
	tm.mu.Lock()
	tm.followerMasterKey.retryAt["dc2"] = time.Time{}
	tm.mu.Unlock()
	tm.ensureFollowerMasterKeys(context.Background())
	if got := dc2.callCount(); got != 2 {
		t.Fatalf("attempts after the retry delay = %d, want 2", got)
	}
	if got := tm.FollowerMasterKeyError("dc2"); got != "" {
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
	tm.SetFollowerMasterKeySites([]string{"dc2"})

	tm.Poll(context.Background())
	if !tm.followerFenceOwed("dc2") {
		t.Fatal("an unconfirmed fence restore was not recorded")
	}
	if got := tm.FollowerMasterKeyError("dc2"); got != "" {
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
	tm.followerMasterKey.fenceOwed = map[string]struct{}{"dc2": {}}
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
	tm.SetFollowerMasterKeySites([]string{"dc2"})
	tm.ensureFollowerMasterKeys(context.Background())
	if tm.followerMutationGate.busy() {
		t.Fatal("the gate was left held")
	}
}

// --- runner plumbing -------------------------------------------------

func TestRunner_FollowerMasterKeySitesReachEveryManager(t *testing.T) {
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "lion"}
	var nilRunner *TopologyManagerRunner
	nilRunner.SetFollowerMasterKeySites(nn, []string{"dc2"})
	if running, _ := nilRunner.FollowerMasterKeyState(nn, "dc2"); running {
		t.Fatal("a nil runner reports a running manager")
	}

	runner := NewTopologyManagerRunner(nil, nil, nil, nil, testLogger())
	runner.SetFollowerMasterKeySites(nn, []string{"dc2"})
	if running, _ := runner.FollowerMasterKeyState(nn, "dc2"); running {
		t.Fatal("no manager is registered yet")
	}
	first, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{readOnly: true})
	runner.registerManager(nn, &managedTopology{tm: first})
	if got := requestedFollowerKeys(first); !slices.Equal(got, []string{"dc2"}) {
		t.Fatalf("a manager registered after the request got %v, want [dc2]", got)
	}
	first.recordFollowerMasterKeyOutcome("dc2", mysql.FollowerMasterKeyResult{}, errors.New("boom"))
	if running, lastErr := runner.FollowerMasterKeyState(nn, "dc2"); !running || lastErr != "boom" {
		t.Fatalf("state = %v, %q; want running with the last error", running, lastErr)
	}

	runner.SetFollowerMasterKeySites(nn, nil)
	if got := requestedFollowerKeys(first); len(got) != 0 {
		t.Fatalf("withdrawal did not reach the running manager: %v", got)
	}
	if _, lastErr := runner.FollowerMasterKeyState(nn, "dc2"); lastErr != "" {
		t.Fatalf("a withdrawn site keeps its last error %q", lastErr)
	}
}
