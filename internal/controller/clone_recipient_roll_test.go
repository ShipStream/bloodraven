package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/testutil"
)

// reconcilerKeyringGate is the reconciler's clone gate for a topology
// manager whose configured name differs from the group's.
type reconcilerKeyringGate struct {
	r  *MysqlFailoverGroupReconciler
	nn types.NamespacedName
}

func (g reconcilerKeyringGate) RequestKeyringUnseal(ctx context.Context, _ types.NamespacedName, site string) (bool, error) {
	return g.r.RequestKeyringUnseal(ctx, g.nn, site)
}

func (g reconcilerKeyringGate) NotifyCloneComplete(ctx context.Context, _ types.NamespacedName, site string) error {
	return g.r.NotifyCloneComplete(ctx, g.nn, site)
}

// A lab running v1.8.2 (encryption at rest, OrderedUpdate, two sites): the
// active site was isolated, fenced itself, the other site was promoted, and
// the old active kept transactions the new primary lacks. The confirmed
// reclone of it never started: the clone gate unsealed the recipient's
// keyring, which under OrderedUpdate is a Deployment change only the
// ordered update applies, and the ordered update rolls only drifted
// followers that are healthy direct replicas, which a divergent site never
// is. The bootstrap waited for the roll ("waiting for the recipient keyring
// to be unsealed") and the update for the site to replicate ("no drifted
// follower is a healthy direct replica"), for ever.
//
// With the real reconciler, clone gate, drift check and ordered updater:
// the deferred clone makes its recipient eligible for a roll that does not
// wait for replication, the active site is not touched, replication is not
// started on the divergent site, and the gate then reports the recipient
// ready for CLONE INSTANCE.
func TestOrderedUpdate_RollsDivergentCloneRecipientOntoWritableKeyring(t *testing.T) {
	ctx := context.Background()
	fg := encTestFG()
	fg.Spec.Sites[0].Name, fg.Spec.Sites[1].Name = "primary", "follower-a"
	fg.Status.ActiveSite = "primary"
	nn := client.ObjectKeyFromObject(fg)

	primaryKeys := []byte(`{"version":"1.0","elements":[{"id":"primary-master"}]}`)
	followerKeys := []byte(`{"version":"1.0","elements":[{"id":"follower-master"}]}`)
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "primary", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "primary", 1),
			KeyringVersion: 1, KeyringDigest: keyringDigest(primaryKeys)},
		{Name: "follower-a", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "follower-a", 1),
			KeyringVersion: 1, KeyringDigest: keyringDigest(followerKeys)},
	}}
	r, c := newReconciler(fg)
	sim := newKeyringPodSim(t, c, fg)
	r.keyringStatus = sim.fetch
	r.Recorder = record.NewFakeRecorder(1000)
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for site, keys := range map[string][]byte{"primary": primaryKeys, "follower-a": followerKeys} {
		if _, err := store.put(ctx, fg, site, keys); err != nil {
			t.Fatalf("escrow %s: %v", site, err)
		}
		sim.setLive(site, keys, true)
	}
	reconcileOnce(t, r)
	sim.startPod("primary")
	sim.startPod("follower-a")
	if !deploymentRendersSealedKeyring(siteDeployment(t, c, fg, "follower-a")) {
		t.Fatal("follower-a does not start sealed")
	}

	// follower-a is the divergent old active: fenced, no replication.
	h := newStallHarness(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate})
	divergent := h.tm.sites[1].mysql.(*mockMySQL)
	divergent.replicaStatusVal = &mysql.ReplicaStatus{}
	h.tm.sites[1].replicating = false
	h.tm.sites[1].sourceHost = ""
	h.tm.SetKeyringGate(reconcilerKeyringGate{r: r, nn: nn})
	h.tm.ApplyUpdate = func(ctx context.Context, site string) error {
		h.mu.Lock()
		h.applied = append(h.applied, site)
		h.mu.Unlock()
		if err := r.applySiteDeployment(ctx, nn, site); err != nil {
			return err
		}
		sim.startPod(site)
		return nil
	}
	h.tm.KeyringRollRefusal = func(ctx context.Context, site string) error {
		return r.SiteKeyringRollRefusal(ctx, nn, site)
	}
	runner := NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), testutil.TestLogger())
	pass := func() {
		t.Helper()
		runner.checkSpecDrift(ctx, freshGroup(t, c, fg), h.tm)
		h.tm.checkUpdate(ctx)
		h.waitIdle(t)
		h.observed()
	}

	// Nothing drifts, and a divergent follower is not rolled on its own.
	pass()
	if got := h.appliedSites(); got != "" {
		t.Fatalf("applied %q before any reclone was requested", got)
	}

	// The reclone: the gate unseals follower-a for the clone and the
	// clone waits for its pod to roll.
	if h.tm.startBootstrapByName(ctx, "primary", "follower-a", "reclone") {
		t.Fatal("the clone started on a sealed recipient")
	}
	if s := siteStatus(freshGroup(t, c, fg), "follower-a"); s.Phase != v1beta1.KeyringPhaseUnsealed || s.UnsealReason != v1beta1.UnsealReasonClone {
		t.Fatalf("follower-a = %s/%s (%s), want Unsealed for Clone", s.Phase, s.UnsealReason, s.Message)
	}
	if ready, err := r.RequestKeyringUnseal(ctx, nn, "follower-a"); err != nil || ready {
		t.Fatalf("RequestKeyringUnseal before the roll = %v, %v; want false", ready, err)
	}

	pass()
	if got := h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want the clone recipient rolled onto its writable keyring (the v1.8.2 deadlock)", got)
	}
	if got := sim.crashes(); got != "" {
		t.Fatalf("the clone recipient's roll lost keys: %s", got)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, c, fg, "follower-a")) {
		t.Fatal("follower-a's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, c, fg, "primary")) {
		t.Fatal("the active site's Deployment changed")
	}
	divergent.mu.Lock()
	starts := divergent.startReplicaCalls
	divergent.mu.Unlock()
	if starts != 0 {
		t.Fatalf("replication was started %d times on the divergent clone recipient", starts)
	}
	if d := h.drift(); len(d) != 0 {
		t.Fatalf("drift after the roll = %v, want none", d)
	}
	if ready, err := r.RequestKeyringUnseal(ctx, nn, "follower-a"); err != nil || !ready {
		t.Fatalf("RequestKeyringUnseal after the roll = %v, %v; want the recipient ready for CLONE INSTANCE", ready, err)
	}

	// Idempotent: the next pass finds nothing to roll.
	pass()
	if got := h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want follower-a rolled once", got)
	}
}

// cloneRollHarness is a stall harness whose follower-a is a divergent site
// (fenced, no replication) with spec drift.
func cloneRollHarness(t *testing.T) (*stallHarness, *mockMySQL) {
	t.Helper()
	h := newStallHarness(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate})
	follower := h.tm.sites[1].mysql.(*mockMySQL)
	follower.replicaStatusVal = &mysql.ReplicaStatus{}
	h.tm.sites[1].replicating = false
	h.tm.sites[1].sourceHost = ""
	h.tm.SetSpecDriftSites([]string{"follower-a"})
	return h, follower
}

func (h *stallHarness) attempt(t *testing.T) bool {
	t.Helper()
	started := h.tm.checkUpdate(context.Background())
	h.waitIdle(t)
	h.observed()
	return started
}

func TestCheckUpdate_CloneRecipientRoll(t *testing.T) {
	t.Run("no deferred clone: a divergent follower is not rolled", func(t *testing.T) {
		h, _ := cloneRollHarness(t)
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q without a clone waiting for the site", h.appliedSites())
		}
	})

	t.Run("deferred clone: rolled without replication", func(t *testing.T) {
		h, follower := cloneRollHarness(t)
		h.tm.noteCloneUnsealWait("follower-a")
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want follower-a", h.appliedSites())
		}
		follower.mu.Lock()
		defer follower.mu.Unlock()
		if follower.startReplicaCalls != 0 {
			t.Fatal("replication started on the clone recipient")
		}
		if len(h.drift()) != 0 {
			t.Fatalf("drift = %v, want none", h.drift())
		}
	})

	t.Run("the record lapses", func(t *testing.T) {
		h, _ := cloneRollHarness(t)
		h.tm.noteCloneUnsealWait("follower-a")
		h.clk.Advance(cloneUnsealWaitTTL + time.Second)
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q on a lapsed record", h.appliedSites())
		}
	})

	t.Run("cleared once the keyring is ready", func(t *testing.T) {
		h, _ := cloneRollHarness(t)
		h.tm.noteCloneUnsealWait("follower-a")
		h.tm.clearCloneUnsealWait("follower-a")
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q after the record was cleared", h.appliedSites())
		}
	})

	t.Run("never the active site", func(t *testing.T) {
		h, _ := cloneRollHarness(t)
		h.tm.SetSpecDriftSites([]string{"primary"})
		h.tm.noteCloneUnsealWait("primary")
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q: the active site was rolled as a clone recipient", h.appliedSites())
		}
	})

	t.Run("a writable recipient is not rolled", func(t *testing.T) {
		h, follower := cloneRollHarness(t)
		follower.mu.Lock()
		follower.readOnly = false
		follower.mu.Unlock()
		h.tm.noteCloneUnsealWait("follower-a")
		h.attempt(t)
		if h.appliedSites() != "" {
			t.Fatalf("applied %q to a writable site", h.appliedSites())
		}
		if d := h.drift(); len(d) != 1 || d[0] != "follower-a" {
			t.Fatalf("drift = %v, want follower-a kept", d)
		}
	})

	t.Run("an unreachable recipient is rolled", func(t *testing.T) {
		h, follower := cloneRollHarness(t)
		follower.mu.Lock()
		follower.err = errors.New("connection refused")
		follower.mu.Unlock()
		h.tm.ApplyUpdate = func(_ context.Context, site string) error {
			h.mu.Lock()
			h.applied = append(h.applied, site)
			h.mu.Unlock()
			follower.mu.Lock()
			follower.err = nil
			follower.mu.Unlock()
			return nil
		}
		h.tm.noteCloneUnsealWait("follower-a")
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want the crash-looping recipient rolled", h.appliedSites())
		}
	})

	t.Run("the keyring roll check still holds it", func(t *testing.T) {
		h, _ := cloneRollHarness(t)
		h.tm.KeyringRollRefusal = func(_ context.Context, site string) error {
			return &KeyringRollRefusedError{Site: site, Reason: "keys only its pod has"}
		}
		h.tm.noteCloneUnsealWait("follower-a")
		h.attempt(t)
		if h.appliedSites() != "" {
			t.Fatalf("applied %q past a keyring roll refusal", h.appliedSites())
		}
		if d := h.drift(); len(d) != 1 || d[0] != "follower-a" {
			t.Fatalf("drift = %v, want follower-a kept", d)
		}
	})
}

// A clone recipient that is a healthy replica is rolled the usual way
// (replication restarted and waited for) but is never handed the primary
// role: the clone would then have no donor.
func TestExecuteTargets_CloneRecipientIsNotTheHandoffTarget(t *testing.T) {
	u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
	u.tickInterval = time.Millisecond
	u.rolledSiteTimeout = 250 * time.Millisecond
	primary := &mockMySQL{readOnly: false}
	standby := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: stallPrimaryHost}}
	var applied []string
	_, err := u.ExecuteTargets(context.Background(),
		UpdateTarget{Name: "primary", Host: stallPrimaryHost, Checker: primary, Promotable: true, Drifted: true},
		[]UpdateTarget{{Name: "follower-a", Host: "mysql-follower-a-internal", Checker: standby, Promotable: true, Drifted: true,
			ExpectedSource: stallPrimaryHost, CloneRecipient: true}},
		func(_ context.Context, site string) error { applied = append(applied, site); return nil }, nil)
	if err == nil || !strings.Contains(err.Error(), "follower-a waits to be recloned") {
		t.Fatalf("err = %v, want the handoff refused for the clone recipient", err)
	}
	if strings.Join(applied, ",") != "follower-a" {
		t.Fatalf("applied = %v, want the recipient rolled and the active site kept", applied)
	}
	if primary.promoted || standby.promoted {
		t.Fatal("authority moved")
	}
}
