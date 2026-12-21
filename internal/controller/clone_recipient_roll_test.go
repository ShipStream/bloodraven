package controller

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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

func (g reconcilerKeyringGate) CloneUnsealRollState(ctx context.Context, _ types.NamespacedName, site string) (CloneUnsealRollState, error) {
	return g.r.CloneUnsealRollState(ctx, g.nn, site)
}

func (g reconcilerKeyringGate) ReleaseAbandonedCloneHold(ctx context.Context, _ types.NamespacedName, site string) error {
	return g.r.ReleaseAbandonedCloneHold(ctx, g.nn, site)
}

func (g reconcilerKeyringGate) ReportCloneRecipientHeld(ctx context.Context, _ types.NamespacedName, site string, st CloneUnsealRollState, why string) {
	g.r.ReportCloneRecipientHeld(ctx, g.nn, site, st, why)
}

func (g reconcilerKeyringGate) SealedSiteNeverInitialized(ctx context.Context, _ types.NamespacedName, site string) (bool, error) {
	return g.r.SealedSiteNeverInitialized(ctx, g.nn, site)
}

// beginPoll stands in for the start of a Poll, which counts it.
func (h *stallHarness) beginPoll() {
	h.tm.mu.Lock()
	h.tm.pollSeq++
	h.tm.mu.Unlock()
}

func (h *stallHarness) attempt(t *testing.T) bool {
	t.Helper()
	started := h.tm.checkUpdate(context.Background())
	h.waitIdle(t)
	h.observed()
	return started
}

// cloneRollFixture is a two-site encrypted group (primary active and
// sealed, follower-a the divergent old primary, sealed, fenced, without
// replication) under the real reconciler, clone gate, drift check, ordered
// updater, keyring roll check and production rollout wait
// (ReconcileSiteDeployment). The fake API server bumps a Deployment's
// generation when its pod template changes, and a fake kubelet replaces the
// pod and completes the rollout, unless it is stopped.
type cloneRollFixture struct {
	t      *testing.T
	fg     *v1beta1.MysqlFailoverGroup
	nn     types.NamespacedName
	r      *MysqlFailoverGroupReconciler
	c      client.Client
	sim    *keyringPodSim
	h      *stallHarness
	runner *TopologyManagerRunner

	mu          sync.Mutex
	kubeletDown bool
	onApply     func(site string)
}

func newCloneRollFixture(t *testing.T) *cloneRollFixture {
	t.Helper()
	ctx := context.Background()
	fg := encTestFG()
	fg.Spec.Sites[0].Name, fg.Spec.Sites[1].Name = "primary", "follower-a"
	fg.Status.ActiveSite = "primary"
	primaryKeys := []byte(`{"version":"1.0","elements":[{"id":"primary-master"}]}`)
	followerKeys := []byte(`{"version":"1.0","elements":[{"id":"follower-master"}]}`)
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "primary", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "primary", 1),
			KeyringVersion: 1, KeyringDigest: keyringDigest(primaryKeys)},
		{Name: "follower-a", Phase: v1beta1.KeyringPhaseSealed, KeyringSecret: v1beta1.KeyringSecretName(fg.Name, "follower-a", 1),
			KeyringVersion: 1, KeyringDigest: keyringDigest(followerKeys)},
	}}

	scheme := testScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(withTestPassphraseSecrets(append([]client.Object{newTestSecret()}, fg))...).
		WithInterceptorFuncs(interceptor.Funcs{
			// The API server: a new pod template is a new generation,
			// which the Deployment controller has not observed yet.
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if d, ok := obj.(*appsv1.Deployment); ok {
					var cur appsv1.Deployment
					if err := cl.Get(ctx, client.ObjectKeyFromObject(d), &cur); err == nil &&
						!equality.Semantic.DeepEqual(cur.Spec.Template, d.Spec.Template) {
						d.Generation = cur.Generation + 1
					}
				}
				return cl.Update(ctx, obj, opts...)
			},
		}).Build()
	r := &MysqlFailoverGroupReconciler{Client: c, Scheme: scheme, Recorder: record.NewFakeRecorder(1000),
		rolloutPollInterval: time.Millisecond}
	f := &cloneRollFixture{t: t, fg: fg, nn: client.ObjectKeyFromObject(fg), r: r, c: c}
	f.sim = newKeyringPodSim(t, c, fg)
	r.keyringStatus = f.sim.fetch
	store := &keyringEscrowStore{client: c, scheme: c.Scheme()}
	for site, keys := range map[string][]byte{"primary": primaryKeys, "follower-a": followerKeys} {
		if _, err := store.put(ctx, fg, site, keys); err != nil {
			t.Fatalf("escrow %s: %v", site, err)
		}
		f.sim.setLive(site, keys, true)
	}
	reconcileOnce(t, r)
	f.sim.startPod("primary")
	f.sim.startPod("follower-a")
	if !deploymentRendersSealedKeyring(siteDeployment(t, c, fg, "follower-a")) {
		t.Fatal("follower-a does not start sealed")
	}

	f.startManager()
	f.runner = NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), testutil.TestLogger())
	return f
}

// startManager starts the group's topology manager: at creation, and
// again for an operator restart, which keeps the MySQL servers and the
// group and loses everything the old manager held in memory.
func (f *cloneRollFixture) startManager() {
	t, r := f.t, f.r
	var servers []mysql.Checker
	if f.h != nil {
		for i := range f.h.tm.sites {
			servers = append(servers, f.h.tm.sites[i].mysql)
		}
	}
	h := newStallHarness(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate})
	f.h = h
	if servers != nil {
		for i := range h.tm.sites {
			h.tm.sites[i].mysql = servers[i]
		}
	} else {
		h.tm.sites[1].mysql = newCloneTestMySQL(h.tm.sites[1].mysql.(*mockMySQL), "uuid-follower-a")
		f.follower().replicaStatusVal = &mysql.ReplicaStatus{}
	}
	h.tm.sites[1].replicating = false
	h.tm.sites[1].sourceHost = ""
	h.tm.bootstrap = NewBootstrapController(testLogger())
	h.tm.SetKeyringGate(reconcilerKeyringGate{r: r, nn: f.nn})
	h.tm.ApplyUpdate = func(ctx context.Context, site string) error {
		h.mu.Lock()
		h.applied = append(h.applied, site)
		h.mu.Unlock()
		f.mu.Lock()
		hook, down := f.onApply, f.kubeletDown
		f.mu.Unlock()
		if hook != nil {
			hook(site)
		}
		if !down {
			go f.kubelet(ctx, site)
		}
		return r.ReconcileSiteDeployment(ctx, f.nn, site)
	}
	h.tm.KeyringRollRefusal = func(ctx context.Context, site string) error {
		return r.SiteKeyringRollRefusal(ctx, f.nn, site)
	}
}

func (f *cloneRollFixture) follower() *mockMySQL {
	return f.h.tm.sites[1].mysql.(*cloneTestMySQL).mockMySQL
}
func (f *cloneRollFixture) primary() *mockMySQL { return f.h.tm.sites[0].mysql.(*mockMySQL) }

// kubelet replaces site's pod once its Deployment has a generation the
// Deployment controller has not observed, and completes the rollout.
func (f *cloneRollFixture) kubelet(ctx context.Context, site string) {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		var d appsv1.Deployment
		if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.fg.Namespace, Name: resourceName(f.fg.Name, site)}, &d); err == nil &&
			d.Generation > d.Status.ObservedGeneration {
			if err := f.sim.startPodE(site); err != nil {
				f.t.Errorf("kubelet: %v", err)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// poll is the part of a Poll this deadlock lives in, in Poll's order: the
// clone-hold releases, the reclone request, then the ordered update (with
// the runner's drift check before it).
func (f *cloneRollFixture) poll() {
	f.t.Helper()
	ctx := context.Background()
	// The runner's sync hands the manager the held and resealing sites
	// from the group's status.
	fresh := freshGroup(f.t, f.c, f.fg)
	f.h.tm.SetCloneHeldSites(cloneHeldSites(fresh))
	f.h.tm.SetResealSites(resealSites(fresh))
	f.h.beginPoll()
	f.h.tm.releaseCloneHold(ctx)
	f.h.tm.waitCloneHoldSweeps()
	f.h.tm.checkReclone(ctx)
	f.runner.checkSpecDrift(ctx, freshGroup(f.t, f.c, f.fg), f.h.tm)
	f.h.tm.checkUpdate(ctx)
	f.h.waitIdle(f.t)
	f.h.observed()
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
// In Poll's order, with the production rollout wait: the poll that defers
// the clone rolls the recipient onto the writable keyring, fences it
// first, does not touch the active site, does not start replication on the
// recipient, and the gate then reports it ready for CLONE INSTANCE.
func TestOrderedUpdate_RollsDivergentCloneRecipientOntoWritableKeyring(t *testing.T) {
	ctx := context.Background()
	f := newCloneRollFixture(t)

	// Nothing drifts, and a divergent follower is not rolled on its own.
	f.poll()
	if got := f.h.appliedSites(); got != "" {
		t.Fatalf("applied %q before any reclone was requested", got)
	}

	f.h.tm.SetRecloneSite("follower-a")
	f.poll()
	if s := siteStatus(freshGroup(t, f.c, f.fg), "follower-a"); s.Phase != v1beta1.KeyringPhaseUnsealed || s.UnsealReason != v1beta1.UnsealReasonClone {
		t.Fatalf("follower-a = %s/%s (%s), want Unsealed for Clone", s.Phase, s.UnsealReason, s.Message)
	}
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want the clone recipient rolled onto its writable keyring (the v1.8.2 deadlock)", got)
	}
	if got := f.sim.crashes(); got != "" {
		t.Fatalf("the clone recipient's roll lost keys: %s", got)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
		t.Fatal("follower-a's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "primary")) {
		t.Fatal("the active site's Deployment changed")
	}
	follower := f.follower()
	follower.mu.Lock()
	starts, fenced := follower.startReplicaCalls, follower.superReadOnly
	follower.mu.Unlock()
	if starts != 0 {
		t.Fatalf("replication was started %d times on the divergent clone recipient", starts)
	}
	if !fenced {
		t.Fatal("the clone recipient was not fenced with super_read_only before its roll")
	}
	if d := f.h.drift(); len(d) != 0 {
		t.Fatalf("drift after the roll = %v, want none", d)
	}
	if ready, err := f.r.RequestKeyringUnseal(ctx, f.nn, "follower-a"); err != nil || !ready {
		t.Fatalf("RequestKeyringUnseal after the roll = %v, %v; want the recipient ready for CLONE INSTANCE", ready, err)
	}
}

// The active primary dies while the clone recipient's rollout waits for a
// pod that never becomes Ready. The update holds the sites, and emergency
// failover with them, so it must end within the primary loss window, not
// after the production rollout wait's 5 minutes.
func TestOrderedUpdate_DonorLossDuringCloneRecipientRolloutReleasesTheClaim(t *testing.T) {
	f := newCloneRollFixture(t)
	f.h.tm.updater.primaryLossWindow = 20 * time.Millisecond
	f.mu.Lock()
	f.kubeletDown = true
	f.onApply = func(string) {
		p := f.primary()
		p.mu.Lock()
		p.err = errors.New("dial tcp: i/o timeout")
		p.mu.Unlock()
	}
	f.mu.Unlock()

	f.h.tm.SetRecloneSite("follower-a")
	start := time.Now()
	f.poll()
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("the update held the sites for %s after the primary was lost", took)
	}
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want follower-a", got)
	}
	f.h.tm.mu.RLock()
	running, refused := f.h.tm.deploymentUpdateRunning, f.h.tm.bootstrapClaimRefusedLocked()
	f.h.tm.mu.RUnlock()
	if running || f.h.tm.isUpdating() {
		t.Fatal("the ordered update still holds the sites")
	}
	if refused != "" {
		t.Fatalf("topology changes are still refused: %s", refused)
	}
}

// fakeCloneGate is a clone gate whose answers the test sets: which sites
// wait for a roll, and their pods' UIDs.
type fakeCloneGate struct {
	mu          sync.Mutex
	awaiting    map[string]bool
	uids        map[string][]string
	err         error
	heldReports []string
}

func newFakeCloneGate(sites ...string) *fakeCloneGate {
	g := &fakeCloneGate{awaiting: map[string]bool{}, uids: map[string][]string{}}
	for _, s := range sites {
		g.awaiting[s] = true
		g.uids[s] = []string{"uid-" + s + "-1"}
	}
	return g
}

func (g *fakeCloneGate) RequestKeyringUnseal(context.Context, types.NamespacedName, string) (bool, error) {
	return false, nil
}

func (g *fakeCloneGate) NotifyCloneComplete(context.Context, types.NamespacedName, string) error {
	return nil
}

func (g *fakeCloneGate) CloneUnsealRollState(_ context.Context, _ types.NamespacedName, site string) (CloneUnsealRollState, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil {
		return CloneUnsealRollState{}, g.err
	}
	st := CloneUnsealRollState{AwaitingRoll: g.awaiting[site]}
	if !st.AwaitingRoll {
		return st, nil
	}
	st.PodUIDs = append([]string(nil), g.uids[site]...)
	for _, u := range st.PodUIDs {
		st.Diagnostics = append(st.Diagnostics, "pod with uid="+u+": mysql container last reported running")
	}
	return st, nil
}

func (g *fakeCloneGate) ReportCloneRecipientHeld(_ context.Context, _ types.NamespacedName, site string, _ CloneUnsealRollState, why string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.heldReports = append(g.heldReports, site+": "+why)
}

func (g *fakeCloneGate) set(fn func(g *fakeCloneGate)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	fn(g)
}

func (g *fakeCloneGate) heldReported() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.heldReports...)
}

// cloneTestMySQL is a mockMySQL with a server identity, whose pinned
// session is itself, and whose CheckReadOnly and @@server_uuid answers can
// be scripted. onFence runs when super_read_only is set; with fenceNoop
// set, setting it changes nothing.
type cloneTestMySQL struct {
	*mockMySQL
	smu       sync.Mutex
	uuid      string
	script    []readOnlyAnswer
	uuids     []string
	onFence   func()
	fenceNoop bool
}

type readOnlyAnswer struct {
	readOnly bool
	err      error
}

func newCloneTestMySQL(m *mockMySQL, uuid string) *cloneTestMySQL {
	return &cloneTestMySQL{mockMySQL: m, uuid: uuid}
}

func (s *cloneTestMySQL) CheckReadOnly(ctx context.Context) (bool, error) {
	s.smu.Lock()
	if len(s.script) > 0 {
		a := s.script[0]
		s.script = s.script[1:]
		s.smu.Unlock()
		return a.readOnly, a.err
	}
	s.smu.Unlock()
	return s.mockMySQL.CheckReadOnly(ctx)
}

func (s *cloneTestMySQL) ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error) {
	s.mockMySQL.mu.Lock()
	err := s.mockMySQL.err
	s.mockMySQL.mu.Unlock()
	if err != nil {
		return mysql.GTIDSnapshot{}, err
	}
	s.smu.Lock()
	defer s.smu.Unlock()
	uuid := s.uuid
	if len(s.uuids) > 0 {
		uuid, s.uuids = s.uuids[0], s.uuids[1:]
	}
	return mysql.GTIDSnapshot{ServerUUID: uuid}, nil
}

func (s *cloneTestMySQL) SetSuperReadOnly(ctx context.Context, on bool) error {
	s.smu.Lock()
	hook, noop := s.onFence, s.fenceNoop
	s.smu.Unlock()
	if hook != nil {
		hook()
	}
	if noop {
		return nil
	}
	return s.mockMySQL.SetSuperReadOnly(ctx, on)
}

func (s *cloneTestMySQL) PinSession(context.Context) (mysql.Session, error) {
	s.mockMySQL.mu.Lock()
	err := s.mockMySQL.err
	s.mockMySQL.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return mysql.CheckerSession(s), nil
}

var errProbeTimeout = context.DeadlineExceeded

// cloneRollHarness is a stall harness whose follower-a is a divergent site
// (fenced, no replication) with spec drift, under a fake clone gate that
// reports it Unsealed for a clone and waiting for its roll.
func cloneRollHarness(t *testing.T) (*stallHarness, *cloneTestMySQL, *fakeCloneGate) {
	t.Helper()
	h := newStallHarness(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate})
	follower := newCloneTestMySQL(h.tm.sites[1].mysql.(*mockMySQL), "uuid-follower-a")
	h.tm.sites[1].mysql = follower
	follower.replicaStatusVal = &mysql.ReplicaStatus{}
	h.tm.sites[1].replicating = false
	h.tm.sites[1].sourceHost = ""
	gate := newFakeCloneGate("follower-a")
	h.tm.SetKeyringGate(gate)
	h.tm.SetSpecDriftSites([]string{"follower-a"})
	return h, follower, gate
}

// deferClone is a clone of follower-a from primary deferred for its
// keyring, as startBootstrapByName records it.
func deferClone(t *testing.T, h *stallHarness, source string) {
	t.Helper()
	if source == "reclone" {
		h.tm.SetRecloneSite("follower-a")
	}
	if h.tm.startBootstrapByName(context.Background(), "primary", "follower-a", source) {
		t.Fatal("the clone started")
	}
}

func TestCheckUpdate_CloneRecipientRoll(t *testing.T) {
	t.Run("no deferred clone: a divergent follower is not rolled", func(t *testing.T) {
		h, _, _ := cloneRollHarness(t)
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q without a clone waiting for the site", h.appliedSites())
		}
	})

	t.Run("deferred reclone: fenced and rolled without replication", func(t *testing.T) {
		h, follower, _ := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want follower-a", h.appliedSites())
		}
		follower.mu.Lock()
		defer follower.mu.Unlock()
		if follower.startReplicaCalls != 0 || !follower.superReadOnly {
			t.Fatalf("startReplica calls = %d, super_read_only = %v; want 0 and fenced", follower.startReplicaCalls, follower.superReadOnly)
		}
	})

	t.Run("a deferral for anything but the clone's roll records nothing", func(t *testing.T) {
		// A rotation, a missing encryption status, a pod that rolled and
		// is not Ready yet: the gate says not ready, but not because the
		// site waits for a roll.
		h, _, gate := cloneRollHarness(t)
		gate.set(func(g *fakeCloneGate) { g.awaiting["follower-a"] = false })
		deferClone(t, h, "reclone")
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q on a deferral that was not for the clone's roll", h.appliedSites())
		}
	})

	t.Run("auto-clone with a poll interval longer than any timer", func(t *testing.T) {
		// Poll runs the update check before the auto-clone, so the
		// deferral is always one poll old when the update sees it.
		h, _, _ := cloneRollHarness(t)
		h.beginPoll()
		if h.attempt(t) {
			t.Fatal("an update started before any clone was deferred")
		}
		deferClone(t, h, "auto-clone")
		h.clk.Advance(5 * time.Minute)
		h.beginPoll()
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want the auto-clone recipient rolled on the next poll", h.appliedSites())
		}
	})

	t.Run("a deferral no poll repeated lapses", func(t *testing.T) {
		h, _, _ := cloneRollHarness(t)
		deferClone(t, h, "auto-clone")
		h.beginPoll()
		h.beginPoll()
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q on a deferral two polls old", h.appliedSites())
		}
	})

	t.Run("a withdrawn reclone is not eligible", func(t *testing.T) {
		h, _, _ := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		h.tm.cancelPendingReclone("follower-a")
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q for a withdrawn reclone", h.appliedSites())
		}
	})

	t.Run("restore cancellation after planning", func(t *testing.T) {
		// The update was planned with the clone standing; the restore
		// queue withdraws the request before the Deployment is written.
		h, _, _ := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		h.tm.KeyringRollRefusal = func(_ context.Context, site string) error {
			h.tm.cancelPendingReclone(site)
			return nil
		}
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q after the reclone was withdrawn", got)
		}
		if d := h.drift(); len(d) != 1 || d[0] != "follower-a" {
			t.Fatalf("drift = %v, want follower-a kept", d)
		}
	})

	t.Run("the clone hold ends after planning", func(t *testing.T) {
		h, _, gate := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		h.tm.KeyringRollRefusal = func(context.Context, string) error {
			gate.set(func(g *fakeCloneGate) { g.awaiting["follower-a"] = false })
			return nil
		}
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q after the site stopped waiting for a roll", got)
		}
	})

	t.Run("the donor is no longer active", func(t *testing.T) {
		h, _, _ := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		h.tm.mu.Lock()
		h.tm.cloneUnseal.donor = "follower-b"
		h.tm.mu.Unlock()
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q for a clone from another donor", h.appliedSites())
		}
	})

	t.Run("never the active site", func(t *testing.T) {
		h, _, _ := cloneRollHarness(t)
		h.tm.SetSpecDriftSites([]string{"primary"})
		h.tm.mu.Lock()
		h.tm.cloneUnseal = &cloneUnsealIntent{site: "primary", donor: "primary", source: "auto-clone"}
		h.tm.mu.Unlock()
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q: the active site was rolled as a clone recipient", h.appliedSites())
		}
	})

	t.Run("writable, then a probe timeout, is not rolled", func(t *testing.T) {
		h, follower, _ := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		follower.script = []readOnlyAnswer{{readOnly: false}, {err: errProbeTimeout}, {err: errProbeTimeout}, {err: errProbeTimeout}}
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q to a site seen writable", got)
		}
	})

	t.Run("read-only when planned, writable at the write", func(t *testing.T) {
		h, follower, _ := cloneRollHarness(t)
		follower.script = []readOnlyAnswer{{readOnly: true}, {readOnly: false}}
		deferClone(t, h, "reclone")
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q to a site writable at the write", got)
		}
	})

	t.Run("the reclone is withdrawn while the recipient is fenced", func(t *testing.T) {
		h, follower, _ := cloneRollHarness(t)
		follower.onFence = func() { h.tm.cancelPendingReclone("follower-a") }
		deferClone(t, h, "reclone")
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q after the reclone was withdrawn during the fence", got)
		}
	})

	t.Run("super_read_only that does not take is no fence", func(t *testing.T) {
		// read_only=ON alone, as a pod that booted with --read-only=ON
		// reads, is not the fence.
		h, follower, _ := cloneRollHarness(t)
		follower.fenceNoop = true
		deferClone(t, h, "reclone")
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q with super_read_only OFF", got)
		}
	})

	t.Run("the fence is read back from another server", func(t *testing.T) {
		h, follower, _ := cloneRollHarness(t)
		follower.uuids = []string{"uuid-follower-a", "uuid-replacement"}
		deferClone(t, h, "reclone")
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q although the fence was confirmed on another server", got)
		}
	})

	unreachable := func(t *testing.T) (*stallHarness, *cloneTestMySQL, *fakeCloneGate) {
		t.Helper()
		h, follower, gate := cloneRollHarness(t)
		follower.mu.Lock()
		follower.err = errors.New("connection refused")
		follower.mu.Unlock()
		h.tm.ApplyUpdate = func(_ context.Context, site string) error {
			h.mu.Lock()
			h.applied = append(h.applied, site)
			h.mu.Unlock()
			follower.mu.Lock()
			follower.err = nil // the new pod answers
			follower.mu.Unlock()
			return nil
		}
		deferClone(t, h, "reclone")
		return h, follower, gate
	}

	t.Run("unreachable waits, says why, and retries after the hold", func(t *testing.T) {
		h, _, gate := unreachable(t)
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q to an unreachable recipient", got)
		}
		if held := gate.heldReported(); len(held) != 1 || !strings.Contains(held[0], "does not answer") {
			t.Fatalf("held reports = %v, want one saying the recipient does not answer", held)
		}
		if d := h.drift(); len(d) != 1 || d[0] != "follower-a" {
			t.Fatalf("drift = %v, want follower-a kept", d)
		}
		// Held, not failed: the next attempt waits out the hold.
		deferClone(t, h, "reclone")
		if h.attempt(t) {
			t.Fatal("an update attempt started inside the clone-recipient hold")
		}
		h.clk.Advance(cloneRecipientHoldRetry)
		deferClone(t, h, "reclone")
		if !h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("after the hold: applied %q, want another attempt that still waits", h.appliedSites())
		}
	})

	t.Run("the roll goes ahead once the recipient answers again", func(t *testing.T) {
		h, follower, _ := unreachable(t)
		h.attempt(t)
		follower.mu.Lock()
		follower.err = nil
		follower.mu.Unlock()
		h.clk.Advance(cloneRecipientHoldRetry)
		deferClone(t, h, "reclone")
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want the recipient fenced and rolled once it answers", h.appliedSites())
		}
		follower.mu.Lock()
		defer follower.mu.Unlock()
		if !follower.superReadOnly {
			t.Fatal("the recipient was rolled without its fence")
		}
	})

	t.Run("a gate that cannot confirm refuses", func(t *testing.T) {
		h, _, gate := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		gate.set(func(g *fakeCloneGate) { g.err = errors.New("apiserver unavailable") })
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q without the gate's confirmation", got)
		}
	})

	t.Run("the keyring roll check still holds it", func(t *testing.T) {
		h, _, _ := cloneRollHarness(t)
		h.tm.KeyringRollRefusal = func(_ context.Context, site string) error {
			return &KeyringRollRefusedError{Site: site, Reason: "keys only its pod has"}
		}
		deferClone(t, h, "reclone")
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

// A follower roll whose rollout never completes ends once the primary is
// lost, for every follower, not only clone recipients.
func TestExecuteTargets_PrimaryLossEndsAFollowerRolloutWait(t *testing.T) {
	u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
	u.tickInterval = time.Millisecond
	u.primaryLossWindow = 10 * time.Millisecond
	primary := &mockMySQL{readOnly: false}
	follower := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: stallPrimaryHost}}
	start := time.Now()
	_, err := u.ExecuteTargets(context.Background(),
		UpdateTarget{Name: "primary", Host: stallPrimaryHost, Checker: primary, Promotable: true},
		[]UpdateTarget{{Name: "follower-a", Checker: follower, Drifted: true, ExpectedSource: stallPrimaryHost}},
		func(ctx context.Context, _ string) error {
			primary.mu.Lock()
			primary.err = errors.New("connection refused")
			primary.mu.Unlock()
			<-ctx.Done() // the rollout wait of a pod that never becomes Ready
			return &RolloutIncompleteError{Site: "follower-a", Err: ctx.Err()}
		}, nil)
	if !errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("err = %v, want errActivePrimaryLost", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("took %s", took)
	}
}

// The active primary fences itself (it answers read_only=ON) while the
// clone recipient's rollout waits for a pod that never becomes Ready. It
// still answers every probe, but it is no longer the primary, and the
// update holds off the re-assert and failover that would restore one.
func TestOrderedUpdate_ReadOnlyDonorDuringCloneRecipientRolloutReleasesTheClaim(t *testing.T) {
	f := newCloneRollFixture(t)
	f.h.tm.updater.primaryLossWindow = 50 * time.Millisecond
	f.mu.Lock()
	f.kubeletDown = true
	f.onApply = func(string) {
		p := f.primary()
		p.mu.Lock()
		p.readOnly = true
		p.mu.Unlock()
	}
	f.mu.Unlock()

	f.h.tm.SetRecloneSite("follower-a")
	start := time.Now()
	f.poll()
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("the update held the sites for %s after the primary fenced itself", took)
	}
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want follower-a", got)
	}
	if f.h.tm.isUpdating() {
		t.Fatal("the ordered update still holds the sites")
	}
}

// blackholedMySQL is a mockMySQL whose CheckReadOnly, once blackholed, does
// not answer until its context ends, as a probe through a dropped flow.
type blackholedMySQL struct {
	*mockMySQL
	bmu        sync.Mutex
	blackholed bool
}

func (b *blackholedMySQL) blackhole() {
	b.bmu.Lock()
	b.blackholed = true
	b.bmu.Unlock()
}

func (b *blackholedMySQL) CheckReadOnly(ctx context.Context) (bool, error) {
	b.bmu.Lock()
	hole := b.blackholed
	b.bmu.Unlock()
	if hole {
		<-ctx.Done()
		return false, ctx.Err()
	}
	return b.mockMySQL.CheckReadOnly(ctx)
}

// Probes that each run out their full timeout (5s in production, longer
// than the window) do not stretch the loss window: the update ends once
// the window has passed without the primary confirmed writable.
func TestExecuteTargets_BlackholedPrimaryProbesEndTheUpdateWithinTheWindow(t *testing.T) {
	u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
	u.tickInterval = 50 * time.Millisecond
	u.primaryLossWindow = 300 * time.Millisecond
	primary := &blackholedMySQL{mockMySQL: &mockMySQL{readOnly: false}}
	follower := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: stallPrimaryHost}}
	var start time.Time
	_, err := u.ExecuteTargets(context.Background(),
		UpdateTarget{Name: "primary", Host: stallPrimaryHost, Checker: primary, Promotable: true},
		[]UpdateTarget{{Name: "follower-a", Checker: follower, Drifted: true, ExpectedSource: stallPrimaryHost}},
		func(ctx context.Context, _ string) error {
			start = time.Now()
			primary.blackhole()
			<-ctx.Done()
			return &RolloutIncompleteError{Site: "follower-a", Err: ctx.Err()}
		}, nil)
	if !errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("err = %v, want errActivePrimaryLost", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("the update ended %s after the primary was blackholed, want about the 300ms window", took)
	}
}

// One watch spans the rollout and the catch-up wait after it: a primary
// that turned read-only during the rollout is lost one window after that,
// not one window after the wait began.
func TestExecuteTargets_PrimaryLossWindowSpansRolloutAndCatchUp(t *testing.T) {
	u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
	u.tickInterval = 10 * time.Millisecond
	u.primaryLossWindow = time.Second
	u.rolledSiteTimeout = time.Minute
	primary := &mockMySQL{readOnly: false}
	follower := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: stallPrimaryHost}}
	var start time.Time
	_, err := u.ExecuteTargets(context.Background(),
		UpdateTarget{Name: "primary", Host: stallPrimaryHost, Checker: primary, Promotable: true},
		[]UpdateTarget{{Name: "follower-a", Checker: follower, Drifted: true, ExpectedSource: stallPrimaryHost}},
		func(context.Context, string) error {
			start = time.Now()
			primary.mu.Lock()
			primary.readOnly = true
			primary.mu.Unlock()
			follower.mu.Lock()
			follower.replicaStatusVal = &mysql.ReplicaStatus{SourceHost: stallPrimaryHost} // threads down
			follower.startReplicaErr = errors.New("source unreachable")
			follower.mu.Unlock()
			time.Sleep(700 * time.Millisecond) // the rollout
			return nil
		}, nil)
	if !errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("err = %v, want errActivePrimaryLost", err)
	}
	if took := time.Since(start); took >= 1600*time.Millisecond {
		t.Fatalf("the update ended %s after the primary turned read-only; the window restarted at the catch-up wait", took)
	}
}

// slowMySQL answers CheckReadOnly after latency.
type slowMySQL struct {
	*mockMySQL
	latency time.Duration
}

func (s *slowMySQL) CheckReadOnly(ctx context.Context) (bool, error) {
	select {
	case <-time.After(s.latency):
	case <-ctx.Done():
		return false, ctx.Err()
	}
	return s.mockMySQL.CheckReadOnly(ctx)
}

// A writable primary whose probes take a while is not lost: a probe
// confirms it when the answer arrives, and the next probe starts a tick
// after the previous one started, not a tick after it answered. Timestamped
// at its start and followed by a full tick after it answered, every probe
// after the first would get only window-(latency+tick) and be cut off.
func TestWhileWatching_SlowProbesOfAWritablePrimaryDoNotLoseIt(t *testing.T) {
	u := NewUpdateController(NewFailoverController(testLogger()), testLogger())
	u.tickInterval = 50 * time.Millisecond
	u.primaryLossWindow = 90 * time.Millisecond
	primary := &slowMySQL{mockMySQL: &mockMySQL{readOnly: false}, latency: 30 * time.Millisecond}
	err := u.whileWatching(context.Background(), u.newPrimaryWatch(primary), func(ctx context.Context) error {
		select {
		case <-time.After(600 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatalf("a writable primary answering in 30ms was lost: %v", err)
	}
	primary.mu.Lock()
	probes := primary.checkReadOnlyCalls
	primary.mu.Unlock()
	if probes < 8 {
		t.Fatalf("primary probed %d times in 600ms at a 50ms cadence, want at least 8", probes)
	}
}

// drainEventsOf returns the Events recorded so far.
func drainEventsOf(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func eventsWith(events []string, reason string) []string {
	var out []string
	for _, e := range events {
		if strings.Contains(e, " "+reason+" ") {
			out = append(out, e)
		}
	}
	return out
}

// The divergent old primary of the lab case, but isolated: its MySQL does
// not answer. Nothing the operator can see proves its mysqld stopped, so
// the roll waits and says why, with what Kubernetes reports about the
// site's pod as diagnostics. Once the site answers, it is fenced and
// rolled.
func TestOrderedUpdate_UnreachableCloneRecipientWaitsUntilItAnswers(t *testing.T) {
	f := newCloneRollFixture(t)
	rec := f.r.Recorder.(*record.FakeRecorder)
	follower := f.follower()
	follower.mu.Lock()
	follower.err = errors.New("dial tcp: i/o timeout")
	follower.mu.Unlock()
	podUID := ""
	var pods corev1.PodList
	if err := f.c.List(context.Background(), &pods, client.InNamespace(f.fg.Namespace)); err != nil {
		t.Fatal(err)
	}
	for _, p := range pods.Items {
		if strings.Contains(p.Name, "follower-a") {
			podUID = string(p.UID)
		}
	}
	if podUID == "" {
		t.Fatal("the follower's pod has no UID")
	}
	drainEventsOf(rec)

	f.h.tm.SetRecloneSite("follower-a")
	f.poll()
	if got := f.h.appliedSites(); got != "" {
		t.Fatalf("applied %q to an unreachable recipient", got)
	}
	held := eventsWith(drainEventsOf(rec), v1beta1.EventCloneRecipientRollHeld)
	if len(held) != 1 || !strings.Contains(held[0], "does not answer") || !strings.Contains(held[0], "uid="+podUID) ||
		!strings.Contains(held[0], "not proof") {
		t.Fatalf("CloneRecipientRollHeld = %v, want one saying it does not answer and listing pod uid %s as diagnostics", held, podUID)
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
		t.Fatal("the held recipient's Deployment changed")
	}

	// Inside the hold nothing is tried; after it, still nothing while the
	// site does not answer.
	f.poll()
	f.h.clk.Advance(cloneRecipientHoldRetry)
	f.poll()
	if got := f.h.appliedSites(); got != "" {
		t.Fatalf("applied %q to an unreachable recipient", got)
	}

	// The site answers again: fenced and rolled.
	follower.mu.Lock()
	follower.err = nil
	follower.mu.Unlock()
	f.h.clk.Advance(cloneRecipientHoldRetry)
	f.poll()
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want the recipient rolled once it answers", got)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
		t.Fatal("follower-a's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "primary")) {
		t.Fatal("the active site's Deployment changed")
	}
}

// Removing the reclone annotation before the clone starts withdraws the
// request: neither the roll of the recipient that waits for it nor the
// clone runs. Before, the queued request outlived its annotation.
func TestRunner_RemovedRecloneAnnotationWithdrawsTheQueuedReclone(t *testing.T) {
	ctx := context.Background()
	withdrawn := func(t *testing.T, owner string, annotated bool) (*stallHarness, bool) {
		t.Helper()
		h, _, _ := cloneRollHarness(t)
		fg := newTestFG()
		if annotated {
			fg.Annotations = map[string]string{v1beta1.RecloneAnnotation: "follower-a:confirm=" + fg.Name + ":uid=" + string(fg.UID)}
		}
		_, c := newReconciler(fg)
		runner := NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), testutil.TestLogger())
		if !h.tm.SetRecloneSiteFor("follower-a", owner) {
			t.Fatal("the reclone was not queued")
		}
		if h.tm.startBootstrapByName(ctx, "primary", "follower-a", "reclone") {
			t.Fatal("the clone started")
		}
		// The runner's cached copy no longer carries the annotation.
		stale := fg.DeepCopy()
		stale.Annotations = nil
		runner.handleRecloneAnnotation(ctx, stale, client.ObjectKeyFromObject(fg), h.tm)
		h.tm.mu.RLock()
		pending := h.tm.reclonePendingSite
		h.tm.mu.RUnlock()
		return h, pending == ""
	}

	t.Run("an administrator's reclone is withdrawn and nothing is rolled", func(t *testing.T) {
		h, gone := withdrawn(t, "", false)
		if !gone {
			t.Fatal("the queued reclone outlived its annotation")
		}
		if h.attempt(t) || h.appliedSites() != "" {
			t.Fatalf("applied %q for a withdrawn reclone", h.appliedSites())
		}
		if h.tm.checkReclone(context.Background()) {
			t.Fatal("the withdrawn reclone started")
		}
	})

	t.Run("a cached copy that lags the annotation withdraws nothing", func(t *testing.T) {
		if _, gone := withdrawn(t, "", true); gone {
			t.Fatal("a reclone whose annotation is still there was withdrawn")
		}
	})

	t.Run("the operator's own reclone has no annotation and stays", func(t *testing.T) {
		if _, gone := withdrawn(t, recloneOwnerOwnLoss, false); gone {
			t.Fatal("the operator's own reclone was withdrawn")
		}
	})
}

// pausingGate is a clone gate whose RequestKeyringUnseal stops until the
// test releases it, then reports the recipient ready.
type pausingGate struct {
	entered chan struct{}
	release chan struct{}
}

func (g *pausingGate) RequestKeyringUnseal(context.Context, types.NamespacedName, string) (bool, error) {
	close(g.entered)
	<-g.release
	return true, nil
}

func (g *pausingGate) NotifyCloneComplete(context.Context, types.NamespacedName, string) error {
	return nil
}

// A reclone withdrawn while its admission waits at the keyring gate (or
// on the donor check) is not cloned when admission resumes: the clone is
// committed only while the request it was admitted for is still the
// pending one. Before, admission entered Cloning on whatever was pending,
// or on nothing, and a withdrawal that had succeeded still became a
// CLONE INSTANCE.
func TestCheckReclone_WithdrawnDuringAdmissionIsNotCloned(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		replace bool // a new request for the same site replaces the withdrawn one
	}{
		{name: "withdrawn"},
		{name: "withdrawn and requested again", replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, follower, _ := cloneRollHarness(t)
			h.tm.bootstrap = NewBootstrapController(testLogger())
			gate := &pausingGate{entered: make(chan struct{}), release: make(chan struct{})}
			h.tm.SetKeyringGate(gate)
			fg := newTestFG()
			_, c := newReconciler(fg) // the group, its reclone annotation already removed
			runner := NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), testutil.TestLogger())
			h.tm.SetRecloneSite("follower-a")

			started := make(chan bool, 1)
			go func() { started <- h.tm.checkReclone(ctx) }()
			select {
			case <-gate.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("admission did not reach the keyring gate")
			}
			// Withdrawn through the runner while admission waits.
			runner.handleRecloneAnnotation(ctx, fg, client.ObjectKeyFromObject(fg), h.tm)
			if h.tm.pendingRecloneRequest("follower-a") != 0 {
				t.Fatal("the runner did not withdraw the reclone")
			}
			if tc.replace {
				h.tm.SetRecloneSite("follower-a")
			}
			close(gate.release)
			if <-started {
				t.Fatal("checkReclone reports a clone started for a withdrawn request")
			}
			h.tm.mu.RLock()
			phase, recipient := h.tm.bootstrapPhase, h.tm.bootstrapRecipient
			h.tm.mu.RUnlock()
			if phase == BootstrapPhaseCloning || phase == BootstrapPhaseRestarting || phase == BootstrapPhaseSetupRepl || recipient == "follower-a" {
				t.Fatalf("bootstrap phase %q for %q: the withdrawn reclone was admitted", phase, recipient)
			}
			h.tm.WaitOrderedUpdateIdleForSim()
			follower.mu.Lock()
			clones := follower.cloneCalls
			follower.mu.Unlock()
			if clones != 0 {
				t.Fatalf("CLONE INSTANCE ran %d times on the recipient of a withdrawn reclone", clones)
			}
		})
	}
}

// withdrawReclone is the runner's sync finding the group's reclone
// annotation gone.
func (f *cloneRollFixture) withdrawReclone() {
	f.t.Helper()
	f.runner.handleRecloneAnnotation(context.Background(), freshGroup(f.t, f.c, f.fg), f.nn, f.h.tm)
	if f.h.tm.pendingRecloneRequest("follower-a") != 0 {
		f.t.Fatal("the runner did not withdraw the reclone")
	}
}

func (f *cloneRollFixture) keyring(site string) *v1beta1.SiteEncryptionStatus {
	return siteStatus(freshGroup(f.t, f.c, f.fg), site)
}

// pollsToRelease is how many polls of a manager, nothing wanting the hold,
// it takes to release an abandoned Clone keyring hold.
const pollsToRelease = cloneHoldReleaseGracePolls + cloneHoldUnclaimedPolls

func (f *cloneRollFixture) pollN(n int) {
	f.t.Helper()
	for i := 0; i < n; i++ {
		f.poll()
	}
}

func (f *cloneRollFixture) unreachable(down bool) {
	follower := f.follower()
	follower.mu.Lock()
	defer follower.mu.Unlock()
	if down {
		follower.err = errors.New("dial tcp: i/o timeout")
	} else {
		follower.err = nil
	}
}

func (f *cloneRollFixture) wantKeyring(site string, phase v1beta1.SiteKeyringPhase, reason v1beta1.KeyringUnsealReason) {
	f.t.Helper()
	if s := f.keyring(site); s.Phase != phase || s.UnsealReason != reason {
		f.t.Fatalf("%s keyring = %s/%s (%s), want %s/%s", site, s.Phase, s.UnsealReason, s.Message, phase, reason)
	}
}

// A reclone withdrawn after the keyring gate held its recipient Unsealed
// for the clone releases that hold, and the site seals again (#322). Its
// clone never starts, so nothing else would: the hold is sticky, and the
// site stayed Unsealed, EncryptionAtRestReady degraded, for good.
func TestWithdrawnReclone_ReleasesItsKeyringHoldAndTheSiteSealsAgain(t *testing.T) {
	ctx := context.Background()

	t.Run("its pod never rolled: back to Sealed against its escrow", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.unreachable(true) // held: no roll
		f.h.tm.SetRecloneSite("follower-a")
		f.poll()
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)
		if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
			t.Fatal("the held recipient rolled")
		}

		f.withdrawReclone()
		f.pollN(pollsToRelease)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseSealed, "")
		if got := f.keyring("follower-a").KeyringSecret; got != v1beta1.KeyringSecretName(f.fg.Name, "follower-a", 1) {
			t.Fatalf("sealed against %q, want its escrow v1", got)
		}
		reconcileOnce(t, f.r) // confirmed against MySQL
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseSealed, "")
		if got := f.h.appliedSites(); got != "" {
			t.Fatalf("applied %q", got)
		}
		if f.follower().cloneCalls != 0 {
			t.Fatal("a withdrawn reclone cloned")
		}
	})

	t.Run("its pod rolled and it is divergent: escrowed and resealed without replicating", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll() // held for the clone, fenced and rolled onto the writable keyring
		if !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
			t.Fatal("follower-a did not roll onto the writable keyring")
		}

		f.withdrawReclone()
		f.pollN(pollsToRelease)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonCloneAbandoned)
		reconcileOnce(t, f.r) // the running keyring is escrowed and recorded
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseEscrowed, v1beta1.UnsealReasonCloneAbandoned)

		// Still divergent (no replication): the ordered update reseals it
		// anyway, fenced, without starting replication or a handoff.
		f.h.clk.Advance(cloneRecipientHoldRetry)
		f.poll()
		if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
			t.Fatal("follower-a was not rolled back onto the sealed rendering")
		}
		reconcileOnce(t, f.r)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseSealed, "")
		follower := f.follower()
		follower.mu.Lock()
		starts, fenced := follower.startReplicaCalls, follower.superReadOnly
		follower.mu.Unlock()
		if starts != 0 || !fenced {
			t.Fatalf("startReplica calls = %d, fenced = %v; want none and fenced", starts, fenced)
		}
		if got := f.sim.crashes(); got != "" {
			t.Fatalf("a roll lost keys: %s", got)
		}
		if f.primary().promoted || f.follower().promoted {
			t.Fatal("authority moved")
		}
		if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "primary")) {
			t.Fatal("the active site's Deployment changed")
		}
	})

	t.Run("its clone failed: the rolled divergent recipient is resealed the same way", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll() // held for the clone, fenced and rolled onto the writable keyring
		follower := f.follower()
		follower.mu.Lock()
		follower.cloneErr = errors.New("ERROR 3862 (HY000): Clone Donor Error")
		follower.cloneStatusVal = &mysql.CloneStatus{State: mysql.CloneStateFailed, ErrorNo: 3862, BeginTime: "clone-1"}
		follower.mu.Unlock()
		f.poll() // the clone runs and fails
		follower.mu.Lock()
		clones := follower.cloneCalls
		follower.mu.Unlock()
		if clones == 0 {
			t.Fatal("the clone did not run")
		}
		f.pollN(pollsToRelease)
		reconcileOnce(t, f.r)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseEscrowed, v1beta1.UnsealReasonCloneAbandoned)
		f.h.clk.Advance(cloneRecipientHoldRetry)
		f.poll()
		reconcileOnce(t, f.r)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseSealed, "")
		if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
			t.Fatal("follower-a was not rolled back onto the sealed rendering")
		}
		if got := f.sim.crashes(); got != "" {
			t.Fatalf("a roll lost keys: %s", got)
		}
	})

	t.Run("a resealing site whose MySQL does not answer is not rolled", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll()
		f.withdrawReclone()
		f.pollN(pollsToRelease)
		reconcileOnce(t, f.r)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseEscrowed, v1beta1.UnsealReasonCloneAbandoned)
		applied := f.h.appliedSites()
		f.unreachable(true)
		f.h.clk.Advance(cloneRecipientHoldRetry)
		f.poll()
		if got := f.h.appliedSites(); got != applied {
			t.Fatalf("applied %q, want nothing more for an unreachable site", got)
		}
		if !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
			t.Fatal("the unreachable site was rolled")
		}
	})

	t.Run("withdrawn while its admission waits at the keyring gate", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll() // held for the clone, fenced and rolled onto the writable keyring
		pausing := &pausingRealGate{reconcilerKeyringGate: reconcilerKeyringGate{r: f.r, nn: f.nn},
			entered: make(chan struct{}), release: make(chan struct{})}
		f.h.tm.SetKeyringGate(pausing)
		started := make(chan bool, 1)
		go func() { started <- f.h.tm.checkReclone(ctx) }()
		select {
		case <-pausing.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("admission did not reach the keyring gate")
		}
		f.withdrawReclone()
		close(pausing.release)
		if <-started {
			t.Fatal("the withdrawn reclone was admitted")
		}
		f.h.tm.SetKeyringGate(reconcilerKeyringGate{r: f.r, nn: f.nn})
		f.pollN(pollsToRelease)
		reconcileOnce(t, f.r)
		f.h.clk.Advance(cloneRecipientHoldRetry)
		f.poll()
		reconcileOnce(t, f.r)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseSealed, "")
		if f.follower().cloneCalls != 0 {
			t.Fatal("CLONE INSTANCE ran for a withdrawn reclone")
		}
	})

	t.Run("a replacement request keeps the hold", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.unreachable(true)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll()
		f.withdrawReclone()
		f.h.tm.SetRecloneSite("follower-a") // requested again
		f.pollN(pollsToRelease + 2)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)
	})
}

// The cleanup works from durable state: an operator restart after the
// withdrawal (the new manager has no memory of it) still releases the
// hold, a restart while the request still stands does not, and a clone
// issued into the site earlier that has no outcome keeps the hold for its
// own settlement.
func TestAbandonedCloneHold_SurvivesAnOperatorRestart(t *testing.T) {
	ctx := context.Background()
	annotated := func(f *cloneRollFixture) *v1beta1.MysqlFailoverGroup {
		f.t.Helper()
		fresh := freshGroup(f.t, f.c, f.fg)
		base := fresh.DeepCopy()
		if fresh.Annotations == nil {
			fresh.Annotations = map[string]string{}
		}
		fresh.Annotations[v1beta1.RecloneAnnotation] = "follower-a:confirm=" + fresh.Name + ":uid=" + string(fresh.UID)
		if err := f.c.Patch(ctx, fresh, client.MergeFrom(base)); err != nil {
			f.t.Fatal(err)
		}
		return fresh
	}

	t.Run("withdrawn, then the operator restarts", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.unreachable(true)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll()
		f.withdrawReclone()
		f.startManager() // restart: the withdrawal is forgotten
		f.unreachable(true)
		f.pollN(pollsToRelease)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseSealed, "")
	})

	t.Run("the request still stands across the restart", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.unreachable(true)
		fg := annotated(f)
		f.runner.handleRecloneAnnotation(ctx, fg, f.nn, f.h.tm)
		f.poll()
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)
		f.startManager()
		f.unreachable(true)
		// The runner's first sync hands the new manager the request.
		f.runner.handleRecloneAnnotation(ctx, freshGroup(t, f.c, f.fg), f.nn, f.h.tm)
		f.pollN(pollsToRelease + 2)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)
	})

	t.Run("an earlier clone without an outcome keeps the hold", func(t *testing.T) {
		f := newCloneRollFixture(t)
		f.unreachable(true)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll()
		f.withdrawReclone()
		f.startManager()
		f.unreachable(true)
		begin := ""
		store := newMemCloneIdentityStore()
		store.records["follower-a"] = CloneIdentity{ServerUUID: "uuid-follower-a", PreviousCloneBegin: &begin}
		f.h.tm.SetCloneIdentityStore(store)
		f.pollN(pollsToRelease + 2)
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)
	})
}

// countingAbandoner is a clone gate that records abandoned-hold releases.
// It reports the sites newFakeCloneGate named as held, and rolling while
// rolling is set. While slow is non-nil its reads wait for it to close (an
// API server that does not answer); reads counts them.
type countingAbandoner struct {
	fakeCloneGate
	released []string
	rolling  bool
	slow     chan struct{}
	reads    int
	// While releaseEntered is non-nil, a release signals it and waits for
	// releaseBlock to close.
	releaseEntered, releaseBlock chan struct{}
	unsealRequests               int
}

func (g *countingAbandoner) RequestKeyringUnseal(context.Context, types.NamespacedName, string) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.unsealRequests++
	return false, nil
}

func (g *countingAbandoner) CloneUnsealRollState(ctx context.Context, nn types.NamespacedName, site string) (CloneUnsealRollState, error) {
	g.mu.Lock()
	slow := g.slow
	g.reads++
	g.mu.Unlock()
	if slow != nil {
		select {
		case <-slow:
		case <-ctx.Done():
			return CloneUnsealRollState{}, ctx.Err()
		}
	}
	st, err := g.fakeCloneGate.CloneUnsealRollState(ctx, nn, site)
	g.mu.Lock()
	defer g.mu.Unlock()
	st.Held = g.awaiting[site]
	st.Rolling = g.rolling
	return st, err
}

func (g *countingAbandoner) ReleaseAbandonedCloneHold(ctx context.Context, _ types.NamespacedName, site string) error {
	g.mu.Lock()
	entered, block := g.releaseEntered, g.releaseBlock
	g.mu.Unlock()
	if entered != nil {
		close(entered)
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.released = append(g.released, site)
	return nil
}

func (g *countingAbandoner) releases() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.released...)
}

// The release never takes a hold something still wants, waits out the
// manager's first polls and a second unclaimed poll, and releases once.
func TestReleaseAbandonedCloneHolds_Guards(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*stallHarness, *countingAbandoner) {
		t.Helper()
		h, _, _ := cloneRollHarness(t)
		g := &countingAbandoner{fakeCloneGate: *newFakeCloneGate("follower-a")}
		h.tm.SetKeyringGate(g)
		h.tm.SetCloneHeldSites([]string{"follower-a"})
		return h, g
	}
	poll := func(h *stallHarness, n int) {
		for i := 0; i < n; i++ {
			h.beginPoll()
			h.tm.releaseCloneHold(ctx)
			h.tm.waitCloneHoldSweeps()
		}
	}
	t.Run("released once, after the grace and a second unclaimed poll", func(t *testing.T) {
		h, g := setup(t)
		poll(h, pollsToRelease-1)
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v too early", got)
		}
		poll(h, 1)
		if got := g.releases(); len(got) != 1 || got[0] != "follower-a" {
			t.Fatalf("released %v, want follower-a", got)
		}
		poll(h, 3)
		if got := g.releases(); len(got) != 1 {
			t.Fatalf("released %v, want it once", got)
		}
	})
	t.Run("a pending reclone claims it", func(t *testing.T) {
		h, g := setup(t)
		h.tm.SetRecloneSite("follower-a")
		poll(h, pollsToRelease+2)
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v under a pending reclone", got)
		}
	})
	t.Run("a clone deferral claims it", func(t *testing.T) {
		h, g := setup(t)
		for i := 0; i < pollsToRelease+2; i++ {
			h.beginPoll()
			h.tm.mu.Lock()
			h.tm.cloneUnseal = &cloneUnsealIntent{site: "follower-a", donor: "primary", source: "auto-clone", poll: h.tm.pollSeq}
			h.tm.mu.Unlock()
			h.tm.releaseCloneHold(ctx)
			h.tm.waitCloneHoldSweeps()
		}
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v while an auto-clone waits for the hold", got)
		}
	})
	t.Run("an auto-clone asking while it cannot be admitted claims it", func(t *testing.T) {
		h, g := setup(t)
		for i := 0; i < pollsToRelease+2; i++ {
			h.beginPoll()
			h.tm.releaseCloneHold(ctx)
			h.tm.waitCloneHoldSweeps()
			// Admission is refused (another actor holds the sites), but
			// the auto-clone still asks.
			h.tm.mu.Lock()
			h.tm.noteCloneHoldWantedLocked("follower-a")
			h.tm.mu.Unlock()
		}
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v while an auto-clone still asks for the site", got)
		}
	})
	t.Run("a poll that cannot tell restarts the count", func(t *testing.T) {
		h, g := setup(t)
		poll(h, pollsToRelease-1)
		h.tm.mu.Lock()
		h.tm.deploymentUpdateRunning = true
		h.tm.mu.Unlock()
		poll(h, pollsToRelease)
		h.tm.mu.Lock()
		h.tm.deploymentUpdateRunning = false
		h.tm.mu.Unlock()
		poll(h, cloneHoldUnclaimedPolls-1)
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v: an ordered update was running", got)
		}
		poll(h, 1)
		if got := g.releases(); len(got) != 1 {
			t.Fatalf("released %v, want it released two clean polls after the update", got)
		}
	})
	t.Run("a rolling Deployment restarts the count", func(t *testing.T) {
		h, g := setup(t)
		g.mu.Lock()
		g.rolling = true
		g.mu.Unlock()
		poll(h, pollsToRelease+2)
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v while the site's Deployment rolls", got)
		}
		g.mu.Lock()
		g.rolling = false
		g.mu.Unlock()
		poll(h, cloneHoldUnclaimedPolls)
		if got := g.releases(); len(got) != 1 {
			t.Fatalf("released %v, want it released once the rollout ended", got)
		}
	})
	t.Run("a clone being admitted or in flight claims it", func(t *testing.T) {
		h, g := setup(t)
		h.tm.mu.Lock()
		h.tm.bootstrapAdmitting = "follower-a"
		h.tm.mu.Unlock()
		poll(h, pollsToRelease+1)
		h.tm.mu.Lock()
		h.tm.bootstrapAdmitting = ""
		h.tm.bootstrapPhase, h.tm.bootstrapRecipient = BootstrapPhaseCloning, "follower-a"
		h.tm.mu.Unlock()
		poll(h, pollsToRelease+1)
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v while a clone into the site was admitted or in flight", got)
		}
		h.tm.mu.Lock()
		h.tm.bootstrapPhase, h.tm.bootstrapRecipient = BootstrapPhaseNone, ""
		h.tm.mu.Unlock()
		poll(h, cloneHoldUnclaimedPolls)
		if got := g.releases(); len(got) != 1 {
			t.Fatalf("released %v, want it released once nothing wants the hold", got)
		}
	})
	t.Run("no clone is admitted into a site while its hold is being released", func(t *testing.T) {
		h, g := setup(t)
		g.releaseEntered, g.releaseBlock = make(chan struct{}), make(chan struct{})
		for i := 0; i < pollsToRelease-1; i++ {
			h.beginPoll()
			h.tm.releaseCloneHold(ctx)
			h.tm.waitCloneHoldSweeps()
		}
		h.beginPoll()
		h.tm.releaseCloneHold(ctx)
		select {
		case <-g.releaseEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("the release did not start")
		}
		if h.tm.startBootstrapByName(ctx, "primary", "follower-a", "auto-clone") {
			t.Fatal("a clone was admitted while its hold was being released")
		}
		g.mu.Lock()
		asked := g.unsealRequests
		g.mu.Unlock()
		if asked != 0 {
			t.Fatal("the admission asked the keyring gate while the hold was being released")
		}
		close(g.releaseBlock)
		h.tm.waitCloneHoldSweeps()
		h.tm.startBootstrapByName(ctx, "primary", "follower-a", "auto-clone")
		g.mu.Lock()
		asked = g.unsealRequests
		g.mu.Unlock()
		if asked != 1 {
			t.Fatalf("keyring gate asked %d times after the release, want the admission to proceed", asked)
		}
	})
	t.Run("a site no longer held is forgotten", func(t *testing.T) {
		h, g := setup(t)
		poll(h, pollsToRelease-1)
		h.tm.SetCloneHeldSites(nil)
		poll(h, 1)
		h.tm.SetCloneHeldSites([]string{"follower-a"})
		poll(h, 1)
		if got := g.releases(); len(got) != 0 {
			t.Fatalf("released %v: the count did not start over", got)
		}
	})
}

// An auto-clone's hold is kept through its recipient's rollout and the
// wait for its new pod: ordinary polls run all along, the ordered update
// holds the sites (so the auto-clone's admission is refused, and its
// deferral, the update's eligibility record, lapses), and the recipient's
// MySQL does not answer while its pod is replaced, so nothing re-asks for
// the clone. The hold was released as abandoned, and the site resealed,
// before the auto-clone could retry its admission.
func TestAutoCloneHold_KeptThroughItsRolloutAndReadinessWait(t *testing.T) {
	ctx := context.Background()
	f := newCloneRollFixture(t)
	follower := f.follower()
	answers := func(ok bool) {
		follower.mu.Lock()
		defer follower.mu.Unlock()
		if ok {
			follower.err = nil
		} else {
			follower.err = errors.New("dial tcp: connect: connection refused")
		}
	}
	// An ordinary poll, in Poll's order, without waiting for the ordered
	// update: the auto-clone asks only while its recipient answers, as
	// detectEmptySite sees an empty site only then.
	poll := func() {
		t.Helper()
		fresh := freshGroup(t, f.c, f.fg)
		f.h.tm.SetCloneHeldSites(cloneHeldSites(fresh))
		f.h.tm.SetResealSites(resealSites(fresh))
		f.h.beginPoll()
		f.h.tm.releaseCloneHold(ctx)
		f.h.tm.waitCloneHoldSweeps()
		f.h.tm.checkReclone(ctx)
		f.runner.checkSpecDrift(ctx, freshGroup(t, f.c, f.fg), f.h.tm)
		f.h.tm.checkUpdate(ctx)
		follower.mu.Lock()
		up := follower.err == nil
		follower.mu.Unlock()
		if up && !f.h.tm.isBootstrapping() {
			f.h.tm.startBootstrapByName(ctx, "primary", "follower-a", "auto-clone")
		}
		f.h.observed()
		// Once the clone has run, its bootstrap releases the hold itself,
		// possibly before this read.
		follower.mu.Lock()
		cloned := follower.cloneCalls > 0
		follower.mu.Unlock()
		if s := f.keyring("follower-a"); !cloned && s.UnsealReason != v1beta1.UnsealReasonClone {
			t.Fatalf("poll %d: follower-a keyring %s/%s (%s): the auto-clone's hold was released", f.h.tm.pollSeq, s.Phase, s.UnsealReason, s.Message)
		}
	}
	f.mu.Lock()
	f.kubeletDown = true
	f.onApply = func(site string) {
		if site == "follower-a" {
			answers(false) // its pod is being replaced
		}
	}
	f.mu.Unlock()

	// Past the start-up polls, the auto-clone asks; the gate holds the
	// site and defers the clone.
	for i := 0; i < cloneHoldReleaseGracePolls; i++ {
		f.h.beginPoll()
	}
	poll()
	// The ordered update rolls the recipient; its rollout does not end.
	poll()
	deadline := time.Now().Add(5 * time.Second)
	for !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
		if time.Now().After(deadline) {
			t.Fatal("the ordered update did not roll the auto-clone's recipient")
		}
		time.Sleep(time.Millisecond)
	}
	for i := 0; i < 3*pollsToRelease; i++ {
		f.h.clk.Advance(2 * time.Second)
		poll()
	}
	if !f.h.tm.isUpdating() {
		t.Fatal("the rollout ended early; the test no longer covers it")
	}

	// The rollout completes, and the update ends with it.
	f.kubelet(ctx, "follower-a")
	answers(true)
	f.h.waitIdle(t)
	answers(false)
	// The new pod is not Ready yet: the Deployment's new ReplicaSet is not
	// available.
	d := siteDeployment(t, f.c, f.fg, "follower-a")
	d.Status.ReadyReplicas, d.Status.AvailableReplicas = 0, 0
	d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Status: corev1.ConditionTrue, Reason: "ReplicaSetUpdated"}}
	if err := f.c.Status().Update(ctx, d); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3*pollsToRelease; i++ {
		f.h.clk.Advance(2 * time.Second)
		poll()
	}

	// Ready: the auto-clone asks again and its clone starts.
	d = siteDeployment(t, f.c, f.fg, "follower-a")
	d.Status.ReadyReplicas, d.Status.AvailableReplicas = 1, 1
	d.Status.Conditions[0].Reason = "NewReplicaSetAvailable"
	if err := f.c.Status().Update(ctx, d); err != nil {
		t.Fatal(err)
	}
	answers(true)
	poll()
	waitBootstrapIdle(t, f.h.tm)
	follower.mu.Lock()
	clones := follower.cloneCalls
	follower.mu.Unlock()
	if clones == 0 {
		t.Fatal("the auto-clone did not start once its recipient was Ready")
	}
}

// The release's API work runs off the poll loop: an API server that does
// not answer delays no poll, so the next probe of the primary (which
// emergency failover waits for) is not postponed, and one sweep runs at a
// time.
func TestAbandonedCloneHoldSweep_SlowAPIDoesNotDelayThePoll(t *testing.T) {
	ctx := context.Background()
	h, _, _ := cloneRollHarness(t)
	g := &countingAbandoner{fakeCloneGate: *newFakeCloneGate("follower-a"), slow: make(chan struct{})}
	h.tm.SetKeyringGate(g)
	h.tm.SetCloneHeldSites([]string{"follower-a"})
	primary := h.tm.sites[0].mysql.(*mockMySQL)
	probes := func() int {
		primary.mu.Lock()
		defer primary.mu.Unlock()
		return primary.checkReadOnlyCalls
	}
	const budget = time.Second
	for i := 0; i < pollsToRelease+3; i++ {
		before := probes()
		start := time.Now()
		h.clk.Advance(2 * time.Second)
		h.tm.Poll(ctx)
		if took := time.Since(start); took > budget {
			t.Fatalf("poll %d took %s with a slow API server", i+1, took)
		}
		if probes() == before {
			t.Fatalf("poll %d did not probe the primary", i+1)
		}
	}
	g.mu.Lock()
	reads := g.reads
	g.mu.Unlock()
	if reads != 1 {
		t.Fatalf("%d sweeps read the API at once, want one at a time", reads)
	}
	close(g.slow)
	h.tm.waitCloneHoldSweeps()
}

// A manager replaced while its sweep writes a release leaves the guard
// against admitting a clone into that site behind: it is the old manager's.
// The replacement admits no clone until the runner has joined the old
// sweep, and the old manager's stop does not cut the write short (the join
// must mean it is no longer in flight).
func TestRunner_ReplacementAdmitsNoCloneUntilThePredecessorsSweepIsJoined(t *testing.T) {
	r := &TopologyManagerRunner{logger: testLogger(), managers: make(map[types.NamespacedName]*managedTopology)}
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "lion"}

	old, _, _ := cloneRollHarness(t)
	oldGate := &countingAbandoner{fakeCloneGate: *newFakeCloneGate("follower-a"),
		releaseEntered: make(chan struct{}), releaseBlock: make(chan struct{})}
	old.tm.SetKeyringGate(oldGate)
	old.tm.SetCloneHeldSites([]string{"follower-a"})
	r.registerManager(nn, &managedTopology{tm: old.tm})
	runCtx, stop := context.WithCancel(context.Background())
	for i := 0; i < pollsToRelease; i++ {
		old.beginPoll()
		old.tm.releaseCloneHold(runCtx)
		if i < pollsToRelease-1 {
			old.tm.waitCloneHoldSweeps()
		}
	}
	select {
	case <-oldGate.releaseEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("the old manager's release did not start")
	}

	// Replaced mid-write; the old manager's Run stops.
	r.mu.Lock()
	r.retireManagerLocked(nn, r.managers[nn])
	r.mu.Unlock()
	stop()
	replacement, _, _ := cloneRollHarness(t)
	newGate := &countingAbandoner{fakeCloneGate: *newFakeCloneGate("follower-a")}
	replacement.tm.SetKeyringGate(newGate)
	r.registerManager(nn, &managedTopology{tm: replacement.tm})

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		replacement.beginPoll()
		if replacement.tm.startBootstrapByName(ctx, "primary", "follower-a", "auto-clone") {
			t.Fatal("the replacement admitted a clone while its predecessor's release was in flight")
		}
	}
	newGate.mu.Lock()
	asked := newGate.unsealRequests
	newGate.mu.Unlock()
	if asked != 0 {
		t.Fatal("the replacement asked the keyring gate for a clone while its predecessor's release was in flight")
	}

	close(oldGate.releaseBlock)
	deadline := time.Now().Add(10 * time.Second)
	for {
		replacement.tm.mu.RLock()
		waiting := replacement.tm.predecessorCloneHoldSweep
		replacement.tm.mu.RUnlock()
		if !waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the replacement still waits after its predecessor's sweep ended")
		}
		time.Sleep(time.Millisecond)
	}
	if got := oldGate.releases(); len(got) != 1 {
		t.Fatalf("the old manager's release = %v: its stop cut the write short", got)
	}
	replacement.tm.startBootstrapByName(ctx, "primary", "follower-a", "auto-clone")
	newGate.mu.Lock()
	asked = newGate.unsealRequests
	newGate.mu.Unlock()
	if asked != 1 {
		t.Fatalf("keyring gate asked %d times once the sweep was joined, want the admission to proceed", asked)
	}
	// A replacement registered after the join is not held back.
	r.mu.Lock()
	r.retireManagerLocked(nn, r.managers[nn])
	r.mu.Unlock()
	third, _, _ := cloneRollHarness(t)
	r.registerManager(nn, &managedTopology{tm: third.tm})
	third.tm.mu.RLock()
	held := third.tm.predecessorCloneHoldSweep
	third.tm.mu.RUnlock()
	if held {
		t.Fatal("a replacement registered after the sweep ended is held back")
	}
}

// A rollout of the observed generation that has passed its progress
// deadline is stalled, not rolling, even with too few updated replicas or
// old replicas lingering.
func TestDeploymentRolling(t *testing.T) {
	two := int32(2)
	cond := func(reason string) []appsv1.DeploymentCondition {
		return []appsv1.DeploymentCondition{{Type: appsv1.DeploymentProgressing, Reason: reason}}
	}
	for _, tc := range []struct {
		name string
		d    appsv1.Deployment
		want bool
	}{
		{"generation not observed", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 3},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1}}, true},
		{"deadline exceeded is not rolling, though stale", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 0, Conditions: cond("ProgressDeadlineExceeded")}}, false},
		{"deadline of an older generation does not count", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 3},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, Conditions: cond("ProgressDeadlineExceeded")}}, true},
		{"too few updated replicas", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 0, Conditions: cond("ReplicaSetUpdated")}}, true},
		{"old replicas linger", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 1, Conditions: cond("NewReplicaSetAvailable")}}, true},
		{"new replica set not available yet", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, Conditions: cond("ReplicaSetUpdated")}}, true},
		{"complete", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, Conditions: cond("NewReplicaSetAvailable")}}, false},
		{"complete pod later unready", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, Conditions: cond("NewReplicaSetAvailable")}}, false},
		{"no condition, not ready", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1}}, true},
		{"two replicas, one updated", appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Spec: appsv1.DeploymentSpec{Replicas: &two},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 2, UpdatedReplicas: 1, Conditions: cond("ReplicaSetUpdated")}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := deploymentRolling(&tc.d); got != tc.want {
				t.Fatalf("deploymentRolling = %v, want %v", got, tc.want)
			}
		})
	}
}

// A clone is admitted only on a Clone hold it acquired against the API
// server. The informer cache can still show the hold after a release has
// committed CloneAbandoned (a replaced manager's sweep, joined just
// before, or this manager's own), and the encryption reconciler then
// escrows and reseals the site under a running clone. RequestKeyringUnseal
// reads the group uncached and acquires the hold with a write guarded by
// that read's resourceVersion.
func TestCloneAdmission_StaleCacheOrARacingReleaseStartsNoClone(t *testing.T) {
	ctx := context.Background()
	rolled := func(t *testing.T) *cloneRollFixture {
		t.Helper()
		f := newCloneRollFixture(t)
		f.h.tm.SetRecloneSite("follower-a")
		f.poll() // held for the clone, fenced and rolled onto the writable keyring
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)
		if ready, err := f.r.deploymentReadyWithUnsealedKeyring(ctx, freshGroup(t, f.c, f.fg), "follower-a"); err != nil || !ready {
			t.Fatalf("follower-a is not ready on the writable keyring: %v", err)
		}
		return f
	}
	clones := func(f *cloneRollFixture) int {
		follower := f.follower()
		follower.mu.Lock()
		defer follower.mu.Unlock()
		return follower.cloneCalls
	}

	t.Run("the cache still shows Clone after the release committed CloneAbandoned", func(t *testing.T) {
		f := rolled(t)
		stale := freshGroup(t, f.c, f.fg)
		if err := f.r.ReleaseAbandonedCloneHold(ctx, f.nn, "follower-a"); err != nil {
			t.Fatal(err)
		}
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonCloneAbandoned)

		// The reconciler's cached client still serves the group from
		// before the release; the API reader sees the release.
		cached := f.r.Client
		f.r.APIReader = f.c
		f.r.Client = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if fg, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && key == f.nn {
					stale.DeepCopyInto(fg)
					return nil
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		if f.h.tm.checkReclone(ctx) {
			t.Fatal("a clone was admitted on a hold the cache shows and the API server no longer holds")
		}
		if got := clones(f); got != 0 {
			t.Fatalf("CLONE INSTANCE ran %d times on a released hold", got)
		}

		// Once the cache catches up, the gate holds the site for the clone
		// again and the clone starts on that hold.
		f.r.Client = cached
		for i := 0; i < 5 && clones(f) == 0; i++ {
			f.poll()
			waitBootstrapIdle(t, f.h.tm)
		}
		if clones(f) == 0 {
			t.Fatal("the reclone did not start once the hold was taken again")
		}
	})

	t.Run("a release written between the read and the acquisition refuses it", func(t *testing.T) {
		f := rolled(t)
		raced := false
		f.r.APIReader = f.c
		f.r.Client = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && !raced {
					raced = true
					// A release commits first.
					var cur v1beta1.MysqlFailoverGroup
					if err := cl.Get(ctx, f.nn, &cur); err != nil {
						return err
					}
					site := cur.Status.EncryptionAtRest.SiteEncryptionStatusByName("follower-a")
					site.UnsealReason = v1beta1.UnsealReasonCloneAbandoned
					if err := cl.Status().Update(ctx, &cur); err != nil {
						return err
					}
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		})
		ready, err := f.r.RequestKeyringUnseal(ctx, f.nn, "follower-a")
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			t.Fatal("the clone hold was acquired over a release written after the read")
		}
		if !raced {
			t.Fatal("the acquisition wrote nothing for the release to race")
		}
		f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonCloneAbandoned)
	})

	t.Run("an uncontended acquisition admits the clone", func(t *testing.T) {
		f := rolled(t)
		f.r.APIReader = f.c
		ready, err := f.r.RequestKeyringUnseal(ctx, f.nn, "follower-a")
		if err != nil || !ready {
			t.Fatalf("RequestKeyringUnseal = %v, %v; want the hold acquired", ready, err)
		}
		if got := f.keyring("follower-a").Message; got != cloneHoldAcquiredMessage {
			t.Fatalf("site message %q, want the acquired hold's", got)
		}
	})
}

// The keyring gate runs on the poll loop, and a clone's admission now
// writes the group's status (acquireCloneHold). An API server that does
// not answer that write delays the poll by keyringGateTimeout at most: the
// clone is deferred, the poll returns, and the next one probes the primary.
// The blocked writes of one poll are bounded together when they all carry
// one deadline, no later than keyringGateTimeout from the first call, and
// end through it: writes that each got a fresh deadline could add up to
// several gate budgets, and a poll that waited for the API server instead
// would only return once the server gave up. None of it depends on how
// fast the host runs the poll.
func TestCloneAdmission_BlockedStatusWriteDoesNotStallThePoll(t *testing.T) {
	ctx := context.Background()
	f := newCloneRollFixture(t)
	f.h.tm.SetRecloneSite("follower-a")
	f.poll() // held for the clone, fenced and rolled onto the writable keyring
	f.wantKeyring("follower-a", v1beta1.KeyringPhaseUnsealed, v1beta1.UnsealReasonClone)

	var blocked atomic.Bool
	blocked.Store(true)
	var writes, unbounded, gaveUp atomic.Int32
	gateTimeout := f.h.tm.keyringGateTimeout()
	var deadlinesMu sync.Mutex
	var deadlines []time.Time // of this poll's blocked writes
	f.r.APIReader = f.c
	f.r.Client = interceptor.NewClient(f.c.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*v1beta1.MysqlFailoverGroup); ok && blocked.Load() {
				writes.Add(1)
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > gateTimeout {
					unbounded.Add(1)
				}
				deadlinesMu.Lock()
				deadlines = append(deadlines, deadline)
				deadlinesMu.Unlock()
				select { // the API server does not answer
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(30 * time.Second):
					gaveUp.Add(1)
					return errors.New("the test's API server gave up")
				}
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	primary := f.primary()
	probes := func() int {
		primary.mu.Lock()
		defer primary.mu.Unlock()
		return primary.checkReadOnlyCalls
	}
	for i := 0; i < 2; i++ {
		before := probes()
		deadlinesMu.Lock()
		deadlines = nil
		deadlinesMu.Unlock()
		f.h.clk.Advance(2 * time.Second)
		f.h.tm.Poll(ctx)
		if n := unbounded.Load(); n > 0 {
			t.Fatalf("poll %d: %d blocked status writes carried no deadline within the gate's %s", i+1, n, gateTimeout)
		}
		deadlinesMu.Lock()
		for _, d := range deadlines[min(1, len(deadlines)):] {
			if !d.Equal(deadlines[0]) {
				t.Errorf("poll %d: blocked status writes carried deadlines %v, want one deadline for the gate", i+1, deadlines)
				break
			}
		}
		deadlinesMu.Unlock()
		if n := gaveUp.Load(); n > 0 {
			t.Fatalf("poll %d waited for the blocked status write until the API server gave up", i+1)
		}
		if probes() == before {
			t.Fatalf("poll %d did not probe the primary", i+1)
		}
	}
	if writes.Load() == 0 {
		t.Fatal("no admission reached the acquisition write; the test no longer covers it")
	}
	follower := f.follower()
	follower.mu.Lock()
	clones := follower.cloneCalls
	follower.mu.Unlock()
	if clones != 0 {
		t.Fatal("a clone started without its hold acquired")
	}

	// The API server answers again: the clone is admitted.
	blocked.Store(false)
	for i := 0; i < 5; i++ {
		f.h.clk.Advance(2 * time.Second)
		f.h.tm.Poll(ctx)
		waitBootstrapIdle(t, f.h.tm)
		follower.mu.Lock()
		clones = follower.cloneCalls
		follower.mu.Unlock()
		if clones > 0 {
			break
		}
	}
	if clones == 0 {
		t.Fatal("the reclone did not start once the API server answered")
	}
}

// pausingRealGate is the reconciler's clone gate, stopped after it has
// answered until the test releases it.
type pausingRealGate struct {
	reconcilerKeyringGate
	entered chan struct{}
	release chan struct{}
}

func (g *pausingRealGate) RequestKeyringUnseal(ctx context.Context, nn types.NamespacedName, site string) (bool, error) {
	ready, err := g.reconcilerKeyringGate.RequestKeyringUnseal(ctx, nn, site)
	close(g.entered)
	<-g.release
	return ready, err
}
