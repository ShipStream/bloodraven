package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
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

func (g reconcilerKeyringGate) ResolveRecipientStoppedConfirmation(ctx context.Context, _ types.NamespacedName, site, value string, used bool, why string) error {
	return g.r.ResolveRecipientStoppedConfirmation(ctx, g.nn, site, value, used, why)
}

func (g reconcilerKeyringGate) ReportCloneRecipientHeld(ctx context.Context, _ types.NamespacedName, site string, st CloneUnsealRollState, why string) {
	g.r.ReportCloneRecipientHeld(ctx, g.nn, site, st, why)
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

	h := newStallHarness(t, []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate})
	f.h = h
	h.tm.sites[1].mysql = newCloneTestMySQL(h.tm.sites[1].mysql.(*mockMySQL), "uuid-follower-a")
	f.follower().replicaStatusVal = &mysql.ReplicaStatus{}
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
	f.runner = NewTopologyManagerRunner(c, nil, nil, record.NewFakeRecorder(100), testutil.TestLogger())
	return f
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
// reclone request, then the ordered update (with the runner's drift check
// before it).
func (f *cloneRollFixture) poll() {
	f.t.Helper()
	ctx := context.Background()
	f.h.beginPoll()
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
// wait for a roll, their pods' UIDs, and the confirm-recipient-stopped
// annotation, resolved as the reconciler does.
type fakeCloneGate struct {
	mu           sync.Mutex
	awaiting     map[string]bool
	uids         map[string][]string
	confirmation string
	err          error
	resolved     []string // "used:<value>" or "rejected:<value>: <why>"
	heldReports  []string
	onState      func() // runs on every CloneUnsealRollState
	onResolve    func() // runs on every ResolveRecipientStoppedConfirmation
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
	hook := g.onState
	g.mu.Unlock()
	if hook != nil {
		hook()
	}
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
	named, request, uids, perr := parseRecipientStoppedConfirmation(g.confirmation)
	if g.confirmation == "" || named != site {
		return st, nil
	}
	st.StopConfirmation = g.confirmation
	if perr != nil {
		st.StopConfirmationProblem = perr.Error()
		return st, nil
	}
	st.StopConfirmationRequest, st.StopConfirmationUIDs = request, uids
	return st, nil
}

// requestOf is the request of the clone waiting in h, which a
// confirmation must name.
func requestOf(t *testing.T, h *stallHarness) string {
	t.Helper()
	h.tm.mu.RLock()
	defer h.tm.mu.RUnlock()
	if h.tm.cloneUnseal == nil {
		t.Fatal("no clone waits")
	}
	return h.tm.cloneUnseal.request
}

// confirmFor is a confirm-recipient-stopped value for follower-a naming
// the clone waiting in h now.
func confirmFor(t *testing.T, h *stallHarness, uids ...string) string {
	t.Helper()
	return "follower-a:request=" + requestOf(t, h) + ":uid=" + strings.Join(uids, ",")
}

func (g *fakeCloneGate) ResolveRecipientStoppedConfirmation(_ context.Context, _ types.NamespacedName, _, value string, used bool, why string) error {
	g.mu.Lock()
	hook := g.onResolve
	g.mu.Unlock()
	if hook != nil {
		hook()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.confirmation != value {
		if used {
			return errRecipientStoppedConfirmationChanged
		}
		return nil
	}
	g.confirmation = ""
	if used {
		g.resolved = append(g.resolved, "used:"+value)
	} else {
		g.resolved = append(g.resolved, "rejected:"+value+": "+why)
	}
	return nil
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

func (g *fakeCloneGate) snapshot() (confirmation string, resolved, held []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.confirmation, append([]string(nil), g.resolved...), append([]string(nil), g.heldReports...)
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
		h, follower, gate := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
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
			t.Fatalf("applied %q to an unreachable recipient nobody confirmed stopped", got)
		}
		if _, _, held := gate.snapshot(); len(held) != 1 || !strings.Contains(held[0], "does not answer") {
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

	t.Run("a confirmation listing every pod rolls it, once", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want the confirmed recipient rolled", h.appliedSites())
		}
		confirmation, resolved, _ := gate.snapshot()
		if confirmation != "" || len(resolved) != 1 || resolved[0] != "used:"+v {
			t.Fatalf("annotation = %q, resolved = %v; want it consumed as used", confirmation, resolved)
		}
	})

	t.Run("a confirmation that misses a pod is removed, not used", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) {
			g.uids["follower-a"] = []string{"uid-follower-a-1", "uid-follower-a-2"}
			g.confirmation = v
		})
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation that does not list every pod", got)
		}
		confirmation, resolved, held := gate.snapshot()
		if confirmation != "" || len(resolved) != 1 || !strings.HasPrefix(resolved[0], "rejected:") || !strings.Contains(resolved[0], "uid-follower-a-2") {
			t.Fatalf("annotation = %q, resolved = %v; want it removed as rejected for the unlisted pod", confirmation, resolved)
		}
		if len(held) != 1 {
			t.Fatalf("held reports = %v, want the hold reported", held)
		}
	})

	t.Run("a stale confirmation for another pod is removed, not used", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-of-a-replaced-pod")
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation for another pod", got)
		}
		if confirmation, resolved, _ := gate.snapshot(); confirmation != "" || len(resolved) != 1 || !strings.HasPrefix(resolved[0], "rejected:") {
			t.Fatalf("annotation = %q, resolved = %v; want it removed as rejected", confirmation, resolved)
		}
	})

	t.Run("a confirmation changed before it is used is not used", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) {
			g.confirmation = v
			// The administrator rewrites it between the read and the use.
			g.onResolve = func() {
				g.mu.Lock()
				g.confirmation = v + ",uid-other"
				g.mu.Unlock()
			}
		})
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation that changed under it", got)
		}
	})

	t.Run("pods that change after the confirmation is taken are not rolled", func(t *testing.T) {
		h, _, gate := unreachable(t)
		calls := 0
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) {
			g.confirmation = v
			g.onState = func() {
				g.mu.Lock()
				defer g.mu.Unlock()
				if g.confirmation == "" { // consumed: a new pod appears
					calls++
					g.uids["follower-a"] = []string{"uid-follower-a-new"}
				}
			}
		})
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q although the site's pods changed after the confirmation", got)
		}
		if calls == 0 {
			t.Fatal("the pods were not read again after the confirmation was taken")
		}
	})

	t.Run("a confirmation for a withdrawn request is not used by the next one", func(t *testing.T) {
		h, follower, gate := cloneRollHarness(t)
		follower.mu.Lock()
		follower.err = errors.New("connection refused")
		follower.mu.Unlock()
		deferClone(t, h, "reclone")
		old := confirmFor(t, h, "uid-follower-a-1")
		h.tm.cancelPendingReclone("follower-a")
		// A later reclone of the same site, its pod still unreachable.
		deferClone(t, h, "reclone")
		if confirmFor(t, h, "uid-follower-a-1") == old {
			t.Fatal("the new clone wait kept the withdrawn one's request")
		}
		gate.set(func(g *fakeCloneGate) { g.confirmation = old })
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation given for a withdrawn request", got)
		}
		if confirmation, resolved, _ := gate.snapshot(); confirmation != "" || len(resolved) != 1 || !strings.Contains(resolved[0], "not the one waiting now") {
			t.Fatalf("annotation = %q, resolved = %v; want it removed for naming another request", confirmation, resolved)
		}
	})

	t.Run("a writable answer voids the confirmation, even if the site stops answering again", func(t *testing.T) {
		h, follower, gate := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		follower.script = []readOnlyAnswer{{readOnly: false}}
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q to a site seen writable", got)
		}
		if confirmation, _, _ := gate.snapshot(); confirmation != "" {
			t.Fatalf("the confirmation %q was left on a site that answered writable", confirmation)
		}
		// The administrator puts the same value back; the site drops off.
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		follower.mu.Lock()
		follower.err = errors.New("connection refused")
		follower.mu.Unlock()
		deferClone(t, h, "reclone")
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation given before the site answered", got)
		}
	})

	t.Run("a poll the site answers voids the confirmation", func(t *testing.T) {
		h, follower, gate := cloneRollHarness(t)
		h.tm.bootstrap = NewBootstrapController(testLogger())
		deferClone(t, h, "reclone")
		v := confirmFor(t, h, "uid-follower-a-1")
		h.tm.SetSpecDriftSites(nil)     // no update during the poll
		h.tm.Poll(context.Background()) // the site answers its probe
		h.waitIdle(t)
		h.observed()
		h.tm.SetSpecDriftSites([]string{"follower-a"})
		if got := confirmFor(t, h, "uid-follower-a-1"); got == v {
			t.Fatal("the clone kept its request although the site answered a poll")
		}
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		follower.mu.Lock()
		follower.err = errors.New("connection refused")
		follower.mu.Unlock()
		deferClone(t, h, "reclone")
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation given before the site answered a poll", got)
		}
	})

	t.Run("a confirmation listing a UID that is not a pod is not used", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-follower-a-1", "uid-somewhere-else")
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q on a confirmation that is not the site's exact pod set", got)
		}
		if _, resolved, _ := gate.snapshot(); len(resolved) != 1 || !strings.Contains(resolved[0], "uid-somewhere-else") {
			t.Fatalf("resolved = %v, want it removed for the extra UID", resolved)
		}
	})

	t.Run("a site with no pod needs one before it can be confirmed", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) {
			g.uids["follower-a"] = nil
			g.confirmation = v
		})
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q to a site with no pod", got)
		}
		if _, resolved, _ := gate.snapshot(); len(resolved) != 1 || !strings.Contains(resolved[0], "no pod yet") {
			t.Fatalf("resolved = %v, want it removed because the site has no pod", resolved)
		}
	})

	t.Run("pods that disappear after the confirmation is taken are not rolled", func(t *testing.T) {
		h, _, gate := unreachable(t)
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) {
			g.confirmation = v
			g.onState = func() {
				g.mu.Lock()
				defer g.mu.Unlock()
				if g.confirmation == "" { // consumed: the pod is gone
					g.uids["follower-a"] = nil
				}
			}
		})
		h.attempt(t)
		if got := h.appliedSites(); got != "" {
			t.Fatalf("applied %q although the site's pods are gone", got)
		}
	})

	t.Run("a confirmation for a recipient that answers is removed", func(t *testing.T) {
		h, _, gate := cloneRollHarness(t)
		deferClone(t, h, "reclone")
		v := confirmFor(t, h, "uid-follower-a-1")
		gate.set(func(g *fakeCloneGate) { g.confirmation = v })
		if !h.attempt(t) || h.appliedSites() != "follower-a" {
			t.Fatalf("applied %q, want the reachable recipient fenced and rolled", h.appliedSites())
		}
		if confirmation, resolved, _ := gate.snapshot(); confirmation != "" || len(resolved) != 1 || !strings.Contains(resolved[0], "answer") {
			t.Fatalf("annotation = %q, resolved = %v; want it removed because the site answers", confirmation, resolved)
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

func (f *cloneRollFixture) annotate(value string) {
	f.t.Helper()
	fresh := freshGroup(f.t, f.c, f.fg)
	base := fresh.DeepCopy()
	if fresh.Annotations == nil {
		fresh.Annotations = map[string]string{}
	}
	fresh.Annotations[v1beta1.ConfirmRecipientStoppedAnnotation] = value
	if err := f.c.Patch(context.Background(), fresh, client.MergeFrom(base)); err != nil {
		f.t.Fatalf("annotate: %v", err)
	}
}

func (f *cloneRollFixture) confirmation() string {
	return freshGroup(f.t, f.c, f.fg).Annotations[v1beta1.ConfirmRecipientStoppedAnnotation]
}

// The divergent old primary of the lab case, but isolated: its MySQL does
// not answer. Nothing the operator can see proves its mysqld stopped, so
// the roll waits, and says why and what an administrator can do. A
// confirmation that does not name its pod is removed unused; one that
// does is used once, and the site is rolled.
func TestOrderedUpdate_UnreachableCloneRecipientWaitsForAnAdministratorsConfirmation(t *testing.T) {
	f := newCloneRollFixture(t)
	rec := f.r.Recorder.(*record.FakeRecorder)
	follower := f.follower()
	follower.mu.Lock()
	follower.err = errors.New("dial tcp: i/o timeout")
	follower.mu.Unlock()
	f.mu.Lock()
	f.onApply = func(string) {
		follower.mu.Lock()
		follower.err = nil
		follower.mu.Unlock()
	}
	f.mu.Unlock()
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
		t.Fatalf("applied %q to an unreachable recipient nobody confirmed stopped", got)
	}
	held := eventsWith(drainEventsOf(rec), v1beta1.EventCloneRecipientRollHeld)
	request := requestOf(t, f.h)
	want := v1beta1.ConfirmRecipientStoppedAnnotation + "=follower-a:request=" + request + ":uid=" + podUID
	if len(held) != 1 || !strings.Contains(held[0], want) || !strings.Contains(held[0], "does not answer") {
		t.Fatalf("CloneRecipientRollHeld = %v, want one naming %q", held, want)
	}

	// A confirmation for another pod (one that was replaced, say).
	f.annotate("follower-a:request=" + request + ":uid=uid-of-a-replaced-pod")
	f.h.clk.Advance(cloneRecipientHoldRetry)
	f.poll()
	if got := f.h.appliedSites(); got != "" {
		t.Fatalf("applied %q on a confirmation for another pod", got)
	}
	if got := f.confirmation(); got != "" {
		t.Fatalf("the stale confirmation %q was left in place", got)
	}
	if rejected := eventsWith(drainEventsOf(rec), v1beta1.EventRecipientStoppedConfirmationRejected); len(rejected) != 1 {
		t.Fatalf("RecipientStoppedConfirmationRejected = %v, want one", rejected)
	}

	// The administrator verified the host and confirms its pod.
	f.annotate("follower-a:request=" + requestOf(t, f.h) + ":uid=" + podUID)
	f.h.clk.Advance(cloneRecipientHoldRetry)
	f.poll()
	if got := f.h.appliedSites(); got != "follower-a" {
		t.Fatalf("applied %q, want the confirmed recipient rolled", got)
	}
	if got := f.confirmation(); got != "" {
		t.Fatalf("the confirmation %q was not consumed", got)
	}
	if used := eventsWith(drainEventsOf(rec), v1beta1.EventRecipientStoppedConfirmationUsed); len(used) != 1 {
		t.Fatalf("RecipientStoppedConfirmationUsed = %v, want one", used)
	}
	if !deploymentRendersUnsealedKeyring(siteDeployment(t, f.c, f.fg, "follower-a")) {
		t.Fatal("follower-a's Deployment does not render the writable keyring")
	}
	if !deploymentRendersSealedKeyring(siteDeployment(t, f.c, f.fg, "primary")) {
		t.Fatal("the active site's Deployment changed")
	}
}

func TestParseRecipientStoppedConfirmation(t *testing.T) {
	for _, tc := range []struct {
		in      string
		site    string
		request string
		uids    []string
		bad     bool
	}{
		{in: "dc2:request=r1:uid=a", site: "dc2", request: "r1", uids: []string{"a"}},
		{in: " dc2:request=r1:uid=a, b,a ", site: "dc2", request: "r1", uids: []string{"a", "b"}},
		{in: "dc2", site: "dc2", bad: true},
		{in: "dc2:uid=a", site: "dc2", bad: true},
		{in: ":request=r1:uid=a", bad: true},
		{in: "dc2:request=:uid=a", site: "dc2", bad: true},
		{in: "dc2:request=r1:a", site: "dc2", bad: true},
		{in: "dc2:request=r1:uid=", site: "dc2", bad: true},
		{in: "dc2:request=r1:uid=,", site: "dc2", bad: true},
		{in: "dc2:request=r1:uid=a:extra", site: "dc2", bad: true},
	} {
		site, request, uids, err := parseRecipientStoppedConfirmation(tc.in)
		if (err != nil) != tc.bad || site != tc.site || (!tc.bad && (request != tc.request || !slices.Equal(uids, tc.uids))) {
			t.Errorf("parse(%q) = %q, %q, %v, %v", tc.in, site, request, uids, err)
		}
	}
}

func TestJudgeStopConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		st      CloneUnsealRollState
		ok      bool
		problem string
	}{
		{name: "exact", st: CloneUnsealRollState{RequestID: "r", PodUIDs: []string{"a", "b"},
			StopConfirmation: "x", StopConfirmationRequest: "r", StopConfirmationUIDs: []string{"b", "a"}}, ok: true},
		{name: "another request", st: CloneUnsealRollState{RequestID: "r2", PodUIDs: []string{"a"},
			StopConfirmation: "x", StopConfirmationRequest: "r", StopConfirmationUIDs: []string{"a"}}, problem: "not the one waiting now"},
		{name: "no request waiting", st: CloneUnsealRollState{PodUIDs: []string{"a"},
			StopConfirmation: "x", StopConfirmationRequest: "r", StopConfirmationUIDs: []string{"a"}}, problem: "not the one waiting now"},
		{name: "a pod missing", st: CloneUnsealRollState{RequestID: "r", PodUIDs: []string{"a", "b"},
			StopConfirmation: "x", StopConfirmationRequest: "r", StopConfirmationUIDs: []string{"a"}}, problem: "does not list pod uid b"},
		{name: "an extra UID", st: CloneUnsealRollState{RequestID: "r", PodUIDs: []string{"a"},
			StopConfirmation: "x", StopConfirmationRequest: "r", StopConfirmationUIDs: []string{"a", "z"}}, problem: "lists uid z"},
		{name: "no pod", st: CloneUnsealRollState{RequestID: "r",
			StopConfirmation: "x", StopConfirmationRequest: "r", StopConfirmationUIDs: []string{"a"}}, problem: "no pod yet"},
		{name: "none given", st: CloneUnsealRollState{RequestID: "r", PodUIDs: []string{"a"}}},
		{name: "does not parse", st: CloneUnsealRollState{RequestID: "r", PodUIDs: []string{"a"},
			StopConfirmation: "x", StopConfirmationProblem: "bad"}, problem: "bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := tc.st
			judgeStopConfirmation(&st)
			if st.StopConfirmed != tc.ok || !strings.Contains(st.StopConfirmationProblem, tc.problem) {
				t.Fatalf("confirmed = %v, problem = %q; want %v, %q", st.StopConfirmed, st.StopConfirmationProblem, tc.ok, tc.problem)
			}
		})
	}
}

// A confirmation that cannot apply is not left to outlive the outage it
// was given for: the reconcile removes one that does not parse or names a
// site no clone waits for.
func TestReconcile_SweepsAConfirmationNoCloneWaitsFor(t *testing.T) {
	for _, value := range []string{"dc2:request=r1:uid=abc", "dc2:uid=abc", "nowhere:request=r1:uid=abc"} {
		t.Run(value, func(t *testing.T) {
			fg := encTestFG()
			fg.Annotations = map[string]string{v1beta1.ConfirmRecipientStoppedAnnotation: value}
			r, c := newReconciler(fg)
			rec := record.NewFakeRecorder(1000)
			r.Recorder = rec
			reconcileOnce(t, r)
			if got := freshGroup(t, c, fg).Annotations[v1beta1.ConfirmRecipientStoppedAnnotation]; got != "" {
				t.Fatalf("the confirmation %q was left in place", got)
			}
			if rejected := eventsWith(drainEventsOf(rec), v1beta1.EventRecipientStoppedConfirmationRejected); len(rejected) != 1 {
				t.Fatalf("RecipientStoppedConfirmationRejected = %v, want one", rejected)
			}
		})
	}
	// One for a site a clone waits for stays.
	fg := encTestFG()
	fg.Annotations = map[string]string{v1beta1.ConfirmRecipientStoppedAnnotation: "dc2:request=r1:uid=abc"}
	fg.Status.EncryptionAtRest = &v1beta1.EncryptionAtRestStatus{Sites: []v1beta1.SiteEncryptionStatus{
		{Name: "dc2", Phase: v1beta1.KeyringPhaseUnsealed, UnsealReason: v1beta1.UnsealReasonClone},
	}}
	r, c := newReconciler(fg)
	reconcileOnce(t, r)
	if got := freshGroup(t, c, fg).Annotations[v1beta1.ConfirmRecipientStoppedAnnotation]; got != "dc2:request=r1:uid=abc" {
		t.Fatalf("the confirmation for a waiting clone recipient was removed (now %q)", got)
	}
}
