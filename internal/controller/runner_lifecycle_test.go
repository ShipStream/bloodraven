package controller

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// lifecycleSecretData is the operator Secret of lifecycleRunner's group.
func lifecycleSecretData() map[string][]byte {
	return map[string][]byte{"username": []byte("op"), "password": []byte("pw")}
}

// lifecycleRunner returns a runner over a fake API server holding fg and its
// operator secret. The site Services do not resolve; the managers it starts
// poll MySQL in the background and fail to connect, which is all these tests
// need.
func lifecycleRunner(t *testing.T) (*TopologyManagerRunner, client.Client, *v1beta1.MysqlFailoverGroup, *corev1.Secret) {
	t.Helper()
	fg := newTestFG()
	secret := newTestSecret()
	secret.Data = lifecycleSecretData()
	c := fake.NewClientBuilder().WithScheme(testScheme()).
		WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).
		WithObjects(fg, secret).Build()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	runner := &TopologyManagerRunner{
		client:   c,
		logger:   logger,
		hub:      platform.NewHub(logger),
		managers: make(map[types.NamespacedName]*managedTopology),
	}
	t.Cleanup(runner.stopAll)
	return runner, c, fg, secret
}

func registeredManager(r *TopologyManagerRunner, nn types.NamespacedName) *managedTopology {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.managers[nn]
}

func managerStopped(mt *managedTopology) bool {
	if mt == nil || mt.done == nil {
		return false
	}
	select {
	case <-mt.done:
		return true
	default:
		return false
	}
}

func mustSync(t *testing.T, r *TopologyManagerRunner) {
	t.Helper()
	if err := r.sync(context.Background()); err != nil {
		t.Fatalf("sync: %v", err)
	}
}

// A restart whose replacement fails to start must not leave the stopped
// manager registered. Otherwise reverting the config hits the equal-config
// fast path, which updates the dead manager forever: no polling, status or
// failover until the operator process restarts.
func TestSync_FailedRestartThenRevertStartsLiveManager(t *testing.T) {
	r, c, fg, secret := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()

	mustSync(t, r)
	mt1 := registeredManager(r, nn)
	if mt1 == nil || managerStopped(mt1) {
		t.Fatalf("setup: want a running manager, got %+v", mt1)
	}

	// Readable but unusable material: the hash changes, the old manager is
	// stopped, and the replacement fails on the missing username key.
	original := secret.Data
	secret.Data = map[string][]byte{"password": []byte("pw")}
	if err := c.Update(ctx, secret); err != nil {
		t.Fatalf("break secret: %v", err)
	}
	mustSync(t, r)
	if !managerStopped(mt1) {
		t.Fatal("old manager should have been stopped for the changed credentials")
	}
	if got := registeredManager(r, nn); got != nil {
		t.Fatalf("failed restart left a manager registered (stopped=%v)", managerStopped(got))
	}

	// Restore identical bytes: the config hash returns to mt1's.
	secret.Data = original
	if err := c.Update(ctx, secret); err != nil {
		t.Fatalf("restore secret: %v", err)
	}
	mustSync(t, r)
	mt2 := registeredManager(r, nn)
	if mt2 == nil {
		t.Fatal("no manager registered after the secret was restored")
	}
	if mt2 == mt1 || managerStopped(mt2) {
		t.Fatalf("registered manager is the stopped original (same=%v stopped=%v); want a fresh live one", mt2 == mt1, managerStopped(mt2))
	}
}

// A registered manager whose Run already returned is not a live manager,
// even when its config matches; sync must replace it.
func TestSync_ReplacesExitedManagerWithMatchingConfig(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)

	mustSync(t, r)
	mt1 := registeredManager(r, nn)
	if mt1 == nil {
		t.Fatal("setup: no manager")
	}
	// Run exits on its own (context cancelled from elsewhere); the entry
	// keeps its config.
	mt1.cancel()
	<-mt1.done

	mustSync(t, r)
	mt2 := registeredManager(r, nn)
	if mt2 == nil || mt2 == mt1 || managerStopped(mt2) {
		t.Fatalf("exited manager was kept: same=%v stopped=%v", mt2 == mt1, managerStopped(mt2))
	}
}

// Briefly deleting the operator secret (a GitOps replace, an
// external-secrets re-sync) makes the connection material unreadable, not
// changed. The running manager's pools still hold working credentials, so
// it must keep running rather than be stopped for a restart that cannot
// succeed.
func TestSync_UnreadableSecretKeepsRunningManager(t *testing.T) {
	r, c, fg, secret := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()

	mustSync(t, r)
	mt1 := registeredManager(r, nn)
	if mt1 == nil {
		t.Fatal("setup: no manager")
	}

	if err := c.Delete(ctx, secret); err != nil {
		t.Fatalf("delete secret: %v", err)
	}
	mustSync(t, r)
	if got := registeredManager(r, nn); got != mt1 || managerStopped(mt1) {
		t.Fatalf("manager replaced or stopped while the secret was missing: same=%v stopped=%v", got == mt1, managerStopped(mt1))
	}

	recreated := secret.DeepCopy()
	recreated.ResourceVersion = ""
	if err := c.Create(ctx, recreated); err != nil {
		t.Fatalf("recreate secret: %v", err)
	}
	mustSync(t, r)
	if got := registeredManager(r, nn); got != mt1 || managerStopped(mt1) {
		t.Fatalf("manager restarted after identical secret was recreated: same=%v stopped=%v", got == mt1, managerStopped(mt1))
	}
}

// An unreadable secret is not a reason to keep a manager whose topology
// config changed for other reasons.
func TestSync_UnreadableSecretDoesNotPinChangedTopology(t *testing.T) {
	r, c, fg, secret := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()

	mustSync(t, r)
	mt1 := registeredManager(r, nn)
	if mt1 == nil {
		t.Fatal("setup: no manager")
	}

	if err := c.Delete(ctx, secret); err != nil {
		t.Fatalf("delete secret: %v", err)
	}
	var live v1beta1.MysqlFailoverGroup
	if err := c.Get(ctx, nn, &live); err != nil {
		t.Fatalf("get fg: %v", err)
	}
	live.Spec.Sites[1].LoadBalancerIP = "203.0.113.99"
	if err := c.Update(ctx, &live); err != nil {
		t.Fatalf("update fg: %v", err)
	}
	mustSync(t, r)
	if !managerStopped(mt1) {
		t.Fatal("manager with a stale site topology kept running")
	}
	if got := registeredManager(r, nn); got != nil {
		t.Fatalf("stopped manager still registered (same=%v)", got == mt1)
	}
}

func mustConnectionMaterialHash(t *testing.T, ctx context.Context, c client.Client, fg *v1beta1.MysqlFailoverGroup) string {
	t.Helper()
	h, err := connectionMaterialHash(ctx, c, fg)
	if err != nil {
		t.Fatalf("connectionMaterialHash: %v", err)
	}
	return h
}

// A missing secret is reported as unreadable, never folded into a hash that
// a later identical secret would change back from.
func TestConnectionMaterialHash_UnreadableSecretIsAnError(t *testing.T) {
	ctx := context.Background()
	fg := newTestFG()
	c := fake.NewClientBuilder().WithScheme(testScheme()).Build()
	if h, err := connectionMaterialHash(ctx, c, fg); err == nil {
		t.Fatalf("missing operator secret: hash %q, want an error", h)
	}

	c = fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(newTestSecret()).Build()
	fg.Spec.TLS = &v1beta1.TLSSpec{SecretName: "mysql-tls"}
	if h, err := connectionMaterialHash(ctx, c, fg); err == nil {
		t.Fatalf("missing TLS secret: hash %q, want an error", h)
	}
}

// TestRegisterManager_HydratesUncachedBeforeRun: a manager started while a
// planned failover owns the sites (an operator restart mid-switchover)
// carries the run's claim before its first poll, hydrated from the
// uncached read, not from the (possibly stale) cached object the sync
// passed in. The RecoveryInProgress markers startManager restores would
// otherwise let that poll drain or recover the sites the switchover uses.
func TestRegisterManager_HydratesUncachedBeforeRun(t *testing.T) {
	r, c, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	live := fg.DeepCopy()
	live.Status.PlannedFailover = &v1beta1.PlannedFailoverStatus{
		RunID: "run-restart", Revision: 4, Phase: v1beta1.PlannedFailoverPhasePromoting, TargetSite: "dc2", SourceSite: "dc1",
	}
	live.Status.Sites = []v1beta1.SiteStatus{{Name: "dc2", RecoveryState: v1beta1.RecoveryStateInProgress}}
	if err := c.Status().Update(context.Background(), live); err != nil {
		t.Fatalf("seed status: %v", err)
	}
	r.SetAPIReader(c)
	cached := fg.DeepCopy() // the sync's cached copy predates the run
	cached.Status.Sites = live.Status.Sites

	cfg := mustTopologyConfig(cached)
	if err := r.startManager(context.Background(), cached, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	mt := registeredManager(r, nn)
	if mt == nil {
		t.Fatal("no manager registered")
	}
	view, ok := r.Slot(nn).View()
	if !ok || view.RunID != "run-restart" || view.Mode != "Run" || !view.NeedsReprove {
		t.Fatalf("slot = %+v (held=%v), want run-restart hydrated in Run mode with needsReprove", view, ok)
	}
	if mt.tm.plannedClaimSlot() != r.Slot(nn) {
		t.Fatal("the manager is not wired to the group's slot")
	}
	if !mt.tm.followerMutationSuppressed() {
		t.Fatal("restored RecoveryInProgress sites are open to recovery during the planned failover")
	}
}

// An uncached read failure fails the start of a group's first manager
// (nothing could hydrate its claim), as initRestoreProtection's does.
func TestStartManager_PlannedViewReadErrorFailsFirstStart(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	r.SetAPIReader(failingReader{})
	cfg := mustTopologyConfig(fg)
	if err := r.startManager(context.Background(), fg, cfg, nil); err == nil {
		t.Fatal("startManager succeeded without an uncached read of the planned-failover claim")
	}
}

func managerRotationBlocked(mt *managedTopology, site string) bool {
	mt.tm.mu.RLock()
	defer mt.tm.mu.RUnlock()
	return mt.tm.keyringRotationBlockedLocked(site)
}

// No manager can be asked about an ordered update, so a rotation is refused
// (and retried) until one runs. A rotation admitted against a manager that
// is then replaced must block promotion on the replacement before its Run
// can claim an ordered update.
func TestRotationReservationSurvivesManagerReplacement(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	cfg := mustTopologyConfig(fg)

	if ok, why := r.ReserveKeyringRotation(nn, "", "dc2"); ok || why != rotationRefusedNoManager {
		t.Fatalf("reservation with no manager = %v, %q; want refused until a manager runs", ok, why)
	}
	if err := r.startManager(ctx, fg, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	first := registeredManager(r, nn)
	settleAuthority(first.tm)
	if ok, why := r.ReserveKeyringRotation(nn, "", "dc2"); !ok {
		t.Fatalf("reservation refused with a running manager: %s", why)
	}
	if !managerRotationBlocked(first, "dc2") {
		t.Fatal("the running manager does not block dc2")
	}

	// Replace the manager before the stamp is persisted.
	r.StopManager(nn)
	if err := r.startManager(ctx, fg, cfg, first); err != nil {
		t.Fatalf("restart: %v", err)
	}
	second := registeredManager(r, nn)
	if second == first || !managerRotationBlocked(second, "dc2") {
		t.Fatal("the replacement manager lost the rotation reservation")
	}

	// An authoritative view without the stamp ends the reservation for the
	// running manager and for any later one.
	r.PublishKeyringRotationBlocked(nn, "", nil)
	if managerRotationBlocked(second, "dc2") {
		t.Fatal("authoritative view did not end the reservation")
	}
	r.StopManager(nn)
	if err := r.startManager(ctx, fg, cfg, second); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if managerRotationBlocked(registeredManager(r, nn), "dc2") {
		t.Fatal("an ended reservation was carried onto a new manager")
	}
}

// A reservation the running manager refuses is not recorded, so no later
// manager inherits it.
func TestRefusedRotationReservationIsNotCarried(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	cfg := mustTopologyConfig(fg)
	if err := r.startManager(context.Background(), fg, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	mt := registeredManager(r, nn)
	mt.tm.mu.Lock()
	mt.tm.deploymentUpdatePending = true
	mt.tm.mu.Unlock()
	if ok, _ := r.ReserveKeyringRotation(nn, "", "dc2"); ok {
		t.Fatal("reservation admitted while an ordered update is pending")
	}
	r.reservationMu.Lock()
	pending := r.pendingKeyringRotationReservations(nn)
	r.reservationMu.Unlock()
	if len(pending) != 0 {
		t.Fatalf("refused reservation recorded: %v", pending)
	}
}

// The interleaving the retiring list exists for: a manager is replaced
// while its ordered-update goroutine is still alive and about to hand the
// active site off. Until that goroutine exits, a rotation must not be
// admitted, whatever replaced the manager; the old worker's handoff and a
// rotation of its target cannot both proceed. (Retired before its claim,
// the old worker now also never claims the sites.)
func TestRotationRefusedWhileRetiringManagerUpdateInFlight(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	r := &TopologyManagerRunner{logger: logger, managers: make(map[types.NamespacedName]*managedTopology)}
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "lion"}

	primary := &mockMySQL{readOnly: false}
	standby := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}}
	old, _, _ := newTestTopologyManagerWithBootstrap(primary, standby)
	old.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	pollN(old, 4)

	entered, unblock := make(chan struct{}), make(chan struct{})
	var once sync.Once
	old.PodReady = func(context.Context, string) (PodReadiness, error) {
		once.Do(func() {
			close(entered)
			<-unblock
		})
		return PodReadiness{Ready: true}, nil
	}
	// The old active's own update is where this test stops the worker.
	old.ApplyUpdate = func(context.Context, string) error { return errors.New("stop after the handoff") }
	r.SetManagerForTest(nn, old)
	old.SetSpecDriftSites([]string{"dc1"})
	if !old.checkUpdate(context.Background()) {
		t.Fatal("setup: ordered update did not start")
	}
	<-entered

	// sync replaces the manager: retire and unregister, as the runner does.
	r.mu.Lock()
	r.retireManagerLocked(nn, r.managers[nn])
	r.mu.Unlock()
	if ok, why := r.ReserveKeyringRotation(nn, "", "dc2"); ok || why != rotationRefusedManagerRestarting {
		t.Fatalf("rotation with the old update in flight and no replacement = %v, %q; want refused", ok, why)
	}
	replacement, _, _ := newTestTopologyManagerWithBootstrap(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	settleAuthority(replacement)
	r.SetManagerForTest(nn, replacement)
	if ok, why := r.ReserveKeyringRotation(nn, "", "dc2"); ok || why != rotationRefusedManagerRestarting {
		t.Fatalf("rotation with the old update in flight = %v, %q; want refused until it exits", ok, why)
	}
	if old.checkUpdate(context.Background()) {
		t.Fatal("a retired manager started another ordered update")
	}

	close(unblock)
	deadline := time.Now().Add(10 * time.Second)
	for {
		r.mu.RLock()
		retiring := len(r.retiring[nn])
		r.mu.RUnlock()
		if retiring == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the retired manager was never released after its update exited")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// It was still before its claim when retired, so it touched nothing.
	if !standbyReadOnly(standby) {
		t.Fatal("a retired manager's unclaimed update claimed the sites and handed off")
	}
	if ok, why := r.ReserveKeyringRotation(nn, "", "dc2"); !ok {
		t.Fatalf("rotation still refused after the old update exited: %s", why)
	}
}

func standbyReadOnly(m *mockMySQL) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.readOnly
}

// A replaced manager's ordered update can outlive its Run. The manager that
// replaces it must not drain, recover or repoint the sites that update is
// still working on until it exits (issue #175 item 1 across a restart).
func TestReplacementManagerDefersToPredecessorUpdate(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	r := &TopologyManagerRunner{logger: logger, managers: make(map[types.NamespacedName]*managedTopology)}
	nn := types.NamespacedName{Namespace: "shared-lion", Name: "lion"}

	primary := &mockMySQL{readOnly: false}
	follower := &mockMySQL{readOnly: true, replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}}
	old, _, _ := newTestTopologyManagerWithBootstrap(primary, follower)
	old.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	pollN(old, 4)
	entered, unblock := make(chan struct{}), make(chan struct{})
	// The old update blocks rolling the follower, then gives up.
	old.ApplyUpdate = func(context.Context, string) error {
		close(entered)
		<-unblock
		return errors.New("rollout abandoned")
	}
	r.registerManager(nn, &managedTopology{tm: old})
	old.SetSpecDriftSites([]string{"dc2"})
	if !old.checkUpdate(context.Background()) {
		t.Fatal("setup: ordered update did not start")
	}
	<-entered

	r.mu.Lock()
	r.retireManagerLocked(nn, r.managers[nn])
	r.mu.Unlock()
	replacement, _, _ := newTestTopologyManagerWithBootstrap(primary, follower)
	replacement.SetRecoveryInProgress("dc2")
	r.registerManager(nn, &managedTopology{tm: replacement})

	pollN(replacement, 4)
	follower.mu.Lock()
	kills, fences, changes := follower.killConnectionCalls, follower.superReadOnlyCalls, follower.changeSourceCalls
	follower.mu.Unlock()
	if kills != 0 || fences != 0 || changes != 0 {
		t.Fatalf("replacement mutated a site the old update still owns: kill=%d fence=%d changeSource=%d", kills, fences, changes)
	}

	close(unblock)
	deadline := time.Now().Add(10 * time.Second)
	for {
		replacement.mu.RLock()
		waiting := replacement.predecessorUpdateInFlight
		replacement.mu.RUnlock()
		if !waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the replacement still defers after the old update exited")
		}
		time.Sleep(5 * time.Millisecond)
	}
	pollN(replacement, 2)
	follower.mu.Lock()
	kills = follower.killConnectionCalls
	follower.mu.Unlock()
	if kills == 0 {
		t.Fatal("recovery did not resume once the old update exited")
	}
}

// A group deleted and created again under the same name is another
// incarnation: its manager inherits none of the old object's rotation
// work, neither its reservations, its follower key requests nor the
// rotation fences its manager owed (F4). A replacement within the
// incarnation still does.
func TestRecreatedGroupInheritsNoRotationWork(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	fg.UID = "uid-old"
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	cfg := mustTopologyConfig(fg)
	rotate := []followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}}
	requested := func(mt *managedTopology) bool {
		mt.tm.mu.RLock()
		defer mt.tm.mu.RUnlock()
		_, ok := mt.tm.followerMasterKey.requests["dc2"]
		return ok
	}
	owe := func(mt *managedTopology) {
		mt.tm.mu.Lock()
		mt.tm.followerMasterKey.fenceOwed = map[string]owedFence{"dc2": {serverUUID: rotationTestUUID, sessionID: 7, kind: followerKeyRotate}}
		mt.tm.mu.Unlock()
	}

	if err := r.startManager(ctx, fg, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	first := registeredManager(r, nn)
	settleAuthority(first.tm)
	if ok, why := r.ReserveKeyringRotation(nn, "", "dc2"); !ok {
		t.Fatalf("reservation refused: %s", why)
	}
	r.SetFollowerKeyRequests(nn, fg.UID, rotate)
	owe(first)

	// The same incarnation, replaced: everything is handed over.
	r.StopManager(nn)
	if err := r.startManager(ctx, fg, cfg, first); err != nil {
		t.Fatalf("restart: %v", err)
	}
	second := registeredManager(r, nn)
	if !managerRotationBlocked(second, "dc2") || !requested(second) || !second.tm.followerFenceOwed("dc2") {
		t.Fatal("a replacement within the incarnation lost the rotation work")
	}

	// Another incarnation under the same name: nothing is handed over.
	r.StopManager(nn)
	recreated := fg.DeepCopy()
	recreated.UID = "uid-new"
	if err := r.startManager(ctx, recreated, cfg, second); err != nil {
		t.Fatalf("start for the new incarnation: %v", err)
	}
	third := registeredManager(r, nn)
	if managerRotationBlocked(third, "dc2") {
		t.Fatal("the new incarnation inherited the old object's rotation reservation")
	}
	if requested(third) {
		t.Fatal("the new incarnation inherited the old object's follower key requests")
	}
	if third.tm.followerFenceOwed("dc2") {
		t.Fatal("the new incarnation inherited the old object's owed rotation fence")
	}
	if got := r.PendingKeyringRotationReservations(nn); len(got) != 0 {
		t.Fatalf("the old incarnation's reservations are still held: %v", got)
	}

	// A pass that still reads the old object publishes nothing to it; the
	// new object's pass does.
	r.SetFollowerKeyRequests(nn, fg.UID, rotate)
	if requested(third) {
		t.Fatal("requests computed for the old incarnation reached the new manager")
	}
	r.SetFollowerKeyRequests(nn, recreated.UID, rotate)
	if !requested(third) {
		t.Fatal("the new incarnation's requests did not reach its manager")
	}

	// A stale pass of the old object changes none of the new incarnation's
	// state before the runner checks the UID (R2-6): an empty publication
	// neither withdraws the stored set nor the manager's requests, a
	// reservation is refused and records nothing, and a blocked set read
	// from the old object drops no reservation of the new one.
	r.SetFollowerKeyRequests(nn, fg.UID, nil)
	r.mu.RLock()
	stored := r.followerKeyRequests[nn]
	r.mu.RUnlock()
	if !requested(third) || len(stored) != 1 || len(stored[recreated.UID]) != 1 {
		t.Fatalf("a stale empty publication withdrew the new incarnation's requests (stored %+v)", stored)
	}
	settleAuthority(third.tm)
	if ok, why := r.ReserveKeyringRotation(nn, fg.UID, "dc2"); ok || why != rotationRefusedOtherIncarnation {
		t.Fatalf("a stale reservation = %v, %q; want refused for the other incarnation", ok, why)
	}
	if managerRotationBlocked(third, "dc2") || len(r.PendingKeyringRotationReservations(nn)) != 0 {
		t.Fatal("a refused stale reservation blocked the site anyway")
	}
	if ok, why := r.ReserveKeyringRotation(nn, recreated.UID, "dc2"); !ok {
		t.Fatalf("the new incarnation's reservation refused: %s", why)
	}
	r.PublishKeyringRotationBlocked(nn, fg.UID, nil)
	if !managerRotationBlocked(third, "dc2") || !slices.Equal(r.PendingKeyringRotationReservations(nn), []string{"dc2"}) {
		t.Fatal("a blocked set read from the old object ended the new incarnation's reservation")
	}
	r.PublishKeyringRotationBlocked(nn, recreated.UID, nil)
	if managerRotationBlocked(third, "dc2") || len(r.PendingKeyringRotationReservations(nn)) != 0 {
		t.Fatal("the new incarnation's own authoritative set did not end its reservation")
	}
}

// followerKeySeries counts the follower key and fence audit series of a
// group, without changing them.
func followerKeySeries(t *testing.T, namespace, group string) int {
	t.Helper()
	n := 0
	for _, c := range []prometheus.Collector{metrics.KeyringFollowerRotationsTotal, metrics.FollowerFenceRepairsTotal,
		metrics.KeyringInnoDBMasterKeyCreationsTotal} {
		ch := make(chan prometheus.Metric)
		go func() {
			c.Collect(ch)
			close(ch)
		}()
		var got []prometheus.Metric
		for m := range ch {
			got = append(got, m)
		}
		for _, m := range got {
			var out dto.Metric
			if err := m.Write(&out); err != nil {
				t.Fatal(err)
			}
			labels := map[string]string{}
			for _, lp := range out.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["namespace"] == namespace && labels["group"] == group {
				n++
			}
		}
	}
	return n
}

// seedFollowerKeySeries records one series of each follower key metric
// for nn.
func seedFollowerKeySeries(nn types.NamespacedName) {
	metrics.KeyringFollowerRotationsTotal.WithLabelValues(nn.Namespace, nn.Name, "dc2", "success").Inc()
	metrics.FollowerFenceRepairsTotal.WithLabelValues(nn.Namespace, nn.Name, "dc2", "fenced").Inc()
	metrics.KeyringInnoDBMasterKeyCreationsTotal.WithLabelValues(nn.Namespace, nn.Name, "dc2", "success").Inc()
}

// waitNoFollowerKeySeries waits until nn has no follower key series left.
func waitNoFollowerKeySeries(t *testing.T, nn types.NamespacedName) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for followerKeySeries(t, nn.Namespace, nn.Name) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d follower key series of the deleted group survived", followerKeySeries(t, nn.Namespace, nn.Name))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A deleted group's follower key and fence audit series are removed with
// it, also for a plaintext group whose encryption status never lists the
// sites, once its managers cannot record an outcome any more (F18). The
// runner's sync finds the group gone; another group's series stay.
func TestSync_DeletedGroupDropsFollowerKeySeries(t *testing.T) {
	r, c, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	mustSync(t, r)
	if registeredManager(r, nn) == nil {
		t.Fatal("setup: no manager")
	}
	seedFollowerKeySeries(nn)
	other := types.NamespacedName{Namespace: nn.Namespace, Name: "another-" + nn.Name}
	metrics.FollowerFenceRepairsTotal.WithLabelValues(other.Namespace, other.Name, "dc2", "fenced").Inc()
	t.Cleanup(func() { metrics.DeleteFollowerKeyGroupMetrics(other.Namespace, other.Name) })

	if err := c.Delete(ctx, fg); err != nil {
		t.Fatalf("delete: %v", err)
	}
	mustSync(t, r)
	waitNoFollowerKeySeries(t, nn)
	if n := followerKeySeries(t, other.Namespace, other.Name); n != 1 {
		t.Errorf("another group's series: %d, want its 1 kept", n)
	}
}

// The finalizer's path (StopManager) removes them too: the runner's sync
// finds no manager of the group to clean up after (R2-8).
func TestStopManager_DropsFollowerKeySeries(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	mustSync(t, r)
	if registeredManager(r, nn) == nil {
		t.Fatal("setup: no manager")
	}
	seedFollowerKeySeries(nn)
	r.StopManager(nn)
	waitNoFollowerKeySeries(t, nn)
}

// The cleanup waits for the deleted group's rotation sections, never
// blocks its caller, and deletes nothing once the group was created again
// and its manager registered: the check and the deletion are serialized
// with registration (R2-8).
func TestDeletedGroupFollowerKeyCleanupKeepsARecreatedGroupsSeries(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	fg.UID = "uid-old"
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	cfg := mustTopologyConfig(fg)
	if err := r.startManager(ctx, fg, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	old := registeredManager(r, nn)
	old.tm.followerMasterKey.sections.Add(1) // a rotation section still recording
	start := time.Now()
	r.StopManager(nn)
	done := r.clearDeletedGroupFollowerKeyMetrics(nn, []*managedTopology{old})
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("the cleanup blocked its caller for %v", took)
	}
	select {
	case <-done:
		t.Fatal("the cleanup did not wait for the rotation section")
	case <-time.After(50 * time.Millisecond):
	}

	recreated := fg.DeepCopy()
	recreated.UID = "uid-new"
	if err := r.startManager(ctx, recreated, cfg, nil); err != nil {
		t.Fatalf("start for the new incarnation: %v", err)
	}
	seedFollowerKeySeries(nn)
	t.Cleanup(func() { metrics.DeleteFollowerKeyGroupMetrics(nn.Namespace, nn.Name) })
	old.tm.followerMasterKey.sections.Done()
	<-done
	if n := followerKeySeries(t, nn.Namespace, nn.Name); n != 3 {
		t.Fatalf("the recreated group's series: %d left, want 3", n)
	}
}

// Between managers (none registered), a stale pass of one incarnation and
// the pass of another both publish: each keeps its own stored set, and the
// manager that registers takes its incarnation's (R3-4).
func TestFollowerKeyRequestsBetweenManagersStayPerIncarnation(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	cfg := mustTopologyConfig(fg)
	rotate := []followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}}
	create := []followerKeyRequest{{Site: "dc2", Kind: followerKeyCreate}}

	// The new object's pass publishes before its manager registers; a
	// stale pass of the deleted object follows, first with its own set,
	// then with an empty one.
	r.SetFollowerKeyRequests(nn, "uid-new", rotate)
	r.SetFollowerKeyRequests(nn, "uid-old", create)
	r.SetFollowerKeyRequests(nn, "uid-old", nil)

	recreated := fg.DeepCopy()
	recreated.UID = "uid-new"
	if err := r.startManager(ctx, recreated, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	mt := registeredManager(r, nn)
	mt.tm.mu.RLock()
	got, ok := mt.tm.followerMasterKey.requests["dc2"]
	mt.tm.mu.RUnlock()
	if !ok || got.Kind != followerKeyRotate {
		t.Fatalf("the registered manager's request = %+v (%v), want the new incarnation's rotation", got, ok)
	}
	r.mu.RLock()
	sets := r.followerKeyRequests[nn]
	r.mu.RUnlock()
	if len(sets) != 1 || len(sets["uid-new"]) != 1 {
		t.Fatalf("stored sets after registration = %+v, want only the new incarnation's", sets)
	}
}

// retireWithoutReplacement retires nn's manager and leaves no manager
// registered, as a replacement that failed to start does.
func retireWithoutReplacement(t *testing.T, r *TopologyManagerRunner, nn types.NamespacedName) *managedTopology {
	t.Helper()
	r.mu.Lock()
	mt := r.managers[nn]
	if mt == nil {
		r.mu.Unlock()
		t.Fatal("setup: no manager to retire")
	}
	r.retireManagerLocked(nn, mt)
	r.mu.Unlock()
	stopManagedTopology(mt)
	return mt
}

// A group deleted while no manager of it is registered (its last one
// retired, the replacement failed to start) still loses its follower key
// series, on the runner's sync and on the finalizer's path (R3-5).
func TestDeletedGroupWithoutAManagerDropsFollowerKeySeries(t *testing.T) {
	t.Run("sync", func(t *testing.T) {
		r, c, fg, _ := lifecycleRunner(t)
		nn := FailoverGroupNamespacedName(fg)
		mustSync(t, r)
		seedFollowerKeySeries(nn)
		retireWithoutReplacement(t, r, nn)
		if err := c.Delete(context.Background(), fg); err != nil {
			t.Fatalf("delete: %v", err)
		}
		mustSync(t, r)
		waitNoFollowerKeySeries(t, nn)
	})
	t.Run("finalizer", func(t *testing.T) {
		r, _, fg, _ := lifecycleRunner(t)
		nn := FailoverGroupNamespacedName(fg)
		mustSync(t, r)
		seedFollowerKeySeries(nn)
		retireWithoutReplacement(t, r, nn)
		r.StopManager(nn)
		waitNoFollowerKeySeries(t, nn)
	})
}

// The cleanup of a deleted incarnation deletes nothing once the name
// belongs to another one, also while that one has no registered manager
// (restarting, or its start failed): the runner adopted its UID (R3-5).
func TestDeletedGroupCleanupSparesAnotherIncarnationBetweenManagers(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	fg.UID = "uid-old"
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	cfg := mustTopologyConfig(fg)
	if err := r.startManager(ctx, fg, cfg, nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	old := retireWithoutReplacement(t, r, nn)
	old.tm.followerMasterKey.sections.Add(1) // a section still recording
	done := r.clearDeletedGroupFollowerKeyMetrics(nn, []*managedTopology{old})

	recreated := fg.DeepCopy()
	recreated.UID = "uid-new"
	if err := r.startManager(ctx, recreated, cfg, nil); err != nil {
		t.Fatalf("start for the new incarnation: %v", err)
	}
	seedFollowerKeySeries(nn)
	t.Cleanup(func() { metrics.DeleteFollowerKeyGroupMetrics(nn.Namespace, nn.Name) })
	retireWithoutReplacement(t, r, nn) // the new incarnation's manager restarts
	old.tm.followerMasterKey.sections.Done()
	<-done
	if n := followerKeySeries(t, nn.Namespace, nn.Name); n != 3 {
		t.Fatalf("the new incarnation's series: %d left, want 3", n)
	}
}

// A retired manager that left the retiring list (its Run returned) but
// whose detached work is not joined yet is still waited for by the
// deleted group's cleanup: a rotation section of it can still record an
// outcome (R4-3).
func TestDeletedGroupManagersIncludeUnjoinedOnes(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	if err := r.startManager(context.Background(), fg, mustTopologyConfig(fg), nil); err != nil {
		t.Fatalf("startManager: %v", err)
	}
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	mt.tm.detachedWork.Add(1) // detached work still running: not joined
	defer mt.tm.detachedWork.Done()
	retireWithoutReplacement(t, r, nn)
	deadline := time.Now().Add(10 * time.Second)
	for {
		r.mu.RLock()
		left := len(r.retiring[nn]) == 0
		r.mu.RUnlock()
		if left {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("setup: the retired manager never left the retiring list")
		}
		time.Sleep(10 * time.Millisecond)
	}
	r.mu.Lock()
	delete(r.retiredTopologyState, nn) // as sync does for a deleted group
	got := r.deletedGroupManagersLocked(nn)
	r.mu.Unlock()
	if !slices.Contains(got, mt) {
		t.Fatalf("deleted group managers = %v, want the unjoined manager included", got)
	}
}

// Registering a manager keeps other incarnations' stored sets, which may
// be a newer object's published while it was starting; it drops only the
// set of the incarnation it replaces (R4-4).
func TestRegistrationKeepsANewerIncarnationsRequests(t *testing.T) {
	r, _, fg, _ := lifecycleRunner(t)
	nn := FailoverGroupNamespacedName(fg)
	ctx := context.Background()
	cfg := mustTopologyConfig(fg)
	rotate := []followerKeyRequest{{Site: "dc2", Kind: followerKeyRotate, Baseline: []string{rotationTestKey(1)}}}
	create := []followerKeyRequest{{Site: "dc2", Kind: followerKeyCreate}}
	request := func() (followerKeyRequest, bool) {
		mt := registeredManager(r, nn)
		mt.tm.mu.RLock()
		defer mt.tm.mu.RUnlock()
		req, ok := mt.tm.followerMasterKey.requests["dc2"]
		return req, ok
	}
	stored := func() followerKeyRequestSets {
		r.mu.RLock()
		defer r.mu.RUnlock()
		return maps.Clone(r.followerKeyRequests[nn])
	}

	r.SetFollowerKeyRequests(nn, "uid-a", rotate)
	r.SetFollowerKeyRequests(nn, "uid-b", create) // a newer object, published meanwhile
	a := fg.DeepCopy()
	a.UID = "uid-a"
	if err := r.startManager(ctx, a, cfg, nil); err != nil {
		t.Fatalf("start A: %v", err)
	}
	if req, ok := request(); !ok || req.Kind != followerKeyRotate {
		t.Fatalf("A's manager request = %+v (%v), want A's rotation", req, ok)
	}
	if sets := stored(); len(sets["uid-b"]) != 1 {
		t.Fatalf("registering A dropped B's stored set: %+v", sets)
	}

	retireWithoutReplacement(t, r, nn)
	b := fg.DeepCopy()
	b.UID = "uid-b"
	if err := r.startManager(ctx, b, cfg, nil); err != nil {
		t.Fatalf("start B: %v", err)
	}
	if req, ok := request(); !ok || req.Kind != followerKeyCreate {
		t.Fatalf("B's manager request = %+v (%v), want B's creation", req, ok)
	}
	if sets := stored(); len(sets) != 1 || len(sets["uid-b"]) != 1 {
		t.Fatalf("stored sets after B registered = %+v, want only B's (A's replaced)", sets)
	}
}
