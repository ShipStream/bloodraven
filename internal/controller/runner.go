package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// managedTopology tracks a running TopologyManager and its cancellation.
type managedTopology struct {
	tm     *TopologyManager
	cancel context.CancelFunc
	// done is closed when the manager goroutine returns. nil in tests
	// that inject a manager without starting Run.
	done chan struct{}
	cfg  TopologyConfig
	// uid is the UID of the CR the manager was started for ("" in tests
	// that inject a manager). A CR deleted and recreated under the same
	// name is another incarnation: it inherits neither the group's claim
	// slot nor a retired manager's failover record (K002).
	uid types.UID
	// viewSlot and viewSlotGen stamp the group's claim slot just before
	// startManager's uncached read: registration hydrates nothing from
	// that read when the slot has released a claim since (K004).
	viewSlot    *PlannedClaimSlot
	viewSlotGen uint64

	// archiver polls each sidecar's /archiver/status endpoint and caches
	// the latest snapshot for updateCRStatus to copy into status.pitr.
	// nil only if the runner hasn't finished wiring yet.
	archiver *archiverPoller
	// archiverDone is closed when the poller's Run returns. nil in tests
	// that inject a poller without starting Run.
	archiverDone chan struct{}

	// dragonfly observes per-site Dragonfly state and reconciles
	// replication wiring. nil when spec.dragonfly is disabled at start
	// time. Currently the runner does not respawn this on enable=true
	// flips during a manager's lifetime; a CR edit that toggles
	// dragonfly.enabled changes the TopologyConfig hash and restarts
	// the manager via sync().
	dragonfly *DragonflyManager

	// lastTopologyDegradedReason tracks the most recent topology-level
	// Degraded reason so transition events are not confused by replication
	// reasons that overwrite the shared Degraded condition.
	lastTopologyDegradedReason string

	// lastKeyringPromotionSkipped / lastKeyringPromotionRefused are the
	// last Event-emitted sets. In-memory only: one re-fire after process
	// restart is expected and wanted.
	lastKeyringPromotionSkipped []string
	lastKeyringPromotionRefused []string
	// lastRestoreReclonePromotionRefused is the same for promotions
	// refused because the candidates await their post-restore reclone.
	lastRestoreReclonePromotionRefused []string
	// lastOwnLossPromotionRefused is the same for promotions refused
	// because the candidates lack transactions they issued themselves.
	lastOwnLossPromotionRefused []string
	// lastCatchUpRefusalSeq is the Seq of the last
	// PromotionRefusedCandidateBehind Event emitted.
	lastCatchUpRefusalSeq uint64
	// lastFenceWaitSeq is the Seq of the last
	// FailoverAwaitingOldPrimaryFence Event emitted.
	lastFenceWaitSeq uint64
	// lastLegacyGrantSeq is the Seq of the last
	// FailoverLegacyOldPrimaryUnproven Event emitted.
	lastLegacyGrantSeq    uint64
	lastLegacyReassertSeq uint64
	// eventOutboxMu guards eventAnnouncedSeq and ownLossAnnounced. Status is
	// written from the poll loop and from an ordered update's goroutine, so
	// they have a lock of their own.
	//
	// eventAnnouncedSeq is the Seq of the newest topology event outbox entry
	// announced (TopologyEvents).
	//
	// ownLossAnnounced is, by site, the own-loss report the last status
	// write announced (emitTopologyOutboxEvents). It takes the place of the
	// stored status for the comparison once a write has happened: an
	// installed CRD from before status.sites[].lostGtid existed prunes the
	// field, and a comparison with the stored status would then announce
	// the same report on every write and never resolve it. In memory, so
	// with such a CRD a report is announced once more after a restart.
	// A replacement of this manager starts with a copy of both, with the
	// outbox it takes over (startManager).
	eventOutboxMu     sync.Mutex
	eventAnnouncedSeq uint64
	ownLossAnnounced  map[string]ownLossAnnouncement
	// crdDegraded is until when status writes are made with the values
	// the installed CRD accepted (degradeStatusForOlderCRD), without
	// trying the current ones first; crdDegradedLogged says the condition
	// was logged.
	crdDegraded       atomic.Int64 // unix nanoseconds
	crdDegradedLogged atomic.Bool
	// lastBootstrapRefusedRestoreHold is the last site a
	// BootstrapRefusedRestoreHold Event was emitted for.
	lastBootstrapRefusedRestoreHold string

	// materialUnreadable is set while sync keeps this manager running
	// because its connection secrets cannot be read, so the warning is
	// logged once per episode. Read and written only by sync.
	materialUnreadable bool
}

// DeploymentReconciler is the subset of the reconciler that the runner needs
// for ordered updates: reconciling a single site's Deployment, and reporting
// whether that site's pod is Ready. They come as a pair so an ordered update
// can never roll sites without its pod-readiness gate.
type DeploymentReconciler interface {
	ReconcileSiteDeployment(ctx context.Context, fgName types.NamespacedName, siteName string) error
	SitePodReadiness(ctx context.Context, fgName types.NamespacedName, siteName string) (PodReadiness, error)
}

// KeyringRollGuard is implemented by a DeploymentReconciler that can tell
// whether replacing a site's pod now would lose keyring keys only the
// running pod holds (MysqlFailoverGroupReconciler.SiteKeyringRollRefusal).
// The runner wires it into the ordered update when the reconciler has it.
type KeyringRollGuard interface {
	SiteKeyringRollRefusal(ctx context.Context, fgName types.NamespacedName, siteName string) error
}

// TopologyManagerRunner manages TopologyManager instances for all MysqlFailoverGroup resources.
// It implements manager.Runnable and runs only on the leader-elected instance.
type TopologyManagerRunner struct {
	deploymentLeases *DeploymentLeaseManager
	client           client.Client
	clientset        kubernetes.Interface
	hub              *platform.Hub
	recorder         record.EventRecorder
	logger           *slog.Logger

	// rolloutPacing mirrors MysqlFailoverGroupReconciler.RolloutPacing: the
	// drift check holds the sites the write path would refuse.
	rolloutPacing bool

	// beforeActiveSiteAnswer, when set (tests), runs in SidecarActiveSite
	// between the manager lookup and the call to it: the window in which a
	// spec edit may replace the manager.
	beforeActiveSiteAnswer func()

	// deployReconciler is set after the reconciler is created (circular dependency).
	// Used by the ordered update callback to reconcile a single site's Deployment.
	deployReconciler DeploymentReconciler

	mu            sync.RWMutex
	leaderContext context.Context
	managers      map[types.NamespacedName]*managedTopology
	// retiring holds managers unregistered from managers whose ordered-
	// update goroutines may still be running. Rotation admission consults
	// them until those goroutines exit (see retireManagerLocked).
	retiring map[types.NamespacedName][]*managedTopology
	// unjoined holds every retired manager until joinManagedTopology has
	// returned for it: an entry leaves retiring once its admission-relevant
	// work ends, which can be before its bootstrap, archiver or Dragonfly
	// loop does. stopAll joins these, so the runner's Start returns only
	// when none of them can act.
	unjoined map[*managedTopology]struct{}
	// dragonflyGates holds each group's Dragonfly ownership gate. Entries
	// are never removed: a gate must outlive every manager that used it,
	// including one whose stop timed out, so a recreated group cannot get a
	// second gate while old work still holds the first.
	dragonflyGates map[types.NamespacedName]*dragonflyGate
	// plannedClaims holds each group's planned-failover claim slot,
	// shared by every manager generation (see planned_failover_claim.go).
	// A slot is removed only when its CR is deleted and no manager,
	// current or retiring, remains.
	plannedClaims map[types.NamespacedName]*PlannedClaimSlot
	// retiredFailover is the newest failover record a retired manager of
	// each group held when it last stopped (DST-1), with the UID of the CR
	// incarnation it belongs to. A replacement of the same incarnation
	// registered after the retired manager left retiring still receives
	// it; the carry's failover record order makes a stale entry harmless.
	// Guarded by mu; removed with the group's claim slot.
	retiredFailover map[types.NamespacedName]retiredFailoverRecord
	// failoverSequencers holds each group's failover sequencer
	// (FailoverSequencer), with the UID of the CR incarnation it numbers.
	// Guarded by mu; removed with the group's claim slot.
	failoverSequencers map[types.NamespacedName]failoverSequencerEntry
	// retiredTopologyState is the last retired manager of each group, kept
	// until a replacement registers, so a replacement that starts only on a
	// later sync pass (its first start failed) still takes over the
	// own-loss reports and the unacknowledged topology event outbox
	// (carryOwnLossReports). Guarded by mu; removed when a manager
	// registers or the group is deleted.
	retiredTopologyState map[types.NamespacedName]*managedTopology
	// incarnations is the CR UID each group's claim slot and retired record
	// belong to. Guarded by mu; removed with the group's claim slot.
	incarnations map[types.NamespacedName]types.UID
	// planned is the process's planned-failover topology facade, built on
	// first use (see PlannedTopology). Guarded by mu.
	planned *runnerPlannedTopology
	// apiReader supplies authoritative group state and grant pod lists.
	apiReader client.Reader
	// Only the runner's serial sync loop owns these retries. A failed
	// writer read leaves no manager to run the group's normal polls.
	writerRetries map[types.NamespacedName]time.Duration

	// reservationMu guards rotationReservations, each group's admitted but
	// not yet finished keyring rotations, and orders them against manager
	// registration. Taken before mu. See ReserveKeyringRotation. Each set
	// carries the CR incarnation whose manager admitted it.
	reservationMu        sync.Mutex
	rotationReservations map[types.NamespacedName]rotationReservationSet
	// followerKeyRequests is each group's follower InnoDB master key
	// requests from the encryption reconciler (SetFollowerKeyRequests):
	// followers it holds unsealed for a missing key, and replicas it
	// rotates, with the CR incarnation they were computed for. Handed to
	// every manager of that incarnation the group starts. Guarded by mu;
	// removed when the group is deleted.
	followerKeyRequests map[types.NamespacedName]followerKeyRequestSets
	// startFailures tracks groups whose topology manager failed to start,
	// and lastStartWarning when each was last warned about; both drive the
	// rate-limited TopologyManagerStartFailed Event. Guarded by mu.
	startFailures    map[types.NamespacedName]*startFailureState
	lastStartWarning map[types.NamespacedName]startWarning
	// now is the clock for start-failure Events; nil means time.Now.
	now func() time.Time

	// refusalMu guards refusals: per group, what the operator refuses to
	// act on (see SetGroupRefusal), which updateCRStatus reports as
	// Degraded.
	refusalMu sync.Mutex
	refusals  map[types.NamespacedName]map[string]groupRefusal

	// leadershipHeldSince is the leader lease's last holder write
	// (SetLeadershipCheck), handed to every manager for the emergency
	// promotion's leadership check; nil without leader election.
	leadershipHeldSince func() time.Time
}

// NewTopologyManagerRunner creates a new runner.
func NewTopologyManagerRunner(c client.Client, clientset kubernetes.Interface, hub *platform.Hub, recorder record.EventRecorder, logger *slog.Logger) *TopologyManagerRunner {
	return &TopologyManagerRunner{
		client:    c,
		clientset: clientset,
		hub:       hub,
		recorder:  recorder,
		logger:    logger,
		managers:  make(map[types.NamespacedName]*managedTopology),
	}
}

// SetDeploymentReconciler wires the reconciler back-reference. Call after both
// the runner and reconciler are constructed.
func (r *TopologyManagerRunner) SetDeploymentReconciler(dr DeploymentReconciler) {
	r.deployReconciler = dr
}

// SetRolloutPacing turns the paced rollout's hold on for the drift check.
// Set it together with MysqlFailoverGroupReconciler.RolloutPacing.
func (r *TopologyManagerRunner) SetRolloutPacing(on bool) { r.rolloutPacing = on }

// PlannedClaimHeld reports whether the group's planned-failover claim slot
// is held, in either mode (a provisional grant included).
func (r *TopologyManagerRunner) PlannedClaimHeld(nn types.NamespacedName) bool {
	return r.PlannedTopology().PlannedClaimHeld(nn)
}

// PlannedHoldHeld reports whether nn's claim slot holds an automation hold.
func (r *TopologyManagerRunner) PlannedHoldHeld(nn types.NamespacedName) bool {
	_, held := r.PlannedTopology().HeldHoldClaim(nn)
	return held
}

// ActiveSiteSample returns nn's topology manager's latest sample of the
// site it names active (TopologyManager.ActiveSiteSample), and false when
// no manager runs for nn or it has none.
func (r *TopologyManagerRunner) ActiveSiteSample(nn types.NamespacedName) (ActiveSiteSample, bool) {
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	if mt == nil || mt.tm == nil {
		return ActiveSiteSample{}, false
	}
	return mt.tm.ActiveSiteSample()
}

// SetDragonflyUpgradePaused sets the Dragonfly manager's upgrade pause
// source; false when no Dragonfly manager runs for nn.
func (r *TopologyManagerRunner) SetDragonflyUpgradePaused(nn types.NamespacedName, paused bool) bool {
	df := r.dragonflyManager(nn)
	if df == nil {
		return false
	}
	df.SetUpgradePaused(paused)
	return true
}

// syncDragonflyUpgradePause reconciles df's upgrade pause with the cached
// upgrade state, but never writes the cached value itself (K121): the
// snapshot-upgrade reconcile sets the pause from the state it reads under
// the Dragonfly gate, and a lagging cache would undo that (pausing again
// after an abandonment, so a queued follow-up is dropped). Only when the
// cache disagrees with the pause is the group re-read uncached and the
// pause set from that read, which still repairs a pause left behind by a
// status edited by hand.
func (r *TopologyManagerRunner) syncDragonflyUpgradePause(ctx context.Context, nn types.NamespacedName, df *DragonflyManager, cachedPaused bool) {
	if df == nil || df.upgradePaused.Load() == cachedPaused {
		return
	}
	paused := cachedPaused
	if r.apiReader != nil {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.apiReader.Get(ctx, nn, &fresh); err != nil {
			r.logger.Debug("could not read the group uncached to check the Dragonfly upgrade pause; keeping it", "fg", nn, "error", err)
			return
		}
		paused = dragonflyUpgradeInFlight(dragonflyUpgradeStatus(&fresh))
	}
	df.SetUpgradePaused(paused)
}

// ActiveSite is the registered manager's effective active site, which
// reflects a promotion at once; ok=false when no manager is registered.
func (r *TopologyManagerRunner) ActiveSite(nn types.NamespacedName) (site string, ok bool) {
	return r.PlannedTopology().ActiveSite(nn)
}

// CloningReaderSite returns the site name of a read-only reader that the
// active TopologyManager is currently cloning into, or "" when no reader
// clone is in flight. Mirrors activeSiteLocked's cloning-reader exemption so
// Pod label routing does not treat an expected CLONE restart writable window
// on a non-promotable reader as a second primary writer.
func (r *TopologyManagerRunner) CloningReaderSite(nn types.NamespacedName) string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	if mt == nil || mt.tm == nil {
		return ""
	}
	return mt.tm.cloningReaderSite()
}

// EnqueueDragonflyFollowUp hands an emergency follow-up to the group's
// Dragonfly manager, which revalidates it under the gate against the
// uncached state; false when no Dragonfly manager runs.
func (r *TopologyManagerRunner) EnqueueDragonflyFollowUp(nn types.NamespacedName, activeSite, previousSite string) bool {
	df := r.dragonflyManager(nn)
	if df == nil {
		return false
	}
	// Ordered by the number of the record that names activeSite, when the
	// manager holds one: a later failover elsewhere then supersedes the
	// follow-up whatever the clocks say.
	var seq int64
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	if mt != nil && mt.tm != nil {
		seq = mt.tm.failoverSequenceFor(activeSite)
	}
	df.EnqueueFor(activeSite, previousSite, seq)
	return true
}

// noteDragonflyPromotion tells the group's Dragonfly manager of a promotion
// record another writer of this process stored (the planned failover's
// takeover), so its next request does not count that record as made after
// it.
func (r *TopologyManagerRunner) noteDragonflyPromotion(nn types.NamespacedName, ref v1beta1.DragonflyPromotionRef) {
	if df := r.dragonflyManager(nn); df != nil {
		df.notePromotionRecord(ref)
	}
}

// ClaimPlannedFailover asks the group's topology manager for the
// planned-failover claim (§3.2).
func (r *TopologyManagerRunner) ClaimPlannedFailover(ctx context.Context, nn types.NamespacedName,
	req PlannedClaimRequest) (PlannedClaimDecision, error) {
	return r.PlannedTopology().ClaimPlannedFailover(ctx, nn, req)
}

// ReleasePlannedFailoverClaim releases the claim only when it is held by
// runID, and records why.
func (r *TopologyManagerRunner) ReleasePlannedFailoverClaim(nn types.NamespacedName, runID string,
	why ClaimReleaseReason) bool {
	return r.PlannedTopology().ReleasePlannedFailoverClaim(nn, runID, why)
}

// PlannedTopology returns the process's planned-failover topology facade.
func (r *TopologyManagerRunner) PlannedTopology() PlannedFailoverTopology {
	return r.plannedFacade()
}

func (r *TopologyManagerRunner) plannedFacade() *runnerPlannedTopology {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.planned == nil {
		r.planned = newRunnerPlannedTopology(r)
	}
	return r.planned
}

var _ ManagerRegistry = (*TopologyManagerRunner)(nil)

// Snapshot implements ManagerRegistry: the group's claim slot (created
// under r.mu.Lock on first use, see Slot), then the current and retiring
// managers under one r.mu.RLock. It returns pointers; the caller inspects
// them with no registry lock held.
func (r *TopologyManagerRunner) Snapshot(nn types.NamespacedName) RegistrySnapshot {
	slot := r.Slot(nn)
	r.mu.RLock()
	defer r.mu.RUnlock()
	snap := RegistrySnapshot{Slot: slot}
	if mt := r.managers[nn]; mt != nil {
		snap.Current = mt.tm
	}
	for _, mt := range r.retiring[nn] {
		if mt.tm != nil {
			snap.Retiring = append(snap.Retiring, mt.tm)
		}
	}
	return snap
}

// Slot implements ManagerRegistry: nn's claim slot, created on first use.
func (r *TopologyManagerRunner) Slot(nn types.NamespacedName) *PlannedClaimSlot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.slotLocked(nn)
}

func (r *TopologyManagerRunner) slotLocked(nn types.NamespacedName) *PlannedClaimSlot {
	if r.plannedClaims == nil {
		r.plannedClaims = make(map[types.NamespacedName]*PlannedClaimSlot)
	}
	slot, ok := r.plannedClaims[nn]
	if !ok {
		slot = &PlannedClaimSlot{}
		r.plannedClaims[nn] = slot
	}
	return slot
}

// failoverSequencerEntry is a group's failover sequencer and the CR
// incarnation it numbers.
type failoverSequencerEntry struct {
	uid types.UID
	seq *FailoverSequencer
}

// retiredFailoverRecord is a stashed retired-manager failover record and
// the CR incarnation it belongs to.
type retiredFailoverRecord struct {
	uid types.UID
	rec RetiredFailoverRecord
}

// sameIncarnation reports whether two CR UIDs may be the same incarnation
// (an unknown UID, from a test-injected manager, matches anything).
func sameIncarnation(a, b types.UID) bool {
	return a == "" || b == "" || a == b
}

// LeaderContext implements ManagerRegistry: the context Start received,
// cancelled when leadership is lost. Before Start it is Background.
func (r *TopologyManagerRunner) LeaderContext() context.Context {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.leaderContext == nil {
		return context.Background()
	}
	return r.leaderContext
}

// SetDNSRecordSpec pushes spec.dns.hostname and spec.dns.ttlSeconds onto the
// running topology manager's DNS updater. Returns true when a manager
// is running for nn. A false return is safe — the next startManager
// constructs the updater from the live spec.
func (r *TopologyManagerRunner) SetDNSRecordSpec(nn types.NamespacedName, hostname string, ttl int64, generation int64) bool {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok {
		return false
	}
	mt.tm.SetDNSRecordSpec(hostname, ttl, generation)
	return true
}

// SetCloneTimeout pushes spec.cloneTimeout onto the running manager.
// Returns true when a manager is running for nn.
func (r *TopologyManagerRunner) SetCloneTimeout(nn types.NamespacedName, d time.Duration) bool {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok {
		return false
	}
	mt.tm.SetCloneTimeout(d)
	return true
}

// SetAPIReader sets the uncached reader for Dragonfly and write grant
// recovery. Call before Start.
func (r *TopologyManagerRunner) SetAPIReader(reader client.Reader) {
	r.apiReader = reader
}

// DragonflyGate returns the group's stable Dragonfly ownership gate,
// creating it on first use. Every Dragonfly routing writer for the group
// (its managers' Run goroutines, planned failover, rollout, the label
// sweep) acquires this gate; see dragonflyGate.
func (r *TopologyManagerRunner) DragonflyGate(nn types.NamespacedName) *dragonflyGate {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dragonflyGates == nil {
		r.dragonflyGates = make(map[types.NamespacedName]*dragonflyGate)
	}
	g, ok := r.dragonflyGates[nn]
	if !ok {
		g = newDragonflyGate()
		r.dragonflyGates[nn] = g
	}
	return g
}

func (r *TopologyManagerRunner) dragonflyManager(nn types.NamespacedName) *DragonflyManager {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if mt, ok := r.managers[nn]; ok {
		return mt.dragonfly
	}
	return nil
}

// EnsurePartialRevokes turns partial_revokes ON on every site of the group;
// see TopologyManager.EnsurePartialRevokes.
func (r *TopologyManagerRunner) EnsurePartialRevokes(ctx context.Context, nn types.NamespacedName) error {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok {
		return fmt.Errorf("no topology manager running for %s", nn)
	}
	return mt.tm.EnsurePartialRevokes(ctx)
}

// NeedLeaderElection implements manager.LeaderElectionRunnable.
// Topology polling and failover must only run on the leader.
func (r *TopologyManagerRunner) NeedLeaderElection() bool {
	return true
}

// Start implements manager.Runnable. It discovers MysqlFailoverGroup resources,
// starts a TopologyManager per group, and re-syncs periodically.
//
// When ctx ends it returns only once no goroutine it started, directly or
// through its managers, can act any more (stopAll). The operator releases
// its leader Lease on a stop only after Start has returned, so a new
// leader never runs beside this one's goroutines. A request they already
// sent may still complete on its server, as after a crash.
func (r *TopologyManagerRunner) Start(ctx context.Context) error {
	r.mu.Lock()
	r.leaderContext = ctx
	r.mu.Unlock()
	r.logger.Info("topology manager runner starting")
	var leasesDone chan struct{}
	if r.deploymentLeases != nil {
		leasesDone = make(chan struct{})
		go func() {
			defer close(leasesDone)
			r.deploymentLeases.run(ctx, r.logger)
		}()
	}

	// Initial sync.
	if err := r.sync(ctx); err != nil {
		r.logger.Error("initial sync failed", "error", err)
	}

	// Re-sync every 30 seconds to pick up new/changed/deleted CRs.
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		var retry <-chan time.Time
		if len(r.writerRetries) != 0 {
			retry = time.After(slices.Min(slices.Collect(maps.Values(r.writerRetries))))
		}
		select {
		case <-ctx.Done():
			r.stopAll()
			if leasesDone != nil {
				<-leasesDone
			}
			r.logger.Info("topology manager runner stopped")
			return nil
		case <-retry:
			if err := r.syncGroups(ctx, true); err != nil {
				r.logger.Error("retrying topology manager hydration failed", "error", err)
			}
		case <-ticker.C:
			if err := r.sync(ctx); err != nil {
				r.logger.Error("sync failed", "error", err)
			}
		}
	}
}

// cloneTimeoutFromSpec returns the clone budget from spec.cloneTimeout.
// An unset field returns 0, for which the bootstrap path applies the API
// default (1h); admission bounds a set value to 1m..24h.
func cloneTimeoutFromSpec(fg *v1beta1.MysqlFailoverGroup) time.Duration {
	if fg == nil || fg.Spec.CloneTimeout == nil {
		return 0
	}
	return fg.Spec.CloneTimeout.Duration
}

// connectionMaterialHash fingerprints the secrets the operator's MySQL
// checkers are built from. TLS-off groups hash only the operator secret
// (same bytes as before this helper existed) so an upgrade does not
// bounce every manager. TLS-on groups also mix the TLS secret name and
// bytes so adoption, secretName edits, and cert rotation restart the
// manager with new connections.
//
// A secret that cannot be read (deleted, not yet recreated, API error)
// returns an error rather than a hash: its content is unknown, not
// changed, and must not be mistaken for a rotation.
func connectionMaterialHash(ctx context.Context, c client.Client, fg *v1beta1.MysqlFailoverGroup) (string, error) {
	if fg == nil || c == nil {
		return "", nil
	}
	h := sha256.New()
	wrote := false

	if name := fg.Spec.Credentials.OperatorSecretName; name != "" {
		var secret corev1.Secret
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: name}
		if err := c.Get(ctx, nn, &secret); err != nil {
			return "", fmt.Errorf("get operator secret %s: %w", nn, err)
		}
		writeSecretDataHash(h, secret.Data)
		wrote = true
	}

	if fg.Spec.TLS != nil && fg.Spec.TLS.SecretName != "" {
		fmt.Fprintf(h, "tls.secret=%s\n", fg.Spec.TLS.SecretName)
		var secret corev1.Secret
		nn := types.NamespacedName{Namespace: fg.Namespace, Name: fg.Spec.TLS.SecretName}
		if err := c.Get(ctx, nn, &secret); err != nil {
			return "", fmt.Errorf("get TLS secret %s: %w", nn, err)
		}
		writeSecretDataHash(h, secret.Data)
		wrote = true
	}

	if !wrote {
		return "", nil
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// managerRunning reports whether mt's Run goroutine is still running. A nil
// done channel (a test-injected manager) counts as running.
func managerRunning(mt *managedTopology) bool {
	if mt.done == nil {
		return true
	}
	select {
	case <-mt.done:
		return false
	default:
		return true
	}
}

func writeSecretDataHash(h interface{ Write([]byte) (int, error) }, data map[string][]byte) {
	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(h, "%s=%x\n", k, sha256.Sum256(data[k]))
	}
}

// sync lists all MysqlFailoverGroup resources and ensures a topology manager
// is running for each one. Stale managers are stopped.
func (r *TopologyManagerRunner) sync(ctx context.Context) error {
	return r.syncGroups(ctx, false)
}

var errWriterHydration = errors.New("cannot hydrate the writer record and planned-failover claim without an uncached group read")

func (r *TopologyManagerRunner) syncGroups(ctx context.Context, retryOnly bool) error {
	var groups v1beta1.MysqlFailoverGroupList
	if err := r.client.List(ctx, &groups); err != nil {
		return fmt.Errorf("list MysqlFailoverGroups: %w", err)
	}

	seen := make(map[types.NamespacedName]struct{})
	retries := make(map[types.NamespacedName]time.Duration)

	for i := range groups.Items {
		fg := &groups.Items[i]
		nn := FailoverGroupNamespacedName(fg)
		seen[nn] = struct{}{}
		if retryOnly && r.writerRetries[nn] == 0 {
			continue
		}
		if msg := terminalMarkerVersionProblem(fg); msg != "" {
			r.SetGroupRefusal(fg, terminalMarkerRefusalKey, v1beta1.ReasonMetadataVersionUnsupported, msg)
		} else {
			r.ClearGroupRefusal(nn, terminalMarkerRefusalKey)
		}

		cfg, cfgErr := CRConfigToTopologyConfig(fg)
		if cfgErr != nil {
			// Fail closed: a manager configured from a role the operator
			// cannot interpret could promote or fence the wrong site, so
			// none runs for this group until the spec is valid again.
			r.mu.RLock()
			existing, ok := r.managers[nn]
			r.mu.RUnlock()
			if ok {
				r.mu.Lock()
				if r.managers[nn] == existing {
					r.retireManagerLocked(nn, existing)
				}
				r.mu.Unlock()
				stopManagedTopology(existing)
				clearManagedSiteGauges(existing.tm)
			}
			r.logger.Error("failed to start topology manager", "fg", nn, "error", cfgErr)
			r.noteStartFailure(fg, nn, cfgErr, ok)
			continue
		}

		// Include operator secret + TLS material so credential or
		// cert rotation (or TLS adoption) restarts the manager with
		// new MySQL connections. cloneTimeout is live-updated below
		// and must not be part of this hash.
		credentialHash, materialErr := connectionMaterialHash(ctx, r.client, fg)
		cfg.CredentialHash = credentialHash

		r.mu.RLock()
		existing, ok := r.managers[nn]
		r.mu.RUnlock()
		// A manager whose Run has returned is registered but dead; it
		// never polls again, so it must be replaced, not updated.
		live := ok && managerRunning(existing)

		if live && materialErr != nil {
			// Unreadable material is unknown, not changed: the running
			// manager's pools still hold working credentials, and a
			// restart could not read the secret either. Keep it unless the
			// topology itself changed.
			cfg.CredentialHash = existing.cfg.CredentialHash
			if existing.cfg.Equal(cfg) && !existing.materialUnreadable {
				r.logger.Warn("connection material unreadable; keeping the running topology manager", "fg", nn, "error", materialErr)
			}
			existing.materialUnreadable = true
		} else if live {
			existing.materialUnreadable = false
		}

		suppress := restoreInFlight(fg)
		// The planned-failover claim is never touched here: a sync reads
		// the cache, and only the owning run releases its claim.
		upgradePaused := dragonflyUpgradeInFlight(dragonflyUpgradeStatus(fg))

		recreated := live && !sameIncarnation(existing.uid, fg.UID)
		// The group records another failover than the one the manager holds
		// a watermark hold for (retryPromotionWatermark): the manager is
		// started again from the group, as after a configuration change.
		rehydrate := live && existing.tm != nil && existing.tm.RehydrationRequested() != ""
		if live && existing.tm != nil && !recreated && (needsPrimaryObservation(fg) || !existing.cfg.Equal(cfg)) {
			view := fg.DeepCopy()
			if r.apiReader != nil {
				if err := r.apiReader.Get(ctx, nn, view); err != nil {
					if rehydrate {
						retries[nn] = cfg.PollIntervalDuration()
					}
					r.logger.Warn("could not check primary observation hold", "fg", nn.String(), "error", err)
					continue
				}
			}
			if !sameIncarnation(existing.uid, view.UID) {
				continue
			}
			if err := r.armPrimaryObservation(ctx, existing.tm, view); err != nil {
				r.logger.Warn("could not persist primary observation hold", "fg", nn.String(), "error", err)
				continue
			}
		}
		if live && existing.cfg.Equal(cfg) && !recreated && !rehydrate {
			existing.tm.SetAutoBootstrapSuppressed(suppress)
			existing.tm.SetInitRestoreSeed(initRestoreSeedSite(fg))
			if initRestoreReadyStale(fg) {
				existing.tm.RequestStatusRefresh()
			}
			existing.tm.SetKeyringRotationBlocked(rotationBlockedSites(fg))
			_ = r.applyRestoreProtection(ctx, existing.tm, fg, false)
			existing.tm.SetDNSRecordSpec(fg.Spec.DNS.Hostname, fg.Spec.DNS.TTLSeconds, fg.Generation)
			existing.tm.SetCloneTimeout(cloneTimeoutFromSpec(fg))
			r.syncDragonflyUpgradePause(ctx, nn, existing.dragonfly, upgradePaused)
			r.handleRecloneAnnotation(ctx, fg, nn, existing.tm)
			// After the reclone request: a hold it wants is claimed.
			existing.tm.SetCloneHeldSites(cloneHeldSites(fg))
			existing.tm.SetResealSites(resealSites(fg))
			r.syncFenceFailureRemovals(ctx, nn, fg, existing.tm)
			r.handleConfirmPodGone(ctx, fg, nn, existing.tm)
			// Detect spec drift for ordered rolling updates.
			r.checkSpecDrift(ctx, fg, existing.tm)
			// The running manager is now current for this generation: an
			// edit outside the topology configuration (a backup schedule,
			// a pod label) was applied by the setters above or is owned by
			// another reconciler. Unreadable connection material keeps the
			// old credentials, so that generation is not applied yet.
			if materialErr == nil {
				existing.tm.SetAppliedGeneration(fg.Generation)
			}
			continue
		}

		if ok {
			switch {
			case recreated:
				r.logger.Info("group recreated, restarting topology manager", "fg", nn,
					"previousUid", string(existing.uid), "uid", string(fg.UID))
			case rehydrate && existing.cfg.Equal(cfg):
				r.logger.Warn("the group's failover record is not the one the topology manager holds; restarting the manager from the group",
					"fg", nn, "reason", existing.tm.RehydrationRequested())
			case live:
				r.logger.Info("config changed, restarting topology manager", "fg", nn)
			default:
				r.logger.Warn("topology manager exited; restarting", "fg", nn)
			}
			// Unregister before stopping, as for a deleted CR: if the
			// replacement fails to start, no stopped manager is left for
			// a later matching config to mistake for a live one, and the
			// next sync retries the start.
			r.mu.Lock()
			if r.managers[nn] == existing {
				r.retireManagerLocked(nn, existing)
			}
			r.mu.Unlock()
			// Wait for the old poll loop to exit before dropping its
			// series, otherwise an in-flight Poll can resurrect them.
			stopManagedTopology(existing)
			clearManagedSiteGauges(existing.tm)
		}

		if materialErr != nil {
			r.logger.Error("failed to start topology manager", "fg", nn, "error", materialErr)
			r.noteStartFailure(fg, nn, materialErr, ok)
			continue
		}
		// A stopped manager passes its PITR archive history on.
		var prev *managedTopology
		if ok {
			prev = existing
		}
		if err := r.startManager(ctx, fg, cfg, prev); err != nil {
			if errors.Is(err, errWriterHydration) {
				retries[nn] = cfg.PollIntervalDuration()
			}
			r.logger.Error("failed to start topology manager", "fg", nn, "error", err)
			r.noteStartFailure(fg, nn, err, ok)
			continue
		}
		r.noteStartSuccess(fg, nn)
		// Apply the suppression flag on the freshly-started manager so the
		// first poll cycle already respects an in-flight restore.
		r.mu.RLock()
		mt, started := r.managers[nn]
		r.mu.RUnlock()
		if started {
			mt.tm.SetAutoBootstrapSuppressed(suppress)
			mt.tm.SetInitRestoreSeed(initRestoreSeedSite(fg))
			mt.tm.SetKeyringRotationBlocked(rotationBlockedSites(fg))
			_ = r.applyRestoreProtection(ctx, mt.tm, fg, false)
			r.syncDragonflyUpgradePause(ctx, nn, mt.dragonfly, upgradePaused)
			r.handleRecloneAnnotation(ctx, fg, nn, mt.tm)
			mt.tm.SetCloneHeldSites(cloneHeldSites(fg))
			mt.tm.SetResealSites(resealSites(fg))
			// From the manager's start: a pod heard later than the request
			// is not gone.
			r.handleConfirmPodGone(ctx, fg, nn, mt.tm)
		}
	}

	r.writerRetries = retries
	// Stop managers for deleted CRs.
	var stopping []*managedTopology
	r.reservationMu.Lock()
	for nn := range r.rotationReservations {
		if _, ok := seen[nn]; !ok {
			delete(r.rotationReservations, nn)
		}
	}
	r.reservationMu.Unlock()
	r.mu.Lock()
	// Every manager of a deleted group, the retiring ones too: the group's
	// follower key series are dropped once none of them can record an
	// outcome any more (clearDeletedGroupFollowerKeyMetrics).
	deletedGroups := make(map[types.NamespacedName][]*managedTopology)
	for nn, mt := range r.managers {
		if _, ok := seen[nn]; !ok {
			r.logger.Info("stopping topology manager for deleted fg", "fg", nn)
			r.retireManagerLocked(nn, mt)
			stopping = append(stopping, mt)
			deletedGroups[nn] = r.deletedGroupManagersLocked(nn)
		}
	}
	for nn := range r.retiredTopologyState {
		if _, ok := seen[nn]; !ok && r.managers[nn] == nil {
			// A deleted group with no registered manager (its last one
			// retired, its replacement failed to start): its series are
			// dropped as well, once, with the managers it still has.
			if _, scheduled := deletedGroups[nn]; !scheduled {
				deletedGroups[nn] = r.deletedGroupManagersLocked(nn)
			}
			delete(r.retiredTopologyState, nn)
		}
	}
	for nn := range r.followerKeyRequests {
		if _, ok := seen[nn]; !ok {
			delete(r.followerKeyRequests, nn)
		}
	}
	for nn := range r.plannedClaims {
		if _, ok := seen[nn]; !ok && r.managers[nn] == nil && len(r.retiring[nn]) == 0 {
			delete(r.plannedClaims, nn)
			delete(r.retiredFailover, nn)
			delete(r.failoverSequencers, nn)
			delete(r.incarnations, nn)
		}
	}
	r.mu.Unlock()
	for _, mt := range stopping {
		stopManagedTopology(mt)
		clearManagedSiteGauges(mt.tm)
		// The group is gone: its fence gate counter goes too (V27, Sol-11).
		if mt.tm != nil {
			metrics.DeleteFenceGateGroup(mt.tm.metricsGroup())
		}
	}
	for nn, managers := range deletedGroups {
		r.clearDeletedGroupFollowerKeyMetrics(nn, managers)
	}
	r.pruneStartFailures(seen)
	r.pruneGroupRefusals(seen)

	return nil
}

// RefreshInitRestoreReadiness asks the group's topology manager for a
// status write when the Ready condition no longer matches the group's
// initFromBackup restore phase. The restore reconcile writes only
// status.restore, and the topology manager writes status only when the
// topology changes, so without this a load that fails or succeeds after
// the topology settled would leave Ready on the old verdict. sync() does
// the same on every pass; this lets the restore path act at once.
func (r *TopologyManagerRunner) RefreshInitRestoreReadiness(nn types.NamespacedName, fg *v1beta1.MysqlFailoverGroup) {
	if !initRestoreReadyStale(fg) {
		return
	}
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	if mt != nil {
		mt.tm.RequestStatusRefresh()
	}
}

// initRestoreReadyStale reports whether fg's Ready condition disagrees
// with the verdict updateCRStatus derives from its initFromBackup restore
// (initRestoreReadyCondition): it shows another restore reason or message,
// or still shows a restore reason after the restore succeeded or was
// removed from the spec. A group with no Ready condition yet, or one still
// Initializing (which keeps its Unknown), gets its first verdict from the
// topology manager's own first write and is not stale.
func initRestoreReadyStale(fg *v1beta1.MysqlFailoverGroup) bool {
	ready := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionReady)
	if ready == nil || ready.Reason == v1beta1.ReasonInitializing {
		return false
	}
	reason, message := initRestoreReadyCondition(fg)
	if reason == "" {
		return ready.Reason == v1beta1.ReasonInitFromBackupInProgress || ready.Reason == v1beta1.ReasonInitFromBackupFailed
	}
	return ready.Status != metav1.ConditionFalse || ready.Reason != reason || ready.Message != message
}

// handleRecloneAnnotation validates and queues the durable reclone annotation
// under the safety interlock described in reclone.go. Invalid
// annotations are rejected with a RecloneRejected Event and the
// annotation is cleared so the admin can retry with a fixed value
// rather than receive one rejection event per reconcile.
func (r *TopologyManagerRunner) handleRecloneAnnotation(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, tm *TopologyManager) {
	raw := fg.GetAnnotations()[v1beta1.RecloneAnnotation]
	if raw == "" {
		r.withdrawRemovedReclone(ctx, nn, tm)
		return
	}
	req := parseRecloneAnnotation(raw)
	// The cached group can still carry an annotation the previous leader
	// removed when its clone finished: a leader handover takes about a
	// second, which a lagging watch can outlast. A request this manager has
	// not queued yet is confirmed with an uncached read before it is acted
	// on (queued, or rejected and removed).
	if !tm.recloneQueued(req.Site) && !r.recloneAnnotationCurrent(ctx, fg, nn, raw) {
		return
	}
	if err := validateRecloneRequest(fg, req); err != nil {
		r.logger.Warn("reclone annotation rejected", "fg", nn, "value", raw, "error", err.Error())
		if r.recorder != nil {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRecloneRejected, "%s", err.Error())
		}
		// Clear the annotation so the admin sees a single rejection and
		// can re-apply with the correct value. Leaving it would spam
		// the same event on every sync interval.
		r.removeRecloneAnnotation(ctx, nn)
		return
	}
	if slices.Contains(restoreRecloneBlockedSites(fg), req.Site) {
		// The site awaits its post-restore reclone and its queue clones
		// nothing now: Armed while its restore runs, Held while the
		// primary is no trusted donor. That includes a request the queue
		// itself wrote before it was superseded.
		msg := fmt.Sprintf("reclone of %s refused: it awaits its post-restore reclone and status.restoreReclones is %s, so nothing is cloned to it now. "+
			"Once the primary's data is good, set status.restoreReclones.phase to Draining instead", req.Site, fg.Status.RestoreReclones.Phase)
		r.logger.Warn("reclone annotation rejected", "fg", nn, "value", raw, "error", msg)
		if r.recorder != nil {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRecloneRejected, "%s", msg)
		}
		tm.cancelPendingReclone(req.Site)
		r.removeRecloneAnnotation(ctx, nn)
		return
	}
	// The restore queue records Requested before it writes the
	// annotation, so a request for its Requested site is the queue's.
	owner := ""
	if q := fg.Status.RestoreReclones; q != nil && q.Requested == req.Site {
		owner = q.ConfirmToken
	}
	if tm.SetRecloneSiteFor(req.Site, owner) && r.recorder != nil {
		if owner != "" {
			r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRecloneRequested,
				"in-place restore (confirm=%s) requested CLONE INSTANCE of site %q", owner, req.Site)
		} else {
			r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRecloneRequested,
				"admin requested CLONE INSTANCE of site %q", req.Site)
		}
	}
}

// recloneAnnotationCurrent reports whether an uncached read of the group
// finds the same incarnation with the same reclone annotation value raw.
// A read that fails defers the request to the next sync.
func (r *TopologyManagerRunner) recloneAnnotationCurrent(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, raw string) bool {
	reader := client.Reader(r.client)
	if r.apiReader != nil {
		reader = r.apiReader
	}
	var fresh v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fresh); err != nil {
		r.logger.Warn("could not confirm the reclone annotation; deferring it to the next sync", "fg", nn, "error", err)
		return false
	}
	return fresh.UID == fg.UID && fresh.GetAnnotations()[v1beta1.RecloneAnnotation] == raw
}

// withdrawRemovedReclone cancels a reclone queued from the reclone
// annotation (an administrator's, or the in-place restore queue's) once
// the annotation is gone before the clone started: removing it is how a
// request is withdrawn. Without this the queued request outlived the
// annotation, and the clone (and, with encryption at rest, the roll of
// the recipient that waits for it) still ran. The annotation is removed by
// the operator only when the clone has finished or the request is
// rejected, both of which settle the request themselves. The operator's
// own reclone of a site that lost its transactions has no annotation and
// is not touched. A cached copy without the annotation may lag a write
// that added it, so its absence is confirmed with an uncached read first.
func (r *TopologyManagerRunner) withdrawRemovedReclone(ctx context.Context, nn types.NamespacedName, tm *TopologyManager) {
	site, ok := tm.annotationReclonePending()
	if !ok {
		return
	}
	reader := client.Reader(r.client)
	if r.apiReader != nil {
		reader = r.apiReader
	}
	var fresh v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fresh); err != nil {
		r.logger.Warn("could not confirm that the reclone annotation was removed; keeping the queued reclone", "fg", nn, "site", site, "error", err)
		return
	}
	if fresh.GetAnnotations()[v1beta1.RecloneAnnotation] != "" {
		return
	}
	if tm.withdrawAnnotationReclone(site) {
		r.logger.Info("reclone withdrawn: its annotation was removed before the clone started", "fg", nn, "site", site)
	}
}

// removeRecloneAnnotation removes a rejected one-shot reclone annotation.
func (r *TopologyManagerRunner) removeRecloneAnnotation(ctx context.Context, nn types.NamespacedName) {
	if err := r.removeRecloneAnnotationForSite(ctx, nn, ""); err != nil {
		r.logger.Error("failed to remove reclone annotation", "fg", nn, "error", err)
	}
}

func (r *TopologyManagerRunner) removeRecloneAnnotationForSite(ctx context.Context, nn types.NamespacedName, expectedSite string) error {
	return k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.client.Get(ctx, nn, &fresh); err != nil {
			return err
		}
		annotations := fresh.GetAnnotations()
		if annotations == nil {
			return nil
		}
		if _, ok := annotations[v1beta1.RecloneAnnotation]; !ok {
			return nil
		}
		if expectedSite != "" && parseRecloneAnnotation(annotations[v1beta1.RecloneAnnotation]).Site != expectedSite {
			return fmt.Errorf("reclone annotation changed before start")
		}
		base := fresh.DeepCopy()
		delete(annotations, v1beta1.RecloneAnnotation)
		fresh.SetAnnotations(annotations)
		return r.client.Patch(ctx, &fresh, metadataPatch(base))
	})
}

// checkSpecDrift compares the desired spec hash for each site against the live
// Deployment annotation. If they differ, it records the drifted sites on the
// topology manager so the next poll cycle can trigger an ordered update.
//
// The desired hash includes the group's resolved PITR render (§4.6), which
// depends on status.pitrArchiveBindings and the Deployments' render
// annotations. A listed copy of the group can lag the reconciler's binding
// write, so drift found on cached reads is confirmed against the group and
// its Deployments read through the APIReader (S5): only sites that still
// differ are recorded, and a failed re-read keeps the current set. A site
// the render defers (row 4d: no decodable annotation, no authenticated
// candidate) is never drift.
func (r *TopologyManagerRunner) checkSpecDrift(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, tm *TopologyManager) {
	// Skip if the updater is already running.
	if tm.isUpdating() {
		return
	}
	// Recreate is owned by the bulk reconciler, which patches every site
	// Deployment in one pass. Never let a partial or transient drift snapshot
	// route this strategy back through the ordered updater.
	if fg.Spec.UpdateStrategy.EffectiveType() == v1beta1.UpdateStrategyRecreate {
		tm.SetSpecRemountOnlySites(nil)
		tm.SetSpecDriftSites(nil)
		return
	}

	view, ok := r.specDriftDetail(ctx, r.client, fg)
	if !ok {
		return
	}
	if len(view.drift) > 0 && r.apiReader != nil {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.apiReader.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: fg.Name}, &fresh); err != nil {
			r.logger.Warn("failed to confirm spec drift with an uncached read; preserving current drift set", "error", err)
			return
		}
		confirmed, ok := r.specDriftDetail(ctx, r.apiReader, &fresh)
		if !ok {
			return
		}
		view = confirmed
	}

	tm.SetSpecRefusedSites(view.refused)
	tm.SetSpecHeldSites(view.held)
	tm.SetSpecRemountOnlySites(view.remountOnly)
	tm.SetSpecDriftSites(view.drift)
}

// specDriftSites returns the sites of fg whose Deployment (read through
// reader) carries a spec hash other than the desired one, or ok=false when
// an input could not be read (the caller keeps the current set).
func (r *TopologyManagerRunner) specDriftSites(ctx context.Context, reader client.Reader, fg *v1beta1.MysqlFailoverGroup) ([]string, bool) {
	drift, _, _, ok := r.specDriftView(ctx, reader, fg)
	return drift, ok
}

// specDriftView is specDriftSites plus the sites whose Deployment is
// refused for its selector: those are never drift, and never evidence
// that a site runs the current template either. held lists the sites that
// differ but wait for the paced rollout (rolloutHoldsSite): another
// operator release rendered them and the group is not admitted. They are
// not drift, so no ordered update starts for them; the write path refuses
// the same sites by the same record.
func (r *TopologyManagerRunner) specDriftView(ctx context.Context, reader client.Reader, fg *v1beta1.MysqlFailoverGroup) (drift, refused, held []string, ok bool) {
	view, ok := r.specDriftDetail(ctx, reader, fg)
	return view.drift, view.refused, view.held, ok
}

// specDriftSnapshot is specDriftView's result. remountOnly lists the drift
// sites whose only difference is an administrator's storage remount
// request: their pods get the same render when they roll, so they are not
// awaiting a rollout of it (SitesAwaitingRollout).
type specDriftSnapshot struct {
	drift, refused, held, remountOnly []string
}

func (r *TopologyManagerRunner) specDriftDetail(ctx context.Context, reader client.Reader, fg *v1beta1.MysqlFailoverGroup) (view specDriftSnapshot, ok bool) {
	// With no sidecar image to render (no pin and no operator default)
	// every site would hash as drift the render then refuses to apply,
	// and the ordered updater would retry it for ever. Keep the current
	// set; the reconcile reports the refusal.
	if _, err := effectiveSidecarImage(fg); err != nil {
		r.logger.Warn("cannot render the group's Deployments; preserving current drift set", "fg", client.ObjectKeyFromObject(fg), "error", err)
		return specDriftSnapshot{}, false
	}
	// The reconciler creates the digest key before the first Deployment;
	// until it exists no live hash can match, so keep the current set.
	digestKey, err := readDigestKey(ctx, reader, fg)
	if err != nil {
		if err != errDigestKeyMissing {
			r.logger.Warn("failed to read secret digest key; preserving current drift set", "error", err)
		}
		return specDriftSnapshot{}, false
	}
	secretInputs, err := specSecretInputs(ctx, reader, fg)
	if err != nil {
		r.logger.Warn("failed to read spec secrets; preserving current drift set", "error", err)
		return specDriftSnapshot{}, false
	}
	secretDigest := secretContentDigest(digestKey, secretInputs)
	deploys, err := listPITRSiteDeployments(ctx, reader, fg)
	if err != nil {
		r.logger.Warn("failed to list site deployments; preserving current drift set", "error", err)
		return specDriftSnapshot{}, false
	}
	pitr, action := resolvePITRRender(fg, deploys)
	byName := make(map[string]*appsv1.Deployment, len(deploys))
	for i := range deploys {
		byName[deploys[i].Name] = &deploys[i]
	}

	for _, site := range fg.Spec.Sites {
		deploy, found := byName[resourceName(fg.Name, site.Name)]
		if !found {
			// The list may miss a Deployment the label selector does not
			// match (an older render); fall back to a direct read.
			var d appsv1.Deployment
			deployNN := types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site.Name)}
			if err := reader.Get(ctx, deployNN, &d); err != nil {
				if apierrors.IsNotFound(err) {
					continue // Deployment doesn't exist yet — reconciler will create it
				}
				r.logger.Warn("failed to inspect deployment spec drift; preserving current drift set", "site", site.Name, "error", err)
				return specDriftSnapshot{}, false
			}
			deploy = &d
		}
		if action == pitrRenderDefer {
			continue
		}
		// A Deployment whose immutable selector differs is refused, not
		// updated (workload_selector.go): it is not drift the ordered
		// updater could roll.
		if deploymentSelectorMismatch(deploy, fg, site.Name) != nil {
			view.refused = append(view.refused, site.Name)
			continue
		}
		// The render annotation is repaired on its own (U08): with a
		// missing or edited one the site's writer would count as a
		// disagreement (backup stamps, retention) forever, even when the
		// hash matches.
		restart, err := requestedStorageRestart(ctx, reader, fg, site)
		if err != nil {
			r.logger.Warn("could not check storage restart request", "site", site.Name, "error", err)
			return specDriftSnapshot{}, false
		}
		// A Deployment another renderer wrote may also carry a value of an
		// input the hash only covers off its default (#315).
		renderDrift := deploy.Annotations[v1beta1.SpecHashAnnotation] != ComputeSpecHash(fg, site, secretDigest, pitr) ||
			deploy.Annotations[v1beta1.PITRRenderAnnotation] != pitr.Canonical() ||
			(renderedByOther(deploy) && legacyPodTemplateDrift(fg, site, deploy) != "")
		remount := restart != "" && restart != deploy.Spec.Template.Annotations[v1beta1.StorageRestartAnnotation]
		if renderDrift || remount {
			if rolloutHoldsSite(r.rolloutPacing, fg, site.Name, deploy) {
				view.held = append(view.held, site.Name)
				continue
			}
			view.drift = append(view.drift, site.Name)
			if !renderDrift {
				view.remountOnly = append(view.remountOnly, site.Name)
			}
		}
	}
	return view, true
}

// activeSiteNeedsUpdate rechecks the primary just before an ordered handoff.
// Switching to Recreate cancels a remount request, but an ordinary template
// change already in flight must still finish under the ordered worker.
func (r *TopologyManagerRunner) activeSiteNeedsUpdate(ctx context.Context, nn types.NamespacedName, uid types.UID, site string) (bool, error) {
	reader := r.apiReader
	if reader == nil {
		reader = r.client
	}
	var fresh v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &fresh); err != nil {
		return false, err
	}
	if fresh.UID != uid || fresh.DeletionTimestamp != nil {
		return false, nil
	}
	sites, ok := r.specDriftSites(ctx, reader, &fresh)
	if !ok {
		return false, errors.New("could not confirm the active site still needs an update")
	}
	return slices.Contains(sites, site), nil
}

// startManager creates and starts a TopologyManager for a single
// MysqlFailoverGroup. prev is the manager it replaces, already stopped,
// or nil.
func (r *TopologyManagerRunner) startManager(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, cfg TopologyConfig, prev *managedTopology) error {
	nn := FailoverGroupNamespacedName(fg)

	// Read the operator credentials secret.
	operatorSecretName := fg.Spec.Credentials.OperatorSecretName
	var secret corev1.Secret
	secretNN := types.NamespacedName{Namespace: fg.Namespace, Name: operatorSecretName}
	if err := r.client.Get(ctx, secretNN, &secret); err != nil {
		return fmt.Errorf("get secret %s: %w", secretNN, err)
	}
	// A manager dialing with an empty account would only report every site
	// unreachable; fail the start instead, so the group gets a
	// TopologyManagerStartFailed Warning naming the Secret.
	for _, key := range []string{"username", "password"} {
		if problem := credentialKeyProblem(secret.Data, key, true); problem != "" {
			return fmt.Errorf("operator secret %s %s %q", secretNN, problem, key)
		}
	}

	siteMySQL := make([]internalmysql.Checker, len(fg.Spec.Sites))
	for i, site := range fg.Spec.Sites {
		var err error
		tlsConfigName := ""
		if fg.Spec.TLS != nil {
			// Dial the always-published internal Service while retaining the
			// client-facing hostname as TLS ServerName for existing certificates.
			tlsConfigName, err = mysqlTLSConfig(ctx, r.client, fg, siteServiceHost(fg.Name, site.Name, fg.Namespace))
			if err != nil {
				for j := 0; j < i; j++ {
					siteMySQL[j].Close()
				}
				return fmt.Errorf("configure TLS for site %s: %w", site.Name, err)
			}
		}
		dsn := buildSiteDSNFromCreds(
			string(secret.Data["username"]),
			string(secret.Data["password"]),
			fg, site, tlsConfigName,
		)

		checker, err := internalmysql.NewChecker(dsn)
		if err != nil {
			for j := 0; j < i; j++ {
				siteMySQL[j].Close()
			}
			return fmt.Errorf("create site %s MySQL checker: %w", site.Name, err)
		}
		siteMySQL[i] = checker
	}

	failoverCtl := NewFailoverController(r.logger.With("fg", nn.String()))
	tainter := platform.NewNodeTainter(r.clientset, r.logger.With("fg", nn.String()))

	dns := platform.NewDNSEndpointUpdater(r.client, fg.Name, string(fg.UID), fg.Namespace, fg.Name, fg.Spec.DNS.Hostname, fg.Spec.DNS.TTLSeconds)
	if spec, ok := dns.(platform.DNSSpecController); ok {
		spec.SetRecordSpec(fg.Spec.DNS.Hostname, fg.Spec.DNS.TTLSeconds, fg.Generation)
	}

	// Build bootstrap configuration from the replication account the
	// operator Secret names, resolved as the start check and the init
	// script resolve it. A Secret the start check refuses (one replication
	// key without the other, or the operator account with another
	// password) leaves auto-bootstrap disabled rather than replicating with
	// a password MySQL does not hold for the account.
	var bootstrapCtl *BootstrapController
	var bootstrapCfg BootstrapConfig
	if replUser, replPassword, problem := replicationCredentials(secret.Data); problem != "" {
		r.logger.Warn("auto-bootstrap disabled: unusable replication credentials", "fg", nn, "reason", problem)
	} else {
		bootstrapCtl = NewBootstrapController(r.logger.With("fg", nn.String()))
		bootstrapCfg = BootstrapConfig{
			ReplUser:     replUser,
			ReplPassword: replPassword,
			UseSSL:       fg.Spec.TLS != nil,
		}
		bootstrapCfg.CloneTimeout = cloneTimeoutFromSpec(fg)
	}

	updateCtl := NewUpdateController(failoverCtl, r.logger.With("fg", nn.String()))
	tm := NewTopologyManager(cfg, siteMySQL, failoverCtl, updateCtl, bootstrapCtl, bootstrapCfg, tainter, r.hub, dns,
		r.logger.With("fg", nn.String()))
	tm.SetAppliedGeneration(fg.Generation)

	// Encryption-at-rest clone gate: a CLONE INSTANCE recipient needs a
	// writable keyring to rewrap the donor's tablespace keys, so the
	// topology manager must ask the reconciler to unseal the site first.
	// deployReconciler is the reconciler; the type assertion keeps the
	// runner from depending on the concrete type.
	//
	// Always wired. RequestKeyringUnseal is a no-op when encryption is
	// off, and TopologyConfig does not change when encryption is adopted,
	// so a construction-time EncryptionEnabled() check would miss the
	// adoption path. UnsealReason=Clone is sticky until
	// NotifyCloneComplete, so wiring the gate cannot livelock a reclone.
	if gate, ok := r.deployReconciler.(KeyringGate); ok {
		tm.SetKeyringGate(gate)
	}

	// Must land before Run: the first Poll otherwise sees an empty
	// blocked set and can promote a mid-rotation replica.
	tm.SetKeyringRotationBlocked(rotationBlockedSites(fg))
	// The planned-failover claim is hydrated from an uncached read only
	// (registerManager, before Run): the RecoveryInProgress markers
	// restored below would otherwise let the first Poll drain or recover
	// sites a planned failover that survived the restart is using. A read
	// error fails the start, as initRestoreProtection's does.
	viewSlot := r.Slot(nn)
	viewSlotGen := viewSlot.generation()
	// A failed start can leave a retired predecessor. In either case
	// observe a foreign refusal before the GET, then check again under
	// that manager's fence lock when taking its local evidence.
	carryFrom := prev
	if carryFrom == nil {
		r.mu.RLock()
		if old := r.retiredTopologyState[nn]; old != nil && sameIncarnation(old.uid, fg.UID) {
			carryFrom = old
		}
		r.mu.RUnlock()
	}
	foreign := carryFrom != nil && carryFrom.tm != nil && carryFrom.tm.foreignWriter()
	plannedView, err := r.plannedFailoverView(ctx, fg, prev)
	if err != nil {
		for _, c := range siteMySQL {
			c.Close()
		}
		return err
	}
	// An unfinished initFromBackup restore must hold from the first poll
	// too: that poll may otherwise clone the restore seed's partial load
	// to an empty peer or publish DNS for it. The seed recorded in status
	// is the authority that lifts a fence its mysqld or sidecar put back
	// while this operator was away (checkPrimaryReassert).
	tm.SetAutoBootstrapSuppressed(restoreInFlight(fg))
	tm.SetInitRestoreSeed(initRestoreSeedSite(fg))
	// Must land before Run, like the set above: a held peer's stopped
	// receiver must not be restarted, nor a held site cloned into, by the
	// first poll. Read uncached: the cached list may predate the queue.
	if err := r.initRestoreProtection(ctx, tm, fg, prev); err != nil {
		for _, c := range siteMySQL {
			c.Close()
		}
		return err
	}

	if plannedView == nil {
		// Only a warm, non-foreign handover can reach this branch.
		prev.tm.mu.RLock()
		tm.awaitingPrimaryObservation = prev.tm.awaitingPrimaryObservation
		prev.tm.mu.RUnlock()
		uid := fg.UID
		tm.clearPrimaryObservation = func(ctx context.Context, observed bool) (bool, error) {
			return r.clearPrimaryObservation(ctx, nn, uid, observed)
		}
	} else if !sameIncarnation(fg.UID, plannedView.UID) {
		for _, c := range siteMySQL {
			c.Close()
		}
		return fmt.Errorf("group %s was recreated during manager start", nn)
	} else if err := r.BindPrimaryObservation(ctx, tm, plannedView); err != nil {
		for _, c := range siteMySQL {
			c.Close()
		}
		return err
	}

	if err := r.restoreFailoverStateFrom(ctx, tm, failoverRestoreSource(fg, plannedView), nn); err != nil {
		for _, c := range siteMySQL {
			c.Close()
		}
		return err
	}
	r.restorePlannedFailoverState(tm, plannedView, nn)
	// A manager that replaces another in this process (a spec edit) takes
	// over its fence gate: the coverage start, every contact, pod and
	// failure, and a publication in progress. Without it, every spec edit
	// would start a cold gate (plans/final.md §4.3h).
	foreignRead := foreign && plannedView != nil && r.apiReader != nil
	if prev != nil && prev.tm != nil && sameIncarnation(prev.uid, fg.UID) {
		if !tm.inheritFenceGateFrom(prev.tm, foreignRead) {
			for _, c := range siteMySQL {
				c.Close()
			}
			return errWriterHydration
		}
		if plannedView == nil {
			tm.carryNamedActiveSite(prev.tm)
		}
	}
	// Preserve NotFound details for the gate's UID check.
	if r.clientset != nil {
		pods := r.clientset.CoreV1().Pods(fg.Namespace)
		tm.podGone = func(ctx context.Context, pod string) (types.UID, bool, error) {
			current, err := pods.Get(ctx, pod, metav1.GetOptions{})
			if err != nil {
				return "", false, err
			}
			return current.UID, false, nil
		}
	}
	for _, site := range fg.Status.Sites {
		if site.SourceConvergenceState != "" || site.SourceHost != "" {
			tm.SetSourceConvergence(site.Name, site.SourceHost, site.SourceConvergenceState, site.SourceConvergenceReason)
		}
		if site.LostGtid != "" {
			// A site that lacks transactions it issued itself stays out of
			// replication and promotion across the restart; the next
			// comparison with a confirmed primary confirms or clears it.
			var lost int64
			if site.LostTransactionCount != nil {
				lost = *site.LostTransactionCount
			}
			tm.SetOwnTransactionsLostFrom(site.Name, site.LostGtid, lost, site.LostComparedTo)
			r.logger.Info("restored own transactions lost state from CR status",
				"fg", nn, "site", site.Name, "lostGtid", site.LostGtid, "lostTransactions", lost, "comparedTo", site.LostComparedTo)
		}
		if ownLossReportDegradedForOlderCRD(site) {
			// A CRD from before lostGtid stored the site's own-loss report
			// as a RecoveryBlocked without a set. The report is restored
			// without its set and holder, and held by the conservative
			// rule: it ends only once every other site has been compared.
			tm.SetOwnTransactionsLostUnknown(site.Name)
			r.logger.Info("restored own transactions lost state from CR status without its set: the installed CRD is older than the operator",
				"fg", nn, "site", site.Name, "remedy", "apply the CRDs of this release (helm does not upgrade the crds/ of a chart)")
		} else if ownLossReportWithoutSet(site) {
			// Such a report, restored once and then stored against the
			// current CRD: it still has no set, and reads RecloneRequired.
			// Without this branch a second restart would lose it.
			tm.SetOwnTransactionsLostUnknown(site.Name)
			r.logger.Info("restored own transactions lost state from CR status without its set",
				"fg", nn, "site", site.Name)
		}
		if site.RecoveryState != v1beta1.RecoveryStateBlocked && site.RecoveryState != v1beta1.RecoveryStateInProgress && site.DivergentGtid == "" {
			continue
		}
		if site.RecoveryState == v1beta1.RecoveryStateInProgress {
			tm.SetRecoveryInProgress(site.Name)
			r.logger.Info("restored recovery in-progress state from CR status", "fg", nn, "site", site.Name)
			continue
		}
		var count int64
		if site.DivergentTransactionCount != nil {
			count = *site.DivergentTransactionCount
		}
		tm.SetRecoveryBlockedFrom(site.Name, site.DivergentGtid, count, site.DivergenceDetectedBy, site.DivergenceComparedTo)
		r.logger.Info("restored recovery blocked state from CR status",
			"fg", nn, "site", site.Name, "divergentGtid", site.DivergentGtid, "divergentTransactionCount", count,
			"detectedBy", site.DivergenceDetectedBy, "comparedTo", site.DivergenceComparedTo)
	}
	// A manager replaced in this process (a spec or credential change)
	// hands over its own-loss reports and unacknowledged topology event
	// outbox: they are newer than the status read above and carry their
	// kind, and with them how often the automatic reclone of a reported
	// site has failed, so the replacement does not clone again at once.
	// Also the transitions no status write announced, and what was
	// announced, so they are announced once. A replacement that starts on
	// a later pass (its first start failed) takes them from the retired
	// manager of the same incarnation.
	var ownLossAnnounced map[string]ownLossAnnouncement
	var eventAnnouncedSeq uint64
	if carryFrom != nil {
		tm.carryOwnLossReports(carryFrom.tm)
		ownLossAnnounced, eventAnnouncedSeq = carryFrom.eventAnnouncedCopy()
		// The follower fences it owes, among them a keyring rotation it
		// aborted when it retired: the server may still be rotating. Only
		// within the incarnation: a group deleted and created again under
		// the same name starts its keyring lifecycle over, and the old
		// object's obligation would refuse its pod rolls. The fence audit
		// still raises any fence left down, once no rotation runs.
		if sameIncarnation(carryFrom.uid, fg.UID) {
			tm.carryFollowerKeyFences(carryFrom.tm)
			if prev == nil {
				// The retired manager's writer set and release evidence.
				// With prev the fence gate already brought them over.
				if !tm.carryLastWriterFrom(carryFrom.tm, foreignRead) {
					for _, c := range siteMySQL {
						c.Close()
					}
					return errWriterHydration
				}
			}
		}
	}
	// A clone failure that still stands keeps standing: a manager replaced
	// in this process hands over its own (newer than the status read
	// above, and absent when it resolved the failure); a new process
	// restores status.bootstrapFailure from the same uncached view as
	// failover state. The informer can predate a bootstrap-only write.
	if carryFrom != nil {
		if tm.carryBootstrapFailure(carryFrom.tm) {
			r.logger.Info("carried the standing bootstrap failure over to the new topology manager", "fg", nn)
		}
	} else if rec := failoverRestoreSource(fg, plannedView).Status.BootstrapFailure; rec != nil {
		if tm.RestoreBootstrapFailure(rec) {
			r.logger.Info("restored bootstrap failure from CR status", "fg", nn, "site", rec.Site, "source", rec.Source)
		} else {
			r.logger.Info("did not restore the recorded bootstrap failure: its target is no longer configured",
				"fg", nn, "site", rec.Site)
		}
	}

	tmCtx, cancel := context.WithCancel(ctx)
	// Set the status callback to update the CR status subresource on state
	// changes. Feed the write result back to the manager so a rejected
	// /status write (e.g. RBAC-denied mid-failover) arms a per-poll retry
	// that self-heals once the write is permitted again.
	tm.StatusCallback = func(snap TopologySnapshot) {
		r.mu.RLock()
		current := r.managers[nn]
		r.mu.RUnlock()
		if current == nil || current.tm != tm {
			return
		}
		err := r.updateCRStatusFor(tmCtx, nn, snap, current)
		tm.mu.Lock()
		tm.statusWriteFailed = err != nil || tm.deploymentEpoch != snap.DeploymentEpoch || tm.topologyGeneration != snap.TopologyGeneration
		tm.mu.Unlock()
		// The write may have landed beside another process's record.
		tm.checkForeignFailover(tmCtx, true)
	}
	managerUID := fg.UID
	tm.readDurableGroup = func(ctx context.Context) (*v1beta1.MysqlFailoverGroup, error) {
		if r.LeaderContext().Err() != nil {
			return nil, nil
		}
		// Uncached: the informer may not have the late write yet.
		var reader client.Reader = r.client
		if r.apiReader != nil {
			reader = r.apiReader
		}
		var fresh v1beta1.MysqlFailoverGroup
		if err := reader.Get(ctx, nn, &fresh); err != nil {
			return nil, err
		}
		if !sameIncarnation(managerUID, fresh.UID) {
			return nil, nil
		}
		return &fresh, nil
	}
	// BootstrapStatusCallback updates only the Bootstrapping condition and
	// status.bootstrapFailure so that unrelated conditions set by the most
	// recent Poll cycle (Degraded, ReplicationBroken, Updating, ...) are
	// not clobbered by a partially populated snapshot from the async
	// bootstrap goroutine. A manager that is no longer the group's writes
	// nothing: its successor carried its standing failure over.
	tm.BootstrapStatusCallback = func(view BootstrapView) error {
		r.mu.RLock()
		current := r.managers[nn]
		r.mu.RUnlock()
		if current == nil || current.tm != tm {
			return errBootstrapWriterRetired
		}
		return r.updateBootstrappingCondition(ctx, nn, current, tm.AppliedGeneration(), view)
	}
	tm.RecloneCompleteCallback = func(completeCtx context.Context, site string, outcome RecloneOutcome) error {
		// Record the outcome on the restore queue first: once the
		// annotation is gone the queue may already request its next clone.
		if err := r.recordRestoreRecloneOutcome(completeCtx, nn, site, outcome); err != nil {
			return err
		}
		return r.removeRecloneAnnotationForSite(completeCtx, nn, site)
	}

	// Wire the ordered update callbacks so the UpdateController can reconcile
	// one site's Deployment at a time and wait for its pod to be Ready.
	if r.deployReconciler != nil {
		groupUID := fg.UID
		updateCtl.confirmActiveDrift = func(ctx context.Context, site string) (bool, error) {
			return r.activeSiteNeedsUpdate(ctx, nn, groupUID, site)
		}
		tm.ApplyUpdate = func(applyCtx context.Context, siteName string) error {
			return r.deployReconciler.ReconcileSiteDeployment(applyCtx, nn, siteName)
		}
		tm.PodReady = func(probeCtx context.Context, siteName string) (PodReadiness, error) {
			return r.deployReconciler.SitePodReadiness(probeCtx, nn, siteName)
		}
		// The restore target of a planned pre-flush comes from a fresh,
		// uncached read of this incarnation of the group, as the
		// Deployment write that follows renders from one.
		tm.PreflushRestore = func(readCtx context.Context, siteName string) (internalmysql.DirtyPageRestore, error) {
			reader := r.apiReader
			if reader == nil {
				reader = r.client
			}
			var fresh v1beta1.MysqlFailoverGroup
			if err := reader.Get(readCtx, nn, &fresh); err != nil {
				return internalmysql.DirtyPageRestore{}, err
			}
			if fresh.UID != groupUID {
				return internalmysql.DirtyPageRestore{}, errors.New("failover group was replaced")
			}
			return configuredDirtyPageSettings(&fresh, siteName)
		}
		if guard, ok := r.deployReconciler.(KeyringRollGuard); ok {
			tm.KeyringRollRefusal = func(checkCtx context.Context, siteName string) error {
				return guard.SiteKeyringRollRefusal(checkCtx, nn, siteName)
			}
		}
	}

	// The alerted restart-cost series start at zero, so an alert's first
	// event is an increase. clearManagedSiteGauges deletes them with the
	// site's other series when this manager stops.
	for _, site := range fg.Spec.Sites {
		metrics.InitRestartCostSeries(fg.Namespace, fg.Name, site.Name)
	}

	var dfMgr *DragonflyManager
	if dragonflyEnabled(fg) {
		dfPollInterval := time.Duration(cfg.PollInterval)
		if dfPollInterval <= 0 {
			dfPollInterval = 2 * time.Second
		}
		dfMgr = r.newDragonflyManager(fg, nn, dfPollInterval)
	}

	// Wire the best-effort emergency Dragonfly promotion. Runs only
	// after MySQL emergency failover Execute has succeeded; failures
	// here are logged and never propagate back to MySQL. The callback only
	// queues the request: the Dragonfly manager's own Run goroutine
	// executes it between Ticks, so a stalled old master (a takeover, then
	// a fallback that waits behind it) never holds up the MySQL poll.
	if dfMgr != nil {
		tm.EmergencyFailoverCallback = emergencyDragonflyCallback(dfMgr, tm)
	}

	sidecars := buildSidecarClients(fg)
	archiver := r.newPITRArchiverPoller(ctx, fg, nn, sidecars, prev)
	sealer := r.newBinlogSealWorker(fg, tm, siteMySQL, sidecars)
	archiver.awaitingRollout = tm.SitesAwaitingRollout
	archiver.rolloutKnown = tm.specDriftComputed
	// A reclone waits, bounded, for its recipient's sidecar to archive the
	// binary log tail CLONE wipes; a reclone that goes ahead without that
	// is announced with an Event.
	tm.ArchiveTail = archiver
	tm.ArchiveTailNotArchivedCallback = func(site, reason string) {
		r.emitPITRArchiveTailNotArchived(tmCtx, nn, site, reason)
	}
	// A clone recipient that kept its server_uuid is announced with an
	// Event: the launcher that rotates it runs in the pod, out of the
	// operator's reach.
	tm.CloneServerUUIDNotRotatedCallback = func(site, serverUUID string) {
		r.emitCloneServerUUIDNotRotated(tmCtx, nn, site, serverUUID)
	}
	tm.ReassertDataLossCallback = func(site, runID, lostGtid string, lostCount int64) {
		r.emitPlannedSourceTransactionsLost(tmCtx, nn, site, runID, lostGtid, lostCount)
	}
	// The recipient's server_uuid before each clone is recorded on the
	// group, so a clone that finishes after this manager is still checked.
	tm.SetCloneIdentityStore(r.cloneIdentityStore(nn))
	// The server_uuids each site has run under are recorded on the group
	// too: a site that returns on a volume from before a reclone is
	// compared under the server_uuid it had afterwards.
	tm.SetSiteIdentityStore(r.siteIdentityStore(nn))
	// Loaded before the first poll: a manager that starts into an outage
	// chooses a promotion target without waiting on the API server, and
	// must know the sites' earlier server_uuids by then. A failure is not
	// fatal (it was logged); Poll retries in the background.
	_ = tm.LoadSiteIdentities(ctx)

	done := make(chan struct{})
	archiverDone := make(chan struct{})
	r.registerManagerWith(nn, plannedView, &managedTopology{
		tm:           tm,
		cancel:       cancel,
		done:         done,
		cfg:          cfg,
		uid:          fg.UID,
		viewSlot:     viewSlot,
		viewSlotGen:  viewSlotGen,
		archiver:     archiver,
		archiverDone: archiverDone,
		dragonfly:    dfMgr,

		ownLossAnnounced:  ownLossAnnounced,
		eventAnnouncedSeq: eventAnnouncedSeq,
	})

	go func() {
		defer close(done)
		r.logger.Info("starting topology manager", "fg", nn)
		tm.Run(tmCtx)
		r.logger.Info("topology manager stopped", "fg", nn)
	}()
	go closeSiteConnectionsAfterWork(done, tm, siteMySQL)

	go func() {
		defer close(archiverDone)
		var workers sync.WaitGroup
		workers.Go(func() { sealer.run(tmCtx) })
		archiver.Run(tmCtx)
		workers.Wait()
	}()

	if dfMgr != nil {
		go func() {
			r.logger.Info("starting dragonfly manager", "fg", nn)
			dfMgr.Run(tmCtx)
			r.logger.Info("dragonfly manager stopped", "fg", nn)
		}()
	}

	return nil
}

// newDragonflyManager builds a group's Dragonfly manager: it shares the
// group's stable gate, reads the group through the runner's uncached
// reader, and has two independent pause sources. The planned owner is the
// group's claim slot (a running planned failover or a hold), read live, so
// no sync or upgrade step can revoke it; the upgrade pause comes from the
// snapshot upgrade's own status and starts set while one is in flight.
func (r *TopologyManagerRunner) newDragonflyManager(fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, pollInterval time.Duration) *DragonflyManager {
	dfMgr := NewDragonflyManager(r.client, r.recorder, r.logger.With("fg", nn.String(), "subsystem", "dragonfly"), nn, pollInterval)
	dfMgr.SetGate(r.DragonflyGate(nn))
	if r.apiReader != nil {
		dfMgr.SetAuthorityReader(r.apiReader)
	}
	dfMgr.SetPlannedOwner(func() bool { return r.PlannedClaimHeld(nn) })
	dfMgr.SetUpgradePaused(dragonflyUpgradeInFlight(dragonflyUpgradeStatus(fg)))
	return dfMgr
}

// newPITRArchiverPoller builds the group's archiver poller, seeded by
// seedPITRArchiveTracker (prev is the stopped manager it replaces, or
// nil), and wired to write PITR status after every completed poll round
// while it is this group's current poller. clients is aligned with
// fg.Spec.Sites.
func (r *TopologyManagerRunner) newPITRArchiverPoller(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, clients []*internalmysql.SidecarClient, prev *managedTopology) *archiverPoller {
	siteNames := make([]string, len(fg.Spec.Sites))
	for i, s := range fg.Spec.Sites {
		siteNames[i] = s.Name
	}
	tracker, lastGood, readErr := r.seedPITRArchiveTracker(ctx, fg, nn, siteNames, prev)
	tracker.scanInterval = pitrArchiveScanInterval(fg)
	p := newArchiverPoller(fg.Namespace, fg.Name, siteNames, clients, tracker, r.logger.With("fg", nn.String()))
	if readErr != nil {
		r.notePITRArchiveReadFailed(nn, p, readErr)
	}
	p.uid = fg.UID
	p.setRenderView(r.pitrRenderView(ctx, fg))
	p.refreshRenderView = func(ctx context.Context) (pitrArchiveRenderView, bool) {
		if r.client == nil {
			return pitrArchiveRenderView{}, false
		}
		var cur v1beta1.MysqlFailoverGroup
		if err := r.client.Get(ctx, nn, &cur); err != nil || (p.uid != "" && cur.UID != p.uid) {
			// Keep the last view; the status writer refreshes it too.
			return pitrArchiveRenderView{}, false
		}
		view := r.pitrRenderView(ctx, &cur)
		return view, view.listed
	}
	for site, st := range lastGood {
		p.lastGood[site] = st
	}
	p.onRound = func(ctx context.Context) {
		r.mu.RLock()
		current := r.managers[nn]
		r.mu.RUnlock()
		if current == nil || current.archiver != p {
			return
		}
		_ = r.updatePITRArchiveStatus(ctx, nn)
	}
	return p
}

// emergencyDragonflyCallback returns the TopologyManager callback that asks
// the Dragonfly manager to follow a MySQL emergency failover. It only
// queues the request (DragonflyManager.Enqueue, which never blocks), so the
// MySQL poll never waits for the cache.
//
// The request carries the number of the failover record the manager has
// just recorded for target, so the Dragonfly manager orders it against
// later decisions by number (supersededPromotionRequest).
func emergencyDragonflyCallback(dfMgr *DragonflyManager, tm *TopologyManager) func(context.Context, string, string) {
	return func(_ context.Context, target, oldPrimary string) {
		var seq int64
		if tm != nil {
			seq = tm.failoverSequenceFor(target)
		}
		dfMgr.EnqueueFor(target, oldPrimary, seq)
	}
}

// restoreFailoverState wires the out-of-band anti-flap store and restores
// failover history into a fresh TopologyManager, so recovery logic and the
// anti-flap cooldown work across operator restarts — without this,
// the topology.go cooldown branch becomes a no-op until the next failover
// stamps a fresh value, so a fast restart-then-peer-failure could ping-pong
// promotions that the original process would have blocked.
//
// Two durable copies exist and either can be the fresher one: status is
// ahead when the annotation write was rejected, the annotations are ahead
// when the status write was. Rehydrating from whichever is newer is what
// makes the cooldown survive an outage on one path — restoring only from
// status is exactly the CooldownViolated(restart) window the simulator
// reproduces.
func (r *TopologyManagerRunner) restoreFailoverState(tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName) {
	ctx, cancel := context.WithTimeout(context.Background(), failoverStateWriteTimeout)
	defer cancel()
	if err := r.restoreFailoverStateFrom(ctx, tm, fg, nn); err != nil {
		r.logger.Error("failover record not restored", "fg", nn.String(), "error", err)
	}
}

// restoreFailoverStateFrom is restoreFailoverState with the start's
// context. A watermark the out-of-band record names by reference is read
// from its ConfigMap first: a read the API server failed is an error (the
// start is retried, since restoring without the watermark would judge
// candidates by an older one), and a ConfigMap that is missing or does not
// match holds automatic promotion (restoreFailoverRecordFrom) and is
// announced with a PromotionWatermarkUnavailable Warning.
func (r *TopologyManagerRunner) restoreFailoverStateFrom(ctx context.Context, tm *TopologyManager, fg *v1beta1.MysqlFailoverGroup,
	nn types.NamespacedName) error {
	tm.deploymentLeases = r.deploymentLeases
	// Wire the store before anything can promote. The annotations it writes
	// are the second durable copy of the record below, on an API path that
	// fails independently of the status subresource.
	reader := r.apiReader
	if reader == nil {
		reader = r.client
	}
	// Bound to the incarnation the manager is started for: a manager that
	// outlives its group never writes its record to a group created again
	// under the name.
	tm.SetFailoverStateRecorder(NewAnnotationFailoverStateRecorderFor(r.client, reader, nn, fg.UID, tm.clock))
	if direct := r.apiReader; direct != nil {
		tm.listGrantPods = func(ctx context.Context) (types.UID, []ListedPod, error) {
			var group v1beta1.MysqlFailoverGroup
			if err := direct.Get(ctx, nn, &group); err != nil {
				return "", nil, err
			}
			pods, err := groupPods(ctx, direct, &group)
			if err != nil {
				return "", nil, err
			}
			list := make([]ListedPod, 0, len(pods))
			for i := range pods {
				p := &pods[i]
				list = append(list, ListedPod{Site: p.Labels[v1beta1.SiteLabel], Name: p.Name})
			}
			return group.UID, list, nil
		}
	}
	tm.SetFailoverSequencer(r.failoverSequencerFor(nn, fg.UID))
	view, watermarkErr := fg, error(nil)
	if r.client != nil {
		store := newFailoverWatermarkStore(r.client, reader)
		readCtx, cancel := context.WithTimeout(ctx, failoverStateWriteTimeout)
		view, watermarkErr = store.Resolve(readCtx, fg)
		cancel()
		if watermarkErr != nil && !errors.Is(watermarkErr, errFailoverWatermarkUnavailable) {
			return fmt.Errorf("read the promotion watermark of %s: %w", nn, watermarkErr)
		}
		uid := fg.UID
		tm.resolvePromotionWatermark = func(ctx context.Context, event FailoverRecord) (string, bool, error) {
			return resolvePromotionWatermark(ctx, reader, store, nn, uid, event, tm.clock.Now())
		}
	}
	tm.restoreFailoverRecordFrom(view, nn, r.logger, watermarkErr)
	if why := tm.PromotionWatermarkUnavailable(); why != "" && r.recorder != nil {
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPromotionWatermarkUnavailable,
			"The promotion watermark of the last failover (to %s) cannot be read: %s. No site is promoted automatically until it can be, "+
				"or until a planned failover records a new one", tm.promotionWatermarkEvent.LastFailoverTarget, why)
	}
	// The emergency promotion attempt markers (emergency_attempt.go): wired
	// before anything can promote, and every marker a predecessor left read
	// uncached, so the first poll resolves it and, until then, its
	// candidate is a possible writer. A store that cannot be read leaves
	// the markers unknown: the manager runs (it answers its sidecars) but
	// holds every decision an unresolved attempt holds, automatic
	// failover included, and every poll reads the stores again (not
	// knowing a marker could let the re-assert lift the old primary beside
	// a candidate that took writes).
	if r.client != nil {
		tm.SetAttemptStore(NewAPIAttemptStore(r.client, reader, nn, fg.UID), attemptLeaderIdentity())
		tm.SetAttemptEvents(r.recorder, fg)
		if r.leadershipHeldSince != nil {
			tm.SetLeadershipHeldSince(r.leadershipHeldSince)
		}
		readCtx, cancel := context.WithTimeout(ctx, failoverStateWriteTimeout)
		// An error is recorded on the manager (attemptsUnknown), logged
		// and raised as an Event there.
		_ = tm.RestoreAttempts(readCtx)
		cancel()
	}
	return nil
}

// SetLeadershipCheck wires the leader lease's last holder write
// (leaderlease.Lock.HeldSince) into every manager started after it: an
// emergency promotion sends its clears only while they end before the
// lease's renew deadline. Call once at startup, before the manager starts
// groups.
func (r *TopologyManagerRunner) SetLeadershipCheck(heldSince func() time.Time) {
	r.leadershipHeldSince = heldSince
}

// resolvePromotionWatermark reads the group uncached and returns the
// watermark of event from its durable copies: the watermark and ok=true
// when the group still records event (an empty watermark when no copy
// carries or names one any more, which is how an administrator gives a
// lost watermark up: the status copy's then stands in, as for a record
// that never had one); an error while the reference event's record names
// cannot be honoured.
//
// ok=false with a nil error says the manager's record is not the group's
// any more: the object of that name is another incarnation (uid), or it
// records another event. That answers nothing about a watermark: the
// caller keeps its hold and has the manager started again from the group
// (retryPromotionWatermark), which installs the authority and the
// watermark, or the hold, of the record the group holds now.
func resolvePromotionWatermark(ctx context.Context, reader client.Reader, store *failoverWatermarkStore, nn types.NamespacedName,
	uid types.UID, event FailoverRecord, now time.Time) (string, bool, error) {
	var cur v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &cur); err != nil {
		return "", false, err
	}
	if uid != "" && cur.UID != uid {
		return "", false, nil
	}
	view, resolveErr := store.Resolve(ctx, &cur)
	statusRecord, oobRecord, _ := safeFailoverRecordCopies(view, now)
	rec := NewerFailoverRecord(statusRecord, oobRecord)
	if !rec.sameEvent(event) {
		return "", false, nil
	}
	if rec.PromotionGtidExecuted != "" {
		return rec.PromotionGtidExecuted, true, nil
	}
	if resolveErr != nil {
		return "", true, resolveErr
	}
	return cur.Status.PromotionGtidExecuted(), true, nil
}

// failoverRestoreSource is the object the failover record is restored
// from: the start's uncached read when it has one of the same CR
// incarnation, else cached status without any writer record. The cache
// can be a write behind at a leader change. The restored record and
// the sequence floor must include a record already committed, or the
// first promotion is numbered at or below it.
func failoverRestoreSource(fg, view *v1beta1.MysqlFailoverGroup) *v1beta1.MysqlFailoverGroup {
	if view != nil && view != fg && view.UID == fg.UID {
		return view
	}
	// A retry can have removed a receipt since the informer observed it.
	// The local predecessor hands over its own writer set under the lock.
	if fg.Annotations[v1beta1.LastWriterAnnotation] != "" {
		fg = fg.DeepCopy()
		delete(fg.Annotations, v1beta1.LastWriterAnnotation)
	}
	return fg
}

// restoreFailoverRecordFrom is the manager-side part of restoreFailoverState:
// the observed authority, the watermark and the newer failover record of
// fg's two durable copies. The simulator calls it through
// RestoreFailoverStateForSim.
//
// watermarkErr is why the watermark the out-of-band record names by
// reference could not be placed in fg (failoverWatermarkStore.Resolve), nil
// when fg carries it or names none. When the restored record is that event
// and no copy carries its watermark, the watermark is unknown rather than
// absent: the manager keeps none and holds automatic promotion
// (promotionWatermarkUnavailable) instead of judging candidates by an
// older event's.
func (tm *TopologyManager) restoreFailoverRecordFrom(fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, logger *slog.Logger, watermarkErr error) {
	tm.topologyGeneration = fg.Status.TopologyGeneration
	if fg.Status.ActiveSite != "" {
		tm.topologyGeneration = max(1, tm.topologyGeneration)
	}
	tm.deploymentActiveSite = fg.Status.ActiveSite
	// Observed, not named: this process did not make that site primary.
	tm.lastActiveSite = fg.Status.ActiveSite
	tm.restoreFenceGateStatus(fg.Status.FenceGate)
	// The promotion GTID gates which candidates are safe to promote and how
	// a returning old primary is judged, so it must survive a restart. It
	// is taken from the newer record below; this is the status copy.
	tm.promotionGtidExecuted = fg.Status.PromotionGtidExecuted()
	tm.groupHasData = strings.TrimSpace(fg.Status.PromotionGtidExecuted()) != ""
	for _, site := range fg.Status.Sites {
		if strings.TrimSpace(site.GtidExecuted) != "" {
			tm.groupHasData = true
		}
	}
	if tm.deploymentLeases != nil {
		tm.deploymentTopologyPending()
	}

	now := tm.clock.Now()
	statusRecord, oobRecord, err := safeFailoverRecordCopies(fg, now)
	failoverRecord := NewerFailoverRecord(statusRecord, oobRecord)
	fromAnnotations := compareFailoverRecords(oobRecord, statusRecord) > 0
	if err != nil {
		var readErr *FailoverRecordReadError
		if errors.As(err, &readErr) {
			if readErr.Annotations != nil {
				// Corrupt or unsafe annotation: fall back to the other valid
				// copy rather than silently resetting or poisoning the cooldown.
				logger.Error("out-of-band anti-flap annotation unreadable; falling back to CR status",
					"fg", nn.String(), "error", readErr.Annotations)
			}
			if readErr.Status != nil {
				logger.Error("CR status anti-flap state unreadable; ignoring unsafe copy",
					"fg", nn.String(), "error", readErr.Status)
			}
		} else {
			logger.Error("durable anti-flap state unreadable; ignoring unsafe copy",
				"fg", nn.String(), "error", err)
		}
	}

	// The two restores below are logged under distinct msg strings rather
	// than one msg with a source field: `restored lastFailoverTarget from CR
	// status` is a documented stable event (site/content/docs/8.observability/7.log-schema.md), and
	// the out-of-band case is worth alerting on in its own right — it means
	// this group's status writes were failing when it last promoted. The
	// numbers say why a copy won: the annotation's can be stamped earlier
	// than status and still be the newer record.
	if failoverRecord.LastFailoverTarget != "" {
		tm.SetLastFailoverTarget(failoverRecord.LastFailoverTarget)
		if fromAnnotations {
			logger.Warn("restored lastFailoverTarget from out-of-band annotations",
				"fg", nn.String(), "target", failoverRecord.LastFailoverTarget,
				"statusTarget", statusRecord.LastFailoverTarget,
				"sequence", failoverRecord.Sequence, "statusSequence", statusRecord.Sequence)
		} else {
			logger.Info("restored lastFailoverTarget from CR status", "fg", nn.String(), "target", failoverRecord.LastFailoverTarget,
				"sequence", failoverRecord.Sequence)
		}
	}
	// The sequencer restores from everything the group holds, copies the
	// restore ignores included: the next promotion must number above every
	// number that is still stored.
	tm.SetLastFailoverSequence(failoverRecord.Sequence, FailoverSequenceFloor(fg))
	// What the durable copies hold, the watermark included: an emergency
	// promotion attempt's marker is removed only once they hold its
	// watermark (recordLacksAttemptWatermark). A watermark the status copy
	// of an older event stands in for below is not the event's.
	tm.noteRestoredFailoverRecord(failoverRecord)
	if !failoverRecord.LastFailover.IsZero() {
		tm.SetLastFailover(failoverRecord.LastFailover)
		if fromAnnotations {
			logger.Warn("restored lastFailover from out-of-band annotations",
				"fg", nn.String(), "lastFailover", failoverRecord.LastFailover,
				"statusLastFailover", statusRecord.LastFailover,
				"sequence", failoverRecord.Sequence, "statusSequence", statusRecord.Sequence)
		} else {
			logger.Info("restored lastFailover from CR status", "fg", nn.String(), "lastFailover", failoverRecord.LastFailover,
				"sequence", failoverRecord.Sequence)
		}
	}
	// The record is chosen by number, the cooldown by time
	// (failoverCooldownStart): a copy the restore did not take may be
	// stamped later by another process's clock, and the cooldown runs from
	// that later stamp until this process records a promotion.
	if start := failoverCooldownStart(fg, now); start.After(failoverRecord.LastFailover) {
		tm.cooldownAnchor = start
	}
	// The watermark goes with the newer record. An out-of-band record
	// without one (written before it carried the watermark, or one too
	// large for an annotation) falls back to the status copy.
	if fromAnnotations && failoverRecord.PromotionGtidExecuted != "" {
		tm.promotionGtidExecuted = failoverRecord.PromotionGtidExecuted
		tm.groupHasData = true
	}
	if watermarkErr != nil && !oobRecord.IsZero() && failoverRecord.sameEvent(oobRecord) && failoverRecord.PromotionGtidExecuted == "" {
		tm.promotionGtidExecuted = ""
		tm.groupHasData = true
		tm.promotionWatermarkUnavailable = watermarkErr.Error()
		tm.promotionWatermarkEvent = failoverRecord
		tm.promotionWatermarkLogged = now
		logger.Error("promotion watermark unavailable; automatic promotion is held",
			"fg", nn.String(), "target", failoverRecord.LastFailoverTarget, "lastFailover", failoverRecord.LastFailover,
			"reason", watermarkErr.Error(), "error", watermarkErr)
	}
	if fromAnnotations && !failoverRecord.sameEvent(statusRecord) {
		// A promotion survived in annotations but its generation did not reach
		// /status. Invalidate old leases even if authority returned to the same site.
		tm.topologyGeneration++
		tm.deploymentActiveSite = failoverRecord.LastFailoverTarget
	}
	tm.restoreLastWriter(fg.Annotations, fg.UID, fg.Status.FenceGate, failoverRecord)
	// Converge the annotation copy on the restored record (the status copy
	// follows with the first status write): a copy left behind, an older
	// operator's unnumbered record above all, is otherwise compared again
	// with every later record, and a pair ordered by time can disagree with
	// one ordered by number.
	if !failoverRecord.IsZero() && oobRecord != failoverRecord {
		cp := failoverRecord
		tm.desiredFailoverState = &cp
		tm.failoverStateDirty = true
	}
}

// stopAll cancels all running topology managers.
func (r *TopologyManagerRunner) stopAll() {
	r.mu.Lock()
	stopping := make([]*managedTopology, 0, len(r.managers))
	for nn, mt := range r.managers {
		r.logger.Info("stopping topology manager", "fg", nn)
		r.retireManagerLocked(nn, mt)
		stopping = append(stopping, mt)
	}
	r.startFailures = nil
	r.lastStartWarning = nil
	// Every retired manager not joined yet, also one an earlier restart
	// replaced (stopManagedTopology's wait is bounded, and it may have
	// left retiring with work still running).
	joining := make([]*managedTopology, 0, len(r.unjoined))
	for mt := range r.unjoined {
		joining = append(joining, mt)
	}
	r.mu.Unlock()
	// Close every group's Dragonfly admission and cancel every manager
	// before waiting for any of them, so no group's next step starts
	// while an earlier group is being waited for.
	for _, mt := range stopping {
		beginStopManagedTopology(mt)
	}
	for _, mt := range stopping {
		waitStoppedManagedTopology(mt, managerStopWait)
		clearManagedSiteGauges(mt.tm)
	}
	for _, mt := range joining {
		joinManagedTopology(mt)
	}
}

// joinManagedTopology blocks, without a bound, until none of mt's
// goroutines can act: its Run, archiver poller and Dragonfly manager have
// returned, and so has the work its polls started (TopologyManager.joinWork).
// mt must be retired and cancelled. Bounding the wait is the manager's
// graceful shutdown timeout, which keeps the leader Lease when it runs out.
func joinManagedTopology(mt *managedTopology) {
	if mt == nil {
		return
	}
	if mt.dragonfly != nil {
		mt.dragonfly.Join()
	}
	if mt.done != nil {
		<-mt.done
	}
	if mt.archiverDone != nil {
		<-mt.archiverDone
	}
	if mt.tm != nil && mt.done != nil {
		mt.tm.joinWork()
	}
}

// Status returns the StatusResponse for a named failover group.
func (r *TopologyManagerRunner) Status(nn types.NamespacedName) (StatusResponse, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	mt, ok := r.managers[nn]
	if !ok {
		return StatusResponse{}, false
	}
	return mt.tm.Status(), true
}

// SidecarActiveSite answers a sidecar's /active-site request for the group
// nn and records the report it carries (nil from a sidecar that predates
// protocol 2), as an accepted in-process report. It returns false when no
// manager runs the group.
func (r *TopologyManagerRunner) SidecarActiveSite(nn types.NamespacedName, report *sidecar.SidecarReport) (sidecar.ActiveSiteAnswer, bool) {
	req := AuxRequest{Accepted: report != nil}
	if report == nil {
		req.Reason = sidecar.RejectNoReport
	}
	return r.SidecarActiveSiteFrom(nn, report, req)
}

// SidecarActiveSiteFrom is SidecarActiveSite for a request as the operator's
// handler received and authenticated it (AuxRequest), whatever group
// incarnation the manager runs.
func (r *TopologyManagerRunner) SidecarActiveSiteFrom(nn types.NamespacedName, report *sidecar.SidecarReport, req AuxRequest) (sidecar.ActiveSiteAnswer, bool) {
	return r.sidecarActiveSite(nn, nil, report, req)
}

// SidecarActiveSiteFor is SidecarActiveSiteFrom for a request authenticated
// against group incarnation uid (ActiveSiteIncarnation): a manager that
// runs another incarnation now (the group was deleted and recreated under
// the same name while the request was authenticated) answers nothing, so a
// report validated for the old incarnation never reaches the new one's
// gate.
func (r *TopologyManagerRunner) SidecarActiveSiteFor(nn types.NamespacedName, uid types.UID, report *sidecar.SidecarReport, req AuxRequest) (sidecar.ActiveSiteAnswer, bool) {
	return r.sidecarActiveSite(nn, &uid, report, req)
}

func (r *TopologyManagerRunner) sidecarActiveSite(nn types.NamespacedName, uid *types.UID, report *sidecar.SidecarReport, req AuxRequest) (sidecar.ActiveSiteAnswer, bool) {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if ok && uid != nil && mt.uid != *uid {
		return sidecar.ActiveSiteAnswer{}, false
	}
	if r.beforeActiveSiteAnswer != nil {
		r.beforeActiveSiteAnswer()
	}
	// The manager is called after r.mu is released, so it may have been
	// stopped (replaced or retired) in between: a stopped manager answers
	// nothing (503), and the sidecar asks again.
	if !ok || mt.tm.Stopped() {
		return sidecar.ActiveSiteAnswer{}, false
	}
	return mt.tm.AnswerActiveSiteFrom(report, req)
}

// NoteLegacyEvidence hands the reconciler's legacy evidence for group nn to
// its running manager (TopologyManager.NoteLegacyEvidence): the gate uses
// it at once, whether or not the reconciler could record it in status.
// No-op when no manager runs the group.
func (r *TopologyManagerRunner) NoteLegacyEvidence(nn types.NamespacedName, ev LegacyEvidence) {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if ok && sameIncarnation(mt.uid, ev.GroupUID) {
		mt.tm.NoteLegacyEvidence(ev)
	}
}

// AnswersActiveSite reports whether a running manager would answer an
// /active-site request for group nn now. The handler asks before it
// authenticates the request, so a non-leader, or a group no manager runs,
// is answered 503 or 404 without a TokenReview. The answer itself checks
// again: a manager stopped in between answers nothing.
func (r *TopologyManagerRunner) AnswersActiveSite(nn types.NamespacedName) bool {
	_, ok := r.ActiveSiteIncarnation(nn)
	return ok
}

// ActiveSiteIncarnation is AnswersActiveSite with the UID of the group
// incarnation the answering manager runs ("" for a manager a test
// injected). The handler authenticates the request against it and answers
// through SidecarActiveSiteFor with it.
func (r *TopologyManagerRunner) ActiveSiteIncarnation(nn types.NamespacedName) (types.UID, bool) {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok || mt.tm.Stopped() {
		return "", false
	}
	return mt.uid, true
}

// ManagesGroup reports whether a manager is registered for group nn (a
// stopped one that is being replaced included).
func (r *TopologyManagerRunner) ManagesGroup(nn types.NamespacedName) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.managers[nn]
	return ok
}

// FenceGateView returns the fence gate's evidence for group nn's timing
// ceiling (TopologyManager.FenceGateView), and whether a manager runs the
// group. The reconciler lowers the sidecar timing ceiling only when every
// live pod of the group reported protocol 3 itself
// (sidecar_timing_ceiling.go).
func (r *TopologyManagerRunner) FenceGateView(nn types.NamespacedName) (FenceGateView, bool) {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok || mt.tm == nil || mt.tm.Stopped() {
		return FenceGateView{}, false
	}
	return mt.tm.FenceGateView(), true
}

// AllStatuses returns a map of all active topology manager statuses.
func (r *TopologyManagerRunner) AllStatuses() map[string]StatusResponse {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]StatusResponse, len(r.managers))
	for nn, mt := range r.managers {
		result[nn.String()] = mt.tm.Status()
	}
	return result
}

// Ready returns true if at least one topology manager is running and ready.
func (r *TopologyManagerRunner) Ready() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, mt := range r.managers {
		if mt.tm.Ready() {
			return true
		}
	}
	return false
}

// retireManagerLocked unregisters mt and keeps it admission-visible until
// its mutation workers have exited. The manager is retired first, so it
// starts no ordered update once it can no longer be found in managers;
// one already running is found in retiring, and rotation admission refuses
// while it is in flight. Caller holds r.mu.
func (r *TopologyManagerRunner) retireManagerLocked(nn types.NamespacedName, mt *managedTopology) {
	if mt == nil {
		return
	}
	if mt.tm != nil {
		mt.tm.retire()
		// A keyring rotation section ends its wait at once (client side:
		// the server keeps rotating) and owes the fence, so it never holds
		// the replacement's emergency promotion through RetiringBusy.
		mt.tm.abortFollowerKeyRotation(errRotationManagerRetired)
		mt.tm.abortRestoreWork()
	}
	if r.managers[nn] == mt {
		delete(r.managers, nn)
	}
	if r.unjoined == nil {
		r.unjoined = make(map[*managedTopology]struct{})
	}
	if _, ok := r.unjoined[mt]; !ok {
		r.unjoined[mt] = struct{}{}
		go func() {
			joinManagedTopology(mt)
			r.mu.Lock()
			delete(r.unjoined, mt)
			r.mu.Unlock()
		}()
	}
	if mt.tm == nil {
		return
	}
	if r.retiring == nil {
		r.retiring = make(map[types.NamespacedName][]*managedTopology)
	}
	r.retiring[nn] = append(r.retiring[nn], mt)
	r.stashRetiredFailoverLocked(nn, mt)
	if r.retiredTopologyState == nil {
		r.retiredTopologyState = make(map[types.NamespacedName]*managedTopology)
	}
	r.retiredTopologyState[nn] = mt
	// A clone-hold sweep that was releasing a site when the manager
	// retired may still be writing that site's keyring status; its guard
	// against admitting a clone into the site is this manager's only.
	// The replacement admits no clone until the sweep is joined (a retired
	// manager starts none, and the sweep's budget bounds it); the entry
	// stays in retiring until then, so a replacement registered meanwhile
	// is wired with the guard (RetiringCloneHoldSweep).
	go func() {
		mt.tm.waitCloneHoldSweeps()
		r.mu.Lock()
		defer r.mu.Unlock()
		if cur := r.managers[nn]; cur != nil && !r.retiringCloneHoldSweepLocked(nn) {
			cur.tm.setPredecessorCloneHoldSweep(false)
		}
	}()
	// A retired manager adds no update worker, so the first wait ends when
	// the last one exits, whether or not its Run has returned; that
	// releases the replacement's predecessor guard. The entry itself stays
	// until Run has returned too, so rotation admission still sees a
	// promotion the old Run may be finishing (mutationInFlight), and until
	// its clone-hold sweep is joined (see below).
	//
	// An ordered update that finished on the retired manager recorded its
	// handoff there only; the current manager receives that record after
	// the workers exit, and again once Run has returned (DST-1).
	go func() {
		mt.tm.waitUpdateWorkers()
		r.mu.Lock()
		r.stashRetiredFailoverLocked(nn, mt)
		if cur := r.managers[nn]; cur != nil {
			if sameIncarnation(cur.uid, mt.uid) {
				CarryRetiredFailoverRecord(cur.tm, mt.tm)
			}
			if !r.retiringUpdateInFlightLocked(nn) {
				cur.tm.setPredecessorUpdateInFlight(false)
			}
		}
		r.mu.Unlock()
		if mt.done != nil {
			<-mt.done
		}
		mt.tm.waitCloneHoldSweeps()
		r.mu.Lock()
		defer r.mu.Unlock()
		r.stashRetiredFailoverLocked(nn, mt)
		if cur := r.managers[nn]; cur != nil && sameIncarnation(cur.uid, mt.uid) {
			CarryRetiredFailoverRecord(cur.tm, mt.tm)
		}
		r.retiring[nn] = slices.DeleteFunc(r.retiring[nn], func(m *managedTopology) bool { return m == mt })
		if len(r.retiring[nn]) == 0 {
			delete(r.retiring, nn)
		}
	}()
}

// registerManager makes mt nn's running manager with nothing to hydrate
// (see registerManagerWith).
func (r *TopologyManagerRunner) registerManager(nn types.NamespacedName, mt *managedTopology) {
	r.registerManagerWith(nn, nil, mt)
}

// registerManagerWith makes mt nn's running manager. Call it before mt's
// Run starts. It registers under reservationMu with everything
// WireRegisteredManager applies already in place: the group's pending
// rotation reservations (a rotation admitted against the manager this one
// replaces must block promotion here before Run can claim an ordered
// update), the predecessor guards (a predecessor's ordered update can
// outlive its Run: until it exits, retireManagerLocked clears the flag, mt
// leaves the sites to it), and the group's planned-failover claim slot,
// shared with the predecessor and hydrated from view, an uncached read
// (nil: nothing to hydrate).
//
// A manager for a new incarnation of the CR (another UID under the same
// name) gets a fresh claim slot and no retired record or predecessor
// record: the old incarnation's hold or run, and its failover history,
// are not the new object's. The predecessors' mutation barriers still
// apply until their workers exit, as for any replacement. A view read
// before the slot released a claim hydrates nothing: the release (an
// acknowledgement, a terminal record) happened after the read.
func (r *TopologyManagerRunner) registerManagerWith(nn types.NamespacedName, view *v1beta1.MysqlFailoverGroup, mt *managedTopology) {
	r.reservationMu.Lock()
	defer r.reservationMu.Unlock()
	// Reservations another incarnation of the CR admitted end here: that
	// object is gone, and its rotation stamps with it.
	if set, ok := r.rotationReservations[nn]; ok && !sameIncarnation(set.uid, mt.uid) {
		delete(r.rotationReservations, nn)
	}
	pending := r.pendingKeyringRotationReservations(nn)
	r.mu.Lock()
	defer r.mu.Unlock()
	replacedIncarnation := r.incarnations[nn]
	r.adoptIncarnationLocked(nn, mt.uid)
	w := ManagerWiring{
		Slot:                   r.slotLocked(nn),
		PendingRotations:       pending,
		RetiringUpdateInFlight: r.retiringUpdateInFlightLocked(nn),
		RetiringCloneHoldSweep: r.retiringCloneHoldSweepLocked(nn),
	}
	if len(r.retiring[nn]) > 0 {
		w.RetiringBusy = func() bool { return r.retiringChangingSites(nn) }
	}
	for _, old := range r.retiring[nn] {
		if sameIncarnation(old.uid, mt.uid) {
			w.Predecessors = append(w.Predecessors, old.tm)
		}
	}
	if st, ok := r.retiredFailover[nn]; ok && sameIncarnation(st.uid, mt.uid) {
		rec := st.rec
		w.RetiredFailover = &rec
	}
	if view != nil {
		// A claim the slot released after the view was read (an
		// acknowledged hold, a run's terminal release) is not hydrated
		// back from it; anything else hydrates, failing closed.
		stale := func(runID string) bool {
			return mt.viewSlot == w.Slot && w.Slot.releasedSince(mt.viewSlotGen, runID)
		}
		if h := PlannedHoldFrom(view); h != nil && !stale(h.RunID) {
			w.HoldFrom = h
		}
		if PlannedRunNeedsClaim(view, mt.tm.clock.Now()) && !stale(view.Status.PlannedFailover.RunID) {
			w.HydrateFrom = view.Status.PlannedFailover
		}
	}
	WireRegisteredManager(mt.tm, w)
	// Requests computed for another incarnation of the CR are not this
	// manager's: the new object's encryption pass publishes its own.
	reqs, _ := r.followerKeyRequests[nn].forIncarnation(mt.uid)
	mt.tm.SetFollowerKeyRequests(reqs)
	if replacedIncarnation != "" && replacedIncarnation != mt.uid {
		// The incarnation this manager replaces is gone, and so is its
		// set. A set of any other UID stays: it may be a newer object's,
		// published while this manager was starting (its own manager then
		// replaces this one and takes it). The group's deletion drops
		// whatever is left.
		if sets := r.followerKeyRequests[nn]; sets != nil {
			delete(sets, replacedIncarnation)
			r.storeFollowerKeyRequestSetsLocked(nn, sets)
		}
	}
	r.managers[nn] = mt
	delete(r.retiredTopologyState, nn)
}

// stashRetiredFailoverLocked keeps the newer of nn's stashed record and
// mt's in-memory failover record by the failover record order
// (KeepNewerRetiredFailover), the one carry applies. A manager of an earlier incarnation of
// the CR stashes nothing, and its record replaces nothing. Caller holds
// r.mu.
func (r *TopologyManagerRunner) stashRetiredFailoverLocked(nn types.NamespacedName, mt *managedTopology) {
	if !sameIncarnation(mt.uid, r.incarnations[nn]) {
		return
	}
	rec, ok := mt.tm.retiredFailoverRecord()
	if !ok {
		return
	}
	if r.retiredFailover == nil {
		r.retiredFailover = make(map[types.NamespacedName]retiredFailoverRecord)
	}
	var stash *RetiredFailoverRecord
	if cur, ok := r.retiredFailover[nn]; ok && sameIncarnation(cur.uid, mt.uid) {
		stash = &cur.rec
	}
	KeepNewerRetiredFailover(&stash, rec)
	r.retiredFailover[nn] = retiredFailoverRecord{uid: mt.uid, rec: *stash}
}

// adoptIncarnationLocked records uid as nn's CR incarnation. When it
// replaces another, the group's claim slot is replaced by an empty one (the
// old slot stays with the old incarnation's retiring managers) and the
// retired record is dropped. Caller holds r.mu.
func (r *TopologyManagerRunner) adoptIncarnationLocked(nn types.NamespacedName, uid types.UID) {
	if uid == "" {
		return
	}
	if r.incarnations == nil {
		r.incarnations = make(map[types.NamespacedName]types.UID)
	}
	prev, known := r.incarnations[nn]
	r.incarnations[nn] = uid
	if !known || prev == uid {
		return
	}
	if r.plannedClaims != nil {
		if old, ok := r.plannedClaims[nn]; ok && old.Held() {
			r.logger.Warn("planned failover: the group was recreated; its claim slot starts empty",
				"fg", nn.String(), "previousUid", string(prev), "uid", string(uid))
		}
		delete(r.plannedClaims, nn)
	}
	delete(r.retiredFailover, nn)
	delete(r.failoverSequencers, nn)
}

// failoverSequencerFor is nn's failover sequencer for the CR incarnation
// uid, made on first use: every manager of the incarnation in this process
// shares it (FailoverSequencer). A new incarnation gets a new one.
func (r *TopologyManagerRunner) failoverSequencerFor(nn types.NamespacedName, uid types.UID) *FailoverSequencer {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failoverSequencers == nil {
		r.failoverSequencers = make(map[types.NamespacedName]failoverSequencerEntry)
	}
	if e, ok := r.failoverSequencers[nn]; ok && sameIncarnation(e.uid, uid) {
		return e.seq
	}
	e := failoverSequencerEntry{uid: uid, seq: NewFailoverSequencer()}
	r.failoverSequencers[nn] = e
	return e.seq
}

// retiringChangingSites reports whether a retiring manager of nn is still
// changing the sites (see TopologyManager.changingSites).
func (r *TopologyManagerRunner) retiringChangingSites(nn types.NamespacedName) bool {
	r.mu.RLock()
	retiring := append([]*managedTopology(nil), r.retiring[nn]...)
	r.mu.RUnlock()
	for _, mt := range retiring {
		if mt.tm.changingSites() {
			return true
		}
	}
	return false
}

// retiringCloneHoldSweepLocked reports whether a retiring manager of nn
// may still be inside a clone-hold sweep. Caller holds r.mu.
func (r *TopologyManagerRunner) retiringCloneHoldSweepLocked(nn types.NamespacedName) bool {
	for _, mt := range r.retiring[nn] {
		if mt.tm.cloneHoldSweepRunning() {
			return true
		}
	}
	return false
}

// retiringUpdateInFlightLocked reports whether a retiring manager of nn
// still has a claimed ordered update. Caller holds r.mu.
func (r *TopologyManagerRunner) retiringUpdateInFlightLocked(nn types.NamespacedName) bool {
	for _, mt := range r.retiring[nn] {
		if mt.tm.orderedUpdateClaimed() {
			return true
		}
	}
	return false
}

// SetManagerForTest injects a TopologyManager for testing. Not for production use.
// The manager is wired to the group's planned-failover claim slot, as
// registerManager wires every production manager.
func (r *TopologyManagerRunner) SetManagerForTest(nn types.NamespacedName, tm *TopologyManager) {
	r.SetManagerIncarnationForTest(nn, tm, "")
}

// SetManagerIncarnationForTest is SetManagerForTest for a manager of group
// incarnation uid. Not for production use.
func (r *TopologyManagerRunner) SetManagerIncarnationForTest(nn types.NamespacedName, tm *TopologyManager, uid types.UID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	WireRegisteredManager(tm, ManagerWiring{Slot: r.slotLocked(nn)})
	r.managers[nn] = &managedTopology{tm: tm, uid: uid}
}

// RemoveRecloneAnnotationForTest removes the group's reclone annotation
// the way a started reclone does. Not for production use.
func (r *TopologyManagerRunner) RemoveRecloneAnnotationForTest(ctx context.Context, nn types.NamespacedName, expectedSite string) error {
	return r.removeRecloneAnnotationForSite(ctx, nn, expectedSite)
}

// WriteStatusForTest writes snap to the CR status the way a running
// manager's status callback does. Not for production use.
func (r *TopologyManagerRunner) WriteStatusForTest(ctx context.Context, nn types.NamespacedName, snap TopologySnapshot) error {
	return r.updateCRStatus(ctx, nn, snap)
}

// StopManager stops and removes the topology manager for the given NamespacedName.
// This is called from the reconciler's finalizer handling when a CR is being deleted.
func (r *TopologyManagerRunner) StopManager(nn types.NamespacedName) {
	r.mu.Lock()
	mt, ok := r.managers[nn]
	if !ok {
		// No registered manager (the last one retired, its replacement
		// failed to start): the series its predecessors recorded go too.
		managers := r.deletedGroupManagersLocked(nn)
		r.mu.Unlock()
		r.logger.Info("no topology manager found to stop", "fg", nn)
		if len(managers) > 0 {
			r.clearDeletedGroupFollowerKeyMetrics(nn, managers)
		}
		// A manager retired earlier (a failed replacement, or a sync that
		// saw the group gone) may have left the group's fence gate series:
		// the group is being deleted, so they go now (Sol-11).
		metrics.DeleteFenceGateGroup(nn.Namespace + "/" + nn.Name)
		return
	}
	r.logger.Info("stopping topology manager via StopManager", "fg", nn)
	r.retireManagerLocked(nn, mt)
	managers := r.deletedGroupManagersLocked(nn)
	r.mu.Unlock()
	stopManagedTopology(mt)
	clearManagedSiteGauges(mt.tm)
	// The finalizer's path: the group is being deleted, and the runner's
	// sync will find no manager of it to clean up after.
	r.clearDeletedGroupFollowerKeyMetrics(nn, managers)
	// The group is gone: its fence gate counter goes too (V27).
	if mt.tm != nil {
		metrics.DeleteFenceGateGroup(mt.tm.metricsGroup())
	}
}

// clearManagedSiteGauges drops site-scoped gauge series for every site
// still tracked by tm. Safe to call with a nil manager.
func clearManagedSiteGauges(tm *TopologyManager) {
	if tm == nil {
		return
	}
	// Halted under restartCostMu, so a pre-flush observation from an
	// update worker that outlived Run either lands before the deletion
	// below or is dropped (preflushObserved).
	tm.restartCostMu.Lock()
	defer tm.restartCostMu.Unlock()
	tm.HaltSiteMetrics()
	for i := range tm.sites {
		metrics.DeleteSiteGauges(tm.cfg.Namespace, tm.cfg.Name, tm.sites[i].name)
	}
	metrics.SetRestoreReclonePending(tm.cfg.Namespace, tm.cfg.Name, "", nil)
	// The fence gate gauges: a replacement sets them again on its first
	// poll (V27). The legacy promotions counter stays until the group is
	// deleted (StopManager).
	metrics.DeleteFenceGateGauges(tm.metricsGroup())
}

// deletedGroupManagersLocked returns the managers of nn, a group being
// deleted, that may still record follower key outcomes: its retiring
// ones (a manager retired a moment ago among them), the last retired one
// the runner keeps for a replacement (retiredTopologyState), and any
// retired one whose work is not joined yet (unjoined), once each. Must
// hold r.mu.
func (r *TopologyManagerRunner) deletedGroupManagersLocked(nn types.NamespacedName) []*managedTopology {
	managers := slices.Clone(r.retiring[nn])
	if old := r.retiredTopologyState[nn]; old != nil && !slices.Contains(managers, old) {
		managers = append(managers, old)
	}
	// Retired managers whose work has not been joined yet: one dropped
	// from retiring (its Run returned) can still have a rotation section
	// recording its outcome.
	for mt := range r.unjoined {
		if mt.tm != nil && mt.tm.cfg.Namespace == nn.Namespace && mt.tm.cfg.Name == nn.Name && !slices.Contains(managers, mt) {
			managers = append(managers, mt)
		}
	}
	return managers
}

// clearDeletedGroupFollowerKeyMetrics deletes the follower key and fence
// audit series of nn, a deleted group, in the background, once none of
// managers (the deleted group's managers, deletedGroupManagersLocked) can
// record an outcome any more: its Run has returned (the poll records fence
// repairs and key creations) and its rotation sections have ended
// (retiring aborted them, client side, so they end within milliseconds).
// It never blocks its caller.
//
// The final check and the deletion hold r.mu, as registration does.
// Nothing is deleted when the name belongs to another object by then: a
// manager of the name is registered, or the incarnation the runner last
// adopted for the name, or a retiring manager of it, carries a UID none of
// managers had (the group was created again, and its manager may be
// between a restart and its replacement). The series are then that
// object's. The returned channel closes when it is done.
func (r *TopologyManagerRunner) clearDeletedGroupFollowerKeyMetrics(nn types.NamespacedName, managers []*managedTopology) <-chan struct{} {
	var deleted []types.UID
	for _, mt := range managers {
		if mt != nil {
			deleted = append(deleted, mt.uid)
		}
	}
	another := func(uid types.UID) bool {
		if len(deleted) == 0 {
			return false
		}
		for _, d := range deleted {
			if sameIncarnation(uid, d) {
				return false
			}
		}
		return true
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, mt := range managers {
			if mt == nil || mt.tm == nil {
				continue
			}
			if mt.done != nil {
				<-mt.done
			}
			mt.tm.followerMasterKey.sections.Wait()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.managers[nn] != nil {
			return
		}
		if uid, ok := r.incarnations[nn]; ok && another(uid) {
			return
		}
		for _, mt := range r.retiring[nn] {
			if another(mt.uid) {
				return
			}
		}
		metrics.DeleteFollowerKeyGroupMetrics(nn.Namespace, nn.Name)
		metrics.DeleteFailoverAttemptGroupMetrics(nn.Namespace, nn.Name)
	}()
	return done
}

// managerStopWait bounds how long stopManagedTopology waits for Run to
// exit. A hung MySQL call that ignores its probe context must not wedge
// the runner's sync / StopManager / stopAll path forever.
const managerStopWait = 30 * time.Second

// stopManagedTopology closes the Dragonfly manager's admission, cancels the
// manager and waits (bounded) for its goroutine to return so a subsequent
// series delete cannot be undone by an in-flight Poll, then joins the
// Dragonfly manager's Run goroutine within the same bound. A nil done
// channel (test-injected managers) is a no-op wait.
func stopManagedTopology(mt *managedTopology) {
	stopManagedTopologyWait(mt, managerStopWait)
}

func stopManagedTopologyWait(mt *managedTopology, wait time.Duration) {
	if mt == nil {
		return
	}
	beginStopManagedTopology(mt)
	waitStoppedManagedTopology(mt, wait)
}

// waitStoppedManagedTopology is stopManagedTopologyWait's wait, for a
// manager beginStopManagedTopology has stopped.
func waitStoppedManagedTopology(mt *managedTopology, wait time.Duration) {
	if mt.done != nil {
		timer := time.NewTimer(wait)
		select {
		case <-mt.done:
		case <-timer.C:
			if mt.tm != nil && mt.tm.logger != nil {
				mt.tm.logger.Warn("timed out waiting for topology manager to stop; dropping site gauges anyway")
			}
		}
		timer.Stop()
	}
	// Join the archiver poller too, so its last status write lands before
	// a replacement reads its history (seedPITRArchiveTracker). A poller
	// that does not stop in time is not handed over.
	if mt.archiverDone != nil {
		timer := time.NewTimer(wait)
		select {
		case <-mt.archiverDone:
		case <-timer.C:
		}
		timer.Stop()
	}
	// Join the Dragonfly manager's Run goroutine, which owns any promotion
	// in progress: one that has sent a role-changing command finishes
	// recording it (labels, status, source cleanup) before Run returns. If
	// the wait times out, that last unit of work still holds the group's
	// gate, so a replacement manager or a planned failover waits for it
	// rather than mutating alongside it.
	if mt.dragonfly != nil && !mt.dragonfly.Stop(wait) {
		mt.dragonfly.logger.Warn("timed out waiting for the Dragonfly manager to stop; its last step finishes under the group's Dragonfly gate",
			"fg", mt.dragonfly.fgKey.String())
	}
}

// closeSiteConnectionsAfterWork closes a manager's site connections once
// its Run (done) and every goroutine Run started have returned: an ordered
// update's rollback, a bootstrap or a clone-hold sweep may still be using
// them after Run (#367).
func closeSiteConnectionsAfterWork(done <-chan struct{}, tm *TopologyManager, checkers []internalmysql.Checker) {
	<-done
	tm.joinWork()
	for _, c := range checkers {
		c.Close()
	}
}

// beginStopManagedTopology closes the Dragonfly manager's admission (from
// here on the old manager starts no new request, Tick or promotion step),
// marks the deployment topology pending, halts the site metrics and
// cancels the manager. It does not wait; calling it again is harmless.
func beginStopManagedTopology(mt *managedTopology) {
	if mt == nil {
		return
	}
	if mt.dragonfly != nil {
		mt.dragonfly.BeginStop()
	}
	if mt.tm != nil {
		mt.tm.deploymentTopologyPending()
		mt.tm.HaltSiteMetrics()
	}
	if mt.cancel != nil {
		mt.cancel()
	}
}

// updateCRStatus writes topology state to the CR status subresource. It
// returns nil when the desired status is persisted (or is a confirmed no-op,
// or the CR is gone) and a non-nil error when the write could not be
// confirmed — for example an RBAC-denied /status update. The caller uses the
// error to arm/disarm a per-poll retry so a transiently-denied write heals
// once permissions return.
func (r *TopologyManagerRunner) updateCRStatus(ctx context.Context, nn types.NamespacedName, snap TopologySnapshot) error {
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	return r.updateCRStatusFor(ctx, nn, snap, mt)
}

// updateCRStatusFor is updateCRStatus for a snapshot origin built: the
// manager whose own-loss changes the write announces and acknowledges. A
// write admitted before origin was retired still settles its own trail,
// so the replacement, which takes over what is not acknowledged, does not
// announce it again. nil announces with no memory of earlier writes.
//
// The bootstrap state the write reports is origin's live one, not the
// snapshot's: the bootstrap goroutine changes it, and writes it with its
// own short write (updateBootstrappingCondition), between polls. A write
// whose inputs move while it is computed or retried (that state, or the
// restore-reclone queue the conditions and the topology problems were
// computed from) is computed again from the start, so a full status
// write never stores an older bootstrap failure, phase or attribution
// over a newer one, nor a digest that binds an attribution to a queue it
// was not computed from.
func (r *TopologyManagerRunner) updateCRStatusFor(ctx context.Context, nn types.NamespacedName, snap TopologySnapshot, origin *managedTopology) error {
	for attempt := 1; ; attempt++ {
		if origin != nil && origin.tm != nil {
			snap.SetBootstrapView(origin.tm.BootstrapView())
		}
		err := r.writeCRStatus(ctx, nn, snap, origin)
		if !errors.Is(err, errStatusInputsMoved) {
			return err
		}
		if attempt >= maxStatusRecomputes {
			r.logger.Warn("status write not made: its inputs kept changing while it was computed; the next poll writes it",
				"fg", nn, "attempts", attempt)
			if origin != nil && origin.tm != nil {
				origin.tm.RequestStatusRefresh()
			}
			return err
		}
	}
}

// maxStatusRecomputes bounds how often updateCRStatusFor computes one
// write again because its inputs moved.
const maxStatusRecomputes = 4

// errStatusInputsMoved: an input of a full status write changed between
// the computation and the write.
var errStatusInputsMoved = errors.New("the status write's inputs changed while it was computed")

// writeCRStatus is one computation and write of updateCRStatusFor.
func (r *TopologyManagerRunner) writeCRStatus(ctx context.Context, nn types.NamespacedName, snap TopologySnapshot, origin *managedTopology) error {
	// Fetch the CR to get the latest resourceVersion and generation for the status update.
	var freshFG v1beta1.MysqlFailoverGroup
	if err := r.client.Get(ctx, nn, &freshFG); err != nil {
		if apierrors.IsNotFound(err) {
			r.logger.Warn("CR deleted, skipping status update", "fg", nn)
			return nil
		}
		r.logger.Error("get fg for status update", "fg", nn, "error", err)
		return err
	}

	// Save existing status before modification for comparison.
	existingStatus := freshFG.Status.DeepCopy()
	// Lagging uses the same threshold as Degraded=ReplicationLagging
	// below: the spec this status is written against.
	snap.MaxLagSeconds = freshFG.Spec.EffectiveMaxLagSeconds()
	if snapshotSupersededByAppliedGeneration(&freshFG.Status, snap) || !MergeTopologySnapshotStatus(&freshFG.Status, snap) {
		r.hydrateDeploymentGeneration(&freshFG)
		return nil
	}

	// Evaluate replication health.
	hasWritable := validSnapshotActiveSite(snap) != ""
	replicationHealthy := true
	for _, s := range snap.Sites {
		if s.Role == state.SiteRoleReadOnly || s.Name == snap.ActiveSite {
			continue
		}
		replicationHealthy = replicationHealthy && s.ReplicationHealthy &&
			s.SourceConvergenceState == sourceConvergenceConverged
	}

	// The topology conditions are stamped with the generation the manager
	// applied (snap.AppliedGeneration), not the fetched object's: a spec
	// edit the manager has not taken up yet must not read as observed.
	gen := snap.AppliedGeneration
	now := metav1.Now()
	reason := degradedReason(snap)
	readyStatus := conditionBool(hasWritable && replicationHealthy)
	readyReason := v1beta1.ReasonHealthy
	readyMessage := "At least one site is writable and replication is healthy"
	if !hasWritable {
		readyReason, readyMessage = v1beta1.ReasonNoWritablePrimary, "No site is writable"
	} else if !replicationHealthy {
		readyReason, readyMessage = v1beta1.ReasonReplicationUnhealthy, "Replication is not healthy"
		if q := freshFG.Status.RestoreReclones; q != nil && len(q.Pending) > 0 {
			readyMessage = fmt.Sprintf("Replication is not healthy; %s await their post-restore reclone with replication stopped",
				strings.Join(q.Pending, ", "))
		}
	}
	degradedStatus, degradedMessage := metav1.ConditionTrue, snap.Alert
	switch reason {
	case v1beta1.ReasonHealthy:
		degradedStatus, degradedMessage = metav1.ConditionFalse, "No cross-site alerts"
	case v1beta1.ReasonInitializing:
		// Neither is known yet. Unknown keeps Ready=False and Degraded=True
		// consumers from reading every operator start as an outage.
		readyStatus, readyReason, readyMessage = metav1.ConditionUnknown, v1beta1.ReasonInitializing, initializingMessage(snap)
		degradedStatus, degradedMessage = metav1.ConditionUnknown, readyMessage
	case v1beta1.ReasonPlannedWritePause:
		// No site is writable, and the operator knows why: it paused
		// writes itself and will end the pause itself. Ready is False (the
		// group takes no writes) with that reason; nothing is degraded.
		readyStatus, readyReason, readyMessage = metav1.ConditionFalse, v1beta1.ReasonPlannedWritePause, snap.WritePause
		degradedStatus, degradedMessage = metav1.ConditionFalse, snap.WritePause
	case v1beta1.ReasonBootstrapFailed:
		degradedMessage = bootstrapFailedMessage(snap, &freshFG)
	}
	// A group whose initFromBackup restore has not succeeded is not ready
	// for applications whatever its topology: the operator keeps them off
	// it (no DNS record, no Service endpoints). Ready says why and, after a
	// failed load, how to recover. Initializing keeps its Unknown.
	if reason != v1beta1.ReasonInitializing {
		if restoreReason, restoreMessage := initRestoreReadyCondition(&freshFG); restoreReason != "" {
			readyStatus, readyReason, readyMessage = metav1.ConditionFalse, restoreReason, restoreMessage
		}
	}
	setCondition(&freshFG.Status.Conditions, metav1.Condition{
		Type:               v1beta1.ConditionReady,
		Status:             readyStatus,
		ObservedGeneration: gen,
		LastTransitionTime: now,
		Reason:             readyReason,
		Message:            readyMessage,
	})
	setCondition(&freshFG.Status.Conditions, metav1.Condition{
		Type:               v1beta1.ConditionDegraded,
		Status:             degradedStatus,
		ObservedGeneration: gen,
		LastTransitionTime: now,
		Reason:             reason,
		Message:            degradedMessage,
	})

	// Add replication-specific degraded conditions.
	maxLagSeconds := freshFG.Spec.EffectiveMaxLagSeconds()

	for _, s := range snap.Sites {
		if s.Role == state.SiteRoleReadOnly {
			continue
		}
		if restoreReclonePending(&freshFG, s.Name) {
			// Awaiting its post-restore reclone with replication held
			// stopped by design; RestoreReclonePending below reports it.
			continue
		}
		// Evaluate source convergence before the nil-replication guard: a
		// failed probe leaves Replication nil while the convergence state is
		// Pending/ProbeFailed, and skipping here would suppress the Degraded
		// condition. Only read-only followers carry convergence state — the
		// writable primary is excluded, and so is a promoted site status
		// already names active before a poll has seen it writable.
		if reason == v1beta1.ReasonHealthy && s.State == state.StateReadOnly && s.Name != freshFG.Status.ActiveSite && s.SourceConvergenceState != sourceConvergenceConverged {
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
				ObservedGeneration: gen, LastTransitionTime: now,
				Reason:  v1beta1.ReasonReplicationSourceMismatch,
				Message: fmt.Sprintf("Replication source on %s is not the active primary", s.Name),
			})
		}
		repl := s.Replication
		if repl == nil {
			continue
		}
		siteName := s.Name
		if reason == v1beta1.ReasonBootstrapFailed {
			// The failed clone outranks the per-site replication
			// reasons: the site needs another clone, not a replication
			// fix, and the reason must hold until it gets one.
			continue
		}
		if !repl.IORunning || !repl.SQLRunning {
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type:               v1beta1.ConditionDegraded,
				Status:             metav1.ConditionTrue,
				ObservedGeneration: gen,
				LastTransitionTime: now,
				Reason:             v1beta1.ReasonReplicationBroken,
				Message:            fmt.Sprintf("Replication IO/SQL thread not running on %s", siteName),
			})
		}
		degraded := apimeta.FindStatusCondition(freshFG.Status.Conditions, v1beta1.ConditionDegraded)
		if repl.SecondsBehindSource != nil && *repl.SecondsBehindSource > maxLagSeconds &&
			(degraded == nil || degraded.Status != metav1.ConditionTrue || degraded.Reason == v1beta1.ReasonReplicationLagging) {
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type:               v1beta1.ConditionDegraded,
				Status:             metav1.ConditionTrue,
				ObservedGeneration: gen,
				LastTransitionTime: now,
				Reason:             v1beta1.ReasonReplicationLagging,
				Message:            fmt.Sprintf("Replication lag on %s is %ds (threshold %ds)", siteName, *repl.SecondsBehindSource, maxLagSeconds),
			})
		}
		if repl.LastError != "" {
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type:               v1beta1.ConditionDegraded,
				Status:             metav1.ConditionTrue,
				ObservedGeneration: gen,
				LastTransitionTime: now,
				Reason:             v1beta1.ReasonReplicationError,
				Message:            fmt.Sprintf("Replication error on %s: %s", siteName, repl.LastError),
			})
		}
	}

	// Sites awaiting their post-restore reclone hold pre-restore data,
	// are never promoted automatically and do not replicate until they
	// are recloned, so the group runs without them as failover targets.
	// Any other problem reported above takes precedence. It also applies
	// during Initializing (turning Unknown into True): the queue is
	// persisted status, not a topology observation, so it is known before
	// the topology is classified, and True keeps the deployment API
	// refusing leases while peers are held.
	if q := freshFG.Status.RestoreReclones; q != nil && len(q.Pending) > 0 && noTopologyAlert(reason) {
		if degraded := apimeta.FindStatusCondition(freshFG.Status.Conditions, v1beta1.ConditionDegraded); degraded == nil || degraded.Status != metav1.ConditionTrue {
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
				ObservedGeneration: gen, LastTransitionTime: now,
				Reason: v1beta1.ReasonRestoreReclonePending,
				Message: fmt.Sprintf("%s await their post-restore reclone (status.restoreReclones phase %s); their replication is stopped until then",
					strings.Join(q.Pending, ", "), q.Phase),
			})
		}
	}

	// Something the operator refuses to act on (a workload selector it
	// cannot update, a payload it cannot read) outranks the per-site
	// reasons above; the divergence block below and the topology alerts
	// still win.
	r.setRefusalDegraded(&freshFG.Status.Conditions, nn, reason, gen, now)

	// A divergence block outranks the per-site replication reasons above,
	// which are last-writer-wins: a lagging or broken replica must not hide
	// that a site holds transactions the primary lacks. Topology alerts
	// (split brain, no primary, total loss) still win; Initializing is not
	// an alert and does not. Ready is untouched: the group serves, and Ready
	// gates application rollouts.
	if noTopologyAlert(reason) {
		if msg := divergenceDegradedMessage(snap); msg != "" {
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
				ObservedGeneration: gen, LastTransitionTime: now,
				Reason:  v1beta1.ReasonDivergentTransactions,
				Message: msg,
			})
		} else if msg := ownLossMessage(snap, freshFG.Name); msg != "" {
			// A site that lost transactions it issued is out of
			// replication and promotion until it is recloned: the group
			// has one failover candidate fewer.
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type: v1beta1.ConditionDegraded, Status: metav1.ConditionTrue,
				ObservedGeneration: gen, LastTransitionTime: now,
				Reason:  v1beta1.ReasonOwnTransactionsLost,
				Message: msg,
			})
		}
	}
	// A refusal the reasons above outrank still shows, with its remedy.
	r.appendRefusalDetail(&freshFG.Status.Conditions, nn)

	// A promotion of a divergent site is recorded once and kept until an
	// administrator removes the condition after reviewing the transactions.
	newDivergentPromotion := false
	if note := snap.DivergentPromotion; note != nil {
		msg := divergentPromotionMessage(*note)
		existing := apimeta.FindStatusCondition(freshFG.Status.Conditions, v1beta1.ConditionDivergentPromotion)
		if existing == nil || !strings.Contains(existing.Message, msg) {
			newDivergentPromotion = true
			// Earlier promotions an administrator has not reviewed (and
			// removed) stay in the record; the newest is last.
			combined := msg
			if existing != nil && existing.Status == metav1.ConditionTrue && existing.Message != "" {
				combined = appendDivergentPromotion(existing.Message, msg)
			}
			setCondition(&freshFG.Status.Conditions, metav1.Condition{
				Type: v1beta1.ConditionDivergentPromotion, Status: metav1.ConditionTrue,
				ObservedGeneration: gen, LastTransitionTime: now,
				Reason:  v1beta1.ReasonDivergentSitePromoted,
				Message: combined,
			})
		}
	}

	// Bootstrapping condition reflects fresh-deploy bootstrap progress.
	setBootstrappingCondition(&freshFG.Status.Conditions, gen, now, BootstrapPhase(snap.BootstrapPhase), snap.BootstrapError, snap.BootstrapSource)

	// Update phase tracking (status.updatePhase itself is merged above).
	if snap.UpdatePhase != "" {
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionUpdating,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             string(snap.UpdatePhase),
			Message:            fmt.Sprintf("Ordered update in progress: %s", snap.UpdatePhase),
		})
	} else if snap.UpdateStalled != "" {
		// Still updating: the update resumes once the pod is Ready.
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionUpdating,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             v1beta1.ReasonOrderedUpdateStalled,
			Message:            orderedUpdateStalledMessage(snap.UpdateStalled),
		})
	} else {
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionUpdating,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             v1beta1.ReasonNotUpdating,
			Message:            "No update in progress",
		})
	}

	// RecoveryPending condition.
	if snap.RecoveryState == v1beta1.RecoveryStateInProgress {
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionRecoveryPending,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             v1beta1.ReasonRecoveryInProgress,
			Message:            fmt.Sprintf("Old primary %s is being reconfigured as a replica", snap.RecoverySite),
		})
	} else if snap.RecoveryState == v1beta1.RecoveryStateBlocked {
		msg := fmt.Sprintf("Old primary %s has %d divergent transactions — reclone it (kubectl bloodraven reclone %s %s, or annotate %s=%s) to recover",
			snap.RecoverySite, snap.DivergentTxnCount, freshFG.Name, snap.RecoverySite, v1beta1.RecloneAnnotation, recloneAnnotationValue(&freshFG, snap.RecoverySite))
		if snap.DivergenceDetectedBy == divergenceDetectedByAudit {
			msg = fmt.Sprintf("Replica %s has %d transactions the primary%s lacks — reclone it (kubectl bloodraven reclone %s %s) or make the primary contain them",
				snap.RecoverySite, snap.DivergentTxnCount, comparedToSuffix(snap.DivergenceComparedTo), freshFG.Name, snap.RecoverySite)
		}
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionRecoveryPending,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             v1beta1.ReasonDivergentTransactions,
			Message:            msg,
		})
	} else if snap.RecoveryState == v1beta1.RecoveryStateRecloneRequired {
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionRecoveryPending,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             v1beta1.ReasonOwnTransactionsLost,
			Message:            ownLossMessage(snap, freshFG.Name),
		})
	} else {
		setCondition(&freshFG.Status.Conditions, metav1.Condition{
			Type:               v1beta1.ConditionRecoveryPending,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: gen,
			LastTransitionTime: now,
			Reason:             v1beta1.ReasonNoRecoveryPending,
			Message:            "No old primary recovery pending",
		})
	}

	// Every cause behind the conditions above, attributed to its site
	// (#366), from the same snapshot and object; stamped below with the
	// digest that binds it to the written status. The standing clone
	// failure is persisted beside it so a restarted operator restores it.
	causes := topologyProblemCauses(snap, &freshFG, r.refusalReasons(nn))
	freshFG.Status.BootstrapFailure = snap.BootstrapFailure

	// Populate status.pitr and PITRArchiveReady from the archiver
	// poller's cache. The poller's own writer (updatePITRArchiveStatus)
	// also sets them after every poll round; both derive them from the
	// poller's current state rather than from a snapshot copy.
	r.applyPITRArchiveStatus(ctx, nn, &freshFG)

	// An installed CRD older than this operator refused the current enum
	// values a while ago: write the ones it accepts, so the comparison
	// below sees what is stored and the write is not refused again
	// (status_crd_compat.go).
	r.mu.RLock()
	statusMT := r.managers[nn]
	r.mu.RUnlock()
	if statusMT != nil && time.Now().UnixNano() < statusMT.crdDegraded.Load() {
		degradeStatusForOlderCRD(&freshFG.Status)
	}
	// A condition that ends this computation with the status it is stored
	// with has not made a transition, whatever happened in between: the
	// Degraded overlays above set it False and then True again.
	keepConditionTransitionTimes(existingStatus.Conditions, freshFG.Status.Conditions)

	// Skip no-op writes to avoid bumping resourceVersion unnecessarily.
	// Keyring promotion Events compare in-memory last-seen, so they must
	// still run here: after an operator restart the CR already carries
	// the overlay Alert and a DeepEqual skip would otherwise stay silent.
	compared := freshFG
	compared.Status.Conditions = slices.Clone(freshFG.Status.Conditions)
	applySafetyConditions(&compared, now, gen)
	keepConditionTransitionTimes(existingStatus.Conditions, compared.Status.Conditions)
	stampTopologyProblems(&compared, causes, gen)
	unchanged := equality.Semantic.DeepEqual(existingStatus, &compared.Status)
	if unchanged && len(snap.TopologyEvents) > 0 {
		// A transition that started and ended since the last write can leave
		// the status as it was. Its Events are submitted only once the API
		// server confirms that status is stored: the read above can come
		// from the informer cache, which answers while the API server does
		// not, and lags a write that committed. A cache that lags sends the
		// status through the write below.
		stored, err := r.storedStatusEquals(ctx, nn, &compared.Status)
		if apierrors.IsNotFound(err) {
			r.logger.Warn("CR deleted, skipping status update", "fg", nn)
			return nil
		}
		if err != nil {
			r.logger.Error("confirm stored status before topology events", "fg", nn, "error", err)
			return err
		}
		unchanged = stored
	}
	if unchanged {
		freshFG = compared
		r.logger.Debug("status unchanged, skipping update", "fg", nn)
		if origin != nil && origin.tm != nil {
			// The stored status holds the record: durable.
			origin.tm.noteDurableFailoverRecord(ctx, statusFailoverRecord(&freshFG.Status))
		}
		r.emitKeyringPromotionEvents(&freshFG, snap)
		r.announceTopologyEvents(origin, &freshFG, existingStatus, snap)
		if r.deploymentLeases != nil {
			r.deploymentLeases.confirmTopology(&freshFG, snap.DeploymentEpoch)
		}
		// Unchanged includes the DivergentPromotion condition already
		// carrying this note.
		r.ackDivergentPromotion(nn, snap)
		return nil
	}

	superseded := false
	var pitrArchivePrev *metav1.Condition
	// persistedActiveFrom is the active site on the object the successful
	// Update replaced, so the reissue warning fires exactly for the
	// transition this write persisted (not one another writer persisted).
	var persistedActiveFrom string
	// forgottenFenceFailures are the fence failures an administrator
	// removed from status since this manager persisted them; the write
	// leaves them out, and the manager forgets them once it lands.
	var forgottenFenceFailures, cappedFenceFailures []FenceFailureEntry
	// statusRecordStored: the write stored freshFG's failover record (the
	// status copy is durable): the manager's committed emergency attempts
	// it covers lose their markers (noteDurableFailoverRecord).
	statusRecordStored := false
	if err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := r.client.Get(ctx, nn, &fresh); err != nil {
			return err
		}

		if origin != nil && !sameIncarnation(origin.uid, fresh.UID) {
			superseded = true
			return nil
		}
		if origin != nil {
			if err := r.armPrimaryObservation(ctx, origin.tm, &fresh); err != nil {
				return err
			}
		}
		pitrArchivePrev = pitrArchiveCondition(&fresh.Status)
		persistedActiveFrom = fresh.Status.ActiveSite
		if fresh.Status.TopologyGeneration > snap.TopologyGeneration {
			superseded = true
			r.hydrateDeploymentGeneration(&fresh)
			return nil
		}
		// A newer write at the same topology generation may have landed
		// since the first read (see snapshotSupersededByAppliedGeneration).
		if snapshotSupersededByAppliedGeneration(&fresh.Status, snap) {
			superseded = true
			return nil
		}
		// The bootstrap state and the restore-reclone queue must still be
		// what the conditions and status.topologyProblems were computed
		// from: the bootstrap goroutine may have stored a newer failure or
		// phase (updateBootstrappingCondition), and the reconciler a newer
		// queue, since. Checked on every attempt, after the read whose
		// resourceVersion the write is conditioned on, so a change stored
		// after this check makes the write conflict and come back here.
		if origin != nil && origin.tm != nil && !origin.tm.BootstrapView().Equal(snap.BootstrapView()) {
			return errStatusInputsMoved
		}
		if !equality.Semantic.DeepEqual(fresh.Status.RestoreReclones, freshFG.Status.RestoreReclones) {
			return errStatusInputsMoved
		}
		// Apply status changes to the freshly-fetched object.
		//
		// freshFG.Status is a snapshot taken before this function started
		// computing, so assigning it wholesale would carry stale copies of
		// every field this writer does not own back over the top of
		// concurrent writes. The encryption state machine and the
		// DragonflyManager each merge-patch only their own subtree, so
		// those fields are re-read here rather than replayed from the
		// snapshot. Clobbering encryption is not cosmetic: losing an
		// Escrowed/Sealed advance re-renders the site unsealed and rolls
		// the pod, and losing a Failed hides a site whose key custody is
		// gone. Clobbering Dragonfly status drops capability probes and
		// lastPromotion* stamps written on the other goroutine. The
		// post-restore reclone queue is the reconciler's too: a stale copy
		// would undo its phase changes (a succeeded restore's queue
		// written back as Armed is discarded, a Draining one written over
		// a newer Armed one clones from the new restore's primary) and
		// revert an administrator's status patch. Likewise the restore's
		// offline_mode fence record: a copy without the prior value makes
		// the release leave offline_mode ON.
		encryption := fresh.Status.EncryptionAtRest
		// The PITR archive bindings are the group reconciler's (#203,
		// Δ13): a stale copy would undo a Bound transition or resurrect a
		// released entry.
		pitrBindings := fresh.Status.PITRArchiveBindings
		// status.storage is the group reconciler's too (#302): a stale
		// copy would report a finished expansion as still running, or
		// drop the observation of a replacement claim.
		siteStorage := fresh.Status.Storage
		reconcilerConds := make([]*metav1.Condition, len(reconcilerOwnedConditions))
		for i, t := range reconcilerOwnedConditions {
			reconcilerConds[i] = apimeta.FindStatusCondition(fresh.Status.Conditions, t)
		}
		dragonfly := fresh.Status.Dragonfly
		planned := fresh.Status.PlannedFailover
		plannedHold := fresh.Status.PlannedFailoverHold
		initialRestore := fresh.Status.Restore
		restore := fresh.Status.RestoreInPlace
		reclones := fresh.Status.RestoreReclones
		offlineFence := fresh.Status.RestoreOfflineFence
		damage := fresh.Status.RestoreDamage
		pitr := fresh.Status.PITR
		// status.rollout belongs to the rollout pacer and the write path's
		// start latch: freshFG's copy can be from before the latch.
		rollout := fresh.Status.Rollout
		// Only an administrator removes DivergentPromotion; unless this
		// write records a new note, keep whatever is live so a removal
		// that raced this write is not undone.
		var liveDivergentPromotion *metav1.Condition
		if !newDivergentPromotion {
			if c := apimeta.FindStatusCondition(fresh.Status.Conditions, v1beta1.ConditionDivergentPromotion); c != nil {
				cp := *c
				liveDivergentPromotion = &cp
			}
		}
		// The failover triple is re-merged over the live one (K058): a
		// newer record committed since freshFG was read (the planned
		// engine's terminal write, at the same topology generation) must
		// not be replaced by freshFG's pre-merged copy.
		live := fresh.Status
		fresh.Status = *freshFG.Status.DeepCopy()
		fresh.Status.ObservedGeneration = max(live.ObservedGeneration, fresh.Status.ObservedGeneration)
		fresh.Status.LastFailover = live.LastFailover
		mergeFailoverTriple(&fresh.Status, snap)
		if !newDivergentPromotion {
			if liveDivergentPromotion != nil {
				setCondition(&fresh.Status.Conditions, *liveDivergentPromotion)
			} else {
				removeCondition(&fresh.Status.Conditions, v1beta1.ConditionDivergentPromotion)
			}
		}
		fresh.Status.PlannedFailover = planned
		fresh.Status.PlannedFailoverHold = plannedHold
		fresh.Status.Restore = initialRestore
		fresh.Status.RestoreInPlace = restore
		fresh.Status.RestoreReclones = reclones
		fresh.Status.RestoreOfflineFence = offlineFence
		fresh.Status.RestoreDamage = damage
		fresh.Status.EncryptionAtRest = encryption
		fresh.Status.PITRArchiveBindings = pitrBindings
		fresh.Status.BinlogSeal = live.BinlogSeal
		fresh.Status.Storage = siteStorage
		fresh.Status.Dragonfly = dragonfly
		fresh.Status.Rollout = rollout
		// status.fenceGate: sidecarTiming is the reconciler's and is kept
		// live; lastPrimary and the fence failures are this write's, less
		// any failure an administrator removed since it was persisted.
		fresh.Status.FenceGate, forgottenFenceFailures, cappedFenceFailures = keepFenceGateStatus(fresh.Status.FenceGate, live.FenceGate, snap)
		for i, c := range reconcilerConds {
			if c != nil {
				setCondition(&fresh.Status.Conditions, *c)
			} else {
				removeCondition(&fresh.Status.Conditions, reconcilerOwnedConditions[i])
			}
		}
		// status.pitr and PITRArchiveReady are re-derived on the fetched
		// object: the poller's writer may have advanced them since
		// freshFG was read.
		fresh.Status.PITR = pitr
		if pitrArchivePrev != nil {
			setCondition(&fresh.Status.Conditions, *pitrArchivePrev)
		} else {
			removeCondition(&fresh.Status.Conditions, v1beta1.ConditionPITRArchiveReady)
		}
		applySafetyConditions(&fresh, now, gen)
		r.applyPITRArchiveStatus(ctx, nn, &fresh)
		keepConditionTransitionTimes(live.Conditions, fresh.Status.Conditions)
		stampTopologyProblems(&fresh, causes, gen)
		sentLost := statusLostGtid(&fresh.Status)
		if origin != nil && origin.tm != nil {
			// The write and the bookkeeping of the fence failures it left
			// out, as one step for the removal check (Sol-10).
			origin.tm.fenceStatusMu.Lock()
			defer origin.tm.fenceStatusMu.Unlock()
		}
		if err := r.client.Status().Update(ctx, &fresh); err != nil {
			// A CRD from before this operator's enum values refuses the
			// whole write (active site, failover record and conditions
			// included). Write the values it accepts instead.
			degraded := statusRefusedForUnsupportedValue(err) && degradeStatusForOlderCRD(&fresh.Status)
			if !degraded {
				return err
			}
			stampTopologyProblems(&fresh, causes, gen)
			if retryErr := r.client.Status().Update(ctx, &fresh); retryErr != nil {
				return retryErr
			}
			r.noteStatusDegradedForOlderCRD(nn, statusMT, err)
		} else if statusLostGtidPruned(sentLost, &fresh.Status) {
			// Accepted, but the lost set did not come back: the installed
			// CRD prunes it, and a status that carries it would be written
			// again on every poll.
			r.noteStatusDegradedForOlderCRD(nn, statusMT, errStatusLostGtidPruned)
		}
		if origin != nil && origin.tm != nil {
			origin.tm.forgetFenceFailures(forgottenFenceFailures)
			origin.tm.noteFenceGateStatus(fresh.Status.FenceGate, cappedFenceFailures...)
		}
		freshFG = fresh
		statusRecordStored = true
		return nil
	}); err != nil {
		if apierrors.IsNotFound(err) {
			r.logger.Warn("CR deleted during status update, skipping", "fg", nn)
			return nil
		}
		if errors.Is(err, errStatusInputsMoved) {
			return err
		}
		r.logger.Error("update fg status", "fg", nn, "error", err)
		return err
	}

	if statusRecordStored && origin != nil && origin.tm != nil {
		origin.tm.noteDurableFailoverRecord(ctx, statusFailoverRecord(&freshFG.Status))
	}
	// Emit Kubernetes Events only after the status update succeeds,
	// so events are not emitted for transitions that failed to persist.
	if superseded {
		return nil
	}
	r.ackDivergentPromotion(nn, snap)
	if newDivergentPromotion && r.recorder != nil {
		r.recorder.Eventf(&freshFG, corev1.EventTypeWarning, v1beta1.ReasonDivergentSitePromoted, "%s", divergentPromotionMessage(*snap.DivergentPromotion))
	}
	r.emitFailoverEvents(&freshFG, existingStatus, snap, origin)
	r.emitPITRArchiveReissueRisk(&freshFG, persistedActiveFrom)
	r.emitOrderedUpdateStallEvent(&freshFG, existingStatus)
	r.emitPITRArchiveEvents(&freshFG, pitrArchivePrev)
	r.emitKeyringPromotionEvents(&freshFG, snap)
	r.emitDegradedTransitionEvents(&freshFG, nn, snap)
	if r.deploymentLeases != nil {
		r.deploymentLeases.confirmTopology(&freshFG, snap.DeploymentEpoch)
	}
	return nil
}

// snapshotSupersededByAppliedGeneration reports whether st was already
// written from a newer snapshot at the same topology generation: one that
// published a later applied generation than snap's. The manager's applied
// generation only rises, so such a write came from a later callback that
// won the race to the API server. Its topology conditions are stamped with
// that generation; writing snap's over them would move them back while the
// root observedGeneration stays at its maximum, and the status refresh that
// produced the newer write has been consumed, so nothing would rewrite
// them. The comparison is against snap.AppliedGeneration, not a status
// already merged with st, whose observedGeneration never moves back.
func snapshotSupersededByAppliedGeneration(st *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot) bool {
	return st.TopologyGeneration == snap.TopologyGeneration && st.ObservedGeneration > snap.AppliedGeneration
}

// MergeTopologySnapshotStatus merges the topology manager's snapshot into
// st: observedGeneration (never backwards), the active site,
// topologyGeneration, the per-site observations and
// recovery fields, the failover record status.lastFailover {time, target,
// promotionGtidExecuted} and updatePhase. It returns false, leaving st
// untouched, when the snapshot is older than the stored topologyGeneration.
// Conditions and the subtrees other writers own are not touched.
func MergeTopologySnapshotStatus(st *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot) bool {
	if snap.TopologyGeneration < st.TopologyGeneration {
		return false
	}
	if snap.AppliedGeneration > st.ObservedGeneration {
		st.ObservedGeneration = snap.AppliedGeneration
	}

	st.ActiveSite = snap.ActiveSite
	if snap.TopologyGeneration > st.TopologyGeneration && snap.DeploymentActiveSite != "" {
		st.ActiveSite = snap.DeploymentActiveSite
	}
	st.TopologyGeneration = snap.TopologyGeneration
	// A manager that has not read a site yet (it started while the site
	// was down) keeps the server_uuid the site last reported, and what it
	// last answered.
	storedUUID := make(map[string]string, len(st.Sites))
	storedAnswer := make(map[string]v1beta1.SiteProbeAnswer, len(st.Sites))
	for _, s := range st.Sites {
		storedUUID[s.Name] = s.ServerUUID
		storedAnswer[s.Name] = s.LastProbeAnswer
	}
	// Ensure the Sites slice is allocated to match the number of sites.
	if len(st.Sites) != len(snap.Sites) {
		st.Sites = make([]v1beta1.SiteStatus, len(snap.Sites))
	}
	for i, s := range snap.Sites {
		st.Sites[i] = siteStatusFromSnapshot(s, snap.MaxLagSeconds)
		if st.Sites[i].ServerUUID == "" {
			st.Sites[i].ServerUUID = storedUUID[s.Name]
		}
		if st.Sites[i].LastProbeAnswer == "" {
			st.Sites[i].LastProbeAnswer = storedAnswer[s.Name]
		}
	}

	mergeFailoverTriple(st, snap)

	// Write per-site recovery fields. Every site carries its own recovery
	// state and divergence report — multiple sites can be in recovery at
	// once (e.g. two former primaries after consecutive failovers).
	for i, s := range snap.Sites {
		st.Sites[i].RecoveryState = s.RecoveryState
		st.Sites[i].DivergentGtid = s.DivergentGtid
		if s.RecoveryState != "" && s.DivergentTxnCount > 0 {
			c := s.DivergentTxnCount
			st.Sites[i].DivergentTransactionCount = &c
		} else {
			st.Sites[i].DivergentTransactionCount = nil
		}
		st.Sites[i].DivergenceDetectedBy = ""
		st.Sites[i].DivergenceComparedTo = ""
		if s.RecoveryState == v1beta1.RecoveryStateBlocked {
			st.Sites[i].DivergenceDetectedBy = s.DivergenceDetectedBy
			st.Sites[i].DivergenceComparedTo = s.DivergenceComparedTo
		}
		st.Sites[i].LostGtid = s.LostGtid
		st.Sites[i].LostTransactionCount = nil
		st.Sites[i].LostComparedTo = ""
		if s.LostGtid != "" {
			st.Sites[i].LostComparedTo = s.LostComparedTo
			if s.LostTxnCount > 0 {
				c := s.LostTxnCount
				st.Sites[i].LostTransactionCount = &c
			}
		}
	}

	st.UpdatePhase = snap.UpdatePhase
	stripActiveSiteSourceStatus(st)
	mergeFenceGateStatus(st, snap)
	return true
}

// mergeFailoverTriple moves the failover record status.lastFailover{time,
// target, promotionGtidExecuted, sequence} of st forward to snap's by the
// failover record merge (mergeFailoverRecord): a snapshot whose record is
// older than the stored one (by number when both are numbered, else by
// time at second precision) leaves the record alone, and an equal one may
// change only the target (a planned failover naming an unconfirmed
// target) and supply a number or watermark the stored record lacks for
// the same event. The status write's conflict retry applies it again over
// the live triple, so a newer record committed in between (the planned
// engine's) is not overwritten.
func mergeFailoverTriple(st *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot) {
	rec := FailoverRecord{LastFailover: snap.LastFailover, LastFailoverTarget: snap.LastFailoverTarget,
		PromotionGtidExecuted: snap.PromotionGtidExecuted}
	if validFailoverSequence(snap.LastFailoverSequence) {
		rec.Sequence = snap.LastFailoverSequence
	}
	stored := statusFailoverRecord(st)
	if !snap.LastFailover.IsZero() && failoverStampFutureDated(stored.LastFailover, snap.ObservedAt) {
		// A stored record implausibly ahead of the writer's clock is no
		// record (K023): restore ignores it, so it must not block this one.
		stored = FailoverRecord{}
	}
	setStatusFailoverRecord(st, stored, mergeFailoverRecord(stored, rec, tieTakesTarget))
}

// MergePlannedAuthority merges a manager's authority into st with
// MergeTopologySnapshotStatus's rule for status.activeSite and
// status.topologyGeneration: never from an older generation, and from a
// newer one the deployment's active site when it names one. It returns
// false, touching nothing, for an older generation.
func MergePlannedAuthority(st *v1beta1.MysqlFailoverGroupStatus, a PlannedAuthority) bool {
	if a.TopologyGeneration < st.TopologyGeneration {
		return false
	}
	st.ActiveSite = a.ActiveSite
	if a.TopologyGeneration > st.TopologyGeneration && a.DeploymentActiveSite != "" {
		st.ActiveSite = a.DeploymentActiveSite
	}
	st.TopologyGeneration = a.TopologyGeneration
	stripActiveSiteSourceStatus(st)
	return true
}

func validSnapshotActiveSite(snap TopologySnapshot) string {
	if snap.ActiveSite != "" {
		for _, site := range snap.Sites {
			if site.Name == snap.ActiveSite && site.State == state.StateWritable && site.Role != state.SiteRoleDROnly && site.Role != state.SiteRoleReadOnly {
				return snap.ActiveSite
			}
		}
		return ""
	}
	active := ""
	for _, site := range snap.Sites {
		if site.State != state.StateWritable {
			continue
		}
		if active != "" || site.Role == state.SiteRoleDROnly || site.Role == state.SiteRoleReadOnly {
			return ""
		}
		active = site.Name
	}
	return active
}

// populatePITRStatus fills freshFG.Status.PITR from the cached
// per-site archiver snapshots. Aggregates across sites by taking the
// oldest first-event time, newest last-event time, maximum file
// count/bytes, and latest upload timestamp — values the user cares
// about are coverage bounds, not per-site breakdowns.
//
// A site whose latest poll failed contributes its last successful
// snapshot, so coverage stays last-known rather than dropping that site.
// While a site has not answered at all in this process (after an
// operator restart, say), the persisted count, bytes and oldest time are
// kept, since aggregating the other sites alone would understate them,
// while the newest and last archived times still advance with the
// answering sites. The message names the sites
// either way. Clears the field when PITR is disabled in spec, so a
// disabled flip doesn't keep showing bounds from a previous
// configuration. Before the first poll round the field is left alone.
func (r *TopologyManagerRunner) populatePITRStatus(ctx context.Context, nn types.NamespacedName, fg *v1beta1.MysqlFailoverGroup) {
	r.populatePITRStatusFor(nn, fg, r.pitrRenderView(ctx, fg).rendered)
}

// populatePITRStatusFor is populatePITRStatus with the group's rendered PITR
// inputs already read.
func (r *TopologyManagerRunner) populatePITRStatusFor(nn types.NamespacedName, fg *v1beta1.MysqlFailoverGroup, rendered pitrRenderInputs) {
	if !pitrEnabled(fg) {
		fg.Status.PITR = nil
		return
	}

	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok || mt.archiver == nil {
		return
	}

	out := &v1beta1.PITRStatus{}
	// Iterate in site-name order so the derived Message (and any future
	// order-sensitive field) is reproducible across reconciles — map
	// iteration in Go is randomized, which would otherwise flap the
	// CR status on every poll when multiple sites report LastError.
	snaps, lastGood, pollErrors := mt.archiver.view()
	sites := mt.archiver.siteNames()

	var (
		haveAny   bool
		lastKnown []string
		missing   []string
		errorMsgs []string
	)
	for _, name := range sites {
		s := snaps[name]
		if s == nil {
			if perr, failed := pollErrors[name]; failed {
				errorMsgs = append(errorMsgs, fmt.Sprintf("%s: archiver status unavailable: %s", name, perr))
			}
			// The last good snapshot's lastError is not current, so
			// only its coverage is used.
			s = lastGood[name]
			if s == nil {
				missing = append(missing, name)
				continue
			}
			lastKnown = append(lastKnown, name)
		} else if s.LastError != "" {
			errorMsgs = append(errorMsgs, fmt.Sprintf("%s: %s", name, s.LastError))
		}
		haveAny = true
		// ArchivedFileCount and ArchivedBytes sum across sites: each
		// site maintains its own manifest for the binlogs produced
		// while it was primary, and those sets don't overlap. So
		// "files held in storage across all sites" is the sum.
		out.ArchivedFileCount += int32(s.ManifestFileCount)
		out.ArchivedBytes += s.ManifestBytes
		if !s.OldestArchivedTime.IsZero() &&
			(out.OldestArchivedTime == nil || s.OldestArchivedTime.Before(out.OldestArchivedTime.Time)) {
			t := metav1.NewTime(s.OldestArchivedTime)
			out.OldestArchivedTime = &t
		}
		if !s.NewestArchivedTime.IsZero() &&
			(out.NewestArchivedTime == nil || s.NewestArchivedTime.After(out.NewestArchivedTime.Time)) {
			t := metav1.NewTime(s.NewestArchivedTime)
			out.NewestArchivedTime = &t
		}
		if !s.LastUploadAt.IsZero() &&
			(out.LastArchivedTime == nil || s.LastUploadAt.After(out.LastArchivedTime.Time)) {
			t := metav1.NewTime(s.LastUploadAt)
			out.LastArchivedTime = &t
		}
	}
	if !haveAny && len(pollErrors) == 0 {
		// Nothing observed in this process yet.
		return
	}
	switch {
	case len(missing) > 0 && fg.Status.PITR != nil:
		// Counts, bytes and the oldest time cannot be split per site, so
		// they keep their recorded values. The newest and last archived
		// times are maxima: the answering sites can only move them
		// forward, and a stale value would read as a stopped archive.
		kept := fg.Status.PITR.DeepCopy()
		if out.NewestArchivedTime != nil && (kept.NewestArchivedTime == nil || out.NewestArchivedTime.After(kept.NewestArchivedTime.Time)) {
			kept.NewestArchivedTime = out.NewestArchivedTime
		}
		if out.LastArchivedTime != nil && (kept.LastArchivedTime == nil || out.LastArchivedTime.After(kept.LastArchivedTime.Time)) {
			kept.LastArchivedTime = out.LastArchivedTime
		}
		out = kept
		errorMsgs = append(errorMsgs, fmt.Sprintf("file count, bytes and oldest archived time keep their last recorded values until every site answers (no status yet from: %s)", strings.Join(missing, ", ")))
	default:
		if len(missing) > 0 {
			errorMsgs = append(errorMsgs, fmt.Sprintf("coverage fields exclude: %s (no status yet)", strings.Join(missing, ", ")))
		}
		if len(lastKnown) > 0 {
			errorMsgs = append(errorMsgs, fmt.Sprintf("coverage fields are last-known for: %s", strings.Join(lastKnown, ", ")))
		}
	}
	// Join all per-site errors so nothing is silently dropped. Empty
	// when every site is clean.
	out.Message = strings.Join(errorMsgs, "; ")
	var prevArchive *v1beta1.PITRArchiveObservation
	if fg.Status.PITR != nil {
		prevArchive = fg.Status.PITR.Archive
	}
	out.Archive = pitrArchiveObservation(rendered, sites, snaps, lastGood, prevArchive, time.Now())
	fg.Status.PITR = out
}

// emitFailoverEvents fires Kubernetes Events when significant failover,
// divergence, recovery, or own-loss transitions occur.
//
// Snapshots built by a TopologyManager carry a sequenced outbox
// (HasTopologyEventOutbox / TopologyEvents, topology_event_outbox.go); their
// Events come from the outbox in Seq order and are acknowledged on origin
// also without a recorder. Bare snapshots built directly by unit tests
// without an outbox fall back to comparing existingStatus against snap.
func (r *TopologyManagerRunner) emitFailoverEvents(fg *v1beta1.MysqlFailoverGroup, existingStatus *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot, origin *managedTopology) {
	if snap.HasTopologyEventOutbox || len(snap.TopologyEvents) > 0 {
		r.announceTopologyEvents(origin, fg, existingStatus, snap)
		return
	}
	if r.recorder == nil {
		return
	}

	// Legacy fallback for unit tests constructing bare TopologySnapshots
	// without a TopologyManager event outbox.
	if snap.LastFailoverTarget != "" && snap.LastFailoverTarget != existingStatus.LastFailoverTarget() {
		r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventFailoverExecuted,
			"Failover completed: %s promoted as new primary", snap.LastFailoverTarget)
	}

	oldState := make(map[string]v1beta1.SiteRecoveryState, len(existingStatus.Sites))
	oldDivergentCount := make(map[string]int64, len(existingStatus.Sites))
	oldDetectedBy := make(map[string]v1beta1.DivergenceDetector, len(existingStatus.Sites))
	oldSet := make(map[string]string, len(existingStatus.Sites))
	oldComparedTo := make(map[string]string, len(existingStatus.Sites))
	for _, s := range existingStatus.Sites {
		oldState[s.Name] = s.RecoveryState
		oldDetectedBy[s.Name] = s.DivergenceDetectedBy
		oldSet[s.Name], oldComparedTo[s.Name] = s.DivergentGtid, s.DivergenceComparedTo
		if s.DivergentTransactionCount != nil {
			oldDivergentCount[s.Name] = *s.DivergentTransactionCount
		}
	}
	recoveryActive := func(st v1beta1.SiteRecoveryState) bool {
		return st == v1beta1.RecoveryStateInProgress || st == v1beta1.RecoveryStateBlocked
	}
	r.emitTopologyOutboxEvents(fg, existingStatus, snap, origin)
	for _, s := range snap.Sites {
		countChanged := false
		if prev, ok := oldDivergentCount[s.Name]; ok && prev != s.DivergentTxnCount {
			countChanged = true
		}
		evidenceChanged := oldState[s.Name] == v1beta1.RecoveryStateBlocked &&
			((oldSet[s.Name] != "" && oldSet[s.Name] != s.DivergentGtid) ||
				(oldComparedTo[s.Name] != "" && s.DivergenceComparedTo != "" && oldComparedTo[s.Name] != s.DivergenceComparedTo))
		if s.RecoveryState == v1beta1.RecoveryStateBlocked &&
			(oldState[s.Name] != v1beta1.RecoveryStateBlocked || countChanged || evidenceChanged) {
			if s.DivergenceDetectedBy == divergenceDetectedByAudit {
				r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventDivergentReplicaDetected,
					"%d transactions on %s are missing from the primary%s (%s); ordered updates and planned failovers will not promote it. Reclone it or make the primary contain them",
					s.DivergentTxnCount, s.Name, comparedToSuffix(s.DivergenceComparedTo), truncateGtidHint(s.DivergentGtid))
			} else {
				r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventDataLossDetected,
					"%d divergent transactions on %s did not replicate before failover",
					s.DivergentTxnCount, s.Name)
			}
		}
		if recoveryActive(oldState[s.Name]) && !recoveryActive(s.RecoveryState) && s.State != state.StateWritable &&
			s.RecoveryState != v1beta1.RecoveryStateRecloneRequired {
			if oldState[s.Name] == v1beta1.RecoveryStateBlocked && oldDetectedBy[s.Name] == divergenceDetectedByAudit {
				r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventDivergenceResolved,
					"Replica %s no longer holds transactions the primary lacks", s.Name)
			} else {
				r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventOldPrimaryRecovered,
					"Old primary %s recovered and is now replicating", s.Name)
			}
		}
	}
}

// ownLossAnnouncement is what the last status write said about a site's
// own-loss report.
type ownLossAnnouncement struct {
	lostGtid string
	// failures is the count of failed automatic reclones the last
	// OwnTransactionsLostRecloneFailing Event carried (0 when none was
	// emitted for this report).
	failures int
}

// emitOwnLossEvents is a convenience alias for emitTopologyOutboxEvents used
// by unit tests focused on own-loss Event formatting and deduplication.
func (r *TopologyManagerRunner) emitOwnLossEvents(fg *v1beta1.MysqlFailoverGroup, existingStatus *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot, mt *managedTopology) {
	r.emitTopologyOutboxEvents(fg, existingStatus, snap, mt)
}

// emitTopologyOutboxEvents drains snap.TopologyEvents in Seq order and emits
// the corresponding Kubernetes Events (FailoverExecuted, DataLossDetected,
// DivergentReplicaDetected, DivergenceResolved, OldPrimaryRecovered,
// OwnTransactionsLost, OwnTransactionsLostResolved,
// OwnTransactionsLostSitePromoted), then reconciles per-site own-loss
// announcement state (and OwnTransactionsLostRecloneFailing).
//
// Each entry with Seq <= mt.eventAnnouncedSeq is skipped so retries,
// concurrent status writers, and older snapshots do not duplicate Events.
// mt is the manager the snapshot came from; nil keeps no memory between calls.
func (r *TopologyManagerRunner) emitTopologyOutboxEvents(fg *v1beta1.MysqlFailoverGroup, existingStatus *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot, mt *managedTopology) {
	stored := make(map[string]string, len(existingStatus.Sites))
	for _, s := range existingStatus.Sites {
		stored[s.Name] = s.LostGtid
	}
	announced := map[string]ownLossAnnouncement{}
	var announcedSeq uint64
	if mt != nil {
		mt.eventOutboxMu.Lock()
		defer mt.eventOutboxMu.Unlock()
		if mt.ownLossAnnounced == nil {
			mt.ownLossAnnounced = map[string]ownLossAnnouncement{}
		}
		announced, announcedSeq = mt.ownLossAnnounced, mt.eventAnnouncedSeq
	}
	prevOf := func(site string) ownLossAnnouncement {
		if a, ok := announced[site]; ok {
			return a
		}
		return ownLossAnnouncement{lostGtid: stored[site]}
	}
	current := make(map[string]SiteSnapshot, len(snap.Sites))
	for _, s := range snap.Sites {
		current[s.Name] = s
	}
	lastOwnLoss := make(map[string]int, len(snap.TopologyEvents))
	for i, e := range snap.TopologyEvents {
		if e.Kind == TopologyEventOwnLoss && e.OwnLoss != nil {
			lastOwnLoss[e.OwnLoss.Site] = i
		}
	}
	for i, e := range snap.TopologyEvents {
		if e.Seq <= announcedSeq {
			// Announced by an earlier write.
			continue
		}
		switch e.Kind {
		case TopologyEventFailoverExecuted:
			r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventFailoverExecuted,
				"Failover completed: %s promoted as new primary", e.Site)
		case TopologyEventDivergenceDetected:
			if e.DivergenceDetectedBy == divergenceDetectedByAudit {
				// A replica, usually replicating normally, holds history
				// the primary lacks; "did not replicate before failover"
				// would send the reader to the wrong playbook.
				r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventDivergentReplicaDetected,
					"%d transactions on %s are missing from the primary%s (%s); ordered updates and planned failovers will not promote it. Reclone it or make the primary contain them",
					e.DivergentTxnCount, e.Site, comparedToSuffix(e.DivergenceComparedTo), truncateGtidHint(e.DivergentGtid))
			} else {
				r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventDataLossDetected,
					"%d divergent transactions on %s did not replicate before failover",
					e.DivergentTxnCount, e.Site)
			}
		case TopologyEventDivergenceResolved:
			r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventDivergenceResolved,
				"Replica %s no longer holds transactions the primary lacks", e.Site)
		case TopologyEventOldPrimaryRecovered:
			r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventOldPrimaryRecovered,
				"Old primary %s recovered and is now replicating", e.Site)
		case TopologyEventOwnLoss:
			if e.OwnLoss == nil {
				continue
			}
			t := *e.OwnLoss
			s := t.siteView()
			prev, known := announced[t.Site]
			ends := t.LostGtid == ""
			if ends {
				if !known {
					prev = ownLossAnnouncement{lostGtid: stored[t.Site]}
				}
				if prev.lostGtid == "" {
					prev.lostGtid = t.EndedGtid
				}
			} else {
				if !known {
					prev = ownLossAnnouncement{}
				}
				if cur, ok := current[t.Site]; ok && lastOwnLoss[t.Site] == i && cur.LostGtid == t.LostGtid {
					// The site's newest change, and the report still stands:
					// announce it as the snapshot shows it (holder, count, a
					// divergence block recorded since). An earlier change of
					// the same set keeps its own details.
					s = cur
				}
			}
			r.announceOwnLossChange(fg, prev, s, ends)
			next := ownLossAnnouncement{lostGtid: t.LostGtid}
			if t.LostGtid != "" && t.LostGtid == prev.lostGtid {
				next.failures = prev.failures
			}
			announced[t.Site] = next
		}
	}
	if snap.TopologyEventSeq < announcedSeq {
		// Built before a snapshot whose write announced newer changes:
		// its sites show an older state, not a change.
		return
	}
	if mt != nil {
		mt.eventAnnouncedSeq = snap.TopologyEventSeq
	}
	for _, s := range snap.Sites {
		prev := prevOf(s.Name)
		r.announceOwnLossChange(fg, prev, s, false)
		next := ownLossAnnouncement{lostGtid: s.LostGtid}
		if s.LostGtid != "" && s.LostGtid == prev.lostGtid {
			next.failures = prev.failures
		}
		if s.LostGtid != "" && s.RecloneFailures >= ownLossRecloneFailureEvent && s.RecloneFailures != next.failures {
			next.failures = s.RecloneFailures
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventOwnTransactionsLostRecloneFailing,
				"the automatic reclone of %s, which lacks transactions it issued itself, has failed %d times in a row (%s); every attempt makes the primary send its whole data set. See the BootstrapFailed condition for the clone's error, or reclone it by hand once the cause is fixed: kubectl bloodraven reclone %s %s --cold",
				s.Name, s.RecloneFailures, s.RecloneWaiting, fg.Name, s.Name)
		}
		announced[s.Name] = next
	}
}

// eventAnnouncedCopy returns what mt's status writes announced, for a
// manager that takes its event outbox over.
func (mt *managedTopology) eventAnnouncedCopy() (map[string]ownLossAnnouncement, uint64) {
	mt.eventOutboxMu.Lock()
	defer mt.eventOutboxMu.Unlock()
	return maps.Clone(mt.ownLossAnnounced), mt.eventAnnouncedSeq
}

// announceOwnLossChange emits the Event for the change of site s's report
// from prev, the report announced last, to what s shows: a new or changed
// set, its end with the cause, or its end by a promotion. ends says that
// s is the end of a report the manager had, which is closed also when
// nothing announced its set (a report restored without it).
func (r *TopologyManagerRunner) announceOwnLossChange(fg *v1beta1.MysqlFailoverGroup, prev ownLossAnnouncement, s SiteSnapshot, ends bool) {
	closes := s.LostGtid == "" && (prev.lostGtid != "" || ends)
	switch {
	case s.LostGtid != "" && s.LostGtid != prev.lostGtid:
		what := fmt.Sprintf("replication cannot bring them back and a promotion would issue their GTIDs again. The operator does not replicate or promote it and reclones it (by hand: kubectl bloodraven reclone %s %s --cold)", fg.Name, s.Name)
		switch {
		case s.RecoveryState == v1beta1.RecoveryStateBlocked:
			what = fmt.Sprintf("replication cannot bring them back and a promotion would issue their GTIDs again. It also holds transactions the primary lacks, so it is not recloned automatically: decide about those, then reclone it (kubectl bloodraven reclone %s %s)", fg.Name, s.Name)
		case s.LostToWitness:
			holder := lostHeldBy(s.LostComparedTo)
			what = fmt.Sprintf("the primary does not hold them either, so the site keeps replicating and is not recloned automatically; it is not promoted while %s holds them. Reclone %s to discard them, or replay them onto the primary (this site then receives them by replication), or reclone %s (kubectl bloodraven reclone %s %s --cold)",
				holder, holder, s.Name, fg.Name, s.Name)
		}
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventOwnTransactionsLost,
			"%s lacks %d transactions it issued itself that %s holds (%s); %s",
			s.Name, s.LostTxnCount, lostHeldBy(s.LostComparedTo), truncateGtidHint(s.LostGtid), what)
	case closes && s.State == state.StateWritable:
		set := truncateGtidHint(prev.lostGtid)
		if set == "" {
			set = "the set was not stored"
		}
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventOwnTransactionsLostSitePromoted,
			"%s is the primary although it lacks transactions it issued itself (%s) and was not recloned; unless its server_uuid was changed first it issues their GTIDs again",
			s.Name, set)
	case closes:
		why := s.LostCleared
		if why == "" {
			why = "a new comparison no longer finds transactions it issued and lacks"
		}
		r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventOwnTransactionsLostResolved,
			"%s is no longer reported as lacking transactions it issued itself: %s", s.Name, why)
	}
}

// announceTopologyEvents submits the topology outbox Events of a status
// write that succeeded (or found its status stored) and acknowledges
// origin's outbox up to the snapshot, so origin's later snapshots, and a
// manager that takes its outbox over, do not carry the transitions again.
func (r *TopologyManagerRunner) announceTopologyEvents(origin *managedTopology, fg *v1beta1.MysqlFailoverGroup, existingStatus *v1beta1.MysqlFailoverGroupStatus, snap TopologySnapshot) {
	if r.recorder != nil {
		r.emitTopologyOutboxEvents(fg, existingStatus, snap, origin)
	}
	if origin != nil {
		origin.tm.ackTopologyEventOutbox(snap.TopologyEventSeq)
	}
}

// storedStatusEquals reports whether the status the API server holds for
// nn is want, read past the informer cache when an uncached reader is
// wired.
func (r *TopologyManagerRunner) storedStatusEquals(ctx context.Context, nn types.NamespacedName, want *v1beta1.MysqlFailoverGroupStatus) (bool, error) {
	var reader client.Reader = r.client
	if r.apiReader != nil {
		reader = r.apiReader
	}
	var live v1beta1.MysqlFailoverGroup
	if err := reader.Get(ctx, nn, &live); err != nil {
		return false, err
	}
	return equality.Semantic.DeepEqual(&live.Status, want), nil
}

// emitPITRArchiveReissueRisk fires when a status write persisted an
// active-site change (a failover, a planned failover or a re-promotion) to a
// site whose server could reissue GTIDs its archive already holds: its last
// archiver status reports transactions of its own manifest (divergent or
// quarantined rows) that the server no longer has and that were issued
// under its current server_uuid (reissuableGtids). A clone recipient starts
// with a new server_uuid (#265), so this is a server that lost history
// without a clone (a restored or reset data directory) or was cloned by a
// release that kept the recipient's server_uuid; its first writes reuse the
// lost GTIDs, and the archive can only be restarted (D-46).
//
// A status without that verdict (a sidecar that predates the field, or one
// whose history audit has not evaluated its server) falls back to the row
// counts: any divergent or quarantined row warns, saying the risk could
// not be evaluated.
//
// Two writers persist status.activeSite: the topology status writer and the
// planned-failover engine's Succeeded terminal write, which takes the
// manager's authority through MergePlannedAuthority (the engine's
// activeSitePersisted hook, wired in plannedFailoverEngine). Each calls this
// with from = the active site on the object its successful Update replaced,
// so a promotion fires exactly once whichever writer persists it first: the
// optimistic-concurrency resourceVersion makes the persisted transition the
// promotion's identity, and the other writer then sees from == to.
//
// An empty from is a bootstrap only on a group that has never failed over:
// a promotion deferred across a persisted NoPrimary interval (A -> "" -> B,
// say during the anti-flap cooldown) persists B with from == "" and is a
// promotion all the same (F041).
func (r *TopologyManagerRunner) emitPITRArchiveReissueRisk(fg *v1beta1.MysqlFailoverGroup, from string) {
	promoted := fg.Status.ActiveSite
	if r == nil || r.recorder == nil || !pitrEnabled(fg) || promoted == "" || promoted == from {
		return
	}
	if from == "" && fg.Status.LastFailoverTime() == nil && fg.Status.LastFailoverTarget() == "" {
		return
	}
	s := r.pitrArchiverStatus(FailoverGroupNamespacedName(fg), promoted)
	if s == nil {
		return
	}
	switch {
	case s.ReissuableGTIDs != nil && *s.ReissuableGTIDs != "":
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPITRArchiveReissueRiskDetected,
			"site %s was promoted while its archive holds transactions its server no longer has and issued under the server_uuid it still has: %s. Its new writes reuse those GTIDs, and once they are archived every restore from this archive refuses PITRArchiveHistoryReset. Start a new archive prefix and take a full backup.",
			promoted, truncateGtidSet(*s.ReissuableGTIDs))
	case s.ReissuableGTIDs == nil && s.DivergentRows+s.QuarantinedRows > 0:
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPITRArchiveReissueRiskDetected,
			"site %s was promoted while its archive manifest holds %d divergent/quarantined rows, and its sidecar has not reported whether its server can reissue their GTIDs. If the server lost those transactions and kept its server_uuid, its new writes reuse their GTIDs, and every restore from this archive then refuses PITRArchiveHistoryReset: check reissuableGtids in the site's /archiver/status, and if it is not empty start a new archive prefix and take a full backup.",
			promoted, s.DivergentRows+s.QuarantinedRows)
	}
}

// emitPITRArchiveTailNotArchived records the Warning Event of a reclone
// that started without its recipient's binary log tail confirmed archived
// (TopologyManager.recloneArchiveTailSettled).
func (r *TopologyManagerRunner) emitPITRArchiveTailNotArchived(ctx context.Context, nn types.NamespacedName, site, reason string) {
	if r == nil || r.recorder == nil {
		return
	}
	var fg v1beta1.MysqlFailoverGroup
	if err := r.client.Get(ctx, nn, &fg); err != nil {
		r.logger.Warn("could not record the PITRArchiveTailNotArchived event", "fg", nn, "site", site, "error", err)
		return
	}
	r.recorder.Eventf(&fg, corev1.EventTypeWarning, v1beta1.EventPITRArchiveTailNotArchived,
		"site %s is being recloned although its binary log tail was not confirmed archived in time: %s. CLONE wipes the site's binary logs; a point-in-time restore whose window needs transactions only they held refuses PITRArchiveGap.",
		site, reason)
}

// emitCloneServerUUIDNotRotated records the Warning Event of a clone whose
// recipient came back with the server_uuid it had before
// (TopologyManager.verifyCloneServerUUIDRotated).
func (r *TopologyManagerRunner) emitCloneServerUUIDNotRotated(ctx context.Context, nn types.NamespacedName, site, serverUUID string) {
	if r == nil || r.recorder == nil {
		return
	}
	var fg v1beta1.MysqlFailoverGroup
	if err := r.client.Get(ctx, nn, &fg); err != nil {
		r.logger.Warn("could not record the CloneServerUUIDNotRotated event", "fg", nn, "site", site, "error", err)
		return
	}
	r.recorder.Eventf(&fg, corev1.EventTypeWarning, v1beta1.EventCloneServerUUIDNotRotated,
		"site %s was cloned and kept its server_uuid %s: the mysql container's launcher did not remove auto.cnf on the restart that installed the clone. "+
			"The pod may predate the launcher (it rolls with the group's pending update), spec.image may start mysqld without it, or the launcher could not remove the file (its line in the mysql container's log starts with %q). "+
			"The site replicates normally. Promoted after it lost transactions as a primary, it can reissue their GTIDs (PITRArchiveReissueRiskDetected). Reclone the site once its pod runs the launcher.",
		site, serverUUID, mysqlLauncherLogPrefix)
}

// emitPlannedSourceTransactionsLost records the Warning Event of a source a
// planned failover left fenced that was made writable again without part of
// the set it was fenced with (TopologyManager.reassertNamedSourceCheck).
func (r *TopologyManagerRunner) emitPlannedSourceTransactionsLost(ctx context.Context, nn types.NamespacedName, site, runID, lostGtid string, lostCount int64) {
	if r == nil || r.recorder == nil {
		return
	}
	var fg v1beta1.MysqlFailoverGroup
	if err := r.client.Get(ctx, nn, &fg); err != nil {
		r.logger.Warn("could not record the PlannedSourceTransactionsLost event", "fg", nn, "site", site, "error", err)
		return
	}
	r.recorder.Eventf(&fg, corev1.EventTypeWarning, v1beta1.EventPlannedSourceTransactionsLost,
		"site %s, the source planned failover %s left fenced, is the primary again without %d transactions it held under that fence (%s), and no site holds them: they are lost. "+
			"The source restarted on older data while it was fenced. If the group archives binary logs, the archive may still hold them (see PITRArchiveReissueRiskDetected).",
		site, runID, lostCount, truncateGtidHint(lostGtid))
}

// pitrArchiverStatus is site's latest (or last good) archiver status, or
// nil when the poller has none.
func (r *TopologyManagerRunner) pitrArchiverStatus(nn types.NamespacedName, site string) *internalmysql.ArchiverStatus {
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok || mt.archiver == nil {
		return nil
	}
	snaps, lastGood, _ := mt.archiver.view()
	if s := snaps[site]; s != nil {
		return s
	}
	return lastGood[site]
}

func orderedUpdateStalledMessage(stall string) string {
	return fmt.Sprintf("Ordered update stalled: %s. No other site is rolled and the active site is not handed off until that pod has been Ready for %s; the update retries every %s",
		stall, podStableFor, orderedUpdateStallRetry)
}

// emitOrderedUpdateStallEvent fires a Warning Event when the Updating
// condition just written reports a stall that the previous status did not:
// a new stall, or one with a different cause. A retry that finds the same
// cause writes nothing and fires nothing. The pod-readiness reasons are
// worded to stay the same while the cause does (a crash loop reads the same
// in every phase of the loop), which is what keeps this to one Event per
// stall.
func (r *TopologyManagerRunner) emitOrderedUpdateStallEvent(fg *v1beta1.MysqlFailoverGroup, existingStatus *v1beta1.MysqlFailoverGroupStatus) {
	if r.recorder == nil {
		return
	}
	cur := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionUpdating)
	if cur == nil || cur.Reason != v1beta1.ReasonOrderedUpdateStalled {
		return
	}
	if prev := apimeta.FindStatusCondition(existingStatus.Conditions, v1beta1.ConditionUpdating); prev != nil && prev.Reason == cur.Reason && prev.Message == cur.Message {
		return
	}
	r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.ReasonOrderedUpdateStalled, "%s", cur.Message)
}

// emitKeyringPromotionEvents fires Warning Events when the promotion
// path skipped or refused a mid-rotation site. Comparison is against
// in-memory last-seen on managedTopology so a process restart re-fires
// once. Metric increments live in applyCrossSiteAction (actual decision),
// not here (Event reminder).
func (r *TopologyManagerRunner) emitKeyringPromotionEvents(fg *v1beta1.MysqlFailoverGroup, snap TopologySnapshot) {
	if r.recorder == nil {
		return
	}
	nn := FailoverGroupNamespacedName(fg)
	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok {
		return
	}
	if !stringSlicesEqual(snap.KeyringPromotionSkipped, mt.lastKeyringPromotionSkipped) {
		for _, site := range snap.KeyringPromotionSkipped {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringPromotionSkipped,
				"skipping promotion candidate %s: site is mid-keyring-rotation (UnsealReason=Rotation)", site)
		}
		mt.lastKeyringPromotionSkipped = append([]string(nil), snap.KeyringPromotionSkipped...)
	}
	if !stringSlicesEqual(snap.KeyringPromotionRefused, mt.lastKeyringPromotionRefused) {
		if len(snap.KeyringPromotionRefused) > 0 {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventKeyringPromotionRefused,
				"promotion refused: %s mid-keyring-rotation (UnsealReason=Rotation); finish the rotation before this site can be promoted",
				strings.Join(snap.KeyringPromotionRefused, ", "))
		}
		mt.lastKeyringPromotionRefused = append([]string(nil), snap.KeyringPromotionRefused...)
	}
	if !stringSlicesEqual(snap.RestoreReclonePromotionRefused, mt.lastRestoreReclonePromotionRefused) {
		if len(snap.RestoreReclonePromotionRefused) > 0 {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPromotionRefusedReclonePending,
				"automatic promotion refused: %s not yet recloned after the in-place restore and hold pre-restore data; "+
					"bring the primary back, or follow the break-glass reclone-queue release runbook "+
					"(/docs/backup-and-restore/backup-restore#break-glass-releasing-the-reclone-queue) to accept that data",
				strings.Join(snap.RestoreReclonePromotionRefused, ", "))
		}
		mt.lastRestoreReclonePromotionRefused = append([]string(nil), snap.RestoreReclonePromotionRefused...)
	}
	if !stringSlicesEqual(snap.OwnLossPromotionRefused, mt.lastOwnLossPromotionRefused) {
		if len(snap.OwnLossPromotionRefused) > 0 {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPromotionRefusedOwnTransactionsLost,
				"automatic promotion refused: %s lack transactions they issued themselves (status.sites[].lostGtid) and would issue their GTIDs again; "+
					"bring the primary back so they can be recloned from it",
				strings.Join(snap.OwnLossPromotionRefused, ", "))
		}
		mt.lastOwnLossPromotionRefused = append([]string(nil), snap.OwnLossPromotionRefused...)
	}
	if c := snap.PromotionCatchUpRefusal; c != nil && c.Seq != mt.lastCatchUpRefusalSeq {
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventPromotionRefusedCandidateBehind,
			"emergency failover to %s refused: the old primary %s answered the fence and %s did not catch up with it (%d transactions missing, waited %s: %s); old primary %s; next attempt at %s",
			c.Candidate, c.OldPrimary, c.Candidate, c.MissingTransactions, c.Waited.Round(time.Millisecond), c.Reason,
			catchUpOldPrimaryOutcomeText(c.OldPrimaryOutcome, c.Keeps, c.KeepsReleased), c.RetryAt.UTC().Format(time.RFC3339))
		mt.lastCatchUpRefusalSeq = c.Seq
	}
	if w := snap.OldPrimaryFenceWait; w != nil && w.Seq != mt.lastFenceWaitSeq {
		if w.Blocked {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventFailoverBlockedOldPrimaryFenceFailed,
				"emergency failover to %s held back: the old primary %s may still take writes, %s; it waits until its sidecar fences it",
				w.Candidate, w.OldPrimary, w.Reason)
		} else {
			r.recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventFailoverAwaitingOldPrimaryFence,
				"emergency failover to %s held back until the old primary %s is fenced: its fence is not proven yet; %s",
				w.Candidate, w.OldPrimary, w.Reason)
		}
		mt.lastFenceWaitSeq = w.Seq
	}
	if g := snap.LegacyReassert; g != nil && g.Seq != mt.lastLegacyReassertSeq {
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventFailoverLegacyOldPrimaryUnproven,
			"primary re-assertion of %s authorized by %s at the legacy deadline without a lease proof for %s. Check that the old pods cannot write",
			g.Site, g.Authority, g.Peers)
		mt.lastLegacyReassertSeq = g.Seq
	}
	if g := snap.LegacyFenceGrant; g != nil && g.Seq != mt.lastLegacyGrantSeq {
		// One Event per promotion, naming every member proven on the
		// legacy path (V26); a single member keeps the original wording.
		paths, verb := g.Path, "is"
		if len(g.Members) > 1 {
			parts := make([]string, len(g.Members))
			for i, m := range g.Members {
				parts[i] = m.OldPrimary + ": " + m.Path
			}
			paths, verb = strings.Join(parts, ", "), "are"
		}
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventFailoverLegacyOldPrimaryUnproven,
			"emergency failover from %s promoted %s without a lease proof: a sidecar without the operator lease (<= v1.10.0) may run there (%s); "+
				"let the ordered update hand off the primary to a current sidecar, and check that %s %s not writable",
			g.OldPrimary, g.Candidate, paths, g.OldPrimary, verb)
		mt.lastLegacyGrantSeq = g.Seq
	}
	if snap.BootstrapRefusedRestoreHold != mt.lastBootstrapRefusedRestoreHold {
		if snap.BootstrapRefusedRestoreHold != "" {
			r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventBootstrapRefusedRestoreHold,
				"refused to clone into %s: an in-place restore holds it (status.restoreReclones is Armed or Held, or the topology is frozen); "+
					"its data and stopped replication are kept until the restore queue is resolved",
				snap.BootstrapRefusedRestoreHold)
		}
		mt.lastBootstrapRefusedRestoreHold = snap.BootstrapRefusedRestoreHold
	}
}

// emitDegradedTransitionEvents fires Kubernetes Events when the topology-level
// Degraded reason transitions (e.g. Healthy → SplitBrain, TotalLoss → Healthy).
// It tracks the last topology reason on the managedTopology struct rather than
// reading from the persisted Degraded condition, which is shared with replication
// reasons and could produce false transitions.
func (r *TopologyManagerRunner) emitDegradedTransitionEvents(fg *v1beta1.MysqlFailoverGroup, nn types.NamespacedName, snap TopologySnapshot) {
	if r.recorder == nil {
		return
	}

	newReason := degradedReason(snap)
	if newReason == v1beta1.ReasonInitializing || newReason == v1beta1.ReasonPlannedWritePause {
		// Not a topology verdict: neither raise an event nor record it, so
		// the first real verdict compares against what came before (no
		// SiteRecovered for a group that was never reported degraded, none
		// after a write pause the operator opened and closed itself, and a
		// NoPrimaryDetected when such a pause ends with no writable site).
		return
	}

	r.mu.RLock()
	mt, ok := r.managers[nn]
	r.mu.RUnlock()
	if !ok {
		return
	}

	oldReason := mt.lastTopologyDegradedReason
	if oldReason == newReason {
		return
	}

	switch newReason {
	case v1beta1.ReasonSplitBrain:
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventSplitBrainDetected,
			"Both sites are writable: %s", snap.Alert)
	case v1beta1.ReasonNoPrimary:
		if strings.Contains(snap.Alert, "UnsealReason=Rotation") || strings.Contains(snap.Alert, "pending post-restore reclone") ||
			strings.Contains(snap.Alert, "lacks transactions it issued itself") {
			// KeyringPromotionRefused / PromotionRefusedPendingReclone is
			// the specific Event; the generic "Both sites are read-only"
			// wording is wrong for this shape (usually one unreachable
			// primary + one rotating or not-yet-recloned replica).
			break
		}
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventNoPrimaryDetected,
			"Both sites are read-only: %s", snap.Alert)
	case v1beta1.ReasonTotalLoss:
		r.recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventTotalLossDetected,
			"Both sites are unreachable: %s", snap.Alert)
	case v1beta1.ReasonHealthy:
		if oldReason != "" {
			r.recorder.Event(fg, corev1.EventTypeNormal, v1beta1.EventSiteRecovered,
				"Degraded condition cleared, topology is healthy")
		}
	}

	mt.lastTopologyDegradedReason = newReason
}

// noTopologyAlert reports whether a topology verdict leaves the Degraded
// condition to the problems ranked below the cross-site alerts (a refusal,
// a divergence block, a pending post-restore reclone): the group is
// healthy, not classified yet, or in a write pause the operator opened
// itself.
func noTopologyAlert(reason string) bool {
	return reason == v1beta1.ReasonHealthy || reason == v1beta1.ReasonInitializing || reason == v1beta1.ReasonPlannedWritePause
}

// degradedReason returns the Degraded condition reason for a topology
// snapshot: the topology verdict (topologyDegradedReason), or
// BootstrapFailed when the last clone failed and its target has not
// replicated since. BootstrapFailed ranks below the cross-site alerts and
// above SiteUnhealthy; Initializing is no verdict and keeps its Unknown.
func degradedReason(snap TopologySnapshot) string {
	reason := topologyDegradedReason(snap)
	if (reason == v1beta1.ReasonHealthy || reason == v1beta1.ReasonSiteUnhealthy) && bootstrapFailureStands(snap) {
		return v1beta1.ReasonBootstrapFailed
	}
	return reason
}

// bootstrapFailureStands reports whether the snapshot's failed bootstrap
// still needs attention: the phase is Failed and its target has neither
// replicated (Healthy or Lagging) nor been the writable primary since the
// failure (BootstrapFailureResolved latches the first time it did, so a
// later unrelated blip does not bring the old clone error back). A failure
// before a target was chosen stands until the next bootstrap starts. A
// target no longer configured has nothing left to report.
func bootstrapFailureStands(snap TopologySnapshot) bool {
	if BootstrapPhase(snap.BootstrapPhase) != BootstrapPhaseFailed || snap.BootstrapFailureResolved {
		return false
	}
	if snap.BootstrapTarget == "" {
		return true
	}
	for _, s := range snap.Sites {
		if s.Name != snap.BootstrapTarget {
			continue
		}
		if s.State == state.StateWritable {
			return false
		}
		return !siteReplicationState(s.State, s.Replication, s.ReplicaStatusRead, s.ReplicationHealthy, snap.MaxLagSeconds).Running()
	}
	return false
}

// bootstrapFailedMessage is the Degraded=True/BootstrapFailed message.
func bootstrapFailedMessage(snap TopologySnapshot, fg *v1beta1.MysqlFailoverGroup) string {
	label := bootstrapLabel(snap.BootstrapSource)
	msg := label + " failed"
	if snap.BootstrapTarget != "" {
		msg = fmt.Sprintf("%s into %s failed", label, snap.BootstrapTarget)
	}
	if snap.BootstrapError != "" {
		msg += ": " + snap.BootstrapError
	}
	if snap.BootstrapTarget != "" {
		msg += fmt.Sprintf(". It clears when %s replicates; to clone it again, annotate %s=%s", snap.BootstrapTarget, v1beta1.RecloneAnnotation, recloneAnnotationValue(fg, snap.BootstrapTarget))
	}
	return msg
}

// topologyDegradedReason returns the topology verdict for a snapshot.
// Prefers the pre-computed DegradedReason from the state machine; falls
// back to inspecting aggregate site states when the snapshot is a partial
// update (e.g. bootstrap-only).
func topologyDegradedReason(snap TopologySnapshot) string {
	if snap.DegradedReason != "" {
		return snap.DegradedReason
	}
	if snap.Alert == "" {
		return v1beta1.ReasonHealthy
	}
	var writable, readOnly, unreachable, coreSites int
	for _, s := range snap.Sites {
		if s.Role == state.SiteRoleReadOnly {
			continue
		}
		coreSites++
		switch s.State {
		case state.StateWritable:
			writable++
		case state.StateReadOnly:
			readOnly++
		case state.StateUnreachable:
			unreachable++
		}
	}
	if coreSites == 0 {
		return v1beta1.ReasonCrossSiteAlert
	}
	switch {
	case writable > 1:
		return v1beta1.ReasonSplitBrain
	case unreachable == coreSites:
		return v1beta1.ReasonTotalLoss
	case writable == 0 && readOnly > 0:
		return v1beta1.ReasonNoPrimary
	}
	return v1beta1.ReasonCrossSiteAlert
}

// initializingMessage names the primary-candidates not yet classified since
// the operator started, for the Initializing Ready and Degraded conditions.
func initializingMessage(snap TopologySnapshot) string {
	var parts []string
	for _, s := range snap.Sites {
		// Same filter as EvalCrossSite's unclassified set.
		if s.State != state.StateUnknown || s.Role != state.SiteRolePrimaryCandidate || s.ClassificationOverdue {
			continue
		}
		if s.PendingWritable {
			parts = append(parts, s.Name+" answered writable and awaits recoveryThreshold confirmation")
		} else {
			parts = append(parts, s.Name+" has not answered a probe yet")
		}
	}
	if len(parts) == 0 {
		return "Classifying sites after operator start"
	}
	return "Classifying sites after operator start: " + strings.Join(parts, "; ")
}

// divergenceDegradedMessage describes every site carrying a divergence
// block, or returns "" when none does.
func divergenceDegradedMessage(snap TopologySnapshot) string {
	var parts []string
	for _, s := range snap.Sites {
		if s.RecoveryState != v1beta1.RecoveryStateBlocked {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s holds %d transactions the primary%s lacks (%s)",
			s.Name, s.DivergentTxnCount, comparedToSuffix(s.DivergenceComparedTo), truncateGtidHint(s.DivergentGtid)))
	}
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, "; ") +
		". Replication may still be running. Ordered updates and planned failovers will not promote it: reclone it (kubectl bloodraven reclone) to discard the transactions, or make the primary contain them to keep them."
}

// ownLossMessage describes every site that lacks transactions it issued
// itself, or returns "" when none does. It is the RecoveryPending and
// Degraded message for OwnTransactionsLost.
func ownLossMessage(snap TopologySnapshot, group string) string {
	var parts, witnessOnly []string
	for _, s := range snap.Sites {
		if s.LostGtid == "" {
			if s.RecoveryState == v1beta1.RecoveryStateRecloneRequired {
				// Restored from a status that did not carry the set (an
				// older CRD), and not compared again yet.
				witnessOnly = append(witnessOnly, s.Name)
				parts = append(parts, fmt.Sprintf("%s was reported as lacking transactions it issued itself before the operator restarted, and the installed CRD did not store which (apply the CRDs of this release); it is not promoted until it has been compared with every other site (or reclone it: kubectl bloodraven reclone %s %s --cold)",
					s.Name, group, s.Name))
			}
			continue
		}
		part := fmt.Sprintf("%s lacks %d transactions it issued itself that %s holds (%s)",
			s.Name, s.LostTxnCount, lostHeldBy(s.LostComparedTo), truncateGtidHint(s.LostGtid))
		byHand := fmt.Sprintf(" (by hand: kubectl bloodraven reclone %s %s --cold)", group, s.Name)
		switch {
		case s.RecoveryState == v1beta1.RecoveryStateBlocked:
			part += "; it also holds transactions the primary lacks, so it is not recloned automatically"
			byHand = fmt.Sprintf(" (decide about those, then: kubectl bloodraven reclone %s %s)", group, s.Name)
		case s.LostToWitness:
			witnessOnly = append(witnessOnly, s.Name)
			part += "; " + s.RecloneWaiting
			byHand = fmt.Sprintf(" (or reclone this site: kubectl bloodraven reclone %s %s --cold)", group, s.Name)
		case s.RecloneWaiting != "":
			part += "; automatic reclone waiting: " + s.RecloneWaiting
		default:
			part += "; the operator is recloning it"
		}
		part += byHand
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return ""
	}
	if len(witnessOnly) == len(parts) {
		return strings.Join(parts, "; ") +
			". The site holds everything the primary does and keeps replicating; promoted, it would issue the GTIDs of those transactions again."
	}
	return strings.Join(parts, "; ") +
		". Replication cannot bring these transactions back (the site's receiver drops events with its own server_id), so the site is not replicated and not promoted until it is recloned."
}

// lostHeldBy names the site a lost set was computed against: the primary,
// or, when no site was writable, the peer that holds the transactions.
func lostHeldBy(comparedTo string) string {
	if comparedTo == "" {
		return "another site"
	}
	return comparedTo
}

func divergentPromotionMessage(note DivergentPromotion) string {
	return fmt.Sprintf("%s was promoted while holding %d transactions the primary%s lacked (%s); they are now part of the primary's history. Review them, then remove this condition",
		note.Site, note.DivergentTransactions, comparedToSuffix(note.ComparedTo), truncateGtidSet(note.DivergentGtid))
}

// maxDivergentPromotionRecords bounds the DivergentPromotion condition:
// the newest records are kept, and the Event stream and operator log hold
// every one.
const maxDivergentPromotionRecords = 5

const divergentPromotionOmitted = "(earlier divergent promotions omitted; see DivergentSitePromoted Events and the operator log)"

// appendDivergentPromotion adds record to the newline-separated records in
// existing, keeping the newest maxDivergentPromotionRecords.
func appendDivergentPromotion(existing, record string) string {
	var records []string
	for _, line := range strings.Split(existing, "\n") {
		if line != "" && line != divergentPromotionOmitted {
			records = append(records, line)
		}
	}
	omitted := strings.Contains(existing, divergentPromotionOmitted)
	records = append(records, record)
	if len(records) > maxDivergentPromotionRecords {
		records = records[len(records)-maxDivergentPromotionRecords:]
		omitted = true
	}
	if omitted {
		records = append([]string{divergentPromotionOmitted}, records...)
	}
	return strings.Join(records, "\n")
}

func comparedToSuffix(site string) string {
	if site == "" {
		return ""
	}
	return " " + site
}

// ackDivergentPromotion tells the manager its pending divergent-promotion
// note is persisted.
func (r *TopologyManagerRunner) ackDivergentPromotion(nn types.NamespacedName, snap TopologySnapshot) {
	if snap.DivergentPromotion == nil {
		return
	}
	r.mu.RLock()
	mt := r.managers[nn]
	r.mu.RUnlock()
	if mt != nil && mt.tm != nil {
		mt.tm.AckDivergentPromotion(*snap.DivergentPromotion)
	}
}

// setBootstrappingCondition writes the Bootstrapping condition based on the
// current phase. It is shared between the full-status writer (updateCRStatus)
// and the dedicated bootstrap-only writer (updateBootstrappingCondition) so
// they stay in sync. The condition is True only while a clone runs; a
// finished clone is False/NotBootstrapping and a failed one
// False/BootstrapFailed (Degraded carries the failure while it stands).
func setBootstrappingCondition(conditions *[]metav1.Condition, generation int64, now metav1.Time, phase BootstrapPhase, errMsg, source string) {
	label := bootstrapLabel(source)
	c := metav1.Condition{
		Type:               v1beta1.ConditionBootstrapping,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		LastTransitionTime: now,
	}
	switch phase {
	case BootstrapPhaseCloning:
		c.Reason = v1beta1.ReasonCloning
	case BootstrapPhaseRestarting:
		c.Reason = v1beta1.ReasonWaitingForRestart
	case BootstrapPhaseSetupRepl:
		c.Reason = v1beta1.ReasonSetupReplication
	case BootstrapPhaseDone:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, v1beta1.ReasonNotBootstrapping, label+" completed successfully"
	case BootstrapPhaseFailed:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, v1beta1.ReasonBootstrapFailed, label+" failed"
		if errMsg != "" {
			c.Message = fmt.Sprintf("%s failed: %s", label, errMsg)
		}
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, v1beta1.ReasonNotBootstrapping, "No bootstrap in progress"
	}
	if c.Status == metav1.ConditionTrue {
		c.Message = fmt.Sprintf("%s in progress: %s", label, c.Reason)
	}
	setCondition(conditions, c)
}

// bootstrapLabel names a bootstrap source in condition messages.
func bootstrapLabel(source string) string {
	switch source {
	case "reclone":
		return "Reclone"
	case "auto-clone":
		return "Auto-clone"
	}
	return "Bootstrap"
}

// updateBootstrappingCondition updates ONLY the Bootstrapping condition on the
// CR, stamped with generation (the manager's applied generation), and
// status.bootstrapFailure (failure, nil while none stands), so a failure
// is durable from the first write that reports it. It is invoked from the
// bootstrap goroutine on phase transitions; using a dedicated path (rather
// than updateCRStatus with a partially populated TopologySnapshot)
// prevents inadvertently clearing unrelated conditions. It does not write
// status.topologyProblems: the changed condition no longer matches its
// digest, so the attribution reads as unknown until the full status write
// the phase change requests.
//
// view is the manager's bootstrap state, sampled in one critical section,
// and origin the manager that sampled it. Every attempt, conflict retries
// included, re-checks after reading the object that origin is still the
// group's manager, that the object is the incarnation it was started for,
// and that view is still origin's: a view the manager has moved past is
// not written (errBootstrapViewMoved), because the newer one is written by
// its own call or by the full status write, and writing the older one
// after it would undo it. A write that the API server accepts after such
// a change is not possible: the change's own write reads the object after
// this one is stored, or makes this one conflict. It returns nil once
// view is stored.
func (r *TopologyManagerRunner) updateBootstrappingCondition(ctx context.Context, nn types.NamespacedName, origin *managedTopology, generation int64, view BootstrapView) error {
	// An unchanged status counts as proof that a failed clone has been
	// recorded before its identity annotation is removed. Read it live.
	reader := r.apiReader
	if reader == nil {
		reader = r.client
	}
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var fresh v1beta1.MysqlFailoverGroup
		if err := reader.Get(ctx, nn, &fresh); err != nil {
			return err
		}
		if err := r.bootstrapWriterCurrent(nn, origin, &fresh, view); err != nil {
			return err
		}
		before := fresh.Status.DeepCopy()
		setBootstrappingCondition(&fresh.Status.Conditions, generation, metav1.Now(), BootstrapPhase(view.Phase), view.Error, view.Source)
		fresh.Status.BootstrapFailure = view.Failure
		if equality.Semantic.DeepEqual(before, &fresh.Status) {
			return nil
		}
		return r.client.Status().Update(ctx, &fresh)
	})
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.logger.Warn("CR deleted during bootstrapping condition update, skipping", "fg", nn)
			return err
		}
		if errors.Is(err, errBootstrapViewMoved) || errors.Is(err, errBootstrapWriterRetired) {
			r.logger.Debug("bootstrapping condition update skipped", "fg", nn, "reason", err)
			return err
		}
		r.logger.Error("update bootstrapping condition", "fg", nn, "error", err)
	}
	return err
}

// errBootstrapViewMoved: the bootstrap state a status write was computed
// from is no longer the manager's.
var errBootstrapViewMoved = errors.New("the manager's bootstrap state changed since the write was computed")

// errBootstrapWriterRetired: the manager that would write is no longer the
// group's, or the group is another incarnation.
var errBootstrapWriterRetired = errors.New("the topology manager is no longer the group's")

// bootstrapWriterCurrent checks, on an object just read for a write, that
// origin is still nn's manager for that incarnation and that view is still
// its bootstrap state.
func (r *TopologyManagerRunner) bootstrapWriterCurrent(nn types.NamespacedName, origin *managedTopology, fresh *v1beta1.MysqlFailoverGroup, view BootstrapView) error {
	if origin == nil {
		return nil
	}
	r.mu.RLock()
	current := r.managers[nn]
	r.mu.RUnlock()
	if current != origin || origin.tm == nil || !sameIncarnation(origin.uid, fresh.UID) {
		return errBootstrapWriterRetired
	}
	if !origin.tm.BootstrapView().Equal(view) {
		return errBootstrapViewMoved
	}
	return nil
}

// siteStatusFromSnapshot is the status.sites[] entry of one site snapshot.
// maxLagSeconds is spec.replication.maxLagSeconds, the Lagging threshold.
func siteStatusFromSnapshot(s SiteSnapshot, maxLagSeconds int64) v1beta1.SiteStatus {
	status := v1beta1.SiteStatus{
		Name:                    s.Name,
		State:                   apiSiteState(s.State),
		LastProbeAnswer:         s.LastProbeAnswer,
		SourceHost:              s.SourceHost,
		SourceConvergenceState:  v1beta1.SourceConvergenceState(s.SourceConvergenceState),
		SourceConvergenceReason: s.SourceConvergenceReason,
	}
	if !s.LastSeen.IsZero() {
		t := metav1.NewTime(s.LastSeen)
		status.LastSeenTime = &t
	}
	// The observation decides the enum; the manager's published value only
	// keeps a Lagging site Lagging inside the hysteresis band, which a
	// recomputation from raw lag alone would drop. A snapshot built
	// without a published value (PublishedReplication empty) gets none.
	status.Replication = lagHysteresis(s.PublishedReplication,
		siteReplicationState(s.State, s.Replication, s.ReplicaStatusRead, s.ReplicationHealthy, maxLagSeconds),
		s.Replication, maxLagSeconds)
	status.ServerUUID = s.ServerUUID
	status.GtidExecuted = s.GtidExecuted
	if s.Replication != nil {
		status.SecondsBehindSource = s.Replication.SecondsBehindSource
		status.GtidExecuted = s.Replication.ExecutedGtidSet
		status.ReplicationError = truncateUTF8(s.Replication.LastError, maxReplicationErrorBytes)
	}
	return status
}

// maxReplicationErrorBytes bounds status.sites[].replicationError (the
// CRD's maxLength).
const maxReplicationErrorBytes = 512

// truncateUTF8 returns s cut to at most n bytes at a rune boundary.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func conditionBool(v bool) metav1.ConditionStatus {
	if v {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

// reconcilerOwnedConditions are the condition types the group reconciler
// writes. updateCRStatus re-reads them instead of replaying its snapshot's
// copy, which would undo a concurrent reconciler write.
// AutomaticFailoverHeld is the planned-failover automation hold: a runner
// status write must never drop it.
var reconcilerOwnedConditions = []string{
	v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced,
	v1beta1.ConditionEncryptionAtRestReady,
	v1beta1.ConditionS3CredentialsReady,
	v1beta1.ConditionGCSCredentialsReady,
	v1beta1.ConditionAzureBlobCredentialsReady,
	v1beta1.ConditionPITRMysqlConfAccepted,
	v1beta1.ConditionPITRArchiveBindingReady,
	v1beta1.ConditionAutomaticFailoverHeld,
}

// setCondition sets or updates a condition in the slice, preserving LastTransitionTime
// if the status has not changed.
func setCondition(conditions *[]metav1.Condition, c metav1.Condition) {
	for i, existing := range *conditions {
		if existing.Type == c.Type {
			if existing.Status == c.Status {
				c.LastTransitionTime = existing.LastTransitionTime
			}
			(*conditions)[i] = c
			return
		}
	}
	*conditions = append(*conditions, c)
}

// keepConditionTransitionTimes gives every condition of next that stored
// holds with the same status the lastTransitionTime stored has. The
// status writer builds some conditions in several steps (Degraded is set
// from the topology alert first and then overlaid by the divergence, the
// own-loss or a replication reason), and setCondition stamps a new time
// whenever a step changes the status. Without this a group with such an
// overlay never compares equal to its stored status: it was written again
// on every status callback, and Degraded's lastTransitionTime moved each
// time.
func keepConditionTransitionTimes(stored, next []metav1.Condition) {
	for i := range next {
		for j := range stored {
			if stored[j].Type == next[i].Type && stored[j].Status == next[i].Status {
				next[i].LastTransitionTime = stored[j].LastTransitionTime
				break
			}
		}
	}
}

// removeCondition drops a condition type from the slice. Used when a
// writer that does not own a condition has to restore "absent" rather
// than replay a stale copy of it.
func removeCondition(conditions *[]metav1.Condition, condType string) {
	for i := range *conditions {
		if (*conditions)[i].Type == condType {
			*conditions = append((*conditions)[:i], (*conditions)[i+1:]...)
			return
		}
	}
}

// buildSiteDSNFromCreds constructs a DSN from username/password credentials
// and the site service endpoint. tlsConfigName, when
// non-empty, names a MySQL driver TLS config registered for the site's service host.
func buildSiteDSNFromCreds(username, password string, fg *v1beta1.MysqlFailoverGroup, site v1beta1.SiteSpec, tlsConfigName string) string {
	cfg := mysql.NewConfig()
	cfg.User = username
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = fmt.Sprintf("%s:%d", internalSiteServiceHost(fg.Name, site.Name, fg.Namespace), mysqlPort)
	cfg.Timeout = 5 * time.Second
	if tlsConfigName != "" {
		cfg.TLSConfig = tlsConfigName
	}
	return cfg.FormatDSN()
}

// catchUpOldPrimaryOutcomeText words CandidateNotCaughtUpError.OldPrimary
// for the PromotionRefusedCandidateBehind Event; keeps is the old primary
// whose writes were to go back (CandidateNotCaughtUpError.Keeps), and
// keepsReleased whether its release confirmed it.
func catchUpOldPrimaryOutcomeText(outcome, keeps string, keepsReleased bool) string {
	switch outcome {
	case OldPrimaryUnfenced:
		return "unfenced and serving writes again"
	case OldPrimaryLeftFenced:
		return "left fenced: it was read-only before the failover fenced it"
	case OldPrimaryLeftFencedBesideAnother:
		if !keepsReleased {
			return fmt.Sprintf("left fenced: it was writable, and so was old primary %s, whose release did not unfence it "+
				"(see the operator log); neither holds writes, and neither is to be recloned before their transactions are compared", keeps)
		}
		return fmt.Sprintf("left fenced: it was writable, and old primary %s got its writes back", keeps)
	default:
		return "not unfenced (see the operator log: it restarted, lost transactions, or the unfence failed)"
	}
}
