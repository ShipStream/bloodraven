package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// UpdatePhase tracks the current phase of an ordered update; it is
// status.updatePhase.
type UpdatePhase = v1beta1.UpdatePhase

// UpdatePhaseNone means no ordered update is running. An update that
// finishes returns to it directly, so no status write carries a
// completed-update phase.
const UpdatePhaseNone UpdatePhase = ""

// UpdateController manages ordered rolling updates for a MysqlFailoverGroup.
// It ensures updates are applied replica-first, then failover, then old primary,
// to avoid simultaneous downtime of both DCs.
type UpdateController struct {
	failover *FailoverController
	logger   *slog.Logger
	clock    clock.Clock

	// Recheck the active site's live drift before fencing it. An online
	// filesystem expansion can finish while followers are being rolled.
	confirmActiveDrift func(context.Context, string) (bool, error)

	// tickInterval controls how often waitForReplicaReady / waitForSiteReady poll.
	// Exposed for tests; production code uses 5s.
	tickInterval time.Duration

	// failFastDuration is how long waitForReplicaReady tolerates a writable standby
	// with no replication source before aborting. Derived at call time from
	// tickInterval so the threshold scales with the polling cadence.
	failFastDuration time.Duration

	// primaryLossWindow is how long the active primary may stay unreachable
	// during a follower wait before the ordered update aborts.
	primaryLossWindow time.Duration

	// rolledSiteTimeout bounds each wait for a site ExecuteTargets rolled:
	// its MySQL to replicate and its new pod to be Ready. Exposed for
	// tests; production uses 5 minutes.
	rolledSiteTimeout time.Duration

	// The planned pre-flush's bounds (updater_preflush.go). Zero values
	// use the defaults; tests shorten them.
	preflushBudget          time.Duration
	preflushPollInterval    time.Duration
	preflushCleanBytes      uint64
	preflushCleanProjection time.Duration
	preflushPlateauWindow   time.Duration

	// handoff bounds the maintenance handoff of the active site. Zero
	// values use the ExecuteHandoff defaults; tests shorten them.
	handoff HandoffOptions
	// handoffHooks are the topology manager's hooks into every handoff
	// (SetHandoffHooks).
	handoffHooks HandoffHooks

	mu       sync.Mutex
	phase    UpdatePhase
	updating bool
	// handoffs counts the entries into the Failover phase (HandoffPhase).
	handoffs uint64
	// onPhase, when set (tests), sees every phase setPhase stores.
	onPhase func(UpdatePhase)

	// replicaStartGate, when set, runs a replication start on a site
	// unless an in-place restore holds that site's replication (see
	// TopologyManager.withReplicaStartGate). Set once by the topology
	// manager before the updater runs.
	replicaStartGate func(site string, start func() error) error

	// rejoinCheck, when set, compares a site whose replication the update
	// is about to start with the source it will replicate from, and
	// returns an error when the site lacks transactions it issued itself
	// (TopologyManager.refuseRejoinWithoutOwnTransactions): a site the
	// update just restarted may have come back on an older volume. Set
	// once by the topology manager before the updater runs.
	rejoinCheck func(ctx context.Context, site string, replica, source mysql.Checker) error
}

// SetReplicaStartGate installs the restore hold gate for replication
// starts. Call before the updater runs.
func (u *UpdateController) SetReplicaStartGate(gate func(site string, start func() error) error) {
	u.replicaStartGate = gate
}

// HandoffHooks are the topology manager's hooks into a maintenance handoff
// from source (HandoffOptions.SourceFenced, AfterSourceRelease,
// LeaveSourceHeld, SourceClearsSettledAt, Granting, ObservePromoted and
// ReleaseCheck, with the sites named).
type HandoffHooks struct {
	SourceFenced          func(source string)
	AfterSourceRelease    func(source string)
	LeaveSourceHeld       func(source string)
	SourceClearsSettledAt func(source string) time.Time
	Granting              func(ctx context.Context, site string, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error)
	CheckClear            func(site string) error
	ObservePromoted       func(site string, probe mysql.IdentityProbe, start, end time.Time)
	ProbePeer             func(context.Context, string, mysql.Checker) (bool, error)
	SettleGrant           func(ctx context.Context, source, candidate string)
	ReleaseCheck          func(source string) ReleaseBlockers
}

// SetHandoffHooks installs the topology manager's handoff hooks. Call
// before the updater runs.
func (u *UpdateController) SetHandoffHooks(h HandoffHooks) {
	u.handoffHooks = h
}

// SetReplicaRejoinCheck installs the comparison made before the update
// starts a site's replication. Call before the updater runs.
func (u *UpdateController) SetReplicaRejoinCheck(check func(ctx context.Context, site string, replica, source mysql.Checker) error) {
	u.rejoinCheck = check
}

// gatedReplicaStart runs op, which starts target's replication from
// source, through the replication start gate, after the rejoin check. A
// site with an own-loss report is refused by the gate; one that lost
// transactions since it was last compared (its pod was just replaced) is
// found by the check, which records the report.
func (u *UpdateController) gatedReplicaStart(ctx context.Context, target UpdateTarget, source mysql.Checker, op func() error) error {
	start := func() error {
		if u.rejoinCheck != nil && source != nil && target.Name != "" {
			if err := u.rejoinCheck(ctx, target.Name, target.Checker, source); err != nil {
				return err
			}
		}
		return op()
	}
	if u.replicaStartGate == nil {
		return start()
	}
	return u.replicaStartGate(target.Name, start)
}

// startReplica restarts site's replication from source through the gate.
func (u *UpdateController) startReplica(ctx context.Context, target UpdateTarget, source mysql.Checker) error {
	return u.gatedReplicaStart(ctx, target, source, func() error { return target.Checker.StartReplica(ctx) })
}

// UpdateTarget describes one site in an N-site ordered rollout.
type UpdateTarget struct {
	Name           string
	Host           string
	Checker        mysql.Checker
	Promotable     bool
	Drifted        bool
	ExpectedSource string
	ReplUser       string
	ReplPassword   string
	UseSSL         bool
	// RotationBlocked is true when the site is mid-keyring-rotation.
	// It may still receive a Deployment update as a follower, but it
	// must not be chosen as the handoff target.
	RotationBlocked bool
	// ReclonePending is true when an in-place restore has not recloned
	// the site yet (it holds pre-restore data). Like RotationBlocked, it
	// excludes the site from the handoff.
	ReclonePending bool
	// DivergenceBlocked is true when the site holds transactions the
	// primary lacks (status.sites[].divergentGtid). Promoting it would make
	// that history authoritative, so it is not a handoff target until it
	// is recloned or the primary contains the set. DivergentTransactions
	// and DivergentGtid describe the recorded set for the refusal message.
	DivergenceBlocked     bool
	DivergentTransactions int64
	DivergentGtid         string
	// PodReady reports whether the site's pod for its current pod
	// template is Ready, by PodReadiness's definition: Ready continuously
	// for podStableFor. The MySQL probes cannot tell: they reach MySQL
	// through the -internal Service, which publishes not-ready addresses,
	// so a pod whose sidecar crash-loops still answers them. Nil turns
	// the pod-readiness gate off for this site; production always sets
	// it together with ApplyUpdate.
	PodReady func(context.Context) (PodReadiness, error)
	// SelectorRefused is true when the site's Deployment is refused for
	// its selector (workload_selector.go): the operator cannot update it,
	// so it is never drift, but what template it runs is unknown. It is
	// never taken as running the current template and never chosen as the
	// handoff target.
	SelectorRefused bool
	// HandoffBlocked, when set, reports the site's handoff eligibility
	// (keyring rotation, pending reclone, divergence) at the moment the
	// handoff target is chosen. The flags above are a snapshot taken when
	// the update was planned, which can be minutes older after follower
	// rollouts. Production always sets it; nil skips the live check.
	HandoffBlocked func() error
	// RestoreUnfinished is true on the active site while the group's
	// initFromBackup restore has not succeeded. The site is the seed: its
	// followers, if any, are updated, and it is neither handed off (which
	// would promote a copy of an uncertified load) nor rolled. Its drift
	// stays.
	RestoreUnfinished bool
	// KeyringRollBlocked, when set, reports why the site's pod must not be
	// replaced now: its memory-backed keyring holds keys the new pod would
	// not get (SiteKeyringRollRefusal). It is asked live before a follower
	// is rolled and before the active site is handed off, so a refused
	// active site is never fenced. Production always sets it; nil skips
	// the check (the Deployment write refuses on its own as well).
	KeyringRollBlocked func(context.Context) error
	// CloneRecipient is true when a clone into the site waits for this
	// roll: its keyring must be unsealed (the writable rendering) before
	// CLONE INSTANCE can run, and under OrderedUpdate only this update
	// applies that change. Such a site is rolled even when it is not a
	// direct replica of the active site, as a divergent, broken or empty
	// site being recloned never is: the clone replaces its data, so the
	// roll waits for its pod and a fenced MySQL, not for replication, and
	// never starts replication on it. The keyring roll check applies as
	// for any site, and the site is never the handoff target. See
	// cloneRecipientWriteGate for what is checked at the write.
	CloneRecipient bool
	// CloneRecipientHeld reports that the site's roll waits because its
	// MySQL does not answer. Nil reports nothing beyond the log.
	CloneRecipientHeld func(ctx context.Context, st CloneUnsealRollState, why string)
	// Reseal is true when the site is escrowed after an abandoned clone
	// hold and its pod still runs the writable keyring
	// (UnsealReason=CloneAbandoned): its seal roll is due, and like a
	// clone recipient it is rolled, after the same fence, also when it is
	// not a direct replica, which a divergent recipient never is. The
	// keyring roll check applies as for any site (the running keyring is
	// the escrow it seals against), replication is not started on it, and
	// a site that is not a direct replica is never the handoff target.
	// CloneRecipientValid is then the reseal's check.
	Reseal bool
	// CloneRecipientValid, set with CloneRecipient, is asked right before
	// the site's Deployment is written. It refuses when the clone that
	// waits for the roll was withdrawn or superseded, the active site
	// moved, or the site no longer waits for a roll, and otherwise reports
	// which pods of the site run a mysqld. Nil refuses every roll that
	// rests on CloneRecipient.
	CloneRecipientValid func(context.Context) (CloneUnsealRollState, error)
	// PreflushRestore, when set, returns the dirty-page settings the
	// site's my.cnf configures (configuredDirtyPageSettings; nil fields
	// are restored to the server's defaults). The ordered
	// update pre-flushes a site before it replaces its pod only when this
	// is set (a direct-replica follower, and the old active after the
	// handoff); nil (tests, simulations, RollCloneRecipient) skips the
	// pre-flush. See preflushSite.
	PreflushRestore func(context.Context) (mysql.DirtyPageRestore, error)
	// PreflushObserved, when set, receives every pre-flush result
	// (metrics).
	PreflushObserved func(PreflushResult)
}

// keyringRollProbeTimeout bounds one KeyringRollBlocked check: uncached
// reads of the group, its Deployment, its pods and an escrow Secret, and
// the sidecar's keyring status.
const keyringRollProbeTimeout = 10 * time.Second

// restoreSeedHeldLog says that the active site's update waits for the group's
// initFromBackup restore.
const restoreSeedHeldLog = "ordered update: holding the active site; its initFromBackup restore has not succeeded"

// KeyringRollHeldError reports that the ordered update did not roll sites
// because replacing their pods now would lose keyring keys that only the
// running pods hold (see KeyringRollRefusedError). Nothing was changed on
// those sites and their drift stays queued; the hold ends once the running
// keyring is escrowed and recorded, which the encryption lifecycle does on
// its own.
type KeyringRollHeldError struct {
	Sites   []string
	Reasons []string
}

func (e *KeyringRollHeldError) Error() string {
	return "keyring roll held: " + strings.Join(e.Reasons, "; ")
}

func (e *KeyringRollHeldError) add(site string, err error) {
	e.Sites = append(e.Sites, site)
	e.Reasons = append(e.Reasons, err.Error())
}

// orNil returns e when it holds a site, else nil.
func (e *KeyringRollHeldError) orNil() error {
	if len(e.Sites) == 0 {
		return nil
	}
	return e
}

// keyringRollBlocked runs target's KeyringRollBlocked check, logging a
// refusal. A check that cannot decide refuses as well.
func (u *UpdateController) keyringRollBlocked(ctx context.Context, target UpdateTarget) error {
	if target.KeyringRollBlocked == nil {
		return nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, keyringRollProbeTimeout)
	defer cancel()
	err := target.KeyringRollBlocked(probeCtx)
	if err != nil {
		u.logger.Info("ordered update: holding site; replacing its pod now would lose keyring keys",
			"site", target.Name, "reason", err.Error())
	}
	return err
}

// podReadinessProbeTimeout bounds one pod-readiness probe.
const podReadinessProbeTimeout = 5 * time.Second

// PodNotReadyError reports that the ordered update stopped on a site whose
// pod is not Ready. It rolls no further site and hands nothing off; the
// remaining drift stays queued and the update retries later.
type PodNotReadyError struct {
	Site   string
	Pod    string
	Reason string
	// Rolled is true when this update rolled the site and its new pod did
	// not become Ready afterwards. The site's Deployment carries the new
	// pod template either way, so the site has no spec drift left. False
	// when the site already ran the new template and the update refused
	// to take another site out of service.
	Rolled bool
	// Waited is how long the update waited for the pod; zero when it
	// checked once.
	Waited time.Duration
	// Next names the step the update did not take.
	Next string
	// Err is the underlying failure, if any (a rollout that did not
	// complete, a probe error).
	Err error
}

func (e *PodNotReadyError) Error() string {
	pod := "pod"
	if e.Pod != "" {
		pod = "pod " + e.Pod
	}
	var b strings.Builder
	switch {
	case e.Rolled && e.Waited > 0:
		fmt.Fprintf(&b, "site %s was updated but its %s did not become Ready within %s", e.Site, pod, e.Waited)
	case e.Rolled:
		fmt.Fprintf(&b, "site %s was updated but its %s is not Ready", e.Site, pod)
	default:
		fmt.Fprintf(&b, "site %s already runs the new pod template but its %s is not Ready", e.Site, pod)
	}
	if e.Reason != "" {
		fmt.Fprintf(&b, " (%s)", e.Reason)
	}
	if e.Next != "" {
		fmt.Fprintf(&b, "; not %s", e.Next)
	}
	return b.String()
}

func (e *PodNotReadyError) Unwrap() error { return e.Err }

// NewUpdateController creates a new UpdateController.
func NewUpdateController(failover *FailoverController, logger *slog.Logger) *UpdateController {
	return NewUpdateControllerWithClock(failover, logger, clock.RealClock{})
}

// NewUpdateControllerWithClock creates an UpdateController with an injectable
// clock, for tests and simulations that drive time themselves.
func NewUpdateControllerWithClock(failover *FailoverController, logger *slog.Logger, clk clock.Clock) *UpdateController {
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &UpdateController{
		failover:          failover,
		logger:            logger,
		clock:             clk,
		tickInterval:      5 * time.Second,
		failFastDuration:  30 * time.Second,
		primaryLossWindow: defaultActivePrimaryLossWindow,
		rolledSiteTimeout: 5 * time.Minute,

		preflushBudget:          defaultPreflushBudget,
		preflushPollInterval:    defaultPreflushPollInterval,
		preflushCleanBytes:      defaultPreflushCleanBytes,
		preflushCleanProjection: defaultPreflushCleanProjection,
		preflushPlateauWindow:   defaultPreflushPlateauWindow,
	}
}

func (u *UpdateController) clk() clock.Clock {
	if u.clock == nil {
		return clock.RealClock{}
	}
	return u.clock
}

// IsUpdating returns true if an ordered update is in progress.
func (u *UpdateController) IsUpdating() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.updating
}

// Phase returns the current update phase.
func (u *UpdateController) Phase() UpdatePhase {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.phase
}

// Execute performs an ordered update. It should be called when a spec drift is detected.
// activeSiteName and standbySiteName identify which site is currently active/standby.
// standbyChecker and activeChecker are the MySQL connections for each site.
// applyUpdate is a callback that applies the spec change to a specific site's deployment.
//
// Execute is the original two-site path. The operator runs ExecuteTargets;
// only tests call Execute. It has none of ExecuteTargets' later gates (the
// pod-readiness gate, direct-source checks, the old-active GTID check), so
// new callers must use ExecuteTargets.
func (u *UpdateController) Execute(ctx context.Context,
	activeSiteName, standbySiteName string,
	standbyChecker, activeChecker mysql.Checker,
	applyUpdate func(ctx context.Context, siteName string) error) error {

	// Precondition: refuse to start if the standby is not actually replicating.
	// Runs before u.updating=true so an aborted attempt leaves no lock state behind.
	// A probe error is tolerated — the standby may be briefly unreachable; let the
	// rest of the flow discover that rather than adding a new transient-error path.
	// Each probe is bounded independently so a hung MySQL cannot stall the reconciler.
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	if ro, err := standbyChecker.CheckReadOnly(probeCtx); err == nil {
		if !ro {
			cancel()
			return fmt.Errorf("precondition: standby %s is writable; refusing to start ordered update", standbySiteName)
		}
		if rs, err := standbyChecker.ShowReplicaStatus(probeCtx); err == nil {
			if rs == nil || !rs.IORunning || !rs.SQLRunning || rs.SourceHost == "" {
				cancel()
				return fmt.Errorf("precondition: standby %s is not replicating", standbySiteName)
			}
		}
	}
	cancel()

	u.mu.Lock()
	if u.updating {
		u.mu.Unlock()
		return fmt.Errorf("update already in progress")
	}
	u.updating = true
	u.mu.Unlock()

	defer func() {
		u.mu.Lock()
		u.updating = false
		u.phase = UpdatePhaseNone
		u.mu.Unlock()
	}()

	// Phase 1: Update standby site
	u.setPhase(v1beta1.UpdatePhaseUpdateReplica)
	u.logger.Info("ordered update: updating standby", "site", standbySiteName)
	if err := applyUpdate(ctx, standbySiteName); err != nil {
		return fmt.Errorf("update standby deployment: %w", err)
	}

	// Phase 2: Wait for standby to be ready and replication caught up
	u.setPhase(v1beta1.UpdatePhaseWaitReplica)
	u.logger.Info("ordered update: waiting for standby to be ready", "site", standbySiteName)
	if err := u.waitForReplicaReady(ctx, UpdateTarget{Name: standbySiteName, Checker: standbyChecker}, activeChecker, 5*time.Minute); err != nil {
		return fmt.Errorf("wait for standby ready: %w", err)
	}

	// Phase 3: Hand off to the (now-updated) standby
	u.setPhase(v1beta1.UpdatePhaseFailover)
	u.logger.Info("ordered update: failing over to updated standby", "site", standbySiteName)
	handoffOpts := u.withHandoffHooks(u.handoffOptions(), activeSiteName, standbySiteName)
	handoffOpts.SourceSite = activeSiteName
	if _, err := u.failover.ExecuteHandoff(ctx, standbyChecker, activeChecker, standbySiteName, handoffOpts); err != nil {
		return fmt.Errorf("failover during update: %w", err)
	}

	// Phase 4: Update the old active (now a standby)
	u.setPhase(v1beta1.UpdatePhaseUpdateOldPrimary)
	u.logger.Info("ordered update: updating old active", "site", activeSiteName)
	if err := applyUpdate(ctx, activeSiteName); err != nil {
		return fmt.Errorf("update old active deployment: %w", err)
	}

	// Phase 5: Wait for old active to be ready
	u.setPhase(v1beta1.UpdatePhaseWaitOldPrimary)
	u.logger.Info("ordered update: waiting for old active to be ready", "site", activeSiteName)
	if err := u.waitForSiteReady(ctx, activeChecker, 5*time.Minute); err != nil {
		u.logger.Warn("old active not ready after update, continuing", "site", activeSiteName, "error", err)
	}

	u.setPhase(UpdatePhaseNone)
	u.logger.Info("ordered update complete")
	return nil
}

// ExecuteTargets updates every drifted follower sequentially, then updates the
// active site only after handing authority to a healthy promotable standby.
// The returned names completed successfully and may be removed from drift;
// they include an active site whose recheck before the handoff found it
// no longer differs.
//
// A rolled site counts as done only once its MySQL replicates directly from
// the primary and its new pod is Ready, which the probe reports only for a
// pod Ready continuously for podStableFor. Before it takes any site out of
// service (rolling a follower, handing off the active site) the update also
// requires every site that already runs the new pod template to have a
// Ready pod, so a template that breaks pods stops at the first site it
// broke, in this run or an earlier one. Such a stop returns an error that
// wraps a *PodNotReadyError.
//
// A site whose KeyringRollBlocked check refuses is not rolled: a follower
// is skipped and the others are still rolled, an active site is neither
// handed off nor rolled. The update then returns a *KeyringRollHeldError
// (unless it stopped for another reason first), and their drift stays.
func (u *UpdateController) ExecuteTargets(ctx context.Context, active UpdateTarget, followers []UpdateTarget,
	applyUpdate func(context.Context, string) error, onPromoted func(string, string) error) (processed []string, err error) {
	u.mu.Lock()
	if u.updating {
		u.mu.Unlock()
		return nil, fmt.Errorf("update already in progress")
	}
	u.updating = true
	u.mu.Unlock()
	defer func() {
		u.mu.Lock()
		u.updating = false
		u.phase = UpdatePhaseNone
		u.mu.Unlock()
	}()

	onTemplate := sitesOnTemplate(active, followers)
	held := &KeyringRollHeldError{}
	cloneHeld := &CloneRecipientHeldError{}
	for _, follower := range followers {
		if !follower.Drifted {
			continue
		}
		direct := u.requireDirectReplica(ctx, follower)
		if direct != nil {
			// A follower seen writable is never rolled as a clone
			// recipient, whatever a later probe says.
			if !(follower.CloneRecipient || follower.Reseal) || errors.Is(direct, errFollowerWritable) {
				u.logger.Warn("ordered update: retaining unsafe follower drift", "site", follower.Name, "error", direct)
				continue
			}
		}
		if err := u.keyringRollBlocked(ctx, follower); err != nil {
			held.add(follower.Name, err)
			continue
		}
		if err := u.requirePodsReady(ctx, onTemplate, "updating follower "+follower.Name); err != nil {
			return processed, err
		}
		if direct != nil {
			var unanswered *followerProbeError
			fence, err := u.cloneRecipientWriteGate(ctx, follower, !errors.As(direct, &unanswered))
			if errors.Is(err, errCloneRecipientUnreachable) {
				cloneHeld.add(follower.Name, err)
				continue
			}
			if err != nil {
				u.logger.Warn("ordered update: retaining clone recipient drift", "site", follower.Name, "error", err)
				continue
			}
			u.setPhase(v1beta1.UpdatePhaseUpdateReplica)
			if follower.Reseal {
				u.logger.Info("ordered update: resealing a site whose clone did not complete; it is not a direct replica",
					"site", follower.Name, "reason", direct.Error(), "fence", fence)
			} else {
				u.logger.Info("ordered update: updating clone recipient that is not a direct replica",
					"site", follower.Name, "reason", direct.Error(), "fence", fence)
			}
		} else {
			u.setPhase(v1beta1.UpdatePhaseUpdateReplica)
			u.logger.Info("ordered update: updating follower", "site", follower.Name)
		}
		// One watch of the primary's writability spans the rollout and the
		// wait that follows, so its loss window does not restart between
		// them.
		watch := u.newPrimaryWatch(active.Checker)
		// A direct replica is pre-flushed first, under the same watch. A
		// clone recipient or a resealed site is not: its data is replaced
		// or it is not replicating, and its MySQL may not answer.
		apply := func() error { return u.applyWatchingPrimary(ctx, follower.Name, watch, applyUpdate) }
		if direct == nil {
			// The pre-flush can take minutes: the checks above run again
			// after it, before the Deployment write.
			recheck := func(c context.Context) error {
				if err := u.requireDirectReplica(c, follower); err != nil {
					return err
				}
				return u.requirePodsReady(c, onTemplate, "updating follower "+follower.Name)
			}
			apply = func() error { return u.applyWatchingPrimaryPreflushed(ctx, follower, watch, recheck, applyUpdate) }
		}
		if err := apply(); err != nil {
			if errors.Is(err, errActivePrimaryLost) {
				return processed, fmt.Errorf("update follower %s: %w", follower.Name, err)
			}
			var recheck *preflushRecheckError
			if errors.As(err, &recheck) {
				// As the checks before the pre-flush would have: a pod on
				// the template that is not Ready stops the update, and a
				// follower that is no longer a fenced direct replica
				// keeps its drift.
				var notReady *PodNotReadyError
				if errors.As(recheck.Err, &notReady) {
					return processed, recheck.Err
				}
				u.logger.Warn("ordered update: retaining unsafe follower drift", "site", follower.Name, "error", recheck.Err)
				continue
			}
			return processed, fmt.Errorf("update follower %s: %w", follower.Name, u.rolloutError(ctx, follower, err))
		}
		u.setPhase(v1beta1.UpdatePhaseWaitReplica)
		if direct != nil {
			if err := u.waitForRolledCloneRecipient(ctx, follower, watch, u.rolledSiteTimeout); err != nil {
				return processed, fmt.Errorf("wait for clone recipient %s: %w", follower.Name, err)
			}
		} else if err := u.waitForRolledSiteWatched(ctx, follower, follower.ExpectedSource, active.Checker, watch, u.rolledSiteTimeout); err != nil {
			return processed, fmt.Errorf("wait for follower %s: %w", follower.Name, err)
		}
		processed = append(processed, follower.Name)
		onTemplate = append(onTemplate, follower)
	}

	if !active.Drifted {
		u.setPhase(UpdatePhaseNone)
		return processed, heldError(held, cloneHeld)
	}
	if active.RestoreUnfinished {
		u.logger.Info(restoreSeedHeldLog, "active", active.Name, "driftSites", []string{active.Name})
		u.setPhase(UpdatePhaseNone)
		return processed, heldError(held, cloneHeld)
	}
	// Before the handoff: an active site whose pod must not be replaced
	// is not fenced or handed off for an update that could not roll it.
	if err := u.keyringRollBlocked(ctx, active); err != nil {
		held.add(active.Name, err)
		u.setPhase(UpdatePhaseNone)
		return processed, held
	}

	// The handoff is where the active site leaves service, and the
	// standby it picks must itself be Ready: it runs the new template,
	// either from the start or because it was just rolled.
	if err := u.requirePodsReady(ctx, onTemplate, "handing off the active site "+active.Name); err != nil {
		return processed, err
	}

	processedFollowers := make(map[string]struct{}, len(processed))
	for _, name := range processed {
		processedFollowers[name] = struct{}{}
	}
	var handoff *UpdateTarget
	var rotatingStandby, pendingStandby, divergentStandby, liveBlocked, refusedStandby, cloneStandby []string
	for i := range followers {
		if !followers[i].Promotable {
			continue
		}
		if followers[i].CloneRecipient {
			cloneStandby = append(cloneStandby, followers[i].Name)
			continue
		}
		if followers[i].SelectorRefused {
			refusedStandby = append(refusedStandby, followers[i].Name)
			continue
		}
		if followers[i].RotationBlocked {
			rotatingStandby = append(rotatingStandby, followers[i].Name)
			continue
		}
		if followers[i].ReclonePending {
			pendingStandby = append(pendingStandby, followers[i].Name)
			continue
		}
		if followers[i].DivergenceBlocked {
			divergentStandby = append(divergentStandby, divergentStandbyMessage(followers[i]))
			continue
		}
		if followers[i].HandoffBlocked != nil {
			if err := followers[i].HandoffBlocked(); err != nil {
				liveBlocked = append(liveBlocked, err.Error())
				continue
			}
		}
		if followers[i].Drifted {
			if _, updated := processedFollowers[followers[i].Name]; !updated {
				continue
			}
		}
		if err := u.requireDirectReplica(ctx, followers[i]); err == nil {
			handoff = &followers[i]
			break
		}
	}
	if handoff == nil {
		if len(held.Sites) > 0 {
			// The standby the handoff needs is still on the old template,
			// held for its keyring; the hold ends on its own.
			return processed, held
		}
		if len(cloneHeld.Sites) > 0 {
			// The only would-be standby is a clone recipient held for
			// its MySQL not answering: report the hold, not a failure.
			return processed, cloneHeld
		}
		if len(rotatingStandby) > 0 {
			return processed, fmt.Errorf("no healthy promotable standby available for active-site update: %s mid-keyring-rotation (UnsealReason=Rotation); finish the rotation before this site can be promoted", strings.Join(rotatingStandby, ", "))
		}
		if len(pendingStandby) > 0 {
			return processed, fmt.Errorf("no healthy promotable standby available for active-site update: %s pending post-restore reclone; wait for status.restoreReclones to drain", strings.Join(pendingStandby, ", "))
		}
		if len(divergentStandby) > 0 {
			return processed, fmt.Errorf("no healthy promotable standby available for active-site update: %s", strings.Join(divergentStandby, "; "))
		}
		if len(liveBlocked) > 0 {
			return processed, fmt.Errorf("no healthy promotable standby available for active-site update: %s", strings.Join(liveBlocked, "; "))
		}
		if len(refusedStandby) > 0 {
			return processed, fmt.Errorf("no healthy promotable standby available for active-site update: the Deployment of %s is refused for its selector (WorkloadSelectorMismatch); delete it and the operator re-creates it", strings.Join(refusedStandby, ", "))
		}
		if len(cloneStandby) > 0 {
			return processed, fmt.Errorf("no healthy promotable standby available for active-site update: %s waits to be recloned; the active site is updated after the clone", strings.Join(cloneStandby, ", "))
		}
		return processed, fmt.Errorf("no healthy promotable standby available for active-site update")
	}
	if handoff.Host == "" {
		return processed, fmt.Errorf("promotable standby %s has no replication host", handoff.Name)
	}

	if u.confirmActiveDrift != nil {
		needed, err := u.confirmActiveDrift(ctx, active.Name)
		if err != nil {
			return processed, err
		}
		if !needed {
			// Nothing is left to apply to it, so it leaves the drift set
			// with the followers instead of starting the next attempt.
			u.logger.Info("ordered update: active site no longer needs an update; skipping its handoff", "site", active.Name)
			return append(processed, active.Name), heldError(held, cloneHeld)
		}
	}
	u.setPhase(v1beta1.UpdatePhaseFailover)
	// The active site is healthy, so this is a maintenance handoff, not an
	// emergency: promote only a standby that provably holds every
	// transaction the fenced source committed. On failure the source has its
	// writes back and the active drift stays queued for a later attempt.
	opts := u.withHandoffHooks(u.handoffOptions(), active.Name, handoff.Name)
	opts.SourceSite = active.Name
	opts.RestoreReplication = mysql.ReplicationSourceOpts{
		Host: handoff.ExpectedSource, User: active.ReplUser, Password: active.ReplPassword, UseSSL: active.UseSSL,
	}
	promotionGTID, err := u.failover.ExecuteHandoff(ctx, handoff.Checker, active.Checker, handoff.Name, opts)
	if err != nil {
		var attempted *HandoffWriteAttemptedError
		if errors.As(err, &attempted) && onPromoted != nil && u.handoffCandidateWritable(ctx, handoff.Checker, handoff.Name) {
			// read_only=OFF applied although it returned an error: the
			// handoff happened. Record it (failover record, cooldown,
			// watermark, DNS) before reporting the error; otherwise the
			// manager adopts the writable standby with no record and a
			// later failover is not held by the anti-flap cooldown.
			u.logger.Warn("ordered update: handoff promotion returned an error but the standby is writable; recording the handoff",
				"site", handoff.Name, "error", attempted.Err)
			if recordErr := onPromoted(handoff.Name, attempted.PromotionGtid); recordErr != nil {
				return processed, errors.Join(err, recordErr)
			}
		}
		return processed, fmt.Errorf("failover during update: %w", err)
	}
	// ExecuteHandoff has already moved MySQL authority. Record that change
	// before the confirmation probe so a transient probe failure cannot leave
	// controller status pointing at the old primary.
	if onPromoted != nil {
		// A pooled writable read could reach a replacement. A disputed
		// identity must stop the rollout while the old primary is fenced.
		if err := onPromoted(handoff.Name, promotionGTID); err != nil {
			return processed, err
		}
	}
	readOnly, err := handoff.Checker.CheckReadOnly(ctx)
	if err != nil || readOnly {
		return processed, fmt.Errorf("updated standby %s was not confirmed writable after handoff", handoff.Name)
	}
	u.setPhase(v1beta1.UpdatePhaseUpdateOldPrimary)
	newPrimary := u.newPrimaryWatch(handoff.Checker)
	// The old active is pre-flushed only now: after the handoff and the
	// confirmation that the new primary is writable, so the write pause is
	// unchanged, under the new primary's watch. It is fenced and out of
	// service meanwhile, up to the pre-flush budget longer.
	// The pods of the sites on the template are checked again after the
	// pre-flush, as before the handoff.
	oldActiveRecheck := func(c context.Context) error {
		return u.requirePodsReady(c, onTemplate, "updating old active "+active.Name)
	}
	if err := u.applyWatchingPrimaryPreflushed(ctx, active, newPrimary, oldActiveRecheck, applyUpdate); err != nil {
		if errors.Is(err, errActivePrimaryLost) {
			return processed, fmt.Errorf("update old active %s: %w", active.Name, err)
		}
		var recheck *preflushRecheckError
		if errors.As(err, &recheck) {
			return processed, recheck.Err
		}
		return processed, fmt.Errorf("update old active %s: %w", active.Name, u.rolloutError(ctx, active, err))
	}
	if err := u.requireOldActiveContained(ctx, active, *handoff); err != nil {
		return processed, err
	}
	// Through the gate, after the comparison with the new primary: the
	// old active's pod was just replaced, and one that came back without
	// transactions it issued is not rejoined by replication. It stays
	// fenced without a channel, and old-primary recovery takes it from
	// there once the update has ended.
	if err := u.gatedReplicaStart(ctx, active, handoff.Checker, func() error {
		return u.failover.RecoverOldPrimary(ctx, active.Checker, handoff.Host, active.ReplUser, active.ReplPassword, active.UseSSL)
	}); err != nil {
		return processed, fmt.Errorf("configure old active %s as replica of %s: %w", active.Name, handoff.Name, err)
	}
	u.setPhase(v1beta1.UpdatePhaseWaitOldPrimary)
	// The new primary is the source now. If it dies while the old active
	// catches up, end the update so emergency failover is not held off for
	// the full wait.
	if err := u.waitForRolledSiteWatched(ctx, active, handoff.Host, handoff.Checker, newPrimary, u.rolledSiteTimeout); err != nil {
		return processed, fmt.Errorf("wait for old active %s to replicate from %s: %w", active.Name, handoff.Name, err)
	}
	processed = append(processed, active.Name)
	u.setPhase(UpdatePhaseNone)
	return processed, heldError(held, cloneHeld)
}

// requireOldActiveContained refuses to repoint the old active at the new
// primary unless the new primary has executed every transaction the old
// active holds. ExecuteHandoff already proved that on the fenced set before
// promoting, so this is defense in depth for the step issue #202 went wrong
// at: CHANGE REPLICATION SOURCE on a site with transactions its new source
// lacks leaves them as errant GTIDs on a replica whose threads look
// healthy. The replica GTID audit reports such a replica, but only once the
// update has ended (it does not run during one), and until then the site
// counts as a clean replica. Left fenced with no replication channel, the
// site goes to old-primary recovery instead, which compares the sets and
// reports any divergence (status.sites[].divergentGtid). A failed fence or
// a GTID set that cannot be read or parsed also refuses.
//
// The old active is fenced again before its set is read. Its pod was just
// replaced and mysqld boots with read_only only, so without the fence a
// privileged write could land after the read and before RecoverOldPrimary
// fences it, pass the comparison, and be left as an errant GTID. The fence
// also keeps a refused site fenced.
func (u *UpdateController) requireOldActiveContained(ctx context.Context, active, handoff UpdateTarget) error {
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		return active.Checker.SetSuperReadOnly(probeCtx, true)
	}); err != nil {
		return fmt.Errorf("fence old active %s before repointing it at %s: %w", active.Name, handoff.Name, err)
	}
	oldRaw, oldSet, err := readGTIDSetRaw(ctx, active.Checker)
	if err != nil {
		return fmt.Errorf("read old active %s GTID set before repointing it at %s: %w", active.Name, handoff.Name, err)
	}
	newRaw, newSet, err := readGTIDSetRaw(ctx, handoff.Checker)
	if err != nil {
		return fmt.Errorf("read new primary %s GTID set before repointing %s: %w", handoff.Name, active.Name, err)
	}
	divergent := oldSet.Subtract(newSet)
	if divergent.IsEmpty() {
		return nil
	}
	err = fmt.Errorf("old active %s has %d transactions new primary %s lacks (%s); left fenced for old-primary recovery to report",
		active.Name, divergent.TransactionCount(), handoff.Name, truncateGtidHint(divergent.String()))
	u.logger.Error("ordered update: old active has transactions the new primary lacks; not repointing it",
		"site", active.Name, "newPrimary", handoff.Name,
		"divergentTransactions", divergent.TransactionCount(),
		"divergentGtid", truncateGtidSet(divergent.String()),
		"oldPrimaryGtid", oldRaw,
		"newPrimaryGtid", newRaw,
		"error", err)
	return err
}

// divergentStandbyMessage explains why a standby with recorded divergence
// cannot take the active site's role.
func divergentStandbyMessage(t UpdateTarget) string {
	return fmt.Sprintf("%s is divergent (%d transactions the primary lacks); reclone or reconcile before the active site can be updated",
		t.Name, t.DivergentTransactions)
}

// handoffWritableProbeAttempts bounds the probes that decide whether a
// handoff whose read_only=OFF returned an error made the candidate writable.
const handoffWritableProbeAttempts = 3

// handoffCandidateWritable reports whether the candidate answers
// read_only=OFF, on the pooled checker (the pinned promotion session may be
// what failed) and a context detached from the update's cancellation. Only
// positive evidence counts: a candidate that stays unreadable is not
// recorded as promoted, and the next poll observes it.
func (u *UpdateController) handoffCandidateWritable(ctx context.Context, candidate mysql.Checker, name string) bool {
	probeCtx := context.WithoutCancel(ctx)
	var lastErr error
	for attempt := 0; attempt < handoffWritableProbeAttempts; attempt++ {
		if attempt > 0 {
			t := u.clk().NewTimer(u.handoffOptions().withDefaults().PollInterval)
			<-t.C()
			t.Stop()
		}
		var ro bool
		lastErr = withMySQLSafetyTimeout(probeCtx, func(c context.Context) error {
			var err error
			ro, err = candidate.CheckReadOnly(c)
			return err
		})
		if lastErr == nil {
			return !ro
		}
	}
	u.logger.Warn("ordered update: could not read the standby's read_only after a failed handoff promotion",
		"site", name, "error", lastErr)
	return false
}

// handoffOptions returns the handoff budgets, watching the source with
// the same loss window as the follower waits.
func (u *UpdateController) handoffOptions() HandoffOptions {
	opts := u.handoff
	if opts.SourceLossWindow <= 0 {
		opts.SourceLossWindow = u.primaryLossWindow
	}
	if opts.Clock == nil {
		opts.Clock = u.clk()
	}
	return opts
}

// withHandoffHooks binds the topology manager's hooks to a handoff from
// source to candidate.
func (u *UpdateController) withHandoffHooks(opts HandoffOptions, source, candidate string) HandoffOptions {
	h := u.handoffHooks
	if h.SourceFenced != nil && opts.SourceFenced == nil {
		opts.SourceFenced = func() { h.SourceFenced(source) }
	}
	if h.AfterSourceRelease != nil && opts.AfterSourceRelease == nil {
		opts.AfterSourceRelease = func() { h.AfterSourceRelease(source) }
	}
	if h.LeaveSourceHeld != nil && opts.LeaveSourceHeld == nil {
		opts.LeaveSourceHeld = func() { h.LeaveSourceHeld(source) }
	}
	if h.SourceClearsSettledAt != nil && opts.SourceClearsSettledAt == nil {
		opts.SourceClearsSettledAt = func() time.Time { return h.SourceClearsSettledAt(source) }
	}
	if h.Granting != nil && opts.Granting == nil {
		opts.Granting = func(ctx context.Context, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error) {
			return h.Granting(ctx, candidate, sess, recheck)
		}
	}
	if h.CheckClear != nil && opts.CheckClear == nil {
		opts.CheckClear = func() error { return h.CheckClear(candidate) }
	}
	if h.ObservePromoted != nil && opts.ObservePromoted == nil {
		opts.ObservePromoted = func(probe mysql.IdentityProbe, start, end time.Time) { h.ObservePromoted(candidate, probe, start, end) }
	}
	if opts.ProbePeer == nil && h.ProbePeer != nil {
		opts.ProbePeer = func(ctx context.Context, site string, db mysql.Checker) (bool, error) {
			ro, err := h.ProbePeer(ctx, site, db)
			if err == nil && ro && h.SettleGrant != nil {
				h.SettleGrant(ctx, source, site)
			}
			return ro, err
		}
	}
	if h.ReleaseCheck != nil && opts.ReleaseCheck == nil {
		opts.ReleaseCheck = func() ReleaseBlockers { return h.ReleaseCheck(source) }
	}
	return opts
}

// errFollowerWritable is the requireDirectReplica refusal of a follower
// that answered writable.
var errFollowerWritable = errors.New("follower is writable")

// CloneRecipientHeldError reports that the ordered update did not roll
// clone recipients because their MySQL does not answer
// (cloneRecipientWriteGate).
// Nothing was changed on them; their drift stays queued and the update
// retries after cloneRecipientHoldRetry.
type CloneRecipientHeldError struct {
	Sites   []string
	Reasons []string
}

func (e *CloneRecipientHeldError) Error() string {
	return "clone recipient roll held: " + strings.Join(e.Reasons, "; ")
}

func (e *CloneRecipientHeldError) add(site string, err error) {
	e.Sites = append(e.Sites, site)
	e.Reasons = append(e.Reasons, err.Error())
}

func (e *CloneRecipientHeldError) orNil() error {
	if len(e.Sites) == 0 {
		return nil
	}
	return e
}

// errCloneRecipientUnreachable marks a cloneRecipientWriteGate refusal of a
// recipient whose MySQL does not answer.
var errCloneRecipientUnreachable = errors.New("clone recipient does not answer")

// heldError is the hold an attempt that rolled what it could reports:
// keyring holds first (they end within seconds), then clone recipients.
func heldError(keyring *KeyringRollHeldError, clone *CloneRecipientHeldError) error {
	if err := keyring.orNil(); err != nil {
		return err
	}
	return clone.orNil()
}

// RollCloneRecipient rolls the Deployment of target, a clone recipient
// (UpdateTarget.CloneRecipient), on its own: no other site is rolled or
// handed off, and replication is not started on it. It is the keyring roll
// of the administrator's reclone that supersedes an emergency promotion
// attempt (attempt_reclone_exit_roll.go), which the ordered update cannot
// make: it needs an active site, and the attempt's hold refuses its claim.
// It runs as ExecuteTargets does for such a follower, under the same
// exclusion (u.updating): the keyring roll check, then
// cloneRecipientWriteGate (the recipient fenced on one pinned session,
// target.CloneRecipientValid asked, the fence confirmed again), then the
// write and the wait for the rolled pod and a read-only MySQL. primary,
// when not nil, is the writable donor: the roll ends, as an ordered
// update's does, once it has not been confirmed writable for the primary
// loss window. A held roll returns KeyringRollHeldError or
// CloneRecipientHeldError.
func (u *UpdateController) RollCloneRecipient(ctx context.Context, target UpdateTarget, primary mysql.Checker,
	applyUpdate func(context.Context, string) error) error {
	u.mu.Lock()
	if u.updating {
		u.mu.Unlock()
		return fmt.Errorf("update already in progress")
	}
	u.updating = true
	u.mu.Unlock()
	defer func() {
		u.mu.Lock()
		u.updating = false
		u.phase = UpdatePhaseNone
		u.mu.Unlock()
	}()
	if err := u.keyringRollBlocked(ctx, target); err != nil {
		held := &KeyringRollHeldError{}
		held.add(target.Name, err)
		return held
	}
	// The recipient answered SQL in this poll (the exit needs it to): it
	// is never rolled unfenced.
	fence, err := u.cloneRecipientWriteGate(ctx, target, true)
	if errors.Is(err, errCloneRecipientUnreachable) {
		held := &CloneRecipientHeldError{}
		held.add(target.Name, err)
		return held
	}
	if err != nil {
		return err
	}
	u.setPhase(v1beta1.UpdatePhaseUpdateReplica)
	u.logger.Info("reclone of the emergency promotion attempt's candidate: fenced; rolling its pod",
		"site", target.Name, "fence", fence)
	watch := u.newPrimaryWatch(primary)
	if err := u.applyWatchingPrimary(ctx, target.Name, watch, applyUpdate); err != nil {
		if errors.Is(err, errActivePrimaryLost) {
			return fmt.Errorf("update clone recipient %s: %w", target.Name, err)
		}
		return fmt.Errorf("update clone recipient %s: %w", target.Name, u.rolloutError(ctx, target, err))
	}
	u.setPhase(v1beta1.UpdatePhaseWaitReplica)
	if err := u.waitForRolledCloneRecipient(ctx, target, watch, u.rolledSiteTimeout); err != nil {
		return fmt.Errorf("wait for clone recipient %s: %w", target.Name, err)
	}
	return nil
}

// cloneRecipientWriteGate decides, right before the ordered update writes
// its Deployment, whether a clone recipient that is not a direct replica
// (UpdateTarget.CloneRecipient) may be rolled, and returns how it was
// fenced ("super_read_only", or "none (...)" for a recipient with no
// mysqld, below). The caller writes the Deployment as soon as it returns.
//
// A recipient whose MySQL answers is fenced on one pinned session, so every
// statement reaches the same server: its @@server_uuid is read, a
// writable answer refuses, super_read_only=ON is set and @@super_read_only
// read back. The clone that waits for the roll is then confirmed to still
// stand (UpdateTarget.CloneRecipientValid), and last, on the same session,
// @@super_read_only and @@server_uuid are read again: the fence must still
// hold on the server that was fenced. Any failure on the session after it
// answered refuses.
//
// A recipient whose MySQL does not answer cannot be fenced, and nothing the
// operator can read proves its mysqld stopped: an unready pod still takes
// connections through the -internal Service, which publishes not-ready
// addresses, pod and node status are reports an isolated host can outlive,
// and a host can keep serving after its Node object is deleted. Its roll
// is held: the refusal wraps errCloneRecipientUnreachable, and the update
// reports it (CloneRecipientHeld) and retries; the roll goes ahead once the
// site answers. The exception is a recipient with no server to fence: it
// gave no SQL answer in this attempt, and every pod of it is sealed and
// refused, on its last start, to initialize a data directory that held
// nothing a mysqld writes (CloneUnsealRollState.NeverInitialized, read
// uncached right before the write; podRefusedSealedFirstBoot says what that
// proves and what it assumes). It is rolled unfenced.
//
// answered says that the site's MySQL answered SQL in this attempt already
// (requireDirectReplica read its read_only): a mysqld ran there, so it is
// never rolled unfenced, whatever its pods report.
func (u *UpdateController) cloneRecipientWriteGate(ctx context.Context, target UpdateTarget, answered bool) (string, error) {
	kind := "clone recipient"
	if target.Reseal {
		kind = "resealing site"
	}
	if target.CloneRecipientValid == nil {
		return "", fmt.Errorf("%s %s: nothing confirms it still waits for this roll", kind, target.Name)
	}
	stillStands := func() (CloneUnsealRollState, error) {
		checkCtx, cancel := context.WithTimeout(ctx, keyringRollProbeTimeout)
		defer cancel()
		return target.CloneRecipientValid(checkCtx)
	}
	writable := fmt.Errorf("precondition: %s %s is writable: %w", kind, target.Name, errFollowerWritable)

	var sess mysql.Session
	identity, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (string, error) {
		var perr error
		sess, perr = target.Checker.PinSession(c)
		if perr != nil {
			return "", perr
		}
		snap, perr := sess.ReadGTIDSnapshot(c)
		return snap.ServerUUID, perr
	})
	if sess != nil {
		defer func() { _ = sess.Close() }()
	}
	if err != nil && !errors.Is(err, mysql.ErrSessionUnsupported) {
		return u.unreachableCloneRecipient(target, err, stillStands, answered || sess != nil)
	}
	if err != nil || identity == "" {
		return "", fmt.Errorf("%s %s answers but its server cannot be identified (@@server_uuid: %v)", kind, target.Name, err)
	}
	onSession := func(read func(context.Context) error) error {
		return withMySQLSafetyTimeout(ctx, read)
	}
	var ro bool
	if err := onSession(func(c context.Context) error { var e error; ro, e = sess.CheckReadOnly(c); return e }); err != nil {
		return "", fmt.Errorf("%s %s answers but its read_only could not be read: %w", kind, target.Name, err)
	}
	if !ro {
		return "", writable
	}
	if err := onSession(func(c context.Context) error { return sess.SetSuperReadOnly(c, true) }); err != nil {
		return "", fmt.Errorf("%s %s answers but could not be fenced: %w", kind, target.Name, err)
	}
	confirm := func(when string) error {
		var sro bool
		var snap mysql.GTIDSnapshot
		if err := onSession(func(c context.Context) error {
			var e error
			if sro, e = sess.CheckSuperReadOnly(c); e != nil {
				return e
			}
			snap, e = sess.ReadGTIDSnapshot(c)
			return e
		}); err != nil {
			return fmt.Errorf("%s %s: its fence could not be confirmed %s: %w", kind, target.Name, when, err)
		}
		if !sro {
			return fmt.Errorf("%s %s: super_read_only reads OFF %s", kind, target.Name, when)
		}
		if snap.ServerUUID != identity {
			return fmt.Errorf("%s %s: the server answering is %q, not the %q that was fenced", kind, target.Name, snap.ServerUUID, identity)
		}
		return nil
	}
	if err := confirm("after it was set"); err != nil {
		return "", err
	}
	if _, err := stillStands(); err != nil {
		return "", err
	}
	if err := confirm("before the write"); err != nil {
		return "", err
	}
	return "super_read_only", nil
}

// unreachableCloneRecipient is cloneRecipientWriteGate for a recipient
// whose MySQL did not answer (probeErr): held and reported, and the roll
// goes ahead once it answers. The exception is a clone recipient whose
// every pod proves, read uncached right now, that it never ran a mysqld
// (CloneUnsealRollState.NeverInitialized), and whose MySQL gave no SQL
// answer in this attempt (answered false: neither the replication probe
// nor the session reached a server): it is rolled without a fence.
func (u *UpdateController) unreachableCloneRecipient(target UpdateTarget, probeErr error,
	stillStands func() (CloneUnsealRollState, error), answered bool) (string, error) {
	st, err := stillStands()
	if err != nil {
		return "", err
	}
	if !target.Reseal && !answered && st.NeverInitialized {
		// Every pod of the site proves it never ran a mysqld and never
		// will (podRefusedSealedFirstBoot): there is no server to fence.
		u.logger.Info("ordered update: clone recipient never initialized its data directory on the sealed keyring; rolling it without a fence",
			"site", target.Name, "reason", fmt.Sprintf("its MySQL does not answer (%v)", probeErr), "pods", strings.Join(st.Diagnostics, "; "))
		return "none (no mysqld: data directory never initialized)", nil
	}
	why := fmt.Sprintf("its MySQL does not answer (%v)", probeErr)
	if target.Reseal {
		u.logger.Warn("ordered update: holding the reseal of a site whose clone did not complete; its MySQL does not answer",
			"site", target.Name, "reason", why)
	} else {
		u.logger.Warn("ordered update: holding clone recipient; its MySQL does not answer",
			"site", target.Name, "reason", why, "pods", strings.Join(st.Diagnostics, "; "))
	}
	if target.CloneRecipientHeld != nil {
		target.CloneRecipientHeld(context.WithoutCancel(context.Background()), st, why)
	}
	kind := "clone recipient"
	if target.Reseal {
		kind = "resealing site"
	}
	return "", fmt.Errorf("%s %s: %s: %w", kind, target.Name, why, errCloneRecipientUnreachable)
}

// withMySQLSafetyTimeoutValue is withMySQLSafetyTimeout for a read.
func withMySQLSafetyTimeoutValue[T any](ctx context.Context, read func(context.Context) (T, error)) (T, error) {
	var v T
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		v, err = read(c)
		return err
	})
	return v, err
}

// primaryWatch tracks whether the primary a rolled site depends on is still
// the primary: writable, confirmed by a probe that answered read_only=OFF.
// The ordered update holds the sites while it runs, which holds off
// emergency failover and the re-assert of a fenced primary, so it must end
// once the primary has not been confirmed writable for primaryLossWindow,
// measured in elapsed time across a site's rollout and the wait that
// follows it (one watch spans both). A primary that answers read-only (it
// fenced itself, or was fenced) is not writable, and a probe that does not
// answer counts for no more than the time it took: each is bounded by the
// time left in the window. A probe that finds the primary writable confirms
// it as of its answer, and probes start on a fixed cadence (whileWatching).
type primaryWatch struct {
	primary mysql.Checker
	window  time.Duration
	clock   clock.Clock

	mu         sync.Mutex
	writableAt time.Time
	last       string
	// suspect is set while the latest answered probe found the primary not
	// writable (a failure or read_only=ON), and cleared by one that found
	// it writable; confirmed is closed (and replaced) at each such
	// confirmation (awaitWritable).
	suspect   bool
	confirmed chan struct{}
	// confirmedProbeStart is when the latest probe that found the primary
	// writable was sent (confirmWritable).
	confirmedProbeStart time.Time
}

// watchClockProvider is an optional interface implemented by test/DST clocks
// so primaryWatch's background timer can be tracked separately from the main
// updater goroutine's timers. RealClock does not implement it.
type watchClockProvider interface {
	WatchClock() clock.Clock
}

// newPrimaryWatch starts a watch of primary, taken as writable now; nil
// for a nil primary (nothing is watched).
func (u *UpdateController) newPrimaryWatch(primary mysql.Checker) *primaryWatch {
	if primary == nil {
		return nil
	}
	window := u.primaryLossWindow
	if window <= 0 {
		window = defaultActivePrimaryLossWindow
	}
	clk := u.clk()
	if p, ok := clk.(watchClockProvider); ok {
		clk = p.WatchClock()
	}
	return &primaryWatch{primary: primary, window: window, clock: clk, writableAt: clk.Now(), last: "not probed yet",
		confirmed: make(chan struct{})}
}

// remaining is the time left before the primary counts as lost.
func (w *primaryWatch) remaining() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writableAt.Add(w.window).Sub(w.clock.Now())
}

func (w *primaryWatch) lostErr() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return fmt.Errorf("%w: not confirmed writable for %s (last probe: %s)", errActivePrimaryLost, w.window, w.last)
}

// check probes the primary once and returns errActivePrimaryLost once it
// has not been confirmed writable for the window, or ctx's error when ctx
// ends first. The probe is abandoned when the window closes, even if the
// driver has not returned yet.
func (w *primaryWatch) check(ctx context.Context) error {
	start := w.clock.Now()
	left := w.remaining()
	if left <= 0 {
		return w.lostErr()
	}
	probeCtx, cancel := context.WithTimeout(ctx, min(mysqlSafetyProbeTimeout, left))
	defer cancel()
	type answer struct {
		readOnly bool
		err      error
	}
	answers := make(chan answer, 1)
	go func() {
		ro, err := w.primary.CheckReadOnly(probeCtx)
		answers <- answer{ro, err}
	}()
	var a answer
	select {
	case a = <-answers:
	case <-probeCtx.Done():
		a = answer{err: probeCtx.Err()}
	}
	if ctx.Err() != nil {
		// A cancelled update (shutdown, lost leadership) is not evidence
		// about the primary.
		return ctx.Err()
	}
	w.mu.Lock()
	switch {
	case a.err == nil && !a.readOnly:
		// Confirmed when the answer arrives: a slow probe does not use up
		// the window it confirms.
		w.writableAt, w.last = w.clock.Now(), "writable"
		w.suspect = false
		if start.After(w.confirmedProbeStart) {
			w.confirmedProbeStart = start
		}
		close(w.confirmed)
		w.confirmed = make(chan struct{})
	case a.err == nil:
		w.last, w.suspect = "read_only=ON", true
	default:
		w.last, w.suspect = a.err.Error(), true
	}
	w.mu.Unlock()
	if w.remaining() <= 0 {
		return w.lostErr()
	}
	return nil
}

// awaitWritable returns nil at once unless the latest probe found the
// primary not writable; it then waits for a probe that finds it writable,
// and returns ctx's error if ctx ends first (whileWatching cancels it when
// the loss window closes). It does not move the loss window. A nil watch
// (nothing watched) returns nil.
func (w *primaryWatch) awaitWritable(ctx context.Context) error {
	if w == nil {
		return nil
	}
	for {
		w.mu.Lock()
		suspect, confirmed := w.suspect, w.confirmed
		w.mu.Unlock()
		if !suspect {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-confirmed:
		}
	}
}

// confirmWritable returns once a probe sent at or after the call found the
// primary writable: the one it sends at once or, when that one fails or
// finds it read-only, a later one of the watch's. It returns ctx's error
// if ctx ends first (whileWatching cancels it when the loss window
// closes), and errActivePrimaryLost when the window has already closed.
// It does not move the loss window. A nil watch returns nil.
func (w *primaryWatch) confirmWritable(ctx context.Context) error {
	if w == nil {
		return nil
	}
	since := w.clock.Now()
	if err := w.check(ctx); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		w.mu.Lock()
		done, confirmed := !w.confirmedProbeStart.Before(since), w.confirmed
		w.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-confirmed:
		}
	}
}

// newTimerUntil creates a timer for next, or for when the window closes when
// that is sooner; returns nil when the deadline has already passed.
func (w *primaryWatch) newTimerUntil(next time.Time) clock.Timer {
	d := next.Sub(w.clock.Now())
	if left := w.remaining(); left < d {
		d = left
	}
	if d <= 0 {
		return nil
	}
	return w.clock.NewTimer(d)
}

// waitTimer waits on t (nil: returns ctx.Err() immediately) or ctx.Done().
func (w *primaryWatch) waitTimer(ctx context.Context, t clock.Timer) error {
	if t == nil {
		return ctx.Err()
	}
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}

// whileWatching runs fn while it watches the primary. If the primary is
// lost (primaryWatch.check), fn's context is cancelled and the result is
// errActivePrimaryLost, whatever fn returned. A nil watch runs fn as is.
func (u *UpdateController) whileWatching(ctx context.Context, watch *primaryWatch, fn func(context.Context) error) error {
	if watch == nil {
		return fn(ctx)
	}
	fnCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	lost := make(chan error, 1)
	done := make(chan struct{})
	watched := make(chan struct{})
	// Create the first timer synchronously before spawning the watch goroutine
	// so deterministic fake-clock tests see it registered before fn starts.
	next := watch.clock.Now().Add(u.tickInterval)
	firstTimer := watch.newTimerUntil(next)
	go func() {
		defer close(watched)
		// Probes start on a fixed cadence, one tick after the previous
		// one started, not a tick after it answered: a slow probe does
		// not delay the next.
		t := firstTimer
		for {
			if err := watch.waitTimer(fnCtx, t); err != nil {
				return
			}
			select {
			case <-done:
				return
			default:
			}
			next = watch.clock.Now().Add(u.tickInterval)
			if err := watch.check(fnCtx); err != nil {
				if errors.Is(err, errActivePrimaryLost) {
					lost <- err
					cancel()
				}
				return
			}
			t = watch.newTimerUntil(next)
		}
	}()
	err := fn(fnCtx)
	close(done)
	cancel()
	<-watched
	select {
	case lerr := <-lost:
		return lerr
	default:
	}
	return err
}

// applyWatchingPrimary runs applyUpdate for site, which in production
// writes the site's Deployment and waits up to 5 minutes for its rollout,
// under watch: a primary not confirmed writable for the loss window ends
// the apply with errActivePrimaryLost, so the update releases its claim on
// the sites, which holds off emergency failover, instead of sitting out the
// rollout of a pod that may never become Ready.
func (u *UpdateController) applyWatchingPrimary(ctx context.Context, site string, watch *primaryWatch,
	applyUpdate func(context.Context, string) error) error {
	err := u.whileWatching(ctx, watch, func(c context.Context) error { return applyUpdate(c, site) })
	if errors.Is(err, errActivePrimaryLost) {
		u.logger.Warn("ordered update: active primary lost while rolling a site; ending the update",
			"site", site, "error", err)
	}
	return err
}

func (u *UpdateController) requireDirectReplica(ctx context.Context, target UpdateTarget) error {
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ro, err := target.Checker.CheckReadOnly(probeCtx)
	if err != nil {
		return &followerProbeError{site: target.Name, err: err}
	}
	if !ro {
		return fmt.Errorf("precondition: follower %s is writable: %w", target.Name, errFollowerWritable)
	}
	rs, err := target.Checker.ShowReplicaStatus(probeCtx)
	if err != nil || rs == nil || !rs.IORunning || !rs.SQLRunning || canonicalSourceHost(rs.SourceHost) != canonicalSourceHost(target.ExpectedSource) {
		return fmt.Errorf("precondition: follower %s is not directly replicating from the active primary", target.Name)
	}
	return nil
}

// followerProbeError is the requireDirectReplica refusal in which the
// site's MySQL gave no answer: its read_only could not be read. Every other
// refusal follows an answer.
type followerProbeError struct {
	site string
	err  error
}

func (e *followerProbeError) Error() string {
	return fmt.Sprintf("precondition: follower %s probe failed: %v", e.site, e.err)
}

func (e *followerProbeError) Unwrap() error { return e.err }

// errActivePrimaryLost is returned by waitForReplicaReadyWatching when the
// replication source stopped answering while a rolled site was waiting to
// catch up. The ordered update must end so cross-site failover, which is
// suppressed for as long as an update runs, can act on the lost primary.
var errActivePrimaryLost = errors.New("active primary became unreachable during ordered update")

// defaultActivePrimaryLossWindow is how long the active primary must stay
// unreachable, across consecutive ticks, before an in-flight follower wait
// gives up. It only has to ride out a probe blip: an aborted update is
// retried from the remaining spec drift, whereas a held update blocks
// failover for up to the follower wait timeout.
const defaultActivePrimaryLossWindow = 10 * time.Second

func (u *UpdateController) waitForReplicaReadyExpected(ctx context.Context, checker mysql.Checker, expected string, timeout time.Duration) error {
	return u.waitForReplicaReadyWatching(ctx, checker, expected, nil, timeout)
}

// waitForReplicaReadyWatching is waitForReplicaReadyExpected plus a probe of
// the active primary the follower is expected to replicate from. A follower
// that is waiting on a dead source can never become ready, and while this
// wait runs the topology manager suppresses cross-site actions to avoid
// failing over because the rolled standby looks unreachable. Without the
// probe a primary that dies mid-update is not failed over (or, for a
// rotation-blocked standby, not even refused) until the 5 minute timeout.
// A nil primary disables the probe.
func (u *UpdateController) waitForReplicaReadyWatching(ctx context.Context, checker mysql.Checker, expected string, primary mysql.Checker, timeout time.Duration) error {
	return u.waitForRolledSite(ctx, UpdateTarget{Checker: checker}, expected, primary, timeout)
}

// waitForRolledSite is waitForReplicaReadyWatching for a site the update
// just rolled, plus its pod when target.PodReady is set: the site is ready
// once its MySQL is a read-only direct replica of expected and a probe
// reports its new pod Ready. The probe owns what Ready means (Ready
// continuously for podStableFor, see deploymentPodReadiness), so one Ready
// verdict is enough here, and a crash-looping container caught passing its
// readiness probe between crashes is not one.
//
// The primary probe runs for the whole wait, so a primary that dies while
// a rolled pod is still starting ends the update as promptly as one that
// dies while MySQL catches up. A pod that is not Ready when the wait times
// out returns a *PodNotReadyError carrying the last probe's reason,
// whatever MySQL reported.
func (u *UpdateController) waitForRolledSite(ctx context.Context, target UpdateTarget, expected string, primary mysql.Checker, timeout time.Duration) error {
	return u.waitForRolledSiteWatched(ctx, target, expected, primary, u.newPrimaryWatch(primary), timeout)
}

// waitForRolledSiteWatched is waitForRolledSite under an existing watch of
// the primary, which started with the site's rollout.
func (u *UpdateController) waitForRolledSiteWatched(ctx context.Context, target UpdateTarget, expected string, primary mysql.Checker,
	watch *primaryWatch, timeout time.Duration) error {
	return u.whileWatching(ctx, watch, func(c context.Context) error {
		return u.waitForRolled(c, target, timeout, "direct replication", func() bool {
			return directReplicaReady(c, target.Checker, expected, func() error { return u.startReplica(c, target, primary) })
		})
	})
}

// waitForRolledCloneRecipient is waitForRolledSite for a clone recipient
// that was not a direct replica (UpdateTarget.CloneRecipient): it is ready
// once its new pod is Ready and its MySQL answers read-only. Replication is
// not started: the site may hold transactions the primary lacks, and the
// clone that follows replaces its data and sets up its replication.
func (u *UpdateController) waitForRolledCloneRecipient(ctx context.Context, target UpdateTarget, watch *primaryWatch, timeout time.Duration) error {
	return u.whileWatching(ctx, watch, func(c context.Context) error {
		return u.waitForRolled(c, target, timeout, "a read-only clone recipient", func() bool {
			return fencedSiteReady(c, target.Checker)
		})
	})
}

// waitForRolled waits until mysqlReady reports the rolled site's MySQL
// ready and its pod probe (when set) reports it Ready. want names what
// mysqlReady waits for, for the timeout error. The primary is watched by
// the caller (whileWatching).
func (u *UpdateController) waitForRolled(ctx context.Context, target UpdateTarget, timeout time.Duration,
	want string, mysqlReady func() bool) error {
	var pod PodReadiness
	var podErr error
	clk := u.clk()
	deadline := clk.Now().Add(timeout)
	for {
		ready := mysqlReady()
		podReady := true
		if target.PodReady != nil {
			pod, podErr = u.probePod(ctx, target)
			podReady = podErr == nil && pod.Ready
		}
		if ready && podReady {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if clk.Now().After(deadline) {
			if !podReady {
				return &PodNotReadyError{Site: target.Name, Pod: pod.Pod, Reason: podVerdictReason(pod, podErr),
					Rolled: true, Waited: timeout, Err: podErr}
			}
			return fmt.Errorf("timeout waiting for %s", want)
		}
		t := clk.NewTimer(u.tickInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C():
		}
	}
}

// directReplicaReady reports whether checker is a read-only replica whose
// threads run against expected. It re-fences a follower whose pod
// replacement left it writable and restarts a stopped channel that already
// points at expected.
func directReplicaReady(ctx context.Context, checker mysql.Checker, expected string, startReplica func() error) bool {
	readOnly, roleErr := checker.CheckReadOnly(ctx)
	if roleErr == nil && !readOnly {
		// MySQL does not persist SET GLOBAL read_only across a pod
		// replacement. Re-fence the updated follower before restarting
		// its retained replication configuration.
		if err := checker.SetSuperReadOnly(ctx, true); err == nil {
			if err := checker.SetReadOnly(ctx, true); err == nil {
				readOnly = true
			}
		}
	}
	rs, err := checker.ShowReplicaStatus(ctx)
	if roleErr != nil || !readOnly || err != nil || rs == nil {
		return false
	}
	if canonicalSourceHost(rs.SourceHost) == canonicalSourceHost(expected) && (!rs.IORunning || !rs.SQLRunning) {
		_ = startReplica()
	}
	return rs.IORunning && rs.SQLRunning && canonicalSourceHost(rs.SourceHost) == canonicalSourceHost(expected)
}

// fencedSiteReady reports whether checker answers read-only, re-fencing a
// site whose pod replacement left it writable, as directReplicaReady does.
func fencedSiteReady(ctx context.Context, checker mysql.Checker) bool {
	readOnly, err := checker.CheckReadOnly(ctx)
	if err != nil {
		return false
	}
	if !readOnly {
		if err := checker.SetSuperReadOnly(ctx, true); err != nil {
			return false
		}
		if err := checker.SetReadOnly(ctx, true); err != nil {
			return false
		}
	}
	return true
}

// podVerdictReason is the stall reason for a probe that did not report the
// pod Ready: the probe's own reason, or why it could not tell.
func podVerdictReason(pr PodReadiness, err error) string {
	if err != nil {
		return "pod readiness unknown: " + err.Error()
	}
	return pr.Reason
}

func (u *UpdateController) probePod(ctx context.Context, target UpdateTarget) (PodReadiness, error) {
	probeCtx, cancel := context.WithTimeout(ctx, podReadinessProbeTimeout)
	defer cancel()
	return target.PodReady(probeCtx)
}

// sitesOnTemplate returns the sites that already run the new pod template
// when an update starts: those without spec drift whose Deployment is not
// refused for its selector (a refused one has no drift only because it
// cannot be updated).
func sitesOnTemplate(active UpdateTarget, followers []UpdateTarget) []UpdateTarget {
	var sites []UpdateTarget
	if !active.Drifted && !active.SelectorRefused {
		sites = append(sites, active)
	}
	for _, f := range followers {
		if !f.Drifted && !f.SelectorRefused {
			sites = append(sites, f)
		}
	}
	return sites
}

// requirePodsReady refuses to take another site out of service while a site
// that already runs the new pod template has a pod that is not Ready. A
// template that breaks pods (a sidecar that cannot start, say) leaves MySQL
// answering through the -internal Service, so the MySQL checks alone would
// walk it across the whole group: an earlier attempt's rolled site has no
// drift left and would even be chosen for the handoff. next names the
// refused step for the stall message. A probe error refuses too: the
// update does not roll on an unknown.
//
// It probes each site afresh and trusts no earlier verdict, not even the
// one that ended this attempt's wait for the site: a pod Ready then may
// have crashed since. One probe is enough because Ready already means Ready
// for podStableFor, so a crash loop caught between crashes is refused.
//
// A site whose every pod refused to initialize its empty data directory on
// the sealed keyring (PodReadiness.NeverInitialized) does not refuse: it
// lost its data volume, says nothing about the template, and is not in
// service. Otherwise a second sealed site that lost its volume would keep
// the first from being rolled for its clone, and neither would recover.
func (u *UpdateController) requirePodsReady(ctx context.Context, sites []UpdateTarget, next string) error {
	for _, s := range sites {
		if s.PodReady == nil {
			continue
		}
		pr, err := u.probePod(ctx, s)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return &PodNotReadyError{Site: s.Name, Reason: podVerdictReason(pr, err), Next: next, Err: err}
		}
		if !pr.Ready && pr.NeverInitialized {
			u.logger.Info("ordered update: a site on the template lost its data volume while sealed; not waiting for its pod",
				"site", s.Name, "pod", pr.Pod, "next", next)
			continue
		}
		if !pr.Ready {
			return &PodNotReadyError{Site: s.Name, Pod: pr.Pod, Reason: pr.Reason, Next: next}
		}
	}
	return nil
}

// requireUpdatedPodsReady is the start-of-update form of requirePodsReady:
// the topology manager runs it before it claims the update window, so a
// stalled update that has nothing it may roll does not go through lease
// admission on every retry.
func (u *UpdateController) requireUpdatedPodsReady(ctx context.Context, active UpdateTarget, followers []UpdateTarget) error {
	return u.requirePodsReady(ctx, sitesOnTemplate(active, followers), "rolling another site")
}

// rolloutError turns a rollout that did not complete into a pod-readiness
// stall when the site's pod is what is missing. That includes a pod that
// became Ready less than podStableFor ago; the next attempt finds the site
// on the new template and probes it again. Other apply failures, and any
// failure once ctx is done, are returned unchanged.
func (u *UpdateController) rolloutError(ctx context.Context, target UpdateTarget, err error) error {
	var incomplete *RolloutIncompleteError
	if target.PodReady == nil || ctx.Err() != nil || !errors.As(err, &incomplete) {
		return err
	}
	pr, perr := u.probePod(ctx, target)
	if perr != nil || pr.Ready {
		return err
	}
	return &PodNotReadyError{Site: target.Name, Pod: pr.Pod, Reason: pr.Reason, Rolled: true, Err: err}
}

// HandoffPhase reports whether the update is in its maintenance handoff
// (the Failover phase, in which it fences the active site and promotes the
// standby), and how many handoffs it has entered. Two readings with the
// same count and both false have no handoff between them.
func (u *UpdateController) HandoffPhase() (active bool, entered uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.phase == v1beta1.UpdatePhaseFailover, u.handoffs
}

func (u *UpdateController) setPhase(p UpdatePhase) {
	u.mu.Lock()
	if p == v1beta1.UpdatePhaseFailover && u.phase != p {
		u.handoffs++
	}
	u.phase = p
	observe := u.onPhase
	u.mu.Unlock()
	if observe != nil {
		observe(p)
	}
}

// waitForReplicaReady waits for the replica to have replication running and caught up.
// It aborts early (~30s) when the standby is observed writable with no replication source,
// since that condition will never satisfy the happy path and holding updating=true blocks
// cross-site split-brain recovery.
func (u *UpdateController) waitForReplicaReady(ctx context.Context, standby UpdateTarget, source mysql.Checker, timeout time.Duration) error {
	checker := standby.Checker
	// Derive the fail-fast tick threshold from duration ÷ tickInterval so the
	// behaviour is consistent regardless of how tests override the tick cadence.
	failFastThreshold := 1
	if u.tickInterval > 0 {
		failFastThreshold = int((u.failFastDuration + u.tickInterval - 1) / u.tickInterval)
		if failFastThreshold < 1 {
			failFastThreshold = 1
		}
	}
	clk := u.clk()
	deadline := clk.Now().Add(timeout)
	ticker := clk.NewTicker(u.tickInterval)
	defer ticker.Stop()

	// writableObservations counts ticks where we confirmed the standby is
	// writable. It is deliberately not a strict "streak": probe errors leave
	// it alone rather than resetting, so a stale connection pool whose dial
	// errors alternate with successful "writable with no source" reads
	// cannot pin the counter below the fail-fast threshold and mask a
	// genuinely broken standby until the outer 5-minute deadline.
	writableObservations := 0

	for {
		// Check if MySQL is reachable
		ro, err := checker.CheckReadOnly(ctx)
		if err == nil {
			if !ro {
				// Writable standby counts regardless of whether
				// ShowReplicaStatus succeeds: cross-site recovery is
				// suppressed while the update runs, so nothing will start
				// the replica for us once the node is writable. The data
				// directory often retains master.info across a pod rollout,
				// leaving SourceHost populated with threads stopped — that
				// shape matters just as much as "no source at all" and
				// must also drive the fail-fast abort. Skipping the
				// replication probe here also avoids letting an
				// intermittent ShowReplicaStatus error swallow the !ro
				// observation and pin the counter below the threshold.
				writableObservations++
				if writableObservations >= failFastThreshold {
					return fmt.Errorf("standby is writable but replication is not running; aborting ordered update")
				}
			} else {
				// Read-only: check replication progress. A successful probe
				// that shows threads still starting up is real progress, so
				// reset the counter. A ShowReplicaStatus error with ro=true
				// is a probe blip — leave the counter alone and retry.
				rs, rsErr := checker.ShowReplicaStatus(ctx)
				if rsErr == nil {
					if rs != nil && rs.IORunning && rs.SQLRunning &&
						rs.SecondsBehindSource != nil && *rs.SecondsBehindSource < 5 {
						return nil
					}
					if rs != nil && rs.SourceHost != "" && (!rs.IORunning || !rs.SQLRunning) {
						// A standby pod restart preserves replication metadata but
						// --skip-replica-start intentionally leaves the IO/SQL
						// threads stopped. Ordered updates own this restart window,
						// so restart the existing channel before continuing to wait.
						if err := u.startReplica(ctx, standby, source); err != nil {
							u.logger.Warn("ordered update: failed to start standby replica", "error", err)
						}
					}
					writableObservations = 0
				}
			}
		}

		if clk.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for replica to be ready")
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C():
		}
	}
}

// waitForSiteReady waits for a site to be reachable.
func (u *UpdateController) waitForSiteReady(ctx context.Context, checker mysql.Checker, timeout time.Duration) error {
	clk := u.clk()
	deadline := clk.Now().Add(timeout)
	ticker := clk.NewTicker(u.tickInterval)
	defer ticker.Stop()

	for {
		_, err := checker.CheckReadOnly(ctx)
		if err == nil {
			return nil
		}

		if clk.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for site to be ready")
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C():
		}
	}
}
