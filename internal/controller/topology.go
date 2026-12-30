package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/metrics/labels"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
	"github.com/shipstream/bloodraven/internal/util"
)

const mysqlSafetyProbeTimeout = 5 * time.Second

const (
	// siteProbeTimeout bounds a poll's probe of one site.
	siteProbeTimeout = 5 * time.Second

	// endedPodProbeTimeout bounds it while the pod that answered the site's
	// last probe has ended. Kubernetes can route the Service to that pod's
	// address for a moment after its network is gone, and a connection
	// opened then hangs until the timeout, which every poll waits for.
	endedPodProbeTimeout = 2 * time.Second
)

func withMySQLSafetyTimeout(ctx context.Context, probe func(context.Context) error) error {
	probeCtx, cancel := context.WithTimeout(ctx, mysqlSafetyProbeTimeout)
	defer cancel()
	return probe(probeCtx)
}

// SiteTopologyConfig holds per-site configuration for the topology manager.
type SiteTopologyConfig struct {
	Name           string
	Zone           string
	LoadBalancerIP string
	Role           state.SiteRole
	// TaintSelector is the Kubernetes label selector used to find nodes
	// that should receive this failover group's readonly taint for the site.
	TaintSelector string
	// Host is the MySQL service hostname (without port) for this site.
	// Used as the donor/source host for clone and replication setup.
	Host string
}

// TopologyConfig holds topology manager configuration, decoupled from
// CR-type specifics. Callers build this from MysqlFailoverGroupSpec via
// CRConfigToTopologyConfig.
type TopologyConfig struct {
	Namespace string // failover group namespace (from CR metadata.namespace)
	Name      string // failover group name (from CR metadata.name)

	// Sites lists every site that participates in this topology, in
	// declared order. The list length must equal the length of
	// spec.sites.
	Sites []SiteTopologyConfig

	PollInterval           int64 // nanoseconds
	FailureThreshold       int
	RecoveryThreshold      int
	FailoverCooldown       int64 // nanoseconds; used as given (CRConfigToTopologyConfig applies the API default)
	ConnectionDrainTimeout int64 // nanoseconds; CRConfigToTopologyConfig applies the API default, 0 (internal configs only) means 30s
	MaxLagSeconds          int64
	ReadOnlyMaxLagSeconds  int64

	// SitePriorities is the ordered list of primary-candidate site
	// names that win split-brain ties. An empty slice means manual
	// resolution (alert only).
	SitePriorities []string

	// CredentialHash is a hash of the material the operator's MySQL
	// checkers are built from: operator secret data, and when TLS is
	// configured the TLS secret name + bytes. A change triggers a
	// topology manager restart with new connections.
	CredentialHash string

	// DragonflyEnabled mirrors spec.dragonfly.enabled at the time the
	// config was extracted. A change triggers a manager restart so the
	// DragonflyManager goroutine is started or stopped to match.
	DragonflyEnabled bool

	// SidecarFence is the fence timing of the group's sidecars. It enables
	// the emergency failover gate (old_primary_fence.go): an old primary
	// whose fence the operator cannot confirm is not failed over from until
	// its sidecar has fenced it or must have. The zero value disables the
	// gate; only internal configs built for tests leave it zero.
	SidecarFence sidecar.FenceTiming

	// SidecarFenceCeiling is status.fenceGate.sidecarTiming's lease, check
	// interval and peers: the longest timing a sidecar of the group may
	// still run with (sidecar_timing_ceiling.go). The gate waits the
	// elementwise maximum of it, SidecarFence and every timing a sidecar
	// reported. Zero when there is no record.
	SidecarFenceCeiling sidecar.FenceTiming
	// WitnessSites are the sites every sidecar template that may still run
	// pings (status.fenceGate.sidecarTiming.witnessSites): only their
	// sidecars can vouch that a peer no longer extends an old primary's
	// lease. nil means every site of the group (a configuration built for
	// tests, or a record whose templates all ping every site).
	WitnessSites []string
	// LegacyPossible is status.fenceGate.sidecarTiming.legacyPossible (true
	// when there is no record): a pod may still run a sidecar without the
	// operator lease (v1.10.0 or older). The lease rule and the unheard-pod
	// bound then never prove an old primary fenced; the gate promotes at the
	// legacy deadline and labels the promotion (plans/final.md D5).
	LegacyPossible bool
}

// Equal reports whether two TopologyConfig values have the same field
// set. Used by the runner to detect when a CR change requires restart.
// It is equivalent to reflect.DeepEqual but documents the intent at
// call sites.
func (c TopologyConfig) Equal(other TopologyConfig) bool {
	return reflect.DeepEqual(c, other)
}

// BootstrapConfig holds configuration for auto-bootstrap of fresh-deploy replicas.
// When ReplUser is empty, auto-bootstrap is disabled.
type BootstrapConfig struct {
	ReplUser     string
	ReplPassword string
	UseSSL       bool
	CloneTimeout time.Duration
}

// BootstrapPhase tracks the lifecycle of an auto-bootstrap operation.
type BootstrapPhase string

const (
	BootstrapPhaseNone       BootstrapPhase = ""
	BootstrapPhaseCloning    BootstrapPhase = v1beta1.ReasonCloning
	BootstrapPhaseRestarting BootstrapPhase = v1beta1.ReasonWaitingForRestart
	BootstrapPhaseSetupRepl  BootstrapPhase = v1beta1.ReasonSetupReplication
	// Done and Failed are internal: the Bootstrapping condition reports
	// both as False (NotBootstrapping, BootstrapFailed).
	BootstrapPhaseDone   BootstrapPhase = "Done"
	BootstrapPhaseFailed BootstrapPhase = "Failed"
)

// pendingPromotionActiveSiteTTL is the shortest time a promotion this
// process recorded stays pending (pendingPromotionTTL) before a poll
// confirms it, and the window status.dragonfly.lastPromotionTime holds a
// Dragonfly take-back off.
const pendingPromotionActiveSiteTTL = 30 * time.Second

// pendingPromotionTTLFor is how long a recorded promotion stays pending
// with the given poll interval: pendingPromotionActiveSiteTTL, or two poll
// intervals plus 10s when that is longer, so that the pending promotion
// always outlasts the next poll after it (one interval to the next tick,
// one more for a tick the previous poll overran, 10s for the poll's own
// reads, which time out at 5s).
//
// A pending promotion that lapsed before a poll read the sites again left
// the answers to the trackers, which still showed the fenced source
// writable and the target read-only: with a pollInterval over 30s the
// answers named the source active, and the new primary's sidecar fenced
// it on the mismatch until that poll (fix round 4, left open). The cost of
// the longer window, only with a pollInterval over 10s: a target the polls
// cannot read holds off an emergency failover, a primary re-assert and the
// follower and keyring mutations up to the longer bound, as it already
// does for 30s; a target the polls read ends the pending promotion at the
// first poll as before.
func pendingPromotionTTLFor(poll time.Duration) time.Duration {
	if ttl := 2*poll + 10*time.Second; ttl > pendingPromotionActiveSiteTTL {
		return ttl
	}
	return pendingPromotionActiveSiteTTL
}

// pendingPromotionTTL is pendingPromotionTTLFor this manager's poll
// interval.
func (tm *TopologyManager) pendingPromotionTTL() time.Duration {
	return pendingPromotionTTLFor(tm.cfg.PollIntervalDuration())
}

func bootstrapIdlePhase(phase BootstrapPhase) bool {
	return phase == BootstrapPhaseNone || phase == BootstrapPhaseDone || phase == BootstrapPhaseFailed
}

// PollIntervalDuration returns the poll interval as a time.Duration.
func (c TopologyConfig) PollIntervalDuration() time.Duration {
	return time.Duration(c.PollInterval)
}

// SiteSnapshot captures one site's observation at a point in time.
type SiteSnapshot struct {
	Name     string
	Role     state.SiteRole
	State    state.SiteState
	LastSeen time.Time
	// LastProbeAnswer is what the site answered its latest successful
	// probe (status.sites[].lastProbeAnswer), empty before the first.
	LastProbeAnswer         v1beta1.SiteProbeAnswer
	Replication             *mysql.ReplicaStatus // nil if site is primary or unreachable
	SourceHost              string
	SourceConvergenceState  SourceConvergenceState
	SourceConvergenceReason v1beta1.SourceConvergenceReason
	ServingHealthy          bool
	// ReplicationHealthy is the debounced replication health: both
	// threads running with a source set for consecutive polls.
	ReplicationHealthy bool
	// ReplicaStatusRead is true when this snapshot's SHOW REPLICA STATUS
	// on the site succeeded, so a nil Replication means no source is set
	// rather than not probed.
	ReplicaStatusRead bool
	// PublishedReplication is the status.sites[].replication value the
	// manager last published for the site (after lag hysteresis), empty
	// before its first poll. The CR adapter recomputes the enum from this
	// snapshot's observation and keeps it only inside the hysteresis band,
	// so the CR and the WebSocket feed report the same value.
	PublishedReplication v1beta1.SiteReplicationState
	// PendingWritable mirrors state.SiteObservation.PendingWritable.
	PendingWritable bool
	// ClassificationOverdue mirrors state.SiteObservation.ClassificationOverdue.
	ClassificationOverdue bool
	// ServerUUID is the @@server_uuid the site last reported to a poll
	// ("" before the first). GtidExecuted is @@global.gtid_executed read
	// at the poll that set LastSeen, "" when that poll's read failed or
	// has not answered yet (siteTracker.sampledSetForStatus).
	ServerUUID   string
	GtidExecuted string

	// Per-site old-primary recovery state ("", RecoveryInProgress,
	// RecoveryBlocked, or RecloneRequired) with the divergence report when
	// blocked. Multiple sites can carry recovery state at once.
	RecoveryState     v1beta1.SiteRecoveryState
	DivergentGtid     string
	DivergentTxnCount int64
	// DivergenceDetectedBy and DivergenceComparedTo describe a
	// RecoveryBlocked report: which check recorded it and which primary the
	// set was computed against.
	DivergenceDetectedBy v1beta1.DivergenceDetector
	DivergenceComparedTo string
	// LostGtid and LostTxnCount report the transactions the site issued
	// itself and no longer holds (own_transactions_lost.go), compared
	// with LostComparedTo. RecoveryState is then RecloneRequired, or
	// RecoveryBlocked when the site also holds transactions the primary
	// lacks. RecloneWaiting says why no automatic reclone runs ("" while
	// one is requested or running).
	LostGtid       string
	LostTxnCount   int64
	LostComparedTo string
	RecloneWaiting string
	// LostToWitness is true when LostComparedTo is a witness, not the
	// primary: the site holds everything the primary does, replicates,
	// and is not recloned automatically; it is not promoted.
	LostToWitness bool
	// RecloneFailures is the number of automatic reclones of the site
	// that failed in a row (0 when none did, or the site has no report).
	RecloneFailures int
	// LostCleared says why the site's last own-loss report ended ("" while
	// one stands, or none ever did).
	LostCleared string
}

// SourceConvergenceState is the persisted per-follower source state.
type SourceConvergenceState = v1beta1.SourceConvergenceState

const (
	sourceConvergenceConverged = v1beta1.SourceConvergenceConverged
	sourceConvergencePending   = v1beta1.SourceConvergencePending
	sourceConvergenceBlocked   = v1beta1.SourceConvergenceBlocked

	sourceReasonDirectSource   = v1beta1.SourceReasonDirectSource
	sourceReasonSourceMismatch = v1beta1.SourceReasonSourceMismatch
	sourceReasonProbeFailed    = v1beta1.SourceReasonProbeFailed
	// sourceReasonActiveProbeFailed is checked before
	// sourceReasonProbeFailed, which its text contains.
	sourceReasonActiveProbeFailed = v1beta1.SourceReasonActiveProbeFailed
	sourceReasonMutationFailed    = v1beta1.SourceReasonMutationFailed
	sourceReasonGTIDDiverged      = v1beta1.SourceReasonGTIDDiverged
	sourceReasonRestoreHold       = v1beta1.SourceReasonRestorePeerHold
	sourceReasonOwnLoss           = v1beta1.SourceReasonOwnTransactionsLost
)

// TopologySnapshot captures the topology state at a point in time.
// It is passed to the StatusCallback after each poll cycle that
// produces a state change.
type TopologySnapshot struct {
	TopologyGeneration   int64
	DeploymentEpoch      uint64
	DeploymentActiveSite string
	// Sites is the per-site snapshot, parallel to cfg.Sites.
	Sites []SiteSnapshot

	ActiveSite         string
	LastFailover       time.Time
	LastFailoverTarget string
	// LastFailoverSequence is the sequence of the record LastFailover and
	// LastFailoverTarget describe (status.lastFailover.sequence), 0 when
	// unsequenced.
	LastFailoverSequence int64
	Alert                string              // non-empty if a cross-site alert fired this cycle
	DegradedReason       string              // one of "Healthy", "SiteUnhealthy", "SplitBrain", "NoPrimary", "TotalLoss", "Initializing", or ""
	UpdatePhase          v1beta1.UpdatePhase // non-empty if an ordered update is in progress
	UpdateStalled        string              // why the ordered update is stopped on a pod that is not Ready (PodNotReadyError), or ""
	BootstrapPhase       string              // non-empty if a fresh-deploy bootstrap is in progress or finished
	BootstrapError       string              // non-empty if bootstrap failed
	BootstrapSource      string              // "fresh-deploy", "auto-clone", or "reclone"
	// WritePause says which operation of the operator's own has paused
	// writes, when DegradedReason is PlannedWritePause (see
	// TopologyManager.plannedWritePause). Empty otherwise.
	WritePause string
	// BootstrapTarget is the site the failed bootstrap was cloning into, or
	// "" when it failed before choosing one. Set only while BootstrapPhase
	// is Failed.
	BootstrapTarget string
	// BootstrapFailureResolved is set once the failed bootstrap's target
	// has been seen replicating (Healthy or Lagging) or writable since the
	// failure. The failure then no longer stands (Degraded leaves
	// BootstrapFailed for good, whatever the site does later), while
	// Bootstrapping keeps reporting the last clone's outcome. A new
	// bootstrap or a new failure resets it.
	BootstrapFailureResolved bool
	// BootstrapFailure is status.bootstrapFailure: the failed bootstrap
	// while its failure stands, nil otherwise.
	BootstrapFailure *v1beta1.BootstrapFailureStatus
	// BootstrapRecipient is the site a running bootstrap clones into
	// ("" when none runs or it has not chosen one).
	BootstrapRecipient string
	// AppliedGeneration is the .metadata.generation the manager has
	// applied: the one its configuration was built from, or a newer one
	// whose unchanged configuration the runner resynchronised. The status
	// write stamps it on status.observedGeneration and the topology
	// conditions.
	AppliedGeneration int64

	PromotionGtidExecuted string // GTID set at the moment of the most recent promotion
	// MaxLagSeconds is spec.replication.maxLagSeconds: above it a healthy
	// site reports replication Lagging.
	MaxLagSeconds int64
	// ObservedAt is the manager's clock when the snapshot was built; the
	// status merge uses it to recognise a future-dated stored record.
	ObservedAt time.Time

	// RecoverySite/RecoveryState/DivergentGtid/DivergentTxnCount summarize
	// one site with active recovery state for the RecoveryPending condition
	// message; a RecoveryBlocked site wins over a RecoveryInProgress one
	// regardless of declared order, so the condition cannot hide divergence
	// behind a routine rejoin. Events are emitted per site and do NOT read
	// these fields. The authoritative per-site recovery data lives in
	// Sites[].RecoveryState/DivergentGtid/DivergentTxnCount — consult those
	// when more than one site can be in recovery at once.
	RecoverySite         string
	RecoveryState        v1beta1.SiteRecoveryState // absent, RecoveryInProgress, RecoveryBlocked, or RecloneRequired
	DivergentGtid        string
	DivergentTxnCount    int64
	DivergenceDetectedBy v1beta1.DivergenceDetector
	DivergenceComparedTo string

	// DivergentPromotion is set while a promotion of a divergent site has
	// not yet been persisted as the DivergentPromotion condition.
	DivergentPromotion *DivergentPromotion

	// KeyringPromotionSkipped / KeyringPromotionRefused name sites the
	// last applyCrossSiteAction decision skipped or refused because they
	// were mid-keyring-rotation. Empty when that cycle did not reach a
	// promotion decision. Used by the runner to emit Events; not persisted
	// on the CR.
	KeyringPromotionSkipped []string
	KeyringPromotionRefused []string

	// RestoreReclonePromotionRefused names promotion candidates the last
	// decision refused because an in-place restore has not recloned them
	// yet (status.restoreReclones.pending). Used by the runner to emit
	// Events; not persisted on the CR.
	RestoreReclonePromotionRefused []string

	// OwnLossPromotionRefused names promotion candidates the last decision
	// refused because they lack transactions they issued themselves
	// (status.sites[].lostGtid). Used by the runner to emit Events; not
	// persisted on the CR.
	OwnLossPromotionRefused []string

	// HasTopologyEventOutbox is true for snapshots built by a TopologyManager
	// (which records failover, divergence, recovery, and own-loss transitions
	// in TopologyEvents). Legacy unit-test snapshots that leave it false fall
	// back to comparing the stored status against the snapshot.
	HasTopologyEventOutbox bool
	// TopologyEvents is every topology transition that no status write has
	// announced yet, oldest first, including transitions that started and
	// ended since the last write; TopologyEventSeq is the Seq of the newest
	// transition made when the snapshot was built. The runner emits Events
	// from them and acknowledges them. Not persisted.
	TopologyEvents   []TopologyEventEntry
	TopologyEventSeq uint64

	// BootstrapRefusedRestoreHold is the last site a clone into was
	// refused because an in-place restore holds it ("" once a clone
	// started). Used by the runner to emit an Event; not persisted.
	BootstrapRefusedRestoreHold string

	// PromotionCatchUpRefusal is the last emergency failover the catch-up
	// gate refused (nil before the first). Its Seq changes with each
	// refusal; the runner emits one Event per Seq. Not persisted.
	PromotionCatchUpRefusal *PromotionCatchUpRefusal

	// OldPrimaryFenceWait is the last emergency failover the old primary
	// fence gate held back (nil before the first). Its Seq changes when a
	// wait starts or changes reason; the runner emits one Event per Seq.
	// Not persisted.
	OldPrimaryFenceWait *OldPrimaryFenceWait

	// ActivePod is the pod of ActiveSite the operator last observed
	// writable (its MySQL @@hostname), "" when unknown or ambiguous.
	ActivePod string
	// LastPrimarySite and LastPrimaryPod are the manager's record of the
	// last primary, one site and pod pair ("" before the first): what the
	// status merge writes to status.fenceGate.lastPrimary. It differs from
	// ActiveSite and ActivePod while a promotion this process recorded has
	// not been observed by a poll yet (noteLastPrimaryLocked). Snapshots
	// that leave the site empty merge ActiveSite and ActivePod.
	LastPrimarySite string
	LastPrimaryPod  string
	// LastPrimaryAt is when that site last became the primary.
	LastPrimaryAt time.Time
	// FenceGateKnown is true for snapshots built by a TopologyManager: the
	// status merge then writes status.fenceGate.lastPrimary and
	// status.fenceGate.unresolvedFenceFailures from it. Unit-test snapshots
	// that leave it false keep what is stored.
	FenceGateKnown bool
	// FenceFailures are the pods whose sidecar reported a fence failure no
	// later proof of the same pod lifted, sorted by site and pod.
	FenceFailures []FenceFailureEntry
	// LegacyFenceGrant is the last emergency promotion past an old primary
	// whose sidecar may predate the operator lease (nil before the
	// first). Its Seq changes with each one; the runner emits one Event per
	// Seq. Not persisted.
	LegacyFenceGrant *LegacyFenceGrant
	LegacyReassert   *LegacyReassertion
}

// LegacyFenceGrant records an emergency promotion past old primaries the
// gate proved only on the legacy path (plans/final.md D5): one record per
// promotion, naming every such member (V26).
type LegacyFenceGrant struct {
	Seq       uint64
	Candidate string
	// OldPrimary names the members, comma-separated, in site order.
	OldPrimary string
	// Path is legacyPathDeadline when any member took the deadline path,
	// legacyPathEarly otherwise.
	Path string
	// Members are each member and its path.
	Members []LegacyFenceGrantMember
}

// LegacyFenceGrantMember is one old primary of a LegacyFenceGrant.
type LegacyFenceGrantMember struct {
	OldPrimary string
	Path       string
}

// FenceFailureEntry is one unresolved pod fence failure of a snapshot.
type FenceFailureEntry struct {
	Site string
	Pod  string
	// ReportedAt is the latest report of the failure, rounded up to the
	// minute so a failure re-reported every tick does not rewrite status
	// every poll, and a restored failure is never older than the report.
	ReportedAt time.Time
	// Persisted: the manager saw this failure in status. A persisted
	// failure absent from the live status was removed by an administrator.
	Persisted bool
}

// OldPrimaryFenceWait records an emergency failover the fence gate holds
// back until the old primary's sidecar has fenced it (old_primary_fence.go).
type OldPrimaryFenceWait struct {
	Seq        uint64
	Candidate  string
	OldPrimary string
	Reason     string
	// Blocked: the old primary's sidecar reports that its fence failed, so
	// the failover waits until that changes.
	Blocked bool
}

// PromotionCatchUpRefusal records an emergency failover refused because
// the old primary answered the fence and the candidate did not catch up
// with it (CandidateNotCaughtUpError).
type PromotionCatchUpRefusal struct {
	Seq                 uint64
	Candidate           string
	OldPrimary          string
	MissingTransactions int64
	Waited              time.Duration
	Reason              string
	// OldPrimaryOutcome is OldPrimaryUnfenced, OldPrimaryLeftFenced,
	// OldPrimaryLeftFencedBesideAnother or OldPrimaryNotReleased; Keeps
	// names the old primary that got its writes back for
	// OldPrimaryLeftFencedBesideAnother.
	OldPrimaryOutcome string
	Keeps             string
	// KeepsReleased: Keeps's release confirmed its unfence (Sol-9).
	KeepsReleased bool
	RetryAt       time.Time
}

// siteTracker tracks debounce counters and current state for one site.
type siteTracker struct {
	name          string
	zone          string // topology.kubernetes.io/zone value
	lbIP          string
	role          state.SiteRole
	taintSelector string
	host          string
	mysql         mysql.Checker
	state         state.SiteState
	failCount     int
	recoveryCount int
	// lastAnswerWritable is whether the latest successful probe answered
	// read_only=0. A failed probe leaves it unchanged, as it leaves state.
	// Protected by TopologyManager.mu.
	lastAnswerWritable bool
	// probes counts the probes run against this site since the tracker
	// started (deferred probes excluded). Protected by TopologyManager.mu.
	probes   int
	lastSeen time.Time // last successful poll
	// unreadSincePromotion is true from a promotion this process recorded
	// (recordPromotion) until a poll that started after it reads the site:
	// the site's state still predates the promotion. A Writable one is the
	// old primary as the operator saw it before it fenced it, not evidence
	// against the promotion (effectiveActiveSiteLocked). Protected by
	// TopologyManager.mu.
	unreadSincePromotion bool
	// nextProbe is when an unreachable site is next probed. Backoff is
	// per site: a site that stays down is probed less often, and the
	// other sites keep the base cadence. Zero means probe every poll.
	nextProbe time.Time

	// replicating is true only when the site is a read-only replica with IO+SQL
	// threads running and a configured source host, observed for replicatingStreak
	// consecutive poll ticks. Used by checkUpdate to refuse ordered updates against
	// a stale standby whose super_read_only=ON but replication is not actually running.
	replicating       bool
	replicatingStreak int
	// replicaStatusRead is true when this poll's SHOW REPLICA STATUS on
	// the site succeeded: a nil result then means no source is set
	// (replication Broken), not "not probed" (Unknown).
	replicaStatusRead bool
	// writablePod is the pod (MySQL @@hostname) the latest writable
	// observation of the site named: a poll's identity probe, or the
	// confirmation read of a promotion or a lift. "" when unknown, or when
	// the hostname cannot name a pod (truncated). The /active-site answer
	// names it as ActivePod while the site is active, so the site's other
	// pods are neither renewed nor cleared by their safety nets. Protected
	// by TopologyManager.mu.
	writablePod string
	// polledPod is the pod the latest identity probe of a poll named,
	// writable or not; "" when it could not be told. Protected by
	// TopologyManager.mu.
	polledPod string
	// replicationState is the replication state last published for the
	// site (status.sites[].replication, /ws/status).
	replicationState        v1beta1.SiteReplicationState
	sourceHost              string
	sourceConvergenceState  SourceConvergenceState
	sourceConvergenceReason v1beta1.SourceConvergenceReason
	servingHealthy          bool
	// superReadOnly is @@global.super_read_only as this poll's liveness
	// probe read it, when superReadOnlyKnown: the probe reads both flags
	// in one statement when the site's checker can (CheckReadOnlyFlags),
	// for the follower fence audit. A failed or deferred probe, or a
	// checker that reads read_only alone, leaves it unknown. Protected by
	// TopologyManager.mu.
	superReadOnly      bool
	superReadOnlyKnown bool
	// probeFailed is true when this poll's liveness probe of the site
	// failed. Later steps of the same poll skip the site instead of
	// spending another statusNetTimeout each on a hung server, which
	// would stretch every poll and multiply detection time. Protected by
	// TopologyManager.mu.
	probeFailed bool
	// readTimedOut: the site answered this poll's liveness probe, and its
	// latest read since ran into its timeout (poll_silence.go).
	// It defers the empty-site check to the next poll, and nothing else: it is
	// no failed probe, so it changes neither failCount nor the state.
	// lookDeferred: the empty-site check was put off for that and has not
	// asked the site since, so the next one does. Protected by
	// TopologyManager.mu.
	readTimedOut bool
	lookDeferred bool
	// serverUUID is the @@server_uuid the site last reported to the
	// poll's sample read (startSiteSamples); a failed read keeps it.
	// gtidExecuted is @@global.gtid_executed from the latest successful
	// read, gtidSampledAt is when that read was issued (every transaction
	// the site had committed before then is in the set), and
	// gtidSampledWritable whether the site was the writable one then.
	// sampleInFlight is true while a sample read of the site runs, and
	// sampleSlow while the poll does not wait for its reads (a read did
	// not answer within siteSampleWait). Protected by TopologyManager.mu.
	serverUUID          string
	gtidExecuted        string
	gtidSampledAt       time.Time
	gtidSampledWritable bool
	sampleInFlight      bool
	sampleSlow          bool
	// promotionSession is the site's latest probe of whether an emergency
	// promotion session there would be discoverable by its tag
	// (startPromotionSessionProbes). Protected by TopologyManager.mu.
	promotionSession promotionSessionProbe
	// replayChannelOrphan is whether the site was last seen with a replay
	// channel that no restore owns (noteReplayChannel). Protected by
	// TopologyManager.mu.
	replayChannelOrphan bool
}

// isHealthyReplica reports whether the site is a read-only replica with debounced
// replication health. Used as the precondition for starting an ordered update.
func (t *siteTracker) isHealthyReplica() bool {
	return t.state == state.StateReadOnly && t.replicating
}

// isPromotable reports whether this site is eligible for auto-promotion.
func (t *siteTracker) isPromotable() bool {
	return t.role == state.SiteRolePrimaryCandidate
}

// observation returns this tracker's current state as a SiteObservation
// suitable for feeding EvalCrossSite. Caller must hold tm.mu (read).
func (t *siteTracker) observation() state.SiteObservation {
	return state.SiteObservation{Name: t.name, Role: t.role, State: t.state, PendingWritable: t.pendingWritable()}
}

// probeAnswerLocked is what the site answered its latest successful
// probe, empty before the first. Caller must hold tm.mu.
func (t *siteTracker) probeAnswerLocked() v1beta1.SiteProbeAnswer {
	switch {
	case t.lastSeen.IsZero():
		return ""
	case t.lastAnswerWritable:
		return v1beta1.SiteProbeAnswerWritable
	}
	return v1beta1.SiteProbeAnswerReadOnly
}

// pendingWritable reports whether a site not yet classified since the
// operator started last answered writable. Every way out of this (a
// confirmed state, or a read-only answer) is a state transition, so a
// cross-site decision it holds back is re-evaluated without a retry.
func (t *siteTracker) pendingWritable() bool {
	return t.state == state.StateUnknown && t.lastAnswerWritable
}

// classificationOverdueLocked reports whether site is still unclassified
// after failureThreshold+recoveryThreshold probes: enough to classify a site
// whose probes answer or fail consistently, with room for one blip. Such a
// site alternates between answers and errors, so it no longer makes the
// group read as Initializing. Caller must hold tm.mu.
func (tm *TopologyManager) classificationOverdueLocked(site *siteTracker) bool {
	return site.state == state.StateUnknown && site.probes >= tm.cfg.FailureThreshold+tm.cfg.RecoveryThreshold
}

// siteMetricLabels returns the identity labels for site-scoped gauges.
func (tm *TopologyManager) siteMetricLabels(site *siteTracker) (namespace, group, name, role string) {
	return tm.cfg.Namespace, tm.cfg.Name, site.name, labels.Role(APISiteRole(site.role))
}

// HaltSiteMetrics prevents further site-gauge emission from this manager.
// The runner calls this before waiting for Run to exit so a timed-out
// join can still drop series without a late Poll rewriting them.
func (tm *TopologyManager) HaltSiteMetrics() {
	if tm == nil {
		return
	}
	tm.metricsStopped.Store(true)
}

func (tm *TopologyManager) siteMetricsHalted() bool {
	return tm != nil && tm.metricsStopped.Load()
}

// TopologyManager is the main control loop.
type TopologyManager struct {
	deploymentLeases              *DeploymentLeaseManager
	topologyGeneration            int64
	deploymentActiveSite          string
	deploymentEpoch               uint64
	deploymentChanging            int
	deploymentUpdatePending       bool
	deploymentUpdateRunning       bool
	deploymentAwaitingObservation bool
	cfg                           TopologyConfig
	sites                         []siteTracker
	tainter                       platform.NodeTainter
	hub                           *platform.Hub
	dns                           platform.DNSUpdater
	logger                        *slog.Logger
	clock                         clock.Clock

	// Failover orchestration.
	failover           *FailoverController
	lastFailover       time.Time
	lastFailoverTarget string
	// lastFailoverLocal distinguishes a promotion observed by this process
	// from a restored durable timestamp. A real local promotion is
	// authoritative even after a backward clock step or a skewed restored
	// record; after that, timestamp ordering protects concurrent local
	// promotions from applying out of order. Protected by mu once running.
	lastFailoverLocal bool
	failoverCooldown  time.Duration
	// lastFailoverSequence is the number of the record lastFailover and
	// lastFailoverTarget hold (0: unnumbered). sequencer numbers the
	// group's promotions in this process (FailoverSequencer); the runner
	// shares one among the group's managers. cooldownAnchor is the later
	// stamp of a durable copy the restore did not take the record from: the
	// cooldown runs from it when it is later than lastFailover, as it did
	// when the restore took the later stamp, until this process records a
	// promotion. All protected by mu once running.
	lastFailoverSequence int64
	sequencer            *FailoverSequencer
	// lastFailoverNameOnly: the record's target was replaced without a
	// promotion being recorded (namePlannedTargetUnconfirmed: a planned
	// failover names a target it could not confirm beside the record's
	// time, watermark and number). The durable copies then hold the same
	// number and second with the previous target until the status write
	// lands, by design; renumberAboveForeignFailover does not take that
	// for another process's record. Cleared when a record is set.
	// Protected by mu.
	lastFailoverNameOnly bool
	// readDurableGroup reads the group uncached for
	// checkForeignFailover: nil with a nil error when this process does
	// not lead or the object is another incarnation. Set at startup,
	// before Run; nil in tests and the simulator.
	readDurableGroup func(ctx context.Context) (*v1beta1.MysqlFailoverGroup, error)
	// foreignFailoverChecked is when checkForeignFailover last read the
	// group (zero: read at the next poll). Protected by mu.
	foreignFailoverChecked time.Time
	cooldownAnchor         time.Time

	// lastActiveSite is the last site this process saw or made the group's
	// unique writable primary-candidate, restored from status.activeSite at
	// startup. checkPrimaryReassert uses it while lastFailoverTarget is
	// empty, so a group that has never failed over is not left with every
	// site read-only and nothing to resolve it.
	//
	// lastActiveSiteNamed records whether the operator made that site
	// primary itself (a fresh-deploy seed, a promotion or a re-assert)
	// rather than only observing it. It is not persisted: a restart
	// restores the site as observed. Named or observed, the site is
	// re-asserted from any fence (R3, #391: a unique primary whose sidecar
	// fenced it during an operator outage is otherwise left for a human),
	// but only under the pod condition: the pod lifted is the last
	// primary's, or no pod of the site the operator never heard can still
	// hold a lease, and every other pod of the site it heard is proven
	// fenced (checkPrimaryReassert, reassertPodCheckLocked). What a named
	// site still changes is the planned failover's binding (F2): a source
	// a planned run left fenced is lifted only as the server its fence
	// names. Both protected by mu.
	lastActiveSite      string
	lastActiveSiteNamed bool
	// lastPrimarySite and lastPrimaryPod are status.fenceGate.lastPrimary:
	// the last pod this process, or one before it, saw as the group's
	// unique writable primary (the pod "" when its @@hostname did not name
	// one). NoPrimary never clears them, so an operator restart with no
	// failover history still knows which site to suspect and which pod may
	// be re-asserted (old_primary_set.go, checkPrimaryReassert). Both
	// protected by mu.
	lastPrimarySite string
	lastPrimaryPod  string
	// lastPrimaryAt is when lastPrimarySite became that site: observed or
	// promoted by this manager, or status.fenceGate.lastPrimary.observedAt
	// restored.
	// A planned run does not name its fenced source for the re-assert
	// over a primary observed after the run started
	// (plannedNamingSupersededLocked). Protected by mu.
	lastPrimaryAt time.Time

	primaryObservationMu       sync.Mutex
	awaitingPrimaryObservation bool
	clearPrimaryObservation    func(context.Context, bool) (bool, error)

	// plannedFencedSource (planned failover, F2) binds a source a planned
	// run named to the server its fence intent names; see
	// planned_failover_claim.go. Protected by mu.
	plannedFencedSource plannedFencedSource

	// failoverState persists lastFailover/lastFailoverTarget out of band
	// from the CR status subresource, so a status-write outage that spans
	// an operator restart cannot reset the anti-flap cooldown. Nil in tests
	// and wherever no store is wired; every call site is nil-safe.
	//
	// desiredFailoverState is the newest record any promotion has produced,
	// and failoverStateDirty says it may not be in the store yet. While
	// dirty, Poll retries every cycle, mirroring the statusWriteFailed
	// retry — the two durable paths fail for different reasons and each has
	// to heal on its own. Both protected by mu.
	//
	// Promotions are not all issued from the poll goroutine: the
	// ordered-update handoff records one from its own goroutine while Poll
	// keeps running. Carrying a single newest-record slot rather than a
	// queue of pending writes is what makes that safe — a flush always
	// writes the newest record it can see, so a slow write can never land
	// an older record over a newer one.
	failoverState        FailoverStateRecorder
	desiredFailoverState *FailoverRecord
	failoverStateDirty   bool

	// attempt is the emergency promotion attempt marker state
	// (emergency_attempt.go).
	attempt attemptState

	// groupUID is the incarnation of the group the last-writer record is
	// bound to (last_writer.go).
	groupUID types.UID
	// Only the uncached API reader can supply a grant proof. Installed
	// before the manager starts, never replaced by an informer snapshot.
	listGrantPods func(context.Context) (types.UID, []ListedPod, error)

	// failoverStateWriteMu serializes out-of-band writes so two concurrent
	// flushes cannot reach the API server out of order. Never held with mu.
	failoverStateWriteMu sync.Mutex
	// writerFlush ends the write of the last-writer record that runs beside
	// the polls (flushLastWriterSoon); nil when none does.
	writerFlush atomic.Pointer[context.CancelFunc]
	// Only one grant proof can use the SQL pools beside a poll.
	grantChecking atomic.Bool
	// attemptPodsReads numbers the refreshes of the attempts' pods
	// (refreshAttemptCandidatePods).
	attemptPodsReads atomic.Uint64

	// Promotion state: tracks which site was promoted and is pending DNS flip.
	promotedSite          string // empty = no pending promotion
	promotedAt            time.Time
	promotionGtidExecuted string // GTID set at last promotion
	// lastRecordedPromotion is the pending promotion the latest promotion
	// this manager recorded left (recordPromotion), which a successor that
	// inherits this manager's fence gate takes over (inheritFenceGate,
	// adoptRecordedPromotion). Protected by mu.
	lastRecordedPromotion pendingPromotionRecord
	// promotionWatermarkUnavailable is why the watermark of the restored
	// failover record is unknown, "" when it is known: the out-of-band
	// record names it by reference and the ConfigMap that holds it could
	// not be read or does not match (failover_watermark_store.go). While
	// set, promotionGtidExecuted is empty and nothing is promoted
	// automatically: an older event's watermark must not stand in for it.
	// promotionWatermarkEvent is the record it belongs to. Cleared when the
	// watermark is read (retryPromotionWatermark) or a later promotion is
	// recorded. Protected by mu.
	promotionWatermarkUnavailable string
	promotionWatermarkEvent       FailoverRecord
	// resolvePromotionWatermark re-reads the watermark of event from the
	// group's durable copies: ok=false with a nil error when the group now
	// records another event. Set at startup, before Run.
	resolvePromotionWatermark func(ctx context.Context, event FailoverRecord) (watermark string, ok bool, err error)
	// promotionWatermarkLogged is when the hold was last logged.
	promotionWatermarkLogged time.Time
	// rehydrationRequested is why the manager must be started again from
	// the group, "" when it need not: the group records another failover
	// than the one the watermark hold is for, or is another incarnation,
	// so nothing this manager could read would settle its hold
	// (retryPromotionWatermark). The runner's sync reads it and restarts
	// the manager; it is never cleared, the replacement starts without
	// it. Protected by mu.
	rehydrationRequested string
	// groupHasData is sticky once any site is seen with a non-empty GTID
	// set. It lets the failover picker refuse a wiped (empty) candidate
	// even when the group has never failed over. Protected by mu.
	groupHasData bool
	// siteIdentityChanged is set when a sample read records a new
	// server_uuid for a site, and cleared by the poll that turns it into
	// a status write (awaitSiteSamples). Protected by mu.
	siteIdentityChanged bool

	// authorityEpoch advances whenever a promotion completes outside or
	// inside the poll goroutine. Poll captures it before probing MySQL and
	// discards observations from an older epoch, preventing a concurrent
	// ordered-update handoff from being overwritten by pre-promotion reads.
	// Protected by mu.
	authorityEpoch uint64

	// authorityChanges counts completed authority changes only: a recorded
	// promotion (emergency, planned or handoff), a successful primary
	// re-assert, a fresh-deploy seed. Unlike authorityEpoch it does not move
	// when an ordered update merely claims the mutation window, so the
	// replica GTID audit can force a pass on it without a failing rollout
	// forcing one every poll. Protected by mu.
	authorityChanges uint64

	// DNS steering state. reconcileDNS drives the record to the CURRENT
	// active site on every poll; these two fields only memoize what this
	// process knows about the record so a converged cluster does not
	// re-write it every tick. They are deliberately NOT a "pending target"
	// to re-apply later: a memoized target can be superseded by a planned
	// promote or a re-assert and would then replay a stale (read-only) site.
	// The desired target is always re-derived from live topology instead —
	// which is also what makes the heal survive an operator restart, since
	// the live record is read back via platform.DNSRecordReader.
	//
	//   dnsAppliedTarget — last target this process is known to have applied
	//                      ("" = unknown, e.g. right after a restart).
	//   dnsWriteFailed   — a DNS write was attempted and rejected, and none
	//                      has succeeded since; forces a re-apply attempt on
	//                      every poll even when the record cannot be read.
	//
	// Protected by mu.
	dnsAppliedTarget string
	dnsWriteFailed   bool
	// dnsWithheld records that a DNS write was skipped because an
	// initFromBackup restore had not succeeded. Like dnsWriteFailed it
	// forces the write once the restore succeeds, even when the record
	// cannot be read back. Protected by mu.
	dnsWithheld bool

	// statusWriteFailed records that the most recent CR /status write was
	// rejected (e.g. mysqlfailovergroups/status patch+update RBAC-denied
	// during a failover). While set, Poll re-fires StatusCallback every
	// cycle — even with no fresh state transition — so status catches up
	// once the write is permitted again. updateCRStatus already
	// DeepEqual-skips no-op writes, so this retry only actually writes while
	// the live CR diverges from the desired snapshot. Protected by mu.
	statusWriteFailed   bool
	statusRetrySnapshot *TopologySnapshot

	// statusRefreshRequested asks the next Poll to write a fresh status
	// snapshot although no topology state changed. The runner sets it when
	// a condition updateCRStatus derives from the CR's own status (the
	// Ready verdict of an initFromBackup restore, see
	// RequestStatusRefresh) no longer matches what the CR shows: nothing
	// in the topology moves when only status.restore does. Poll clears it
	// when it fires the callback. Protected by mu.
	statusRefreshRequested bool

	// appliedGeneration is the CR generation the manager's configuration
	// is current for (AppliedGeneration). Protected by mu.
	appliedGeneration int64

	// bootstrapFailedTarget is the recipient of the bootstrap that last
	// failed, or "" when it failed before choosing one. Read only while
	// bootstrapPhase is Failed. Protected by mu.
	bootstrapFailedTarget string
	// bootstrapFailureResolved latches that bootstrapFailedTarget has been
	// seen replicating or writable since the failure, or reported another
	// server_uuid than bootstrapFailedServerUUID
	// (TopologySnapshot.BootstrapFailureResolved). Cleared whenever
	// bootstrapPhase leaves Failed or fails again. Protected by mu.
	bootstrapFailureResolved bool
	// bootstrapFailedAt is when the failure was recorded, and
	// bootstrapFailedServerUUID the target's server_uuid the manager last
	// saw then ("" when unknown): status.bootstrapFailure. Read only
	// while bootstrapPhase is Failed. Protected by mu.
	bootstrapFailedAt         time.Time
	bootstrapFailedServerUUID string
	// bootstrapAttemptSite is the recipient runBootstrap is working on,
	// and bootstrapAttemptServerUUID the server_uuid that attempt last
	// observed on it ("" when it cannot know it: from the moment CLONE
	// INSTANCE is issued until the attempt reads the installed identity).
	// A failure of the attempt records this, never the poll's cached
	// value, which can predate a clone the attempt installed
	// (markBootstrapFailedLocked). Protected by mu.
	bootstrapAttemptSite       string
	bootstrapAttemptServerUUID string

	// Recovery state for old primaries after failover, per site. More than
	// one site can need recovery at once (e.g. two former primaries after
	// consecutive failovers in an N-site group), and each carries its own
	// divergence report — a single slot would let one site's blocked report
	// overwrite another's, silently under-reporting lost transactions.
	// Protected by mu.
	recovery map[string]*siteRecovery

	// appDrains is each site's recovery drain cohort (app_session_drain.go). Protected by mu.
	appDrains map[string]*mysql.DrainCohort

	// gtidAudit is the replica GTID audit's per-site schedule, and
	// gtidAuditPrimary/gtidAuditPrimaryUUID/gtidAuditAuthority the primary
	// and authorityChanges value its last pass compared against: a
	// different primary, or a recorded authority change, forces a pass over
	// every follower. gtidAuditSourceUUID is
	// each follower's last reported Source_UUID; a change for a follower of
	// the active host means the primary was replaced under the same name,
	// which also forces a pass. pendingDivergentPromotion is a promotion of a divergent
	// site not yet persisted as the DivergentPromotion condition.
	// lastDivergentStallLog rate-limits the ordered update's stall warning,
	// lastFollowerDriftDeferredLog the follower-drift deferral notice.
	// All protected by mu.
	gtidAudit                    map[string]*gtidAuditSchedule
	gtidAuditPrimary             string
	gtidAuditPrimaryUUID         string
	gtidAuditAuthority           uint64
	gtidAuditSourceUUID          map[string]string
	pendingDivergentPromotion    *DivergentPromotion
	lastDivergentStallLog        time.Time
	lastFollowerDriftDeferredLog time.Time

	// catchUpRefusal is the last emergency failover the catch-up gate
	// refused, and catchUpRefusalSeq its sequence number. catchUpRefusals
	// counts consecutive refusals of the same candidate and old primary
	// (catchUpRefusedCandidate, catchUpRefusedOldPrimary), each spaced
	// further apart up to catchUpRefusalMaxBackoff; catchUpRetryAt is when
	// the next attempt may pause the old primary's writes again. Reset by a
	// promotion. All protected by mu.
	catchUpRefusal *PromotionCatchUpRefusal
	// fence is the emergency failover gate's state (old_primary_fence.go),
	// under its own mutex. fenceWait is the last wait it reported, under mu.
	fence fenceGate
	// legacyGrant is the last promotion the fence gate allowed on the
	// legacy path (LegacyFenceGrant). Protected by mu.
	legacyGrant    *LegacyFenceGrant
	legacyReassert *LegacyReassertion
	// stopped is set by Stop (Stopped).
	stopped                  atomic.Bool
	fenceWait                *OldPrimaryFenceWait
	catchUpRefusalSeq        uint64
	catchUpRefusals          int
	catchUpRefusedCandidate  string
	catchUpRefusedOldPrimary string
	lastCatchUpRefusal       time.Time
	catchUpRetryAt           time.Time
	// catchUpDeferLoggedSeq is the refusal whose backoff deferral was
	// last logged at Info.
	catchUpDeferLoggedSeq uint64

	// reassertNamed is the site (and pod) a primary re-assert names in the
	// /active-site answers from just before its lift until a poll observes
	// the site writable (or until), so a pending safety net of the target's
	// sidecar does not fence the lift again (AnswerActiveSite). The answers
	// take it only while no site is observed active.
	reassertNamed reassertNaming
	// reassertConfirmed is the site the last re-assert confirmed writable,
	// and reassertUndoRetries how many re-asserts ran inside the cooldown
	// because a confirmed lift was undone (checkPrimaryReassert).
	// reassertDeferred is the site whose last re-assert was deferred after
	// it had cleared super_read_only (deferReassertLift): retried like an
	// undone lift.
	reassertConfirmed   string
	reassertDeferred    string
	reassertUndoRetries int
	// repromotions is how many failovers in a row promoted the last
	// failover's target again before the cooldown ended (repromotionAt).
	// Protected by mu.
	repromotions int
	// lastReassert is when checkPrimaryReassert last restored (or attempted
	// to restore) writability on a fenced promoted primary. Rate-limits the
	// re-assert to once per failoverCooldown so a sidecar that keeps
	// fencing for a persistent reason is not fought at poll frequency.
	lastReassert time.Time

	// splitBrainHeld is the split-brain policy's winner whose promotion the
	// fence gate held back (V7): once the losers read read-only the
	// topology shows no split brain any more, so nothing else would retry
	// the promotion that records it. heldSplitBrainWinner retries it while
	// it stays the group's only writable site and the demotion of the
	// losers stands for it.
	splitBrainHeld string

	// fenceStatusMu serializes the fence failures' status bookkeeping: a
	// status write with the noteFenceGateStatus that follows it, and the
	// check for an administrator's removal (syncFenceFailureRemovals), so
	// the check never sees a write's cap omission before the write marked
	// those failures unpersisted (Sol-10). Taken before fence.mu.
	fenceStatusMu sync.Mutex
	// heir is the manager that inherited this one's fence gate
	// (inheritFenceGate), so an operation still running on this retired
	// manager reaches the gate's holds there (fenceHolder).
	heir atomic.Pointer[TopologyManager]
	// podGone looks a pod of the group up in the Kubernetes API
	// (SetPodGoneLookup); nil when the runner installed none.
	podGone func(ctx context.Context, pod string) (types.UID, bool, error)
	// promotedPodNoted names the site whose pod a promotion's confirmation
	// read named (notePromotionConfirmed), until that promotion is recorded
	// (recordPromotion): the record keeps the site's writablePod only then
	// (V8).
	promotedPodNoted string

	// lastFenceRetryLog rate-limits the poll-driven split-brain fence
	// retry's log lines: the retry itself runs every poll while the
	// condition persists, but repeating the same Info/Error at poll
	// frequency would fill the log with a fact already surfaced. Protected
	// by mu.
	lastFenceRetryLog time.Time

	// Ordered update orchestration.
	updater *UpdateController

	// ApplyUpdate is a callback provided by the runner that patches a single
	// site's Deployment to match the desired spec. The topology manager calls
	// this from the UpdateController when a rolling update is in progress.
	ApplyUpdate func(ctx context.Context, siteName string) error

	// PodReady is a callback provided by the runner, wired together with
	// ApplyUpdate, that reports whether a site's pod for its current pod
	// template is Ready, and has been for podStableFor (see PodReadiness).
	// The ordered update gates every roll and handoff on it (see
	// UpdateTarget.PodReady). Nil turns that gate off; only tests leave it
	// nil.
	PodReady func(ctx context.Context, siteName string) (PodReadiness, error)

	// PreflushRestore is a callback provided by the runner, wired together
	// with ApplyUpdate, that returns the dirty-page settings a site's
	// my.cnf configures from a fresh read of the group
	// (configuredDirtyPageSettings). The ordered update pre-flushes a
	// direct-replica follower and the old active before it replaces their
	// pods, and restores these settings first (UpdateTarget.PreflushRestore).
	// Nil skips planned pre-flushes; only tests leave it nil.
	PreflushRestore func(ctx context.Context, siteName string) (mysql.DirtyPageRestore, error)

	// KeyringRollRefusal is a callback provided by the runner, wired
	// together with ApplyUpdate, that reports why a site's pod must not be
	// replaced now: its memory-backed keyring holds keys the pod its
	// Deployment would get does not (KeyringRollRefusedError). The ordered
	// update asks it before it rolls a site and before it hands off the
	// active one (UpdateTarget.KeyringRollBlocked). Nil turns the check
	// off; only tests leave it nil.
	KeyringRollRefusal func(ctx context.Context, siteName string) error

	// keyringRollRetryAt is when checkUpdate may start another attempt
	// after one held sites for their keyring (KeyringRollHeldError).
	// Protected by mu.
	keyringRollRetryAt time.Time

	// cloneRecipientRetryAt is when checkUpdate may start another attempt
	// after one held an unreachable clone recipient
	// (CloneRecipientHeldError). Protected by mu.
	cloneRecipientRetryAt time.Time

	// deploymentRefusedRetryAt is when checkUpdate may start another
	// attempt after the API server refused a site's Deployment as invalid
	// (a spec value the group's schema accepts but a Deployment does not).
	// Protected by mu.
	deploymentRefusedRetryAt time.Time

	// cloneUnseal is the clone whose start was last deferred until its
	// recipient's pod runs the writable keyring (startBootstrapByName), or
	// nil. Under OrderedUpdate that roll is a Deployment change only the
	// ordered update applies, and a recipient is rarely a healthy direct
	// replica (it is being recloned because it is not), so the update
	// rolls it on this record instead (cloneUnsealIntentLiveLocked,
	// UpdateTarget.CloneRecipient). Protected by mu.
	cloneUnseal *cloneUnsealIntent
	// recloneExitRoll is the clone recipient whose keyring roll for the
	// administrator's reclone that supersedes an emergency promotion
	// attempt is running (attempt_reclone_exit_roll.go), or "";
	// recloneExitRollRetryAt holds off the next one after a roll that did
	// not complete. Protected by mu.
	recloneExitRoll        string
	recloneExitRollRetryAt time.Time

	// pollSeq counts polls; a clone deferral is recorded with the poll
	// that made it. Protected by mu.
	pollSeq uint64

	// updateStall is why the ordered update last stopped on a pod that is
	// not Ready, empty when it is not stalled, and updateStallSite the site
	// it stopped on. updateStallRetryAt is when checkUpdate may try again.
	// updateStallGen moves on every record or clear, so a background
	// recheck only clears the stall it checked; updateStallChecking marks
	// one in flight. Protected by mu.
	updateStall         string
	updateStallSite     string
	updateStallRetryAt  time.Time
	updateStallGen      uint64
	updateStallChecking bool
	// stallRechecks tracks recheckUpdateStall's goroutine through its
	// status emission, which runs after updateStallChecking is cleared.
	stallRechecks sync.WaitGroup

	// Bootstrap orchestration. When bootstrap is nil or bootstrapCfg.ReplUser is
	// empty, auto-bootstrap is disabled. bootstrapPhase/bootstrapErr are protected by mu.
	bootstrap      *BootstrapController
	bootstrapCfg   BootstrapConfig
	bootstrapPhase BootstrapPhase
	bootstrapErr   error

	// bootstrapSource records how the current bootstrap was initiated
	// ("fresh-deploy", "auto-clone", or "reclone"). Propagated through
	// BootstrapStatusCallback into condition messages. Protected by mu.
	bootstrapSource string

	// bootstrapRecipient records the site currently being cloned into.
	// Consulted only while bootstrapPhase is in-flight, so a stale value
	// left behind by a finished bootstrap is inert. Protected by mu.
	bootstrapRecipient string

	// reclonePendingSite is set by the runner when the reclone annotation
	// requests a reclone of a specific site. Processed during the next
	// poll cycle then cleared. reclonePendingOwner names the restore-owned
	// queue (status.restoreReclones.confirmToken) that requested it, or is
	// empty for an administrator's request; the clone carries it to
	// RecloneCompleteCallback. Protected by mu.
	reclonePendingSite  string
	reclonePendingOwner string
	// recloneRequestSeq identifies the pending reclone request: it moves
	// whenever reclonePendingSite is set or cleared
	// (setReclonePendingLocked), and not when the request only changes
	// owner. A reclone's admission carries the value it started with, and
	// claimBootstrap commits the clone only while it is unchanged, so a
	// request withdrawn (or replaced) while admission waited on the donor
	// check or the keyring gate never becomes a CLONE INSTANCE. Protected
	// by mu.
	recloneRequestSeq uint64

	// keyringGate, when set, is consulted before every clone into a
	// site. Encryption-at-rest sites normally run with a read-only
	// keyring, but a CLONE INSTANCE recipient re-encrypts the donor's
	// tablespace keys under a new master key of its own — which a
	// read-only keyring cannot accept. The gate asks the reconciler to
	// unseal the recipient and reports whether it is ready yet; a clone
	// that starts against a sealed recipient fails partway and leaves
	// the data directory unusable. RequestKeyringUnseal is a no-op when
	// encryption is off, so the gate is wired even on plaintext groups.
	// Nil only in tests that do not exercise the gate.
	keyringGate KeyringGate

	// autoBootstrapSuppressed is set by the runner while a one-shot
	// initFromBackup restore has not succeeded (in flight or failed). It
	// prevents every clone (the fresh-deploy and auto-clone paths) from
	// racing the restore Job to populate the primary, or from copying a
	// failed load's partial data; the fresh-deploy path still seeds, since
	// the Job needs a writable seed (see maybeStartFreshDeployBootstrap).
	// It also withholds the DNS record (see dnsWithheldForRestore): the
	// seed is not the application's database until the restore succeeds.
	// Protected by mu. See runner.sync().
	autoBootstrapSuppressed bool

	// initRestoreSeed names the site an initFromBackup restore loads into
	// while autoBootstrapSuppressed is set: the seed this process published,
	// or, after an operator restart, the one the runner reads from the
	// persisted status (initRestoreSeedSite). It is the re-assert authority
	// for that seed (checkPrimaryReassert) and the only site that may be
	// promoted while the restore has not succeeded: every other site is
	// held empty, because nothing is cloned until it does. Cleared with
	// autoBootstrapSuppressed. Protected by mu.
	initRestoreSeed string

	// topologyFrozen is set by the runner while an in-place restore
	// (spec.restoreInPlace) is actively mutating the cluster. Unlike
	// autoBootstrapSuppressed (which only gates fresh-deploy cloning),
	// this flag blocks every cross-site decision — promotion, reclone,
	// auto-bootstrap, even fencing of a returning old primary. The
	// topology manager observes state normally (so status still
	// reflects reality) but takes no corrective action until the
	// in-place restore reconciler clears the flag. Protected by mu.
	// See runner.sync() and MysqlFailoverGroupReconciler.reconcileInPlaceRestore.
	topologyFrozen bool

	// plannedSlot is the group's planned-failover claim slot, shared with
	// every other manager generation of the group and installed by
	// WireRegisteredManager before Run (see planned_failover_claim.go).
	// While it holds a claim (a run or a hold) this manager takes no
	// automatic cross-site action, ordered update, rotation, follower
	// mutation, bootstrap of a promotable site, or DNS reconcile. The
	// pointer is protected by mu; the slot has its own leaf mutex.
	plannedSlot *PlannedClaimSlot
	// plannedGateRunID and plannedGateAttemptAt rate-limit a waiting
	// run's follower-mutation gate attempts. lastPlannedRunRecorded is the
	// run whose promotion RecordPlannedPromotion last recorded (idempotence
	// per runId), and lastPlannedRunSequence the number its record took.
	// Protected by mu.
	plannedGateRunID       string
	plannedGateAttemptAt   time.Time
	lastPlannedRunRecorded string
	lastPlannedRunSequence int64

	// followerMutationGate is the admission barrier between follower
	// mutations (recovery drain, old-primary recovery, source convergence)
	// and topology handoffs (planned promotion, ordered-update claim),
	// which publish their suppression flag only once every admitted
	// mutation has finished. Never entered while holding mu. See
	// beginFollowerMutation.
	followerMutationGate mutationGate

	// retired is set when the runner stops or replaces this manager; a
	// retired manager starts no further ordered update. updateWorkers
	// tracks the ordered-update goroutines startUpdate launched, which
	// outlive Run. Protected by mu (updateWorkers is self-synchronized).
	retired       bool
	updateWorkers sync.WaitGroup
	// detachedWork counts the other goroutines Run's polls start that can
	// write and outlive the poll: a bootstrap (clone, replication setup,
	// keyring hold release) and the background load of the server_uuid
	// history. joinWork waits for it. So does the work a restore starts
	// (startRestoreWork), which a retired manager refuses.
	detachedWork sync.WaitGroup
	// redoLogEnable is the ALTER INSTANCE ENABLE INNODB REDO_LOG after a
	// restore, replayChannelRemoval the removal of its replay channel.
	// Protected by mu.
	redoLogEnable        restoreWork
	replayChannelRemoval restoreWork
	// cloneRecipient serializes a bootstrap's work on its recipient with
	// the resolution of an emergency promotion attempt naming that site
	// (clone_recipient_guard.go). Its own mutex; never taken under mu.
	cloneRecipient cloneRecipientGuard

	// predecessorUpdateInFlight is set on a manager that replaced one
	// whose ordered-update goroutine was still running: that goroutine
	// may still be handing off or repointing the sites, so this manager
	// mutates no follower and starts no update until the runner clears
	// it when the goroutine exits. Protected by mu.
	predecessorUpdateInFlight bool
	predecessorUpdateSince    time.Time

	// beforePromotionClaim, when set (tests only), runs between the
	// emergency failover's or primary re-assert's eligibility checks and
	// their beginAutoPromotionOf claim.
	beforePromotionClaim func(target string)

	// beforeStatusSnapshot, when set (tests only), runs in Poll just
	// before it builds the snapshot for its status write, without tm.mu.
	beforeStatusSnapshot func()

	// predecessorBusy, set by the runner when this manager replaced
	// another, reports whether a replaced manager is still changing the
	// sites (see predecessorMutating). Protected by mu.
	predecessorBusy func() bool

	// recoveryDeferred records that old-primary recovery is standing down
	// for a handoff, so the deferral is logged once per transition.
	// Protected by mu.
	recoveryDeferred bool

	// keyringRotationBlocked is the set of sites whose UnsealReason is
	// Rotation. They stay in topology tallies but must not be promoted.
	// keyringRotationBlockedDirty is set when the set changes so Poll
	// re-runs applyCrossSiteAction without waiting for a MySQL state
	// transition. Protected by mu.
	keyringRotationBlocked      []string
	keyringRotationBlockedDirty bool

	// keyringRotationReserved is the set of sites whose rotation the
	// encryption reconciler has admitted but whose UnsealReason=Rotation
	// is not yet in keyringRotationBlocked. A reservation blocks promotion
	// exactly like the durable set and is decided under mu against the
	// ordered-update claim, so a rotation and an update handoff can never
	// both be admitted. Protected by mu.
	keyringRotationReserved []string

	// followerMasterKey is the follower InnoDB master key creation's
	// bookkeeping: the sites the encryption reconciler asks for, their
	// retry state and the fences owed a restore (follower_master_key.go).
	// Protected by mu.
	followerMasterKey followerMasterKeyState

	// restoreReclonePending is the set of sites an in-place restore still
	// has to reclone (status.restoreReclones.pending). They hold pre-restore
	// data, so they must not be promoted automatically. A change arms
	// keyringRotationBlockedDirty, which re-runs applyCrossSiteAction for
	// any change to the promotion-blocked set. Protected by mu.
	restoreReclonePending          []string
	restoreReclonePromotionRefused []string

	// restoreRecloneBlocked is the set of pending sites that must not be
	// cloned now: their queue is Armed (its restore runs) or Held (the
	// primary is no trusted donor). checkReclone refuses them whoever
	// asked. Protected by mu.
	restoreRecloneBlocked []string

	// restorePeerHeld is the set of sites whose replication the operator
	// must not start (status.restoreReclones.pending; see
	// restore_peer_replication.go), and restorePeerRestop the subset whose
	// receiver Poll re-stops. Protected by mu. peerStartMu orders every
	// operator-issued replication start (read side, held across the
	// start) against a restore adding sites to the hold (write side), so
	// a start admitted before the hold finishes before the receivers are
	// stopped, and every later one sees the hold.
	restorePeerHeld   []string
	restorePeerRestop []string
	peerStartMu       sync.RWMutex
	// restoreProtectionMu serializes every write of the restore guards
	// (restorePeerHeld, restorePeerRestop, restoreRecloneBlocked,
	// restoreReclonePending, topologyFrozen and the offline_mode fence
	// site/owner): applyRestoreProtection and initRestoreProtection (with
	// the uncached read that confirms a release), and the restore's own
	// writes (EnforceRestoreOfflineFence, ReleaseRestoreOfflineFence, the
	// hold added by StopRestorePeerReplication). Taken before
	// restoreFenceMu and mu.
	restoreProtectionMu sync.Mutex
	// bootstrapRefusedSite is the last recipient bootstrap admission
	// refused for a restore hold, so the refusal is logged once.
	// bootstrapAdmitting is the recipient whose admission is in progress
	// (between the reservation and bootstrapPhase=Cloning). Protected by
	// mu.
	bootstrapRefusedSite string
	bootstrapAdmitting   string

	// restoreFenceSite/Owner name the site whose offline_mode fence an
	// in-place restore (owner = its confirm token) holds; Poll re-asserts
	// it. restoreFenceReleased is the last owner released, so a stale
	// runner sync cannot re-arm it. restoreFenceMu (not mu) guards them and
	// serializes enforce, re-assert and release, which run SQL.
	restoreFenceMu       sync.Mutex
	restoreFenceEvents   bool
	restoreFenceSite     string
	restoreFenceOwner    string
	restoreFenceReleased string

	// crossSiteRetry is armed when applyCrossSiteAction deferred a decision
	// because an update, bootstrap, planned failover or in-place restore
	// held the cross-site path, the anti-flap cooldown refused a promotion,
	// or a promotion attempt failed. Cross-site actions are otherwise driven
	// by state transitions, and the transition that was swallowed does not
	// repeat (a dead primary stays Unreachable), so Poll re-evaluates the
	// current topology once the guards are released and
	// crossSiteRetryNotBefore has passed. Protected by mu.
	crossSiteRetry          bool
	crossSiteRetryNotBefore time.Time
	// crossSiteRetryReason is the reason the retry was last armed for;
	// a fence-gate wake acts only on a retry the gate armed.
	crossSiteRetryReason CrossSiteRetryReason
	// fenceWake (capacity 1) wakes Run when a sidecar's report may have
	// proven the fence of an old primary the emergency path waits for
	// (old_primary_fence.go: decideOnFenceWake).
	fenceWake chan struct{}
	// promotionWake (capacity 1) wakes Run right after a confirmed
	// promotion or primary re-assert sets promotionAwaitingPoll so
	// status.sites[] and mysql-<group>-primary pod labels switch
	// immediately instead of waiting for the next pollInterval tick.
	promotionWake chan struct{}
	// onCrossSiteRetry, when set (DST/tests), observes every attributed
	// cross-site retry decision (K177), called outside tm.mu.
	onCrossSiteRetry func(CrossSiteRetryReason)
	// simYield, when set (DST only), yields at internal promotion and
	// follower-mutation points outside all locks. Nil in production.
	simYield func(point string)
	// Test-only synchronization points. Both run with mu held for
	// reading and fence.mu held. Neither may call back into the manager.
	afterAnswerSelectionForTest func()
	afterReleaseReadForTest     func()
	keyringPromotionSkipped     []string
	keyringPromotionRefused     []string

	// handoffFencedSource names the source of a maintenance handoff until
	// the first poll that started after it consumes it
	// (recordHandoffPromotion).
	handoffFencedSource string
	// promotionAwaitingPoll names the target of a promotion or primary
	// re-assert this process recorded, until a poll that started after it
	// reads the target or declares it Unreachable (see poll).
	promotionAwaitingPoll string
	// writePause is set by the poll while the operator's own handoff or
	// planned failover explains a topology with no writable site: the
	// message for status. See plannedWritePause.
	writePause string
	// promotionEndedWritePause says the promotion promotionAwaitingPoll
	// names followed a fence the operator set itself (a handoff or a
	// planned failover), so the wait for its first read is the tail of
	// that pause. An emergency failover fences nothing and sets false.
	promotionEndedWritePause bool

	// specDriftSites lists site names whose Deployment spec-hash differs
	// from the desired hash. Set by the runner, consumed by checkUpdate.
	// Protected by mu.
	specDriftSites []string
	// specRefusedSites lists the sites whose Deployment is refused for its
	// selector (workload_selector.go), as the runner last computed them.
	specRefusedSites []string
	// specHeldSites lists the sites whose Deployment differs from the
	// desired render but waits for the paced rollout (rollout.go): no
	// ordered update starts for them. Protected by mu.
	specHeldSites []string
	// specRemountOnlySites lists the drift sites whose only difference is
	// a storage remount request (runner.go specDriftSnapshot). Protected
	// by mu.
	specRemountOnlySites []string
	// specDriftKnown is set once the runner has computed specDriftSites.
	specDriftKnown bool

	// recloneCompletedSite prevents an annotation-cleanup outage from
	// repeating an already-successful destructive clone. Poll retries
	// only the durable annotation removal while this is set.
	recloneCompletedSite  string
	recloneCompletedOwner string

	// cloneHoldReleaseSite retries the release of a Clone keyring hold
	// after a finished bootstrap whose release write failed, or that a
	// clone's settlement handed over. Poll retries only the release — it
	// must not start another CLONE INSTANCE. cloneHoldReleaseCompleted is
	// true when the bootstrap completed (releaseCloneHoldOf).
	cloneHoldReleaseSite      string
	cloneHoldReleaseCompleted bool

	// cloneHeldSites are the sites the group's status shows held
	// Unsealed for a clone (UnsealReason=Clone), as the runner last read
	// them, and cloneHoldUnclaimed counts, per held site, the polls in a
	// row in which nothing wanted that hold. releaseAbandonedCloneHolds
	// releases a hold nothing has wanted for long enough. Both come from
	// durable state (the status and the requests the runner reads from
	// the group), so an operator restart loses nothing. Protected by mu.
	cloneHeldSites     []string
	cloneHoldUnclaimed map[string]int
	// cloneHoldWanted records, per site, the last poll in which a clone of
	// it was asked for (noteCloneHoldWantedLocked). Protected by mu.
	cloneHoldWanted map[string]uint64
	// cloneHoldSweeping is set while a sweep runs (sweepCloneHolds), and
	// cloneHoldReleasing names the site whose hold it is releasing:
	// startBootstrapFor admits no clone into it meanwhile. Protected by
	// mu. cloneHoldSweeps counts running sweeps.
	cloneHoldSweeping  bool
	cloneHoldReleasing string
	cloneHoldSweeps    sync.WaitGroup
	// predecessorCloneHoldSweep is set while a manager this one replaced
	// may still be inside a clone-hold sweep: its release guard
	// (cloneHoldReleasing) is its own, so this manager admits no clone
	// until the runner has joined that sweep (retireManagerLocked).
	// Protected by mu.
	predecessorCloneHoldSweep bool
	// cloneHoldKept names held sites whose release was refused because
	// they cannot be sealed again (errAbandonedCloneHoldKept); they are
	// not tried again while they stay held. Protected by mu.
	cloneHoldKept map[string]bool

	// resealSites are the sites the group's status shows escrowed after
	// an abandoned clone hold, waiting for their seal roll
	// (UnsealReason=CloneAbandoned, Phase=Escrowed), as the runner last
	// read them. The ordered update reseals them even when they are not
	// direct replicas (UpdateTarget.Reseal). Protected by mu.
	resealSites []string

	// StatusCallback is invoked after each poll cycle that produces a state change.
	// The runner sets this to push status updates to the CR.
	StatusCallback func(TopologySnapshot)

	// BootstrapStatusCallback is invoked from the bootstrap goroutine when the
	// bootstrap phase changes. Unlike StatusCallback it pushes only the
	// Bootstrapping condition and status.bootstrapFailure, so that
	// unrelated conditions (Degraded, ReplicationBroken, Updating, ...) are
	// not inadvertently cleared by a partially-populated TopologySnapshot
	// during an async bootstrap run. view is the manager's bootstrap state,
	// sampled in one critical section. It returns nil once that view is
	// stored, and an error when it is not (the write failed, or the view
	// is no longer the manager's and was not written).
	BootstrapStatusCallback func(view BootstrapView) error

	// RecloneCompleteCallback durably consumes the reclone annotation
	// after the requested bootstrap attempt completes. Keeping it until
	// then lets an operator restart retry an interrupted attempt. outcome
	// reports whether the clone succeeded and which restore-owned queue,
	// if any, requested it.
	RecloneCompleteCallback func(ctx context.Context, site string, outcome RecloneOutcome) error

	// ArchiveTail is the PITR archiving status source of the pre-reclone
	// archive-tail wait (recloneArchiveTailSettled). nil skips the wait:
	// no PITR status source is wired.
	ArchiveTail ArchiveTailSource
	// ArchiveTailNotArchivedCallback reports a reclone that goes ahead
	// without its recipient's binary log tail confirmed archived; the
	// runner records the PITRArchiveTailNotArchived Event.
	ArchiveTailNotArchivedCallback func(site, reason string)
	// CloneServerUUIDNotRotatedCallback reports a clone recipient that
	// came back with the server_uuid it had before the clone
	// (verifyCloneServerUUIDRotated); the runner records the
	// CloneServerUUIDNotRotated Event.
	CloneServerUUIDNotRotatedCallback func(site, serverUUID string)
	// ReassertDataLossCallback reports a source a planned failover left
	// fenced that the re-assert makes writable again although it no
	// longer holds part of the set it was fenced with, and no site holds
	// that part (reassertNamedSourceCheck). The runner raises the
	// PlannedSourceTransactionsLost Event.
	ReassertDataLossCallback func(site, runID, lostGtid string, lostCount int64)
	// cloneIdentity holds the recorded pre-clone server_uuids whose clone
	// has no outcome yet (clone_server_uuid.go). It has its own locks.
	cloneIdentity cloneIdentityTracker
	// ownLoss holds, by site, the report of a site that lacks transactions
	// it issued itself (own_transactions_lost.go), and
	// ownLossPromotionRefused the candidates the last promotion decision
	// refused for it. Protected by mu.
	ownLoss                 map[string]*ownLossRecord
	ownLossPromotionRefused []string
	// ownLossProof holds, by site, the snapshot of the primary a follower
	// with a running channel must have executed past before a deficit of
	// its own transactions counts as a hole (proveOwnLossHole);
	// ownLossLagNoted the followers whose unproven deficit was logged.
	ownLossProof    map[string]*ownLossProof
	ownLossLagNoted map[string]bool
	// primaryOwnLossLogged is the last finding
	// notePrimaryLacksOwnTransactions logged.
	primaryOwnLossLogged string
	// ownLossCleared says, by site, why its last report ended (until the
	// site is reported again). Protected by mu.
	ownLossCleared map[string]string
	// eventOutbox holds topology transitions no status write has announced
	// yet, oldest first (topology_event_outbox.go). Protected by mu.
	eventOutbox topologyEventOutbox
	// siteIdentity holds the server_uuids each site has run under. It has
	// its own lock.
	siteIdentity siteIdentityTracker
	// recloneForSim, when set, stands in for the clone of a reclone
	// (topology_sim.go). Never set in production.
	recloneForSim func(donor, recipient string) bool
	// recloneTail is the pre-reclone wait in progress and
	// recloneTailSettled the site whose wait ended while its clone has not
	// started yet. Only Poll's goroutine (checkReclone) uses them. The
	// wait's steps run on goroutines of their own (recloneTailWorkers
	// counts them) and hand their result back under recloneTailMu.
	// recloneTailRun, when set, runs a step in place of `go`: simulations
	// and deterministic tests run it inline.
	recloneTail        *recloneTailWait
	recloneTailSettled string
	recloneTailMu      sync.Mutex
	recloneTailWorkers sync.WaitGroup
	recloneTailRun     func(step func())

	// EmergencyFailoverCallback is invoked synchronously after a
	// successful emergency failover Execute, on the same goroutine that
	// drove the failover. The runner wires this to
	// DragonflyManager.Enqueue, which only queues a best-effort Dragonfly
	// promotion for the Dragonfly manager's own Run goroutine, so the cache
	// subsystem follows the durable promotion. The callback
	// must not return errors or block — emergency MySQL failover safety
	// is unconditional.
	EmergencyFailoverCallback func(ctx context.Context, target, oldPrimary string)

	// sleep is time.Sleep in production. The deterministic simulation
	// harness replaces it so short in-poll retry backoffs (e.g.
	// verifyDirectReplica) do not consume wall-clock time per trial.
	sleep func(time.Duration)

	// killWaitSleep, when set, replaces the wait between the reads of a
	// killed attempt session's listing (SetKillWaitSleepForSim). Nil in
	// production.
	killWaitSleep func(ctx context.Context, d time.Duration) error

	mu           sync.RWMutex
	lastPollTime time.Time
	ready        bool
	cancelFunc   context.CancelFunc

	// metricsStopped is set when the runner is shutting this manager
	// down. Poll skips site-gauge emission so a late cycle after a
	// timed-out join cannot resurrect deleted series.
	metricsStopped atomic.Bool
	// restartCostMu orders a planned pre-flush's observation
	// (preflushObserved), which an update worker that outlives Run may
	// make, with the deletion of the group's series
	// (clearManagedSiteGauges): an observation either lands before the
	// series are deleted or is dropped.
	restartCostMu sync.Mutex
}

// SiteStatusEntry is a single site's status in the StatusResponse. Its
// enum fields carry the CR values (status.sites[] and spec.sites[].role).
type SiteStatusEntry struct {
	Name                      string                          `json:"name"`
	Role                      v1beta1.SiteRole                `json:"role,omitempty"`
	State                     v1beta1.SiteState               `json:"state"`
	SourceHost                string                          `json:"sourceHost,omitempty"`
	SourceConvergenceState    v1beta1.SourceConvergenceState  `json:"sourceConvergenceState,omitempty"`
	SourceConvergenceReason   v1beta1.SourceConvergenceReason `json:"sourceConvergenceReason,omitempty"`
	ServingHealthy            bool                            `json:"servingHealthy,omitempty"`
	RecoveryState             v1beta1.SiteRecoveryState       `json:"recoveryState,omitempty"`
	DivergentGtid             string                          `json:"divergentGtid,omitempty"`
	DivergentTransactionCount *int64                          `json:"divergentTransactionCount,omitempty"`
	DivergenceDetectedBy      v1beta1.DivergenceDetector      `json:"divergenceDetectedBy,omitempty"`
	DivergenceComparedTo      string                          `json:"divergenceComparedTo,omitempty"`
	LostGtid                  string                          `json:"lostGtid,omitempty"`
	LostTransactionCount      *int64                          `json:"lostTransactionCount,omitempty"`
	LostComparedTo            string                          `json:"lostComparedTo,omitempty"`
}

// StatusResponse is returned by the /status endpoint.
type StatusResponse struct {
	ActiveSite string            `json:"activeSite"`
	Sites      []SiteStatusEntry `json:"sites"`
	PollTime   string            `json:"pollTime"`
	// LastFailover is the most recent failover in the shape of the CR's
	// status.lastFailover, as /ws/status carries it; omitted before the
	// first one.
	LastFailover *platform.FailoverRecord `json:"lastFailover,omitempty"`
}

const (
	// defaultFailoverCooldown and defaultConnectionDrainTimeout are the API
	// defaults of spec.failoverCooldown and spec.connectionDrainTimeout,
	// applied to an unset field only; admission rejects a zero.
	defaultFailoverCooldown       = 5 * time.Minute
	defaultConnectionDrainTimeout = 30 * time.Second
	// recoveryRetryDelay is the stabilization window after RecoverOldPrimary.
	// During this window the operator waits for replication to report healthy
	// instead of immediately resetting replica metadata again on the next poll.
	recoveryRetryDelay = 30 * time.Second
	// failoverRetryBackoff spaces out retries of a promotion whose Execute
	// failed, so a persistently failing candidate is not re-fenced and
	// re-drained on every poll.
	failoverRetryBackoff = 10 * time.Second
	// catchUpRefusalMaxBackoff caps the delay between emergency failovers
	// the catch-up gate keeps refusing for the same candidate and old
	// primary. Each refusal paused the old primary's writes for up to the
	// gate's 30s, so consecutive refusals are spaced 10s, 20s, 40s, 80s,
	// then 2 minutes apart. An old primary that stops answering is failed
	// over from at once (deferAfterCatchUpRefusal probes it).
	catchUpRefusalMaxBackoff = 2 * time.Minute
	// catchUpRefusalResetAfter starts the refusal count again when the
	// previous refusal is this old.
	catchUpRefusalResetAfter = 10 * time.Minute
)

// siteRecovery tracks one site's old-primary recovery lifecycle.
type siteRecovery struct {
	state          v1beta1.SiteRecoveryState
	retryAfter     time.Time
	divergentGtid  string
	divergentCount int64
	// detectedBy names the check that recorded the divergence
	// (divergenceDetectedByRecovery or divergenceDetectedByAudit) and
	// comparedTo the primary the set was computed against. Both are set
	// only while state is v1beta1.RecoveryStateBlocked; comparedTo may be empty for
	// a block restored from a status written before it was recorded.
	detectedBy     v1beta1.DivergenceDetector
	comparedTo     string
	drainStartedAt time.Time
	drainComplete  bool
}

// NewTopologyManager creates a TopologyManager for the given configuration.
// siteCheckers must be parallel to cfg.Sites.
func NewTopologyManager(cfg TopologyConfig, siteCheckers []mysql.Checker, failover *FailoverController, updater *UpdateController, bootstrap *BootstrapController, bootstrapCfg BootstrapConfig, tainter platform.NodeTainter, hub *platform.Hub, dns platform.DNSUpdater, logger *slog.Logger) *TopologyManager {
	return NewTopologyManagerWithClock(cfg, siteCheckers, failover, updater, bootstrap, bootstrapCfg, tainter, hub, dns, logger, clock.RealClock{})
}

// NewTopologyManagerWithClock creates a TopologyManager with an injectable clock for testing.
func NewTopologyManagerWithClock(cfg TopologyConfig, siteCheckers []mysql.Checker, failover *FailoverController, updater *UpdateController, bootstrap *BootstrapController, bootstrapCfg BootstrapConfig, tainter platform.NodeTainter, hub *platform.Hub, dns platform.DNSUpdater, logger *slog.Logger, clk clock.Clock) *TopologyManager {
	cooldown := time.Duration(cfg.FailoverCooldown)
	if len(siteCheckers) != len(cfg.Sites) {
		panic(fmt.Sprintf("topology manager: got %d MySQL checkers for %d configured sites", len(siteCheckers), len(cfg.Sites)))
	}
	sites := make([]siteTracker, len(cfg.Sites))
	for i, s := range cfg.Sites {
		role := s.Role
		if role == "" {
			role = state.SiteRolePrimaryCandidate
		}
		sites[i] = siteTracker{
			name:          s.Name,
			zone:          s.Zone,
			lbIP:          s.LoadBalancerIP,
			role:          role,
			taintSelector: s.TaintSelector,
			host:          s.Host,
			mysql:         siteCheckers[i],
			state:         state.StateUnknown,
		}
	}
	tm := &TopologyManager{
		cfg:                 cfg,
		sites:               sites,
		failover:            failover,
		failoverCooldown:    cooldown,
		updater:             updater,
		bootstrap:           bootstrap,
		bootstrapCfg:        bootstrapCfg,
		tainter:             tainter,
		hub:                 hub,
		dns:                 dns,
		logger:              logger,
		clock:               clk,
		sleep:               time.Sleep,
		recovery:            make(map[string]*siteRecovery),
		gtidAudit:           make(map[string]*gtidAuditSchedule),
		gtidAuditSourceUUID: make(map[string]string),
		fenceWake:           make(chan struct{}, 1),
		promotionWake:       make(chan struct{}, 1),
	}
	tm.followerMutationGate.clock = clk
	// Coverage start C of the fence gate (plans/final.md §1): pods of a
	// site this process never heard may have been renewed by an operator
	// before it, so the unheard-pod bound counts from here.
	tm.fence.createdAt = clk.Now()
	if updater != nil {
		updater.SetReplicaStartGate(tm.withReplicaStartGate)
		updater.SetReplicaRejoinCheck(tm.refuseRejoinWithoutOwnTransactions)
		updater.SetHandoffHooks(HandoffHooks{
			SourceFenced:       tm.beginOperatorFenceHold,
			AfterSourceRelease: tm.endOperatorFenceHold,
			LeaveSourceHeld: func(source string) {
				tm.leaveOperatorFenceHold(source, holdOwnerHandoff)
			},
			SourceClearsSettledAt: tm.forwardClearsSettledAt,
			Granting: func(ctx context.Context, site string, sess mysql.Session, recheck func(context.Context) error) (*grantDispatch, error) {
				return tm.targetPodGate(ctx, site, holdOwnerHandoff, sess, recheck)
			},
			CheckClear:      tm.checkTargetClear,
			ObservePromoted: tm.notePromotionConfirmed,
			ProbePeer:       tm.probeReleasePeer,
			SettleGrant: func(ctx context.Context, source, site string) {
				tm.settleReleaseGrant(ctx, source, site, holdOwnerHandoff)
			},
			ReleaseCheck: func(source string) ReleaseBlockers {
				return tm.releaseCheck(source, time.Time{})
			},
		})
	}
	return tm
}

// SetSleepForTest replaces the in-poll retry sleep (used by short verify
// backoffs) so deterministic simulation tests do not spend wall-clock time.
// This should only be used in tests, and only before Run/Poll starts: tm.sleep
// is read from the poll path without synchronization, so calling it on a
// running manager is a data race.
func (tm *TopologyManager) SetSleepForTest(fn func(time.Duration)) {
	tm.sleep = fn
}

// SetKillWaitSleepForSim replaces the wait between the reads of a killed
// attempt session's listing (killAttemptSession). The deterministic
// simulation advances its fake clock there: its clock stands still during
// a poll, and a session the server keeps listed after the KILL (a clear it
// evaluated before it stalled) must use up the bound in simulated time.
// Call it before the manager is used.
func (tm *TopologyManager) SetKillWaitSleepForSim(fn func(ctx context.Context, d time.Duration) error) {
	tm.killWaitSleep = fn
}

// SetLastFailoverTarget restores the failover target from persisted state.
// Called once at startup so recovery logic works across operator restarts.
func (tm *TopologyManager) SetLastFailoverTarget(target string) {
	tm.lastFailoverTarget = target
}

// SetLastFailover restores the failover timestamp from persisted state.
// Called once at startup so the anti-flap cooldown window survives operator
// restart instead of silently resetting to zero (which would let a fresh
// operator process ping-pong promote inside the cooldown that the prior
// process intended to enforce).
func (tm *TopologyManager) SetLastFailover(t time.Time) {
	tm.lastFailover = t
	tm.lastFailoverLocal = false
}

// SetLastFailoverSequence restores the number of the restored failover
// record (0: unnumbered) and floor, the highest number the group holds
// (FailoverSequenceFloor); the next promotion is numbered above both.
// Called once at startup, with SetLastFailover.
func (tm *TopologyManager) SetLastFailoverSequence(seq, floor int64) {
	if !validFailoverSequence(seq) {
		seq = 0
	}
	tm.lastFailoverSequence = seq
	// The restored record is read from a durable copy.
	if seq > tm.attempt.durableSeq {
		tm.attempt.durableSeq = seq
	}
	s := tm.sequencerLocked()
	s.observe(seq)
	s.observe(floor)
}

// SetFailoverSequencer gives the manager the group's sequencer in this
// process. Call at startup, before Run.
func (tm *TopologyManager) SetFailoverSequencer(s *FailoverSequencer) {
	if s == nil || s == tm.sequencer {
		return
	}
	if tm.sequencer != nil {
		// Numbers the manager already saw are kept.
		s.observe(tm.sequencer.highest())
	}
	tm.sequencer = s
}

// sequencerLocked is tm's sequencer, made on first use. Must hold mu once
// running.
func (tm *TopologyManager) sequencerLocked() *FailoverSequencer {
	if tm.sequencer == nil {
		tm.sequencer = NewFailoverSequencer()
	}
	return tm.sequencer
}

// foreignFailoverCheckInterval paces checkForeignFailover's uncached read
// of the group between status writes.
const foreignFailoverCheckInterval = 10 * time.Second

// checkForeignFailover reads the group uncached and settles a failover
// record of another operator process that its durable copies would keep
// over this manager's own (renumberAboveForeignFailover). It runs on every
// poll, at most once per foreignFailoverCheckInterval, and at once after a
// status write (force): the late write it looks for can land at any time,
// also while this manager has nothing to write and no status changes, and
// the informer cache may not show it yet when a status write returns. A
// read that fails is tried again at the next poll.
func (tm *TopologyManager) checkForeignFailover(ctx context.Context, force bool) bool {
	read := tm.readDurableGroup
	if read == nil {
		return false
	}
	tm.mu.Lock()
	if !force && !tm.foreignFailoverChecked.IsZero() && tm.clock.Since(tm.foreignFailoverChecked) < foreignFailoverCheckInterval {
		tm.mu.Unlock()
		return false
	}
	tm.foreignFailoverChecked = tm.clock.Now()
	tm.mu.Unlock()
	readCtx, cancel := context.WithTimeout(ctx, failoverStateWriteTimeout)
	defer cancel()
	fg, err := read(readCtx)
	if err != nil {
		tm.mu.Lock()
		tm.foreignFailoverChecked = time.Time{}
		tm.mu.Unlock()
		tm.logger.Debug("could not read the group to check for another process's failover record; retrying at the next poll",
			"fg", tm.cfg.Name, "error", err)
		return false
	}
	if fg == nil {
		return false
	}
	return tm.renumberAboveForeignFailover(fg)
}

// renumberAboveForeignFailover settles, for the leader, a failover record
// of another operator process that the durable copies would keep over this
// process's own. Three cases, all the work of a process that led before
// this one and whose write landed after this process restored (a leader
// that lost its lease with a write in flight):
//
//   - fg holds a number this process never gave or saw
//     (FailoverSequenceFloor above the group's sequencer). That process's
//     promotions came before this leader's, but its number can be the
//     higher.
//   - a durable copy of fg holds another event than the manager's and
//     orders above it: it carries the same number (each process missed the
//     other's record) and the later stamp. Equal numbers are ordered by
//     their stamps, that is by two clocks, and every writer would keep the
//     other record.
//   - a durable copy holds another event with the same number and the same
//     second (another target). Neither is newer by any rule: a reader
//     takes the status copy, the annotation writer takes whichever was
//     written last, and so the other process's late write stands in the
//     copy it reached. Only a strictly higher number settles it.
//
// Each copy is judged by itself (safeFailoverRecordCopies): the late write
// may have reached one of them only, and the record the two copies select
// together (EffectiveFailoverRecord) can then still be this manager's.
//
// The one tie that is not another process's is the manager's own: a
// planned failover that names a target it could not confirm keeps the
// record's time, watermark and number (lastFailoverNameOnly), and the
// copies hold the previous target until the status write lands. It is left
// alone.
//
// When the manager's record is one this process recorded
// (lastFailoverLocal), it takes the next number above and both copies are
// written again: the leader's promotion is the latest by definition, and a
// strictly higher number says so to every reader, whatever the stamps.
// Otherwise (a restored record, which the late one may well be newer than)
// the number is only observed, so the next promotion numbers above it. A
// durable record without a number is left to the time order: a number
// cannot outrank it (compareFailoverRecords), so renumbering would repeat
// without effect. Returns whether it renumbered. Called with an uncached
// read of the group, only while this process leads (checkForeignFailover).
func (tm *TopologyManager) renumberAboveForeignFailover(fg *v1beta1.MysqlFailoverGroup) bool {
	foreign := FailoverSequenceFloor(fg)
	statusRecord, oobRecord, _ := safeFailoverRecordCopies(fg, tm.clock.Now())
	tm.mu.Lock()
	seq := tm.sequencerLocked()
	current := tm.inMemoryFailoverRecordLocked()
	unseen := foreign > seq.highest()
	seq.observe(foreign)
	nameOnly := tm.lastFailoverNameOnly
	conflictsWith := func(durable FailoverRecord) bool {
		if durable.IsZero() || durable.Sequence == 0 || current.IsZero() || durable.sameEvent(current) {
			return false
		}
		switch c := compareFailoverRecords(durable, current); {
		case c > 0:
			return true
		case c == 0:
			return durable.Sequence == current.Sequence && !nameOnly
		}
		return false
	}
	conflict := conflictsWith(statusRecord) || conflictsWith(oobRecord)
	if (!unseen && !conflict) || !tm.lastFailoverLocal || current.IsZero() {
		tm.mu.Unlock()
		return false
	}
	n := seq.next()
	if n == 0 {
		tm.mu.Unlock()
		return false
	}
	tm.lastFailoverSequence = n
	current.Sequence = n
	tm.desiredFailoverState = &current
	tm.failoverStateDirty = true
	tm.statusWriteFailed = true
	if tm.statusRetrySnapshot != nil {
		snap := *tm.statusRetrySnapshot
		snap.LastFailover, snap.LastFailoverTarget, snap.LastFailoverSequence, snap.PromotionGtidExecuted =
			tm.lastFailover, tm.lastFailoverTarget, n, tm.promotionGtidExecuted
		tm.statusRetrySnapshot = &snap
	}
	tm.mu.Unlock()
	tm.logger.Warn("renumbered the failover record above a number another operator process gave",
		"fg", tm.cfg.Name, "target", current.LastFailoverTarget, "lastFailover", current.LastFailover,
		"sequence", n, "foreignSequence", max(foreign, statusRecord.Sequence, oobRecord.Sequence))
	return true
}

// failoverSequenceFor returns the number of the manager's failover record
// when it names target, else 0 (no record for target, or an unnumbered
// one). Must not be called with mu held.
func (tm *TopologyManager) failoverSequenceFor(target string) int64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if target == "" || tm.lastFailoverTarget != target || tm.lastFailover.IsZero() {
		return 0
	}
	return tm.lastFailoverSequence
}

// PromotionWatermarkUnavailable returns why the watermark of the restored
// failover record is unknown and automatic promotion is held, "" when it
// is not.
func (tm *TopologyManager) PromotionWatermarkUnavailable() string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.promotionWatermarkUnavailable
}

// promotionWatermarkHoldLogInterval paces the log line of a standing
// watermark hold.
const promotionWatermarkHoldLogInterval = 5 * time.Minute

// RehydrationRequested returns why the manager asks to be started again
// from the group's durable state, "" when it does not.
func (tm *TopologyManager) RehydrationRequested() string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.rehydrationRequested
}

// retryPromotionWatermark reads the watermark again while it is
// unavailable (once per poll). The hold ends here in one way only: the
// group still records the event the hold is for, and its watermark is
// read, or no copy carries or names one any more (an administrator removed
// the reference of that event; resolvePromotionWatermark). The watermark
// read is then the manager's.
//
// Everything else keeps the hold. A read that fails keeps it. A group that
// records another event, or that is another incarnation, keeps it too:
// that the hold's event is no longer the recorded one says nothing about
// which history a candidate must hold, and the manager's authority is the
// old event's. The manager then asks to be started again from the group
// (RehydrationRequested), and the restart installs the authority and the
// watermark of the record the group holds now, or a hold for it. So does a
// manager whose own record moved on without a watermark (a carried or
// planned record that had none) while the group still records the held
// event: the hold stays until the group records what the manager holds.
func (tm *TopologyManager) retryPromotionWatermark(ctx context.Context) {
	tm.mu.RLock()
	why, event, resolve := tm.promotionWatermarkUnavailable, tm.promotionWatermarkEvent, tm.resolvePromotionWatermark
	tm.mu.RUnlock()
	if why == "" || resolve == nil {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, failoverStateWriteTimeout)
	defer cancel()
	watermark, ok, err := resolve(readCtx, event)
	tm.mu.Lock()
	if tm.promotionWatermarkUnavailable == "" || !tm.promotionWatermarkEvent.sameEvent(event) {
		tm.mu.Unlock()
		return
	}
	held := func(reason string, err error) {
		// mu is held; it is released here.
		logNow := tm.clock.Since(tm.promotionWatermarkLogged) >= promotionWatermarkHoldLogInterval
		if logNow {
			tm.promotionWatermarkLogged = tm.clock.Now()
		}
		tm.mu.Unlock()
		if logNow {
			tm.logger.Error("promotion watermark unavailable; automatic promotion is held",
				"fg", tm.cfg.Name, "target", event.LastFailoverTarget, "lastFailover", event.LastFailover, "reason", reason, "error", err)
		}
	}
	if err != nil {
		held(why, err)
		return
	}
	if !ok || !tm.inMemoryFailoverRecordLocked().sameEvent(event) {
		reason := "the group no longer records the failover whose promotion watermark is unavailable; the manager is started again from the group"
		if ok {
			reason = "the manager's failover record is not the one whose promotion watermark is unavailable, and the group does not record it yet"
		} else if tm.rehydrationRequested == "" {
			tm.rehydrationRequested = reason
		}
		held(reason, errors.New(reason))
		return
	}
	tm.promotionWatermarkUnavailable, tm.promotionWatermarkEvent = "", FailoverRecord{}
	tm.promotionGtidExecuted = watermark
	tm.groupHasData = true
	// The status copy takes the watermark with the next write.
	tm.statusWriteFailed = true
	tm.mu.Unlock()
	tm.logger.Info("promotion watermark available again; automatic promotion is no longer held for it",
		"fg", tm.cfg.Name, "target", event.LastFailoverTarget, "lastFailover", event.LastFailover, "installed", true)
}

// SetFailoverStateRecorder wires the out-of-band anti-flap store. Call once
// at startup, before Run/Poll: the field is read from the poll path without
// synchronization.
func (tm *TopologyManager) SetFailoverStateRecorder(rec FailoverStateRecorder) {
	tm.failoverState = rec
}

// recordFailover stamps the in-memory promotion state for a promotion that
// has already been confirmed writable, then persists the whole failover
// record (time, target and promotion watermark) out of band.
//
// Every path that promotes — emergency failover, planned switchover, and the
// ordered-update handoff — goes through here, so the durable record can
// never be written by one and skipped by another.
func (tm *TopologyManager) recordFailover(ctx context.Context, now time.Time, target, promotionGtid string) {
	tm.recordPromotion(ctx, now, target, promotionGtid, "")
}

// recordPromotion is recordFailover for a promotion that fenced
// fencedSource (a maintenance handoff), or "" for one that did not. The
// source is published to the poll (handoffFencedSource) in the critical
// section that moves the authority epoch: a poll that started before the
// promotion is discarded at its epoch check and cannot consume it with a
// read from before the fence. It returns the number the record took, or 0
// when it was ignored as an older local sample (or the sequencer is
// exhausted).
func (tm *TopologyManager) recordPromotion(ctx context.Context, now time.Time, target, promotionGtid, fencedSource string) int64 {
	seq, _ := tm.recordPromotionBy(ctx, now, now, target, promotionGtid, fencedSource, "")
	return seq
}

// recordPromotionBy separates the event time from the time authority is
// installed when resolving an emergency attempt after the fact. writerPod
// names a replaced, excluded attempt candidate. proven lists the sites
// whose grants the emergency fence gate excluded.
func (tm *TopologyManager) recordPromotionBy(ctx context.Context, now, installAt time.Time, target, promotionGtid, fencedSource, writerPod string, proven ...string) (int64, error) {
	rec := FailoverRecord{LastFailover: now, LastFailoverTarget: target, PromotionGtidExecuted: promotionGtid}

	tm.mu.Lock()
	// A poll may have changed the tracker since the confirmation. Never
	// exchange the durable grant for a writer set naming another pod.
	pod, at := tm.unrecordedGrantOf(target, fencedSource != "")
	if t := tm.getSite(target); t != nil {
		// Without this promotion's readback, the tracker may still
		// name a former primary. Only a current read can disagree.
		if tm.promotedPodNoted == target && fencedSource != "" && pod != "" && t.writablePod != "" && t.writablePod != pod {
			observed := t.writablePod
			tm.mu.Unlock()
			tm.logger.Error("promotion not recorded: the writable pod disagrees with the write grant", "fg", tm.cfg.Name, "site", target, "pod", pod, "writablePod", observed)
			return 0, fmt.Errorf("site %q confirmed pod %q but the grant names %q", target, observed, pod)
		}
		if tm.promotedPodNoted != target || t.writablePod == "" || (fencedSource != "" && !at.IsZero()) {
			t.writablePod = pod
		}
	}
	tm.authorityEpoch++
	tm.authorityChanges++
	tm.promotedPodNoted = ""
	// The promotion names its target from here; a re-assert's naming ends.
	tm.reassertNamed = reassertNaming{}
	// Each promotion replaces the previous one's marker; one that fenced
	// nothing leaves none.
	tm.handoffFencedSource = fencedSource
	tm.nameActiveSiteLocked(target, true)
	tm.deploymentAuthorityLocked(target)
	tm.promotionGtidExecuted = promotionGtid
	// This promotion's watermark replaces the one that could not be read.
	tm.promotionWatermarkUnavailable, tm.promotionWatermarkEvent = "", FailoverRecord{}
	if strings.TrimSpace(promotionGtid) != "" {
		tm.groupHasData = true
	}
	tm.promotedSite = target
	tm.promotedAt = installAt
	tm.promotionAwaitingPoll = target
	// Every tracker predates the promotion until a poll that started after
	// it (the epoch moved above) reads its site: until then the answers
	// name the target, not a source still tracked Writable.
	for i := range tm.sites {
		tm.sites[i].unreadSincePromotion = true
	}
	tm.promotionEndedWritePause = fencedSource != ""
	recorded := pendingPromotionRecord{target: target, at: installAt, fencedSource: fencedSource, writerPod: writerPod}
	if t := tm.getSite(target); t != nil {
		recorded.targetPod = t.writablePod
		if pod == recorded.targetPod {
			recorded.grantedAt = at
		}
	}
	// A promotion observed by this process supersedes restored state even if
	// the wall clock moved backward. Thereafter, only advance the anti-flap
	// pair: the ordered-update and poll goroutines sample `now` before this
	// lock, so an older local sample can arrive second. The bookkeeping
	// fields above stay last-writer-wins because they describe what this
	// process just did and feed old-primary recovery.
	// lastFailoverLocal is set only for a record stamped by this process's
	// clock (a promotion it recorded, or one a retired manager of it
	// recorded), so a stamp from another process never refuses one.
	//
	// An accepted record takes the next number of the group's sequencer
	// under this lock (a re-recorded event keeps its number), so its
	// numbers follow the order above, and the anti-flap pair and the
	// durable record always move together. The durable copies are merged
	// by that number, not by their stamps, so a process whose clock runs
	// behind the one that wrote the restored record still moves it forward.
	currentFailover, currentTarget := tm.lastFailover, tm.lastFailoverTarget
	again := target == currentTarget && !currentFailover.IsZero() && now.Sub(currentFailover) < tm.failoverCooldown
	accepted := !tm.lastFailoverLocal || !tm.lastFailover.After(now)
	exhausted := false
	if accepted {
		current := FailoverRecord{LastFailover: tm.lastFailover, LastFailoverTarget: tm.lastFailoverTarget, Sequence: tm.lastFailoverSequence}
		sameEvent := rec.sameEvent(current)
		if sameEvent && current.Sequence > 0 {
			rec.Sequence = current.Sequence
		} else {
			rec.Sequence = tm.sequencerLocked().next()
			exhausted = rec.Sequence == 0
		}
		tm.lastFailover = now
		tm.lastFailoverTarget = target
		tm.lastFailoverNameOnly = false
		tm.lastFailoverSequence = rec.Sequence
		tm.lastFailoverLocal = true
		tm.cooldownAnchor = time.Time{}
		cp := rec
		tm.desiredFailoverState = &cp
		tm.failoverStateDirty = true
		if !sameEvent {
			if again {
				tm.repromotions++
			} else {
				tm.repromotions = 0
			}
			tm.noteFailoverExecutedLocked(target)
		}
	}
	// With this promotion's number: a pod's end stored right after under an
	// older one would be discarded by a restart (restoreLastWriter).
	recorded.event = tm.inMemoryFailoverRecordLocked()
	tm.lastRecordedPromotion = recorded
	tm.notePromotedPrimaryLocked(recorded, false)
	tm.mu.Unlock()
	if accepted && len(proven) > 0 {
		tm.forgetOtherUnrecordedGrants(target, proven...)
	}
	// A promotion recorded on a retired manager (an ordered update's
	// handoff that outlived a spec edit) is pending on the manager that
	// holds its fence gate and polls now, too: that manager's answers name
	// the target, and its polls neither take the fenced source's stale
	// Writable tracker as the active site nor need recoveryThreshold reads
	// of the target (fixed review 3, finding 1). Taken under the heir's own
	// lock, after this one is released (never both), and before the hold
	// passes to the promotion below. A promotion recorded just before the
	// heir was set reaches it through inheritFenceGate, which reads it
	// after setting the heir.
	if h := tm.fenceHolder(); h != tm {
		h.adoptRecordedPromotion(recorded)
	}
	// The target is the authority now: a hold of its own fence ends. The
	// fenced source stays held, now by the promotion, until a poll observes
	// another site active, its demotion is withdrawn before a lift, or the
	// promotion lapses unobserved (operator_fence_hold.go): the operation
	// that fenced it no longer ends it when it returns.
	tm.recordPromotionHolds(installAt, target, fencedSource)
	// Always wake the poll loop when authorityEpoch and promotionAwaitingPoll
	// were updated, even if the local anti-flap record was out of order.
	tm.wakePollAfterPromotion()
	if !accepted {
		tm.logger.Warn("ignored out-of-order local failover record",
			"target", target, "lastFailover", now,
			"currentTarget", currentTarget, "currentLastFailover", currentFailover)
		return 0, nil
	}
	if exhausted {
		tm.logger.Error("failover sequence exhausted; the failover record is left unnumbered",
			"fg", tm.cfg.Name, "target", target, "maxSequence", v1beta1.MaxFailoverSequence)
	}

	tm.flushFailoverState(ctx, true)
	return rec.Sequence, nil
}

// pendingPromotionRecord is the pending promotion a recorded promotion
// leaves (recordPromotion): what a manager that holds the recording
// manager's fence gate takes over (adoptRecordedPromotion).
type pendingPromotionRecord struct {
	target string
	// at is the record's time (promotedAt).
	at time.Time
	// fencedSource is the site the promotion fenced (handoffFencedSource),
	// "" for none.
	fencedSource string
	// targetPod is the target's pod the record kept (writablePod): the one
	// the promotion's confirmation read named, or "" (V8).
	targetPod string
	// grantedAt is when the promotion sent its clears to targetPod, zero when
	// that was not noted (unrecordedGrantOf): what was heard of the pod
	// since is later than its grant.
	grantedAt time.Time
	// writerPod is the target's pod the promotion's writes went to when it
	// was replaced and excluded before the promotion was recorded
	// (recordPromotionBy), "" otherwise.
	writerPod string
	// event is the group's failover record with this promotion, which a
	// manager that takes the promotion over does not have yet.
	event FailoverRecord
}

// adoptRecordedPromotion makes p, a promotion a retired manager recorded
// while this manager held its fence gate, pending here as recordPromotion
// makes it pending on the manager that records it: the authority epoch
// moves (a poll that started before it is discarded, so a read of the
// source from before its fence never counts as current), every tracker is
// unread since the promotion, the target is named on the pod the record
// kept, the first poll that reads the target takes it as Writable and the
// first poll after it takes an unreadable fenced source as read-only. The
// failover record itself reaches this manager through
// CarryRetiredFailoverRecord. A target this manager's configuration does
// not have, or an older promotion than the one pending here, changes
// nothing; the hold the promotion took over lapses on its own expiry then
// (settleHolds).
func (tm *TopologyManager) adoptRecordedPromotion(p pendingPromotionRecord) {
	if p.target == "" || p.at.IsZero() {
		return
	}
	tm.mu.Lock()
	t := tm.getSite(p.target)
	if t == nil || (tm.promotedSite != "" && tm.promotedAt.After(p.at)) {
		tm.mu.Unlock()
		return
	}
	tm.authorityEpoch++
	tm.authorityChanges++
	t.writablePod = p.targetPod
	tm.reassertNamed = reassertNaming{}
	tm.handoffFencedSource = p.fencedSource
	tm.promotedSite, tm.promotedAt = p.target, p.at
	tm.promotionAwaitingPoll = p.target
	tm.promotionEndedWritePause = p.fencedSource != ""
	for i := range tm.sites {
		tm.sites[i].unreadSincePromotion = true
	}
	// A manager that later inherits this one's gate takes it from here.
	tm.lastRecordedPromotion = p
	tm.notePromotedPrimaryLocked(p, true)
	tm.logger.Info("took over a promotion a retired topology manager recorded",
		"target", p.target, "fencedSource", p.fencedSource, "promotedAt", p.at)
	tm.mu.Unlock()
	tm.wakePollAfterPromotion()
}

// flushFailoverState writes the newest anti-flap record through the
// out-of-band store, leaving the dirty flag set when the write is rejected
// so the next poll retries.
//
// Deliberately best-effort and never fatal to the promotion: the site is
// already writable by the time this runs, and refusing to acknowledge a
// completed promotion because a bookkeeping write failed would trade a
// timing guarantee for an availability outage. The retry closes the window
// instead.
//
// wait chooses how to handle a flush already in progress. A promotion waits,
// because its record is the one that matters; the per-poll retry does not,
// because blocking the poll loop behind another goroutine's API call buys
// nothing — the record stays dirty and the next poll picks it up.
func (tm *TopologyManager) flushFailoverState(ctx context.Context, wait bool) {
	if tm.failoverState == nil {
		return
	}
	tm.mu.RLock()
	dirty := tm.failoverStateDirty
	tm.mu.RUnlock()
	if !dirty {
		return
	}

	// The write carries the last-writer record of the manager that holds the
	// gate, which may be this one's successor.
	h := tm.fenceHolder()
	if wait {
		h.endBackgroundFlush()
		h.failoverStateWriteMu.Lock()
	} else if !h.failoverStateWriteMu.TryLock() {
		return
	}
	defer h.failoverStateWriteMu.Unlock()

	// Read the record only after winning the write lock: a flush that
	// queued behind another must write whatever is newest NOW, not what was
	// newest when it was called.
	tm.mu.RLock()
	rec, dirty := tm.desiredFailoverState, tm.failoverStateDirty
	tm.mu.RUnlock()
	if !dirty || rec == nil {
		return
	}
	write := *rec

	// A manager config restart cancels the poll context, but the status write
	// uses the longer-lived runner context. Detach this already-started
	// bookkeeping write as well so the two durable paths do not diverge only
	// because one manager generation was replaced. The timeout still bounds
	// shutdown work.
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failoverStateWriteTimeout)
	defer cancel()
	err := tm.writeFailoverRecord(writeCtx, write)
	if errors.Is(err, errFailoverWatermarkTooLarge) {
		// The rest of the record is written, with a reference that says a
		// watermark exists. Retrying cannot store it, so the write is
		// done; the status copy is the only durable one, a planned
		// failover keeps its claim through a status stall
		// (maybeStallFinish), and a restart that finds the status copy
		// without it holds promotion.
		tm.logger.Error("promotion watermark too large for the out-of-band failover record; only the status copy carries it",
			"fg", tm.cfg.Name, "target", write.LastFailoverTarget, "bytes", len(write.PromotionGtidExecuted))
		err = nil
	}
	if err != nil {
		tm.logger.Error("out-of-band anti-flap state write failed; retrying every poll",
			"target", write.LastFailoverTarget, "lastFailover", write.LastFailover, "error", err)
		return
	}

	// Clear the flag only if the desired record is still exactly what was
	// written. Comparing the whole record rather than just the timestamp
	// matters under a coarse clock: a promotion that supersedes this one
	// inside the same tick carries an equal LastFailover but a different
	// target, and clearing the flag for it would drop that target with
	// nothing scheduled to retry.
	tm.mu.Lock()
	if tm.desiredFailoverState == nil || *tm.desiredFailoverState != write {
		tm.mu.Unlock()
		return
	}
	tm.failoverStateDirty = false
	tm.mu.Unlock()
}

// SetRecoveryBlocked restores a persisted divergent-recovery marker from CR
// status into the in-memory topology manager after an operator restart. The
// zero retry timestamp makes the restarted process re-verify the divergence
// report on its first qualifying poll.
func (tm *TopologyManager) SetRecoveryBlocked(site, divergentGtid string, divergentCount int64) {
	tm.SetRecoveryBlockedFrom(site, divergentGtid, divergentCount, "", "")
}

// SetRecoveryBlockedFrom is SetRecoveryBlocked with the report's
// provenance: the check that recorded it and the primary it was compared
// against. The restored block is evidence, not a fresh proof: only a new
// containment check against a confirmed primary clears it, and a site that
// is itself the primary when the block is restored is recorded as a
// divergent promotion rather than compared with itself.
func (tm *TopologyManager) SetRecoveryBlockedFrom(site, divergentGtid string, divergentCount int64, detectedBy v1beta1.DivergenceDetector, comparedTo string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.recovery[site] = &siteRecovery{
		state:          v1beta1.RecoveryStateBlocked,
		divergentGtid:  divergentGtid,
		divergentCount: divergentCount,
		detectedBy:     detectedBy,
		comparedTo:     comparedTo,
	}
}

// SetRecoveryInProgress restores a persisted no-divergence recovery marker
// from CR status into the in-memory topology manager after an operator restart.
// The retry timestamp is deliberately left zero so the restarted process can
// immediately either clear the marker if replication is healthy or retry the
// idempotent recovery sequence if it is not.
func (tm *TopologyManager) SetRecoveryInProgress(site string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.recovery[site] = &siteRecovery{state: v1beta1.RecoveryStateInProgress}
}

// SetSourceConvergence restores persisted source state across an operator
// restart. Live polling remains authoritative and will clear or retry it.
func (tm *TopologyManager) SetSourceConvergence(site, host string, convergence SourceConvergenceState, reason v1beta1.SourceConvergenceReason) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if s := tm.getSite(site); s != nil {
		s.sourceHost = host
		s.sourceConvergenceState = convergence
		s.sourceConvergenceReason = reason
	}
}

// activeSiteLocked returns the unique writable primary-candidate. Any second
// writable site, including a reader or dr-only anomaly, makes authority
// ambiguous and returns empty. Must be called with tm.mu held.
func (tm *TopologyManager) activeSiteLocked() string {
	var active *siteTracker
	for i := range tm.sites {
		// A reader that is writable *because the operator is cloning into it*
		// is an expected phase of that clone, not evidence of lost authority:
		// CLONE INSTANCE restarts mysqld and the fresh datadir comes up before
		// super_read_only is reapplied. Counting that window dropped
		// status.activeSite to "" on every reader reclone — a spurious
		// NoPrimary published to DNS steering and every status consumer —
		// while the promotable primary stayed healthy and unambiguous.
		//
		// A reader that turns writable on its own still invalidates authority
		// immediately (see TestPoll_FirstWritableNonPromotableObservation-
		// FencesImmediately); that signal is deliberate and unchanged. Either
		// way the reader is alerted and fenced by the non-promotable path.
		if tm.sites[i].role == state.SiteRoleReadOnly &&
			tm.sites[i].name == tm.bootstrapRecipient &&
			!bootstrapIdlePhase(tm.bootstrapPhase) {
			continue
		}
		if tm.sites[i].state == state.StateWritable {
			if active != nil {
				return ""
			}
			active = &tm.sites[i]
		}
	}
	if active != nil && active.isPromotable() {
		return active.name
	}
	return ""
}

func (tm *TopologyManager) Status() StatusResponse {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	active := tm.effectiveActiveSiteLocked()
	sites := make([]SiteStatusEntry, len(tm.sites))
	for i := range tm.sites {
		sites[i] = SiteStatusEntry{
			Name:           tm.sites[i].name,
			Role:           APISiteRole(tm.sites[i].role),
			State:          apiSiteState(tm.sites[i].state),
			ServingHealthy: tm.sites[i].servingHealthy,
		}
		// The active site has no source, also while a pending promotion
		// names it before a poll has seen it writable (stripActiveSiteSourceStatus).
		if tm.sites[i].name != active {
			sites[i].SourceHost = tm.sites[i].sourceHost
			sites[i].SourceConvergenceState = tm.sites[i].sourceConvergenceState
			sites[i].SourceConvergenceReason = tm.sites[i].sourceConvergenceReason
		}
		if rec := tm.recovery[tm.sites[i].name]; rec != nil {
			sites[i].RecoveryState = rec.state
			if rec.state == v1beta1.RecoveryStateBlocked {
				sites[i].DivergentGtid = rec.divergentGtid
				if rec.divergentCount > 0 {
					c := rec.divergentCount
					sites[i].DivergentTransactionCount = &c
				}
				sites[i].DivergenceDetectedBy = rec.detectedBy
				sites[i].DivergenceComparedTo = rec.comparedTo
			}
		}
		if loss := tm.ownLoss[tm.sites[i].name]; loss != nil {
			if sites[i].RecoveryState != v1beta1.RecoveryStateBlocked {
				sites[i].RecoveryState = v1beta1.RecoveryStateRecloneRequired
			}
			sites[i].LostGtid = loss.lostGtid
			if loss.lostCount > 0 {
				c := loss.lostCount
				sites[i].LostTransactionCount = &c
			}
			sites[i].LostComparedTo = loss.comparedTo
		}
	}
	return StatusResponse{
		ActiveSite:   active,
		Sites:        sites,
		PollTime:     tm.lastPollTime.Format(time.RFC3339),
		LastFailover: tm.failoverRecordLocked(),
	}
}

// PromotionGtidExecuted is the failover record's promoted site's GTID set
// at promotion, or "" before the first failover.
func (s StatusResponse) PromotionGtidExecuted() string {
	if s.LastFailover == nil {
		return ""
	}
	return s.LastFailover.PromotionGtidExecuted
}

// failoverRecordLocked is the manager's failover record as /status and
// /ws/status publish it, or nil before the first failover.
func (tm *TopologyManager) failoverRecordLocked() *platform.FailoverRecord {
	if tm.lastFailover.IsZero() && tm.lastFailoverTarget == "" && tm.promotionGtidExecuted == "" {
		return nil
	}
	rec := &platform.FailoverRecord{Target: tm.lastFailoverTarget, PromotionGtidExecuted: tm.promotionGtidExecuted,
		Sequence: tm.lastFailoverSequence}
	if !tm.lastFailover.IsZero() {
		rec.Time = tm.lastFailover.Format(time.RFC3339)
	}
	return rec
}

// effectiveActiveSiteLocked is the site the operator names active (status,
// /active-site): a fresh promotion this process recorded while no site
// read since it contradicts it, otherwise the unique writable site the
// polls observe.
//
// The promotion comes first because the trackers lag it: a maintenance
// handoff or a planned run usually finishes inside one poll interval,
// leaving its fenced source tracked Writable and its target ReadOnly until
// the next poll. Answering from those trackers named the source active,
// with its pod and without the demotion its hold had just stopped
// publishing: a restarted sidecar of the source cleared its fence through
// its safety net while the target was writable, and the target's sidecar
// fenced the new primary on the mismatch. A tracker of another site read
// since the promotion still overrides it (pendingPromotionUnambiguousLocked),
// so a second writer the polls see is never hidden. With no stale tracker
// the order changes nothing: a unique writable site that is not the target
// makes the promotion ambiguous.
//
// Past the pending promotion, a unique writable site whose tracker no poll
// has read since the promotion is not named either (currentActiveSiteLocked):
// it is the fenced source as it was before its fence. pendingPromotionTTL
// puts a poll before that point; this covers polls that stall beyond it.
func (tm *TopologyManager) effectiveActiveSiteLocked() string {
	if tm.pendingPromotionFreshLocked() && tm.pendingPromotionUnambiguousLocked() {
		return tm.promotedSite
	}
	return tm.currentActiveSiteLocked()
}

// currentActiveSiteLocked is activeSiteLocked, or "" when that site's
// tracker has not been read since a promotion this process recorded
// (unreadSincePromotion): the observation predates the promotion, and
// naming the site from it would name a source the promotion fenced. An
// answer that names no site neither lets a sidecar of that source clear
// its fence nor fences the promotion's target on a mismatch.
func (tm *TopologyManager) currentActiveSiteLocked() string {
	active := tm.activeSiteLocked()
	if s := tm.getSite(active); s != nil && s.unreadSincePromotion {
		return ""
	}
	return active
}

// pendingPromotionUnambiguousLocked reports whether the pending promotion's
// target is promotable and no other site is writable by an observation
// made since the promotion: a Writable tracker no poll has read since then
// (unreadSincePromotion) is the source as it was before its fence.
func (tm *TopologyManager) pendingPromotionUnambiguousLocked() bool {
	target := tm.getSite(tm.promotedSite)
	if target == nil || !target.isPromotable() {
		return false
	}
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.state == state.StateWritable && s.name != tm.promotedSite && !s.unreadSincePromotion {
			return false
		}
	}
	return true
}

func (tm *TopologyManager) pendingPromotionFreshLocked() bool {
	if tm.promotedSite == "" {
		return false
	}
	if tm.promotedAt.IsZero() {
		return false
	}
	return tm.clock.Since(tm.promotedAt) <= tm.pendingPromotionTTL()
}

// reconcilePendingPromotionLocked clears the short-lived promotion guard once
// topology observations have caught up with the promotion result. It also
// drops stale or superseded pending promotions so a future failover is not
// blocked forever if recovery made a different site writable. Only a site
// read writable since the promotion supersedes it: a Writable tracker no
// poll has read since (unreadSincePromotion) is the old primary as it was
// before the promotion, as effectiveActiveSiteLocked takes it, and the
// pending promotion stands until it is observed or lapses.
//
// It reports whether the pending promotion lapsed with no site writable: the
// decisions it held back get no transition of their own then, so the caller
// arms the cross-site retry (#422).
func (tm *TopologyManager) reconcilePendingPromotionLocked() (lapsed bool) {
	if tm.promotedSite == "" {
		return false
	}
	pending := tm.promotedSite
	active := tm.activeSiteLocked()
	switch {
	case active == pending:
		tm.logger.Info("promotion confirmed: site is writable", "site", pending)
		tm.clearPendingPromotionLocked()
	case active != "" && !tm.getSite(active).unreadSincePromotion:
		tm.logger.Warn("pending promotion superseded by different writable site; clearing guard",
			"pendingSite", pending, "activeSite", active)
		tm.clearPendingPromotionLocked()
	case !tm.pendingPromotionFreshLocked():
		tm.logger.Warn("pending promotion expired before writable confirmation; clearing guard",
			"pendingSite", pending, "age", tm.clock.Since(tm.promotedAt))
		tm.clearPendingPromotionLocked()
		return active == ""
	}
	return false
}

func (tm *TopologyManager) clearPendingPromotionLocked() {
	tm.promotedSite = ""
	tm.promotedAt = time.Time{}
}

func (tm *TopologyManager) confirmWritable(ctx context.Context, site *siteTracker) error {
	confirmCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	readOnly, err := site.mysql.CheckReadOnly(confirmCtx)
	if err != nil {
		return fmt.Errorf("confirm writable on %q: %w", site.name, err)
	}
	if readOnly {
		return fmt.Errorf("site %q still read_only after promotion", site.name)
	}
	return nil
}

// Ready returns true after the first successful poll cycle.
func (tm *TopologyManager) Ready() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.ready
}

// errProbeDeferred stands in for the probe result of a site in probe
// backoff. Later steps of the poll treat the site as unprobed, the same as
// a failed probe, without probing it again.
var errProbeDeferred = errors.New("probe deferred: site in probe backoff")

// maxPollBackoffExponent caps the exponential backoff at 2^4 = 16x the base
// interval, subject to the 30s hard cap in siteProbeInterval (e.g. 2s base
// → 30s effective cap). This keeps detection of a returning site reasonable
// while still reducing waste when a DC is down for extended periods.
const maxPollBackoffExponent = 4

// Run starts the polling loop. Blocks until ctx is cancelled.
func (tm *TopologyManager) Run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tm.mu.Lock()
	tm.cancelFunc = cancel
	tm.mu.Unlock()

	base := tm.cfg.PollIntervalDuration()

	// Do an initial poll immediately.
	tm.poll(ctx, true)

	// The loop always ticks at the base interval. Backoff for a site that
	// stays down is per site (see siteProbeInterval): a shared backoff
	// let one dead reader or DR site slow detection of the primary's loss
	// from ~6s to ~90s.
	timer := tm.clock.NewTimer(base)
	for {
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
			tm.poll(ctx, true)
			timer = tm.clock.NewTimer(base)
		case <-tm.fenceWake:
			// A sidecar's report may have proven the fence the emergency
			// path waits for. The poll timer keeps running: wakes, which
			// come with every proving report, never hold polls back.
			tm.decideOnFenceWake(ctx)
		case <-tm.promotionWake:
			// A confirmed promotion or primary re-assert awaits its first
			// live read so status.sites[] and mysql-<group>-primary pod
			// labels switch immediately instead of waiting for base.
			tm.pollOnPromotionWake(ctx)
		}
	}
}

// wakePollAfterPromotion signals Run to poll immediately for a pending
// promotionAwaitingPoll. Non-blocking and safe when Run is not started.
func (tm *TopologyManager) wakePollAfterPromotion() {
	if tm.promotionWake == nil {
		return
	}
	select {
	case tm.promotionWake <- struct{}{}:
	default:
	}
}

// pollOnPromotionWake runs an immediate poll while promotionAwaitingPoll is
// set so status.sites[] and Service role labels reflect the new primary
// without waiting for the next pollInterval tick. Unreachable sites (such as
// a dead old primary or an unrelated unreachable third site) are skipped so
// dial timeouts do not stall publishing the new primary, while the awaited
// promotion target itself is always probed regardless of probe backoff or
// prior Unreachable state. Returns whether a poll ran.
func (tm *TopologyManager) pollOnPromotionWake(ctx context.Context) bool {
	tm.mu.RLock()
	awaiting := tm.promotionAwaitingPoll
	tm.mu.RUnlock()
	if awaiting == "" {
		return false
	}
	tm.pollWith(ctx, pollOptions{backoff: true, skipUnreachable: true, alwaysProbe: awaiting})
	return true
}

// ServePromotionWakeForSim drains a pending promotionWake signal, if any, and
// runs pollOnPromotionWake as TopologyManager.Run does. The deterministic
// simulation drives Poll itself instead of Run and calls this at a fixed point
// after each poll step. It reports whether a wake poll ran.
func (tm *TopologyManager) ServePromotionWakeForSim(ctx context.Context) bool {
	select {
	case <-tm.promotionWake:
		return tm.pollOnPromotionWake(ctx)
	default:
		return false
	}
}

// siteProbeInterval returns how long to wait before probing a site again,
// from its consecutive failure count. Below and at the failure threshold
// the site is probed every poll, so detection is not delayed. Past it, the
// interval doubles per further failure up to base * 2^maxPollBackoffExponent,
// capped at 30s.
func (tm *TopologyManager) siteProbeInterval(base time.Duration, failCount int) time.Duration {
	backoffFails := failCount - tm.cfg.FailureThreshold
	if backoffFails <= 0 {
		return base
	}
	if backoffFails > maxPollBackoffExponent {
		backoffFails = maxPollBackoffExponent
	}
	interval := base * time.Duration(1<<uint(backoffFails))
	if cap := 30 * time.Second; interval > cap {
		return cap
	}
	return interval
}

// scheduleNextProbe records when site is next probed after a probe at now.
// Polls tick at the base interval, so the deadline is pulled in by half a
// tick: otherwise timer jitter can push a due probe to the following poll.
func (tm *TopologyManager) scheduleNextProbe(site *siteTracker, now time.Time, base time.Duration) {
	interval := tm.siteProbeInterval(base, site.failCount)
	if interval <= base {
		site.nextProbe = time.Time{}
		return
	}
	site.nextProbe = now.Add(interval - base/2)
}

// Poll executes a single poll cycle: checks every site, applies
// debounce, evaluates transitions, and triggers any necessary actions.
// It probes every site; only Run's loop applies per-site probe backoff.
func (tm *TopologyManager) Poll(ctx context.Context) {
	tm.poll(ctx, false)
}

// poll is Poll, optionally skipping sites whose probe backoff has not
// elapsed (see siteProbeInterval).
func (tm *TopologyManager) poll(ctx context.Context, backoff bool) {
	tm.pollWith(ctx, pollOptions{backoff: backoff})
}

// pollOptions adjusts one poll.
type pollOptions struct {
	// backoff skips sites whose probe backoff has not elapsed.
	backoff bool
	// skipProbe names a site this poll does not probe, as if it were in
	// probe backoff: a fence-gate wake skips the Unreachable old primary
	// (decideOnFenceWake).
	skipProbe string
	// skipUnreachable skips every site currently classified Unreachable,
	// used by an immediate post-promotion wake so dead sites do not delay
	// observing the newly promoted primary.
	skipUnreachable bool
	// alwaysProbe names a site that must be probed on this poll even if it
	// is in probe backoff or currently classified Unreachable (used by
	// pollOnPromotionWake for promotionAwaitingPoll).
	alwaysProbe string
	// retryNow runs an armed cross-site retry whose guards are released
	// without waiting for its time bound (crossSiteRetryNotBefore).
	retryNow bool
}

// siteProbeTimeout is how long a poll waits for site's probe. A site already
// declared unreachable has no failover waiting for its probes, and keeps the
// full time for a replacement that is slow to answer. So does a site whose
// replacement has been heard of (its sidecar starts beside mysqld): cut
// short, its late first answer would count as the site's loss.
func (tm *TopologyManager) siteProbeTimeout(site *siteTracker) time.Duration {
	tm.mu.RLock()
	pod, unreachable := site.polledPod, site.state == state.StateUnreachable
	tm.mu.RUnlock()
	if pod == "" || unreachable {
		return siteProbeTimeout
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	end, ok := tm.fence.ended[podKey{site.name, pod}]
	if !ok || end.reason == endedLeaseExpired {
		return siteProbeTimeout
	}
	for name, c := range tm.fence.pods[site.name] {
		if name != pod && c.heard.After(end.at) && !tm.stoppedLocked(site.name, name) {
			return siteProbeTimeout
		}
	}
	return endedPodProbeTimeout
}

// pollWith is one poll cycle with opts.
func (tm *TopologyManager) pollWith(ctx context.Context, opts pollOptions) {
	backoff := opts.backoff
	type pollResult struct {
		readOnly bool
		// superReadOnly is the probe's super_read_only, when
		// superReadOnlyKnown (siteTracker.superReadOnly).
		superReadOnly      bool
		superReadOnlyKnown bool
		err                error
		duration           time.Duration
		// identity is the probe's identity read (nil when the checker
		// cannot identify the server); start and end bound when it was
		// answered.
		identity   *mysql.IdentityProbe
		start, end time.Time
		// deferred is true when the site is in probe backoff and was not
		// probed this poll. Its state and counters stay as they were.
		deferred bool
	}

	tm.mu.Lock()
	tm.pollSeq++
	pollAuthorityEpoch := tm.authorityEpoch
	tm.mu.Unlock()
	pauseBefore := tm.sampleOwnWritePause()

	// The sites' recorded server_uuids are loaded when the manager starts;
	// a load that failed then is retried off the poll loop.
	tm.loadSiteIdentitiesInBackground(ctx)

	pollSite := func(site *siteTracker) pollResult {
		start := tm.clock.Now()
		pollCtx, cancel := context.WithTimeout(ctx, tm.siteProbeTimeout(site))
		defer cancel()
		// The identity probe reads read_only, super_read_only and the pod
		// (@@hostname) in one statement: the fence gate's SQL census, and
		// the fence the follower fence audit needs. A checker that cannot
		// identify its server keeps the flags probe, or the plain one.
		if prober, ok := site.mysql.(mysql.IdentityProber); ok {
			p, err := prober.ProbeIdentity(pollCtx)
			if !errors.Is(err, mysql.ErrSessionUnsupported) {
				r := pollResult{readOnly: p.ReadOnly, superReadOnly: p.SuperReadOnly, superReadOnlyKnown: err == nil,
					err: err, duration: tm.clock.Since(start), start: start, end: tm.clock.Now()}
				if err == nil {
					r.identity = &p
				}
				return r
			}
		}
		if flags, ok := site.mysql.(readOnlyFlagsChecker); ok {
			// The same probe, with the fence the follower fence audit
			// needs in the same round trip.
			ro, sro, err := flags.CheckReadOnlyFlags(pollCtx)
			return pollResult{readOnly: ro, superReadOnly: sro, superReadOnlyKnown: err == nil, err: err, duration: tm.clock.Since(start), start: start}
		}
		ro, err := site.mysql.CheckReadOnly(pollCtx)
		return pollResult{readOnly: ro, err: err, duration: tm.clock.Since(start), start: start}
	}

	// Poll every site that is due, in parallel. A site in probe backoff
	// is skipped: it is already unreachable, and probing it every poll
	// would cost a full timeout per poll if it hangs rather than refuses.
	base := tm.cfg.PollIntervalDuration()
	probeStart := tm.clock.Now()
	results := make([]pollResult, len(tm.sites))
	var wg sync.WaitGroup
	for i := range tm.sites {
		mustProbe := opts.alwaysProbe != "" && tm.sites[i].name == opts.alwaysProbe
		if !mustProbe && ((backoff && !tm.sites[i].nextProbe.IsZero() && probeStart.Before(tm.sites[i].nextProbe)) ||
			tm.sites[i].name == opts.skipProbe ||
			(opts.skipUnreachable && tm.sites[i].state == state.StateUnreachable)) {
			results[i] = pollResult{deferred: true, err: errProbeDeferred}
			continue
		}
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = pollSite(&tm.sites[i])
		}()
	}
	wg.Wait()

	for i := range tm.sites {
		if results[i].deferred {
			continue
		}
		metrics.PollLatency.WithLabelValues(tm.sites[i].name).Observe(results[i].duration.Seconds())
	}
	// The SQL census: every pod a probe named is heard, and a writable
	// answer names the pod the /active-site answers address (ActivePod).
	// Publish probe starts with their answers on the current holder,
	// even when a handover or promotion supersedes the tracker update.
	// A slow sibling can put the batch end well past a clear deadline.
	identifiedPods := make([]string, len(tm.sites))
	h := tm.lockGrantHolder()
	for i, r := range results {
		if r.err != nil || r.deferred {
			continue
		}
		site := tm.sites[i].name
		var host string
		if r.identity != nil {
			host = r.identity.Hostname
			identifiedPods[i] = h.observeSQLLocked(site, *r.identity, r.start, r.end)
		}
		h.noteReleaseProbeLocked(site, identifiedPods[i], r.start, !r.readOnly, host)
	}
	h.fence.mu.Unlock()
	h.mu.RUnlock()

	now := tm.clock.Now()

	// Compute new debounced states.
	newStates := make([]state.SiteState, len(tm.sites))
	for i := range tm.sites {
		if results[i].deferred {
			newStates[i] = tm.sites[i].state
			continue
		}
		newStates[i] = tm.computeState(&tm.sites[i], results[i].readOnly, results[i].err)
		tm.scheduleNextProbe(&tm.sites[i], probeStart, base)
		// A successful writable observation on a non-promotable site is an
		// immediate safety fact. Do not debounce authority invalidation or
		// fencing behind the normal recovery threshold.
		if results[i].err == nil && !results[i].readOnly && !tm.sites[i].isPromotable() {
			newStates[i] = state.StateWritable
		}
	}

	// Update lastSeen and state under the lock.
	tm.mu.Lock()
	if tm.authorityEpoch != pollAuthorityEpoch {
		tm.mu.Unlock()
		return
	}
	if tm.deploymentChanging == 0 {
		tm.deploymentAwaitingObservation = false
	}
	for i := range tm.sites {
		if id := results[i].identity; id != nil && id.Writable() {
			tm.sites[i].writablePod = identifiedPods[i]
		}
		if !results[i].deferred && results[i].err == nil {
			tm.sites[i].polledPod = identifiedPods[i]
		}
		// This poll started after any promotion recorded so far (the epoch
		// check above): an answer is current again.
		if !results[i].deferred && results[i].err == nil {
			tm.sites[i].unreadSincePromotion = false
		}
	}
	// The first poll after a maintenance handoff takes the fenced source as
	// read-only when it did not answer (recordHandoffPromotion).
	if fenced := tm.handoffFencedSource; fenced != "" {
		tm.handoffFencedSource = ""
		for i := range tm.sites {
			if tm.sites[i].name == fenced && results[i].err != nil && newStates[i] == state.StateWritable {
				newStates[i] = state.StateReadOnly
			}
		}
	}
	// The target of a promotion this process made was read writable when
	// the promotion was confirmed. The first poll after it that reads the
	// target takes a writable answer as Writable without the
	// recoveryThreshold debounce, which is for answers nobody here caused:
	// otherwise status reads "No site is writable" (NoPrimary, a
	// NoPrimaryDetected Warning) for recoveryThreshold polls after every
	// promotion. A poll that could not read the target (a timeout, a probe
	// in backoff) says nothing about the promotion and leaves the marker for
	// the next one. It ends with the first answer, whichever it is, or when
	// the target is declared Unreachable: what the site answers once it is
	// back is not this promotion's doing.
	if promoted := tm.promotionAwaitingPoll; promoted != "" {
		keep := false
		for i := range tm.sites {
			if tm.sites[i].name != promoted {
				continue
			}
			switch {
			case results[i].deferred:
				keep = true
			case results[i].err != nil:
				keep = newStates[i] != state.StateUnreachable
			case !results[i].readOnly:
				newStates[i] = state.StateWritable
			}
		}
		if !keep {
			tm.promotionAwaitingPoll = ""
		}
	}
	tm.writePause = tm.ownWritePauseLocked(pauseBefore, tm.sampleOwnWritePauseLocked())
	prevStates := make([]state.SiteState, len(tm.sites))
	// classificationLapsed records that a site ran out of its probe budget
	// while still unclassified. That changes the cross-site verdict
	// (Initializing to NoPrimary) without a state transition.
	classificationLapsed := false
	// answerChanged records a site's first answer, or an answer other than
	// its previous one, which status publishes (lastProbeAnswer) before
	// the debounce publishes a state: the deployment API's waiver relies
	// on it to tell an unreachable or read-only site that answered
	// writable.
	answerChanged := false
	for i := range tm.sites {
		overdueBefore := tm.classificationOverdueLocked(&tm.sites[i])
		if !results[i].deferred {
			tm.sites[i].probes++
		}
		if results[i].err == nil {
			if tm.sites[i].lastSeen.IsZero() || tm.sites[i].lastAnswerWritable == results[i].readOnly {
				answerChanged = true
			}
			tm.sites[i].lastSeen = now
			tm.sites[i].lastAnswerWritable = !results[i].readOnly
		}
		tm.sites[i].probeFailed = results[i].err != nil
		tm.sites[i].readTimedOut = false
		tm.sites[i].superReadOnly = results[i].superReadOnly
		tm.sites[i].superReadOnlyKnown = results[i].err == nil && results[i].superReadOnlyKnown
		prevStates[i] = tm.sites[i].state
		if newStates[i] != prevStates[i] {
			tm.sites[i].state = newStates[i]
			// Leaving StateReadOnly invalidates any prior replication-health signal.
			if newStates[i] != state.StateReadOnly {
				tm.sites[i].replicating = false
				tm.sites[i].replicatingStreak = 0
			}
		}
		if !overdueBefore && tm.classificationOverdueLocked(&tm.sites[i]) {
			classificationLapsed = true
			tm.logger.Warn("site not classified after its probe budget; probes alternate between answers and errors",
				"site", tm.sites[i].name, "probes", tm.sites[i].probes)
		}
	}
	if active := tm.currentActiveSiteLocked(); active != "" {
		tm.fence.mu.Lock()
		tm.settlePeerFloorsLocked(active, now)
		tm.clearReassertDeferralsLocked("clear|")
		tm.fence.mu.Unlock()
	}
	tm.mu.Unlock()

	// Emergency promotion attempts whose outcome this process does not know
	// (emergency_attempt.go) are resolved before anything else decides
	// about the group: a landed one is recorded (which moves the authority,
	// so this poll stops at the authority check below and the decisions run
	// again on the recorded failover), a provably failed one removed, and
	// an unproven one keeps its candidate a possible writer.
	if tm.resolveEmergencyAttempts(ctx) {
		tm.armCrossSiteRetryFor(CrossSiteRetryPromotionUnobserved)
	}

	tm.reconcilePrimaryObservation(ctx)

	// Apply per-site transitions (outside the lock).
	anyTransition := false
	for i := range tm.sites {
		if newStates[i] != prevStates[i] {
			anyTransition = true
			tm.logger.Info("state transition", "site", tm.sites[i].name, "from", string(apiSiteState(prevStates[i])), "to", string(apiSiteState(newStates[i])))
			metrics.StateTransitions.WithLabelValues(tm.sites[i].name, labels.SiteState(apiSiteState(prevStates[i])), labels.SiteState(apiSiteState(newStates[i]))).Inc()
			tm.applyPerSiteAction(ctx, &tm.sites[i], state.EvalPerSiteTransition(prevStates[i], newStates[i]))
			if newStates[i] == state.StateReadOnly {
				// A site that comes back read-only may have come back
				// without transactions it issued, which a divergent
				// follower still holds: the followers are audited, and the
				// witness reports reviewed, now rather than at their
				// interval.
				tm.wakeOwnLossChecks()
			}
		}
	}

	// A writable non-promotable site is never authoritative. Enforce this on
	// every poll so a failed fence is retried without waiting for a transition.
	fencedNonPromotable := tm.fenceWritableNonPromotableSites(ctx)

	// Check for pending promotion confirmation: DNS was flipped after successful
	// promotion and writable confirmation; this block verifies the promoted site
	// is still writable and clears the guard flag to allow future failovers.
	tm.mu.Lock()
	if tm.authorityEpoch != pollAuthorityEpoch {
		tm.mu.Unlock()
		return
	}
	promotionLapsed := false
	if tm.promotedSite != "" {
		promotionLapsed = tm.reconcilePendingPromotionLocked()
	}
	adoptedUnrecorded, adoptedRecordedTarget := "", ""
	if active := tm.activeSiteLocked(); active != "" && active != tm.lastActiveSite {
		if tm.adoptionUnrecordedLocked(active) {
			adoptedUnrecorded, adoptedRecordedTarget = active, tm.lastFailoverTarget
		}
		tm.nameActiveSiteLocked(active, false)
	}
	tm.noteLastPrimaryLocked()
	observedActive := tm.activeSiteLocked()
	tm.mu.Unlock()
	if promotionLapsed {
		tm.armCrossSiteRetryFor(CrossSiteRetryPromotionUnobserved)
	}
	tm.settleKeptDemotion(observedActive)
	tm.settleLastWriter(ctx)
	if adoptedUnrecorded != "" {
		tm.noteUnrecordedAdoption(adoptedUnrecorded, adoptedRecordedTarget)
	}
	// Independent of state transitions and of the operation that first
	// saw a possible writer, including when no primary is writable.
	tm.driveProofs(ctx)
	tm.updatePodProofArmed()

	// Evaluate every poll so all status snapshots carry the current topology
	// condition. Mutating cross-site actions remain transition-driven, plus
	// a keyring-rotation block-set change: otherwise a 2-site refuse never
	// heals after the replica reaches Sealed (no MySQL state transition).
	blockedSetChanged := tm.peekKeyringRotationBlockedDirty()
	// A decision swallowed while an update/bootstrap/planned failover held
	// the cross-site path is retried once the holder has let go; without
	// this an unchanged unreachable primary supplies no further transition.
	retryDeferred := tm.crossSiteRetryReady(opts.retryNow)
	action := state.EvalCrossSite(tm.observations(), tm.cfg.SitePriorities)
	alertMsg := action.Alert
	if tm.plannedWritePause(action) != "" {
		alertMsg = ""
	}
	if anyTransition || blockedSetChanged || retryDeferred || classificationLapsed {
		tm.clearCrossSiteRetry()
		tm.applyCrossSiteAction(ctx, action)
	}

	// Fencing a returning old primary must be retried on every poll, not only
	// on the poll that observed the state transition: fencing is best-effort,
	// and a fence attempt that fails transiently (network blip, brief
	// connection error during the site's recovery turbulence) would otherwise
	// never be retried — a stable split-brain produces no further transitions,
	// and every other corrective path (recovery, re-assert, convergence)
	// requires a unique writable primary and therefore stays inert. Without
	// this, one lost fence write leaves two writable sites diverging until a
	// human intervenes. Transition polls already fenced in
	// applyCrossSiteAction; retry only between transitions.
	fencedOldPrimary := false
	if !anyTransition {
		fencedOldPrimary = tm.fenceReturningOldPrimary(ctx, action)
		tm.retryFreshDeployBootstrap(ctx, action)
	}

	// An in-place restore's offline_mode fence must survive a mysqld
	// restart (it is never persisted), whatever the frozen topology does.
	tm.reassertRestoreOfflineFence(ctx)
	// Likewise the peers' replication receivers it stopped.
	tm.reassertRestorePeerReplicationStop(ctx)

	// Update status.
	tm.mu.Lock()
	tm.lastPollTime = tm.clock.Now()
	tm.ready = true
	tm.mu.Unlock()

	metrics.WSClientCount.Set(float64(tm.hub.ClientCount()))

	// Sample every site that answered: its server_uuid and executed set.
	// The reads run alongside the rest of the poll.
	awaitSiteSamples := tm.startSiteSamples(ctx)
	// And, at most every minute, whether an emergency promotion session on
	// each primary-candidate site would be discoverable by its tag
	// (bloodraven_promotion_session_discoverable). Not waited for.
	tm.startPromotionSessionProbes(ctx)

	// Emit site state metrics every poll cycle. Delete first so a role
	// change cannot leave a stale one-hot set under the previous role.
	if !tm.siteMetricsHalted() {
		for i := range tm.sites {
			ns, group, name, role := tm.siteMetricLabels(&tm.sites[i])
			metrics.DeleteSiteState(ns, group, name)
			currentState := labels.SiteState(apiSiteState(tm.sites[i].state))
			for _, s := range labels.SiteStates {
				val := 0.0
				if s == currentState {
					val = 1.0
				}
				metrics.SiteState.WithLabelValues(ns, group, name, role, s).Set(val)
			}
		}
	}

	// Check replication status on every read-only site.
	siteRepl := make([]*mysql.ReplicaStatus, len(tm.sites))
	replicaProbeFailed := make(map[string]struct{})
	replicationChanged := false
	sourceProbeChanged := false
	const replicatingStreakThreshold = 2
	for i := range tm.sites {
		tm.mu.Lock()
		tm.sites[i].replicaStatusRead = false
		tm.mu.Unlock()
		if tm.sites[i].state != state.StateReadOnly {
			continue
		}
		tm.mu.RLock()
		probeFailed := tm.sites[i].probeFailed
		tm.mu.RUnlock()
		if probeFailed {
			// Leave the replication bookkeeping as last observed; the
			// liveness debounce owns this site's fate this poll.
			replicaProbeFailed[tm.sites[i].name] = struct{}{}
			continue
		}
		replCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		rs, replay, err := readReplicationChannels(replCtx, tm.sites[i].mysql)
		cancel()
		if err == nil {
			tm.noteReplayChannel(i, replay)
		}
		if err != nil {
			tm.logger.Warn("failed to check replica status", "site", tm.sites[i].name, "error", err)
			tm.mu.Lock()
			wasReplicating := tm.sites[i].replicating
			tm.sites[i].replicating = false
			tm.sites[i].replicatingStreak = 0
			if wasReplicating {
				replicationChanged = true
			}
			tm.mu.Unlock()
			sourceProbeChanged = tm.markSourceProbeFailed(&tm.sites[i]) || sourceProbeChanged
			replicaProbeFailed[tm.sites[i].name] = struct{}{}
			continue
		}
		siteRepl[i] = rs
		healthy := replicaThreadsHealthy(rs)
		tm.mu.Lock()
		tm.sites[i].replicaStatusRead = true
		if rs != nil && strings.TrimSpace(rs.ExecutedGtidSet) != "" {
			tm.groupHasData = true
		}
		wasReplicating := tm.sites[i].replicating
		if healthy {
			tm.sites[i].replicatingStreak++
			if tm.sites[i].replicatingStreak >= replicatingStreakThreshold {
				tm.sites[i].replicating = true
			}
		} else {
			tm.sites[i].replicating = false
			tm.sites[i].replicatingStreak = 0
		}
		if tm.sites[i].replicating != wasReplicating {
			replicationChanged = true
		}
		tm.mu.Unlock()
	}

	// A follower whose super_read_only a master key creation lifted and
	// could not confirm restored is fenced again before any other follower
	// work touches it.
	tm.restoreOwedFollowerFences(ctx)

	// While an emergency promotion attempt is unresolved its candidate may
	// be the newest writer (emergency_attempt.go), and while the markers
	// could not be read any site may be: nothing is repointed, recloned or
	// steered to until the attempt resolves (the follower-mutation and
	// bootstrap admissions refuse too, under tm.mu).
	attemptHeld := tm.attemptHold() != ""

	// Converge every configured follower directly onto the unique confirmed
	// active primary before old-primary recovery considers source-less sites.
	handledConvergence, convergenceChanged := map[string]struct{}{}, false
	if !attemptHeld {
		handledConvergence, convergenceChanged = tm.checkSourceConvergence(ctx, siteRepl)
	}
	// The published replication state also distinguishes Broken from
	// Unknown and Lagging from Healthy; a change in either is a status
	// change even when the debounced health did not flip. It is taken
	// after source convergence, which re-reads a follower it repaired,
	// so the status write reports the same value.
	tm.mu.Lock()
	for i := range tm.sites {
		st := siteReplicationState(tm.sites[i].state, siteRepl[i], tm.sites[i].replicaStatusRead,
			tm.sites[i].replicating, tm.cfg.MaxLagSeconds)
		prev := tm.sites[i].replicationState
		if prev == "" {
			// Nothing published yet reads as Unknown: a site still
			// unprobed is no change.
			prev = v1beta1.SiteReplicationUnknown
		}
		st = lagHysteresis(prev, st, siteRepl[i], tm.cfg.MaxLagSeconds)
		tm.sites[i].replicationState = st
		if st != prev {
			replicationChanged = true
		}
	}
	if tm.latchBootstrapFailureResolutionLocked() {
		replicationChanged = true
	}
	tm.mu.Unlock()
	for site := range replicaProbeFailed {
		handledConvergence[site] = struct{}{}
	}
	convergenceChanged = convergenceChanged || sourceProbeChanged

	// Audit followers for transactions the primary lacks, whatever their
	// thread health. After failure handling and bounded, so it cannot delay
	// emergency detection by more than one probe timeout.
	auditChanged := tm.auditFollowerDivergence(ctx, siteRepl, replicaProbeFailed)

	// Check if old primary recovery is needed.
	recoveryChanged := auditChanged
	if !attemptHeld {
		recoveryChanged = tm.checkRecoveryWithConvergence(ctx, siteRepl, handledConvergence) || recoveryChanged
	}
	// Compare the sites whose own-loss report rests on a witness with
	// that witness again.
	recoveryChanged = tm.reviewOwnLossReports(ctx) || recoveryChanged

	// Restore writability on the promoted primary if its sidecar fenced
	// it back to read-only and no writable site remains (poll-driven so
	// the wedge heals even without further state transitions).
	reasserted := tm.checkPrimaryReassert(ctx)

	// Give a follower the encryption reconciler holds unsealed for a
	// missing InnoDB master key its own key (issue #175). After recovery
	// and re-assert, so this poll's decisions about the sites are made,
	// and only when none is pending (followerMasterKeyWindow).
	//
	// First, a follower the probe found unfenced (read_only=ON,
	// super_read_only=OFF) is fenced again (follower_fence_audit.go); the
	// owed restores above come before it.
	tm.auditFollowerFences(ctx, action, reasserted)
	tm.ensureFollowerMasterKeys(ctx, action, reasserted)

	// Steer DNS at the current active site. Poll-driven and idempotent, so a
	// promotion-time flip that was rejected (e.g. an RBAC-denied DNSEndpoint
	// write) heals once the write is permitted again — without a fresh
	// failover, and without replaying a target that a later promotion has
	// already superseded.
	if !attemptHeld {
		tm.reconcileDNS(ctx)
	}

	// Give a clone that finished without this manager's check (it outlived
	// the manager that issued it) its server_uuid verdict.
	tm.settlePendingCloneIdentities(ctx)

	// Retry a failed Clone-hold release before starting any new clone.
	tm.releaseCloneHold(ctx)

	// A site that lacks transactions it issued itself is recloned.
	tm.requestOwnLossReclone()

	// Process pending reclone annotation (kept for later while an attempt
	// holds the group: bootstrapClaimRefusedLocked refuses the clone),
	// except an administrator's reclone of the candidate of attempts only
	// its data leaves open, which supersedes them (attempt_reclone_exit.go).
	recloneStarted := false
	if !attemptHeld || tm.recloneExitPending() {
		recloneStarted = tm.checkReclone(ctx)
	}

	// Check for ordered rolling update trigger.
	updateStarted := tm.checkUpdate(ctx)

	// Auto-clone any empty site even outside of split-brain (e.g. the
	// sidecar fenced the empty site to read-only after a PVC wipe).
	autoCloneStarted := false
	if !recloneStarted && !attemptHeld && !tm.isBootstrapping() && !tm.isTopologyFrozen() && tm.bootstrap != nil && tm.bootstrapCfg.ReplUser != "" {
		tm.mu.RLock()
		suppressed := tm.autoBootstrapSuppressed
		phase := tm.bootstrapPhase
		tm.mu.RUnlock()
		if !suppressed && bootstrapIdlePhase(phase) {
			if donor, empty := tm.detectEmptySite(ctx); donor != "" && empty != "" {
				tm.startBootstrapByName(ctx, donor, empty, "auto-clone")
				autoCloneStarted = true
			}
		}
	}

	// Emit replication metrics.
	if !tm.siteMetricsHalted() {
		for i := range tm.sites {
			ns, group, name, role := tm.siteMetricLabels(&tm.sites[i])
			if siteRepl[i] != nil {
				// Drop any previous role's series before writing the current one.
				metrics.DeleteReplicationGauges(ns, group, name)
				if siteRepl[i].SecondsBehindSource != nil {
					metrics.ReplicationLag.WithLabelValues(ns, group, name, role).Set(float64(*siteRepl[i].SecondsBehindSource))
				} else {
					metrics.ReplicationLag.WithLabelValues(ns, group, name, role).Set(-1)
				}
				ioVal := 0.0
				if siteRepl[i].IORunning {
					ioVal = 1.0
				}
				sqlVal := 0.0
				if siteRepl[i].SQLRunning {
					sqlVal = 1.0
				}
				metrics.ReplicationRunning.WithLabelValues(ns, group, name, role, "io").Set(ioVal)
				metrics.ReplicationRunning.WithLabelValues(ns, group, name, role, "sql").Set(sqlVal)
			} else if tm.sites[i].state == state.StateWritable {
				// Primary site: clear replication metrics (not a replica).
				metrics.DeleteReplicationGauges(ns, group, name)
			}
		}
	}
	tm.emitSourceConvergenceMetrics()

	// Re-attempt a rejected out-of-band anti-flap write. Independent of the
	// status retry below: the two durable paths have separate RBAC rules and
	// separate admission chains, so one can be denied while the other is
	// healthy, and each has to heal on its own cadence.
	tm.flushFailoverState(ctx, false)
	tm.retryPromotionWatermark(ctx)
	// Another operator process's late failover record: looked for on the
	// poll's own cadence, whether or not anything else changed.
	tm.checkForeignFailover(ctx, false)

	// A new server_uuid is a status change; a moving set is not.
	identityChanged := awaitSiteSamples()

	// Notify the status callback on any state change, recovery event, or
	// update event — and additionally whenever a prior /status write was
	// rejected, so a transiently-denied status update self-heals once the
	// write is permitted again (updateCRStatus no-op-skips when the CR
	// already matches, so a healthy cluster pays only a DeepEqual per poll).
	tm.mu.Lock()
	statusRetry := tm.statusWriteFailed
	refreshRequested := tm.statusRefreshRequested && tm.StatusCallback != nil
	if refreshRequested {
		tm.statusRefreshRequested = false
	}
	tm.mu.Unlock()
	statusChanged := anyTransition || classificationLapsed || answerChanged || blockedSetChanged || fencedNonPromotable || fencedOldPrimary || replicationChanged || convergenceChanged || recoveryChanged || recloneStarted || autoCloneStarted || updateStarted || reasserted || refreshRequested || identityChanged
	if (statusChanged || statusRetry) && tm.StatusCallback != nil {
		var snapshot TopologySnapshot
		haveSnapshot := false
		if statusRetry && !statusChanged {
			tm.mu.RLock()
			if tm.statusRetrySnapshot != nil {
				snapshot = *tm.statusRetrySnapshot
				haveSnapshot = true
				if tm.topologyGeneration > snapshot.TopologyGeneration && tm.deploymentActiveSite != "" {
					snapshot.ActiveSite, snapshot.ActivePod = tm.deploymentActiveSite, ""
					if s := tm.getSite(snapshot.ActiveSite); s != nil {
						snapshot.ActivePod = s.writablePod
					}
					snapshot.LastFailover = tm.lastFailover
					snapshot.LastFailoverTarget = tm.lastFailoverTarget
					snapshot.LastFailoverSequence = tm.lastFailoverSequence
					snapshot.PromotionGtidExecuted = tm.promotionGtidExecuted
				}
				if snapshot.FenceGateKnown {
					snapshot.LastPrimarySite, snapshot.LastPrimaryPod, snapshot.LastPrimaryAt = tm.lastPrimarySite, tm.lastPrimaryPod, tm.lastPrimaryAt
				}
				snapshot.TopologyGeneration = tm.topologyGeneration
				snapshot.DeploymentEpoch = tm.deploymentEpoch
				if tm.deploymentChanging > 0 || tm.deploymentAwaitingObservation {
					snapshot.DeploymentEpoch = 0
				}
				snapshot.DeploymentActiveSite = tm.deploymentActiveSite
				// Keep topology evidence for retries, but never replay a phase
				// superseded by an asynchronous operation-completion callback.
				snapshot.UpdatePhase = ""
				if tm.updater != nil {
					snapshot.UpdatePhase = tm.updater.Phase()
				}
				snapshot.UpdateStalled = tm.updateStall
				snapshot.SetBootstrapView(tm.bootstrapViewLocked())
				snapshot.AppliedGeneration = tm.appliedGeneration
				// A note acknowledged since the snapshot was built must not
				// be written again: an administrator may have removed it.
				snapshot.DivergentPromotion = nil
				if p := tm.pendingDivergentPromotion; p != nil {
					note := *p
					snapshot.DivergentPromotion = &note
				}
				if snapshot.HasTopologyEventOutbox || len(tm.eventOutbox.entries) > 0 || tm.eventOutbox.seq > 0 {
					snapshot.HasTopologyEventOutbox = true
					snapshot.TopologyEvents, snapshot.TopologyEventSeq = tm.topologyEventOutboxLocked()
				}
			}
			tm.mu.RUnlock()
		}
		if !haveSnapshot {
			if tm.beforeStatusSnapshot != nil {
				tm.beforeStatusSnapshot()
			}
			snapshot = tm.buildSnapshot(siteRepl)
		}
		tm.mu.Lock()
		tm.statusRetrySnapshot = &snapshot
		tm.mu.Unlock()
		tm.StatusCallback(snapshot)
	}

	// Broadcast full topology to WebSocket clients on every poll cycle.
	tm.broadcastTopology(siteRepl, alertMsg)
}

// desiredDNSSiteLocked returns the site DNS should point at, or "" when the
// answer is not unambiguous and DNS must therefore be left alone. Must be
// called with tm.mu held.
//
// A promotion this process just performed wins over the observed states: the
// demoted source can still read as writable for a tick or two, and steering
// DNS back at it would replay a stale target. Otherwise the answer is the
// single writable site — zero writable (mid-failover, NoPrimary) or more than
// one (split brain, or an old primary that has not been fenced yet) both
// return "" so no guess is ever published.
func (tm *TopologyManager) desiredDNSSiteLocked() string {
	if tm.pendingPromotionFreshLocked() {
		return tm.promotedSite
	}
	return tm.currentActiveSiteLocked()
}

// applyDNS is the ONLY place the DNS record is written. Centralizing the
// write keeps three properties that were previously spread across the
// promotion paths and easy to get wrong:
//
//   - bloodraven_dns_flips_total is incremented for the site whose target was
//     actually applied, and only when the record's value really changed.
//   - a rejected write is remembered (dnsWriteFailed), so reconcileDNS keeps
//     retrying it even without a fresh state transition.
//   - a successful write is remembered (dnsAppliedTarget), so a converged
//     cluster does not re-write the record on every poll.
func (tm *TopologyManager) applyDNS(ctx context.Context, site, target string) error {
	if tm.dns == nil || target == "" {
		return nil
	}
	if tm.withholdDNSForRestore(site) {
		return nil
	}
	if err := tm.dns.UpdateDNSRecord(ctx, target); err != nil {
		tm.mu.Lock()
		tm.dnsWriteFailed = true
		tm.mu.Unlock()
		return err
	}
	tm.mu.Lock()
	changed := tm.dnsAppliedTarget != target
	tm.dnsAppliedTarget = target
	tm.dnsWriteFailed = false
	tm.dnsWithheld = false
	tm.mu.Unlock()
	if changed {
		metrics.DNSFlipCount.WithLabelValues(site).Inc()
	}
	return nil
}

// withholdDNSForRestore reports whether DNS must not be written because an
// initFromBackup restore has not succeeded, and records the skipped write.
//
// The seed is writable and published as the active site while the restore
// Job loads into it (the load needs a writable server, and the sidecars
// need the active site), but it is not the application's database until
// the restore succeeds: application writes would corrupt the load or fail
// a point-in-time restore's proofs, and after a failed load the seed holds
// partial data. Publishing the group hostname would hand it to clients
// (with LoadBalancer site Services the record points straight at the
// seed). The record is written on the first poll after the restore
// succeeds. The restore Job reaches the seed through its internal Service,
// not this record.
func (tm *TopologyManager) withholdDNSForRestore(site string) bool {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if !tm.autoBootstrapSuppressed {
		return false
	}
	if !tm.dnsWithheld {
		tm.logger.Info("DNS publication withheld until the initFromBackup restore succeeds", "site", site)
	}
	tm.dnsWithheld = true
	return true
}

// reconcileDNS steers the DNS record at the site that is the primary RIGHT
// NOW. It runs on every poll, so a promotion-time flip that failed (an
// RBAC-denied DNSEndpoint apply, a DNS provider outage) heals on its own once
// the write is permitted again — no second failover, no MySQL mutation.
//
// The desired target is re-derived from live topology every time rather than
// memoized at promotion, which gives two properties the previous
// retry-the-pending-target approach could not:
//
//   - Restart-safe: an operator that restarts mid-denial re-reads the live
//     record (platform.DNSRecordReader) and repairs it against the current
//     active site. Nothing needs to survive in memory.
//   - Cannot replay a stale target: if a planned promote or a primary
//     re-assert has since moved the primary elsewhere, the reconcile applies
//     THAT site — a superseded promotion target can never be published to a
//     now-read-only site.
//
// When the updater cannot read the live record, the reconcile falls back to
// this process's own knowledge: it re-applies only when a write is known to
// have failed, or when the last target it applied is no longer the desired
// one. It never writes speculatively.
//
// When the updater implements platform.DNSSpecController the compare is the
// full owned record (dnsName, recordTTL, target). A hostname or TTL edit
// therefore rewrites the DNSEndpoint without counting as an IP flip.
func (tm *TopologyManager) reconcileDNS(ctx context.Context) {
	if tm.dns == nil {
		return
	}
	// A planned failover owns the DNS record while it holds its claim
	// (and a hold freezes it): the run applies DNS itself before it
	// releases. Any divergence it leaves behind is repaired by the next
	// poll after release.
	if tm.plannedClaimHeld() {
		return
	}

	tm.mu.RLock()
	site := tm.desiredDNSSiteLocked()
	applied := tm.dnsAppliedTarget
	writeFailed := tm.dnsWriteFailed
	withheld := tm.dnsWithheld
	tm.mu.RUnlock()
	if site == "" {
		return
	}
	if tm.withholdDNSForRestore(site) {
		return
	}
	target := ""
	if s := tm.getSite(site); s != nil {
		target = s.lbIP
	}
	if target == "" {
		return
	}

	hostname := tm.dnsHostname()
	specNeedsApply := false
	if spec, ok := tm.dns.(platform.DNSSpecController); ok {
		specNeedsApply = spec.SpecNeedsApply()
	}

	// Prefer the live record when the updater can read it back: it is the
	// only source of truth that survives an operator restart.
	live, liveKnown := "", false
	if spec, ok := tm.dns.(platform.DNSSpecController); ok {
		desiredHost, desiredTTL := spec.RecordSpec()
		hostname = desiredHost
		liveHost, liveTarget, liveTTL, found, err := spec.CurrentDNSEndpoint(ctx)
		switch {
		case err != nil:
			tm.logger.Debug("DNS record read failed; falling back to in-process state",
				"site", site, "hostname", hostname, "error", err)
		case !found:
			live, liveKnown = "", true
		case liveHost == desiredHost && liveTTL == desiredTTL && liveTarget == target:
			tm.mu.Lock()
			tm.dnsAppliedTarget = target
			tm.dnsWriteFailed = false
			tm.mu.Unlock()
			return
		default:
			// Live object diverges in name, TTL, and/or target. Seed the
			// applied target with the live IP so a hostname/TTL-only
			// rewrite does not increment bloodraven_dns_flips_total.
			tm.mu.Lock()
			tm.dnsAppliedTarget = liveTarget
			tm.mu.Unlock()
			tm.applyReconciledDNS(ctx, site, target, hostname, writeFailed)
			return
		}
	} else if reader, ok := tm.dns.(platform.DNSRecordReader); ok {
		cur, found, err := reader.CurrentDNSRecord(ctx)
		switch {
		case err != nil:
			// Unreadable (e.g. get is denied too) — fall through to the
			// in-process state below rather than guessing.
			tm.logger.Debug("DNS record read failed; falling back to in-process state",
				"site", site, "hostname", hostname, "error", err)
		case !found:
			// No record yet: an absent record diverges from every target.
			live, liveKnown = "", true
		default:
			live, liveKnown = cur, true
		}
	}

	switch {
	case liveKnown && live == target:
		// Converged. Record that so a later write is only counted as a flip
		// if it genuinely changes the record.
		tm.mu.Lock()
		tm.dnsAppliedTarget = target
		tm.dnsWriteFailed = false
		tm.mu.Unlock()
		return
	case liveKnown:
		// Live record diverges from the active site — repair it. Seed the
		// applied target with what is really out there so applyDNS counts
		// the flip against the true previous value.
		tm.mu.Lock()
		tm.dnsAppliedTarget = live
		tm.mu.Unlock()
	case writeFailed:
		// Cannot read the record, but we know our last write did not land.
	case withheld:
		// Cannot read the record, but a write was withheld while an
		// initFromBackup restore was unfinished, so it was never published.
	case specNeedsApply:
		// Cannot read the record, but hostname/TTL changed since the last
		// successful apply. Write anyway so a rename does not stall on a
		// GET failure while PATCH is still permitted.
	case applied != "" && applied != target:
		// Cannot read the record; the last target we applied is no longer
		// the primary (superseded promotion), so re-point it.
	default:
		// Nothing known to be stale — never write speculatively.
		return
	}

	tm.applyReconciledDNS(ctx, site, target, hostname, writeFailed)
}

func (tm *TopologyManager) applyReconciledDNS(ctx context.Context, site, target, hostname string, writeFailed bool) {
	if err := tm.applyDNS(ctx, site, target); err != nil {
		if writeFailed {
			// Already known to be failing: the first failure was logged (here,
			// or as "DNS flip failed after successful promotion"). Do not
			// repeat it every poll — a persistent DNS-provider or RBAC problem
			// would otherwise fill the log at poll frequency.
			tm.logger.Debug("DNS reconcile still failing", "site", site, "target", target, "hostname", hostname, "error", err)
		} else {
			tm.logger.Warn("DNS reconcile failed", "site", site, "target", target, "hostname", hostname, "error", err)
		}
		return
	}
	tm.logger.Info("DNS reconciled to active site", "site", site, "target", target, "hostname", hostname)
}

func (tm *TopologyManager) dnsHostname() string {
	if spec, ok := tm.dns.(platform.DNSSpecController); ok {
		host, _ := spec.RecordSpec()
		return host
	}
	return ""
}

// SetDNSRecordSpec pushes a live spec.dns.hostname / spec.dns.ttlSeconds into the
// updater. No-op when the updater does not implement DNSSpecController.
func (tm *TopologyManager) SetDNSRecordSpec(hostname string, ttl int64, generation int64) {
	if spec, ok := tm.dns.(platform.DNSSpecController); ok {
		spec.SetRecordSpec(hostname, ttl, generation)
	}
}

// SetCloneTimeout pushes spec.cloneTimeout into the running manager so a
// later clone/reclone uses the new budget without restarting checkers.
func (tm *TopologyManager) SetCloneTimeout(d time.Duration) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.bootstrapCfg.CloneTimeout = d
}

func (tm *TopologyManager) cloneTimeout() time.Duration {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.bootstrapCfg.CloneTimeout
}

// AckDivergentPromotion drops the pending divergent-promotion note once the
// runner has persisted it. A newer note recorded meanwhile is kept.
func (tm *TopologyManager) AckDivergentPromotion(note DivergentPromotion) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if p := tm.pendingDivergentPromotion; p != nil && *p == note {
		tm.pendingDivergentPromotion = nil
	}
}

// MarkStatusWriteResult records whether the most recent CR /status write
// succeeded. A failed write (err != nil) arms a per-poll retry so a
// transiently-denied status update self-heals once the write is permitted
// again; a success (or confirmed no-op) disarms it. Called by the runner's
// StatusCallback with the result of updateCRStatus.
func (tm *TopologyManager) MarkStatusWriteResult(err error) {
	tm.mu.Lock()
	tm.statusWriteFailed = err != nil
	tm.mu.Unlock()
}

// observations returns a SiteObservation for every site. Caller must
// hold no locks (we acquire RLock here).
func (tm *TopologyManager) observations() []state.SiteObservation {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	out := make([]state.SiteObservation, len(tm.sites))
	for i := range tm.sites {
		obs := tm.sites[i].observation()
		obs.ClassificationOverdue = tm.classificationOverdueLocked(&tm.sites[i])
		if tm.keyringRotationBlockedLocked(tm.sites[i].name) {
			obs.PromotionBlocked, obs.PromotionBlockedReason = true, state.PromotionBlockedRotation
		} else if tm.restoreReclonePendingLocked(tm.sites[i].name) {
			obs.PromotionBlocked, obs.PromotionBlockedReason = true, state.PromotionBlockedPendingReclone
		} else if tm.ownLossLocked(tm.sites[i].name) {
			obs.PromotionBlocked, obs.PromotionBlockedReason = true, state.PromotionBlockedOwnTransactionsLost
		}
		out[i] = obs
	}
	return out
}

// buildSnapshot produces a TopologySnapshot from current tracker state.
// Callers must provide the most recent siteRepl values.
func (tm *TopologyManager) buildSnapshot(siteRepl []*mysql.ReplicaStatus) TopologySnapshot {
	// Snapshot callbacks also originate outside Poll (for example update
	// completion and status retries). Derive topology health from current
	// trackers every time so those callbacks cannot clear persistent alerts.
	action := state.EvalCrossSite(tm.observations(), tm.cfg.SitePriorities)
	alert, degradedReason := action.Alert, action.Reason
	writePause := tm.plannedWritePause(action)
	if writePause != "" {
		alert, degradedReason = "", v1beta1.ReasonPlannedWritePause
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.deploymentChanging == 0 && !tm.deploymentAwaitingObservation {
		tm.deploymentAuthorityLocked(tm.desiredDNSSiteLocked())
	}
	sites := make([]SiteSnapshot, len(tm.sites))
	for i := range tm.sites {
		var repl *mysql.ReplicaStatus
		if i < len(siteRepl) {
			repl = siteRepl[i]
		}
		sites[i] = SiteSnapshot{
			Name:                    tm.sites[i].name,
			Role:                    tm.sites[i].role,
			State:                   tm.sites[i].state,
			LastSeen:                tm.sites[i].lastSeen,
			LastProbeAnswer:         tm.sites[i].probeAnswerLocked(),
			Replication:             repl,
			SourceHost:              tm.sites[i].sourceHost,
			SourceConvergenceState:  tm.sites[i].sourceConvergenceState,
			SourceConvergenceReason: tm.sites[i].sourceConvergenceReason,
			ServingHealthy:          tm.sites[i].servingHealthy,
			ReplicationHealthy:      tm.sites[i].replicating,
			ReplicaStatusRead:       tm.sites[i].replicaStatusRead,
			PublishedReplication:    tm.sites[i].replicationState,
			PendingWritable:         tm.sites[i].pendingWritable(),
			ClassificationOverdue:   tm.classificationOverdueLocked(&tm.sites[i]),
			ServerUUID:              tm.sites[i].serverUUID,
			GtidExecuted:            tm.sites[i].sampledSetForStatus(),
		}
		if rec := tm.recovery[tm.sites[i].name]; rec != nil {
			sites[i].RecoveryState = rec.state
			if rec.state == v1beta1.RecoveryStateBlocked {
				sites[i].DivergentGtid = rec.divergentGtid
				sites[i].DivergentTxnCount = rec.divergentCount
				sites[i].DivergenceDetectedBy = rec.detectedBy
				sites[i].DivergenceComparedTo = rec.comparedTo
			}
		}
		if loss := tm.ownLoss[tm.sites[i].name]; loss != nil {
			// A divergence block outranks the loss: it needs an
			// administrator, and the reclone they ask for repairs both.
			if sites[i].RecoveryState != v1beta1.RecoveryStateBlocked {
				sites[i].RecoveryState = v1beta1.RecoveryStateRecloneRequired
			}
			sites[i].LostGtid = loss.lostGtid
			sites[i].LostTxnCount = loss.lostCount
			sites[i].LostComparedTo = loss.comparedTo
			sites[i].RecloneWaiting = loss.recloneWaiting
			sites[i].LostToWitness = loss.witness
			sites[i].RecloneFailures = loss.recloneFailures
		} else {
			sites[i].LostCleared = tm.ownLossCleared[tm.sites[i].name]
		}
	}

	var updatePhase v1beta1.UpdatePhase
	if tm.updater != nil {
		updatePhase = tm.updater.Phase()
	}

	snap := TopologySnapshot{
		TopologyGeneration:      tm.topologyGeneration,
		DeploymentEpoch:         tm.deploymentEpoch,
		DeploymentActiveSite:    tm.deploymentActiveSite,
		Sites:                   sites,
		ActiveSite:              tm.activeSiteLocked(),
		LastFailover:            tm.lastFailover,
		LastFailoverTarget:      tm.lastFailoverTarget,
		LastFailoverSequence:    tm.lastFailoverSequence,
		ObservedAt:              tm.clock.Now(),
		Alert:                   alert,
		DegradedReason:          degradedReason,
		WritePause:              writePause,
		UpdatePhase:             updatePhase,
		UpdateStalled:           tm.updateStall,
		AppliedGeneration:       tm.appliedGeneration,
		PromotionGtidExecuted:   tm.promotionGtidExecuted,
		MaxLagSeconds:           tm.cfg.MaxLagSeconds,
		KeyringPromotionSkipped: append([]string(nil), tm.keyringPromotionSkipped...),
		KeyringPromotionRefused: append([]string(nil), tm.keyringPromotionRefused...),

		RestoreReclonePromotionRefused: append([]string(nil), tm.restoreReclonePromotionRefused...),
		OwnLossPromotionRefused:        append([]string(nil), tm.ownLossPromotionRefused...),
		BootstrapRefusedRestoreHold:    tm.bootstrapRefusedSite,
	}
	snap.SetBootstrapView(tm.bootstrapViewLocked())
	tm.fenceGateSnapshotLocked(&snap)
	if w := tm.fenceWait; w != nil {
		cp := *w
		snap.OldPrimaryFenceWait = &cp
	}
	if r := tm.catchUpRefusal; r != nil {
		cp := *r
		snap.PromotionCatchUpRefusal = &cp
	}
	if g := tm.legacyReassert; g != nil {
		cp := *g
		snap.LegacyReassert = &cp
	}
	if g := tm.legacyGrant; g != nil {
		cp := *g
		snap.LegacyFenceGrant = &cp
	}
	snap.HasTopologyEventOutbox = true
	snap.TopologyEvents, snap.TopologyEventSeq = tm.topologyEventOutboxLocked()
	if tm.deploymentChanging > 0 || tm.deploymentAwaitingObservation {
		snap.DeploymentEpoch = 0
	}
	// Summarize one recovering site into the top-level fields for condition
	// messages and event emission. A RecoveryBlocked site wins over a
	// RecoveryInProgress one regardless of declared order: blocked means
	// divergent transactions await a human, and the RecoveryPending
	// condition's reason must not mask that behind a routine rejoin.
	// An old primary's block outranks a replica-audit block: it is the one
	// that also gates the deployment API, so the condition names it. A
	// site that lost its own transactions (RecloneRequired) ranks below
	// either block and above a routine rejoin.
	rank := func(s SiteSnapshot) int {
		switch {
		case s.RecoveryState == v1beta1.RecoveryStateBlocked && s.DivergenceDetectedBy != divergenceDetectedByAudit:
			return 4
		case s.RecoveryState == v1beta1.RecoveryStateBlocked:
			return 3
		case s.RecoveryState == v1beta1.RecoveryStateRecloneRequired:
			return 2
		case s.RecoveryState != "":
			return 1
		}
		return 0
	}
	best := 0
	for i := range sites {
		if r := rank(sites[i]); r > best {
			best = r
			snap.RecoverySite = sites[i].Name
			snap.RecoveryState = sites[i].RecoveryState
			snap.DivergentGtid = sites[i].DivergentGtid
			snap.DivergentTxnCount = sites[i].DivergentTxnCount
			snap.DivergenceDetectedBy = sites[i].DivergenceDetectedBy
			snap.DivergenceComparedTo = sites[i].DivergenceComparedTo
		}
	}
	if p := tm.pendingDivergentPromotion; p != nil {
		note := *p
		snap.DivergentPromotion = &note
	}
	return snap
}

// broadcastTopology builds a full TopologyMessage from the current locked
// state and pushes it to all WebSocket clients. Called at the end of every
// poll cycle so dashboards get live updates (not just on transitions).
func (tm *TopologyManager) broadcastTopology(siteRepl []*mysql.ReplicaStatus, alertMsg string) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	tm.hub.Broadcast(tm.topologyMessageLocked(siteRepl, alertMsg))
}

// topologyMessageLocked builds the /ws/status payload. Its role, state,
// replication and failover record carry the CR values and shapes, as
// status.sites[] and status.lastFailover do. Caller must hold tm.mu.
func (tm *TopologyManager) topologyMessageLocked(siteRepl []*mysql.ReplicaStatus, alertMsg string) platform.TopologyMessage {
	sites := make([]platform.TopologySite, 0, len(tm.sites))
	for i := range tm.sites {
		var repl *mysql.ReplicaStatus
		if i < len(siteRepl) {
			repl = siteRepl[i]
		}
		s := platform.TopologySite{
			Name:        tm.sites[i].name,
			Role:        string(APISiteRole(tm.sites[i].role)),
			State:       string(apiSiteState(tm.sites[i].state)),
			Replication: string(v1beta1.SiteReplicationUnknown),
		}
		if rs := tm.sites[i].replicationState; rs != "" {
			s.Replication = string(rs)
		}
		if !tm.sites[i].lastSeen.IsZero() {
			s.LastSeenTime = tm.sites[i].lastSeen.Format(time.RFC3339)
		}
		s.ServerUUID = tm.sites[i].serverUUID
		s.GtidExecuted = tm.sites[i].sampledSetForStatus()
		if repl != nil {
			s.SecondsBehindSource = repl.SecondsBehindSource
			s.GtidExecuted = repl.ExecutedGtidSet
		}
		if rec := tm.recovery[tm.sites[i].name]; rec != nil {
			s.RecoveryState = string(rec.state)
			if rec.state == v1beta1.RecoveryStateBlocked {
				s.DivergentGtid = rec.divergentGtid
				if rec.divergentCount > 0 {
					c := rec.divergentCount
					s.DivergentTransactionCount = &c
				}
			}
		}
		if loss := tm.ownLoss[tm.sites[i].name]; loss != nil {
			if s.RecoveryState != string(v1beta1.RecoveryStateBlocked) {
				s.RecoveryState = string(v1beta1.RecoveryStateRecloneRequired)
			}
			s.LostGtid = loss.lostGtid
			if loss.lostCount > 0 {
				c := loss.lostCount
				s.LostTransactionCount = &c
			}
		}
		sites = append(sites, s)
	}

	msg := platform.TopologyMessage{
		Namespace:    tm.cfg.Namespace,
		Group:        tm.cfg.Name,
		ActiveSite:   tm.activeSiteLocked(),
		Sites:        sites,
		Alert:        alertMsg,
		PollTime:     tm.lastPollTime.Format(time.RFC3339),
		LastFailover: tm.failoverRecordLocked(),
	}
	if tm.updater != nil {
		msg.UpdatePhase = string(tm.updater.Phase())
	}
	if alertMsg == "" && msg.ActiveSite == "" {
		msg.WritePause = tm.writePause
	}
	return msg
}

// replicaThreadsHealthy reports whether a replica status read shows both
// replication threads running with a source set.
func replicaThreadsHealthy(rs *mysql.ReplicaStatus) bool {
	return rs != nil && rs.IORunning && rs.SQLRunning && rs.SourceHost != ""
}

// siteReplicationState maps one site's observation to
// status.sites[].replication. repl is this poll's replica status, read
// whether it was read successfully (a nil repl then means no source is
// set), healthyStreak the debounced health (threads healthy for
// consecutive polls). Healthy and Lagging are exactly the observations the
// boolean replicating reported true for.
func siteReplicationState(st state.SiteState, repl *mysql.ReplicaStatus, read, healthyStreak bool, maxLagSeconds int64) v1beta1.SiteReplicationState {
	switch {
	case st == state.StateWritable:
		return v1beta1.SiteReplicationNotApplicable
	case repl != nil && healthyStreak:
		if repl.SecondsBehindSource != nil && *repl.SecondsBehindSource > maxLagSeconds {
			return v1beta1.SiteReplicationLagging
		}
		return v1beta1.SiteReplicationHealthy
	case read && !replicaThreadsHealthy(repl):
		return v1beta1.SiteReplicationBroken
	default:
		return v1beta1.SiteReplicationUnknown
	}
}

// lagHysteresis keeps a Lagging site Lagging until its lag has fallen a
// band below the threshold: lag that hovers around maxLagSeconds would
// otherwise flip Healthy and Lagging on every poll, and each flip is a
// status write. Entering Lagging is not delayed, and every other
// transition (Broken, Unknown, NotApplicable) is published at once.
func lagHysteresis(prev, st v1beta1.SiteReplicationState, repl *mysql.ReplicaStatus, maxLagSeconds int64) v1beta1.SiteReplicationState {
	if prev != v1beta1.SiteReplicationLagging || st != v1beta1.SiteReplicationHealthy ||
		repl == nil || repl.SecondsBehindSource == nil {
		return st
	}
	if *repl.SecondsBehindSource > maxLagSeconds-lagHysteresisBand(maxLagSeconds) {
		return v1beta1.SiteReplicationLagging
	}
	return st
}

// lagHysteresisBand is how far below maxLagSeconds a Lagging site's lag
// must fall to read Healthy again: a fifth of the threshold, at least a
// second, and never below zero lag (maxLagSeconds 0 has no band).
func lagHysteresisBand(maxLagSeconds int64) int64 {
	return min(maxLagSeconds, max(1, maxLagSeconds/5))
}

// computeState applies debounce logic and returns the new state for a site.
func (tm *TopologyManager) computeState(site *siteTracker, readOnly bool, err error) state.SiteState {
	if err != nil {
		site.recoveryCount = 0
		site.failCount++
		if site.failCount >= tm.cfg.FailureThreshold {
			return state.StateUnreachable
		}
		return site.state // not enough failures yet, keep current state
	}

	// Successful poll.
	site.failCount = 0

	if readOnly {
		site.recoveryCount = 0
		return state.StateReadOnly
	}

	// read_only=0 (writable)
	if site.state != state.StateWritable {
		site.recoveryCount++
		if site.recoveryCount >= tm.cfg.RecoveryThreshold {
			return state.StateWritable
		}
		return site.state // not enough recoveries yet
	}

	return state.StateWritable
}

// taintSelector returns the label selector for tainting nodes belonging to a site.
func (tm *TopologyManager) taintSelector(site *siteTracker) string {
	return site.taintSelector
}

func (tm *TopologyManager) applyPerSiteAction(ctx context.Context, site *siteTracker, action state.Action) {
	if site.role == state.SiteRoleReadOnly || site.taintSelector == "" {
		return
	}
	if action.Taint != nil {
		selector := tm.taintSelector(site)
		if err := tm.tainter.SetTaint(ctx, selector, tm.cfg.Namespace, tm.cfg.Name, *action.Taint); err != nil {
			tm.logger.Error("taint operation failed", "site", site.name, "apply", *action.Taint, "error", err)
		} else {
			op := "remove"
			if *action.Taint {
				op = "apply"
			}
			metrics.TaintOperations.WithLabelValues(site.name, op).Inc()
		}
	}
}

func (tm *TopologyManager) fenceWritableNonPromotableSites(ctx context.Context) bool {
	attempted := false
	for i := range tm.sites {
		site := &tm.sites[i]
		if site.state != state.StateWritable || site.isPromotable() {
			continue
		}
		attempted = true
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			return site.mysql.SetSuperReadOnly(probeCtx, true)
		})
		if err != nil {
			tm.logger.Error("failed to fence writable non-promotable site", "site", site.name, "role", string(APISiteRole(site.role)), "error", err)
		} else {
			tm.logger.Warn("fenced writable non-promotable site", "site", site.name, "role", string(APISiteRole(site.role)))
		}
	}
	return attempted
}

func (tm *TopologyManager) applyCrossSiteAction(ctx context.Context, action state.CrossSiteAction) {
	// A write pause the operator opened itself is not an alert; the
	// deferrals below still apply to the action as it is.
	if action.Alert != "" && tm.plannedWritePause(action) == "" {
		tm.logger.Warn("ALERT", "message", action.Alert)
	}
	tm.withdrawDemotionOfServingPrimary()

	tm.mu.RLock()
	lastFailoverTarget := tm.lastFailoverTarget
	awaitingPrimary := tm.awaitingPrimaryObservation
	tm.mu.RUnlock()
	if awaitingPrimary {
		return
	}
	// The candidate of an unresolved emergency promotion attempt is the
	// newest authority this process knows of (emergency_attempt.go): a
	// split brain keeps it and fences the rest, and no bootstrap or
	// auto-clone runs, as after a recorded failover.
	attemptCandidate, _ := tm.unresolvedAttemptAuthority()
	if attemptCandidate != "" {
		lastFailoverTarget = attemptCandidate
	}
	// Markers that could not be read may name any site: no cross-site
	// decision (a promotion, a split-brain fence, a bootstrap) is made
	// until a poll reads them (emergency_attempt.go).
	if tm.crossSiteHeldByUnreadMarkers() {
		tm.armCrossSiteRetryForAfter(CrossSiteRetryAttemptStore, tm.clock.Now().Add(failoverRetryBackoff))
		return
	}

	// In-place restore is mutating the cluster right now; every
	// cross-site decision (promotion, fencing a "returning" primary,
	// auto-cloning an empty peer) would actively fight the restore.
	// Defer until the in-place restore reconciler clears the flag.
	if tm.isTopologyFrozen() {
		tm.armCrossSiteRetryFor(CrossSiteRetryRestore)
		tm.logger.Info("cross-site action deferred: in-place restore in progress")
		return
	}

	// A planned failover holds its claim (or a hold stands after one
	// ended ManualRecoveryRequired). The topology manager must not race it
	// by fencing the source itself, auto-promoting a different candidate,
	// or resolving the transient split-brain window as if it were a real
	// one. A request that is only waiting holds nothing and defers nothing.
	if tm.plannedClaimHeld() {
		tm.armCrossSiteRetryFor(CrossSiteRetryPlannedFailover)
		tm.logger.Info("cross-site action deferred: planned failover in progress")
		return
	}

	// Suppress any cross-site actions while a topology-relevant bootstrap or
	// an ordered update is in progress: during an update the standby is
	// restarting and will appear unreachable, and we do not want to initiate
	// a spurious failover. A clone into a non-promotable reader is excluded —
	// see bootstrapBlocksCrossSite.
	if tm.bootstrapBlocksCrossSite() || tm.isUpdating() {
		tm.armCrossSiteRetryFor(CrossSiteRetryBootstrapOrUpdate)
		tm.mu.RLock()
		phase := tm.bootstrapPhase
		tm.mu.RUnlock()
		tm.logger.Info("cross-site action suppressed during bootstrap", "phase", phase)
		return
	}

	// Detect split-brain requiring auto-bootstrap: one or more sites are
	// empty (post-PVC-wipe or new site) or every site is empty (fresh deploy).
	if action.SplitBrain && tm.bootstrap != nil && tm.bootstrapCfg.ReplUser != "" && attemptCandidate == "" {
		tm.mu.RLock()
		phase := tm.bootstrapPhase
		suppressed := tm.autoBootstrapSuppressed
		tm.mu.RUnlock()
		if suppressed {
			tm.logger.Info("auto-bootstrap suppressed (initFromBackup restore in flight)")
		} else if bootstrapIdlePhase(phase) {
			if donor, empty := tm.detectEmptySite(ctx); donor != "" && empty != "" {
				tm.startBootstrapByName(ctx, donor, empty, "auto-clone")
				return
			}
		}
		// A recorded lastFailoverTarget means a failover has already
		// happened in this cluster's lifetime, so the split-brain state
		// here is "old primary respawned writable after failover" —
		// handled by the fence-returning-old-primary branch below, not
		// a fresh deploy. Without this guard the fresh-deploy bootstrap
		// reverts the failover by re-cloning the promoted site back to
		// the respawned old primary. maybeStartFreshDeployBootstrap
		// applies it, and seeds without cloning while an initFromBackup
		// restore is in flight.
		if tm.maybeStartFreshDeployBootstrap(ctx, lastFailoverTarget) {
			return
		}
	}

	// The sidecar fences MySQL on startup until the operator names an
	// active site, so a fresh deploy can also show every site read-only.
	// Same bootstrap, same guards. retryFreshDeployBootstrap repeats this
	// check between transitions.
	if action.Reason == "NoPrimary" && attemptCandidate == "" && tm.maybeStartFreshDeployBootstrap(ctx, lastFailoverTarget) {
		return
	}

	// If any site is writable after a prior failover and this is not a
	// fresh deploy, the old primary(s) may have returned. Fence every
	// writable site except the current failover target so they stop
	// accepting writes; recovery proceeds in checkRecovery for each
	// fenced site once it transitions to read-only. Poll retries this via
	// fenceReturningOldPrimary on non-transition polls, so a failed fence
	// here is not the last attempt.
	if action.SplitBrain && lastFailoverTarget != "" && !tm.bootstrapBlocksCrossSite() {
		// Same usability guard as the poll-driven retry: only a live,
		// promotable, writable target without an own-loss report
		// justifies fencing everything else (splitBrainKeepSite). A
		// target with a report is itself the site to fence.
		if keep, reported := tm.splitBrainKeepSite(lastFailoverTarget); keep != "" {
			tm.fenceSitesExcept(ctx, keep, false)
		} else if reported {
			tm.fenceWritableOwnLossSites(ctx, false)
		}
	}

	// Resolve a concrete promotion target. The state machine emits an
	// ordered candidate list; we pick the freshest one by GTID (most-
	// caught-up replica wins). Priority order is only a tiebreaker.
	//
	// Split-brain with no prior failover target (fresh deploy past
	// bootstrap, or operator restart that lost in-memory state) takes
	// a separate path: when the user configured
	// spec.splitBrainPolicy.sitePriorities we fence every non-winning
	// writable site and synthesize a promotion of the policy winner.
	// GTID freshness is intentionally not consulted here — split-brain
	// winner selection is policy-driven because every writable side
	// may carry unique writes, and the operator's designated
	// authority is what matters.
	promote := ""
	// splitBrainWinner marks a promotion chosen by split-brain policy. The
	// winner cannot contain the losers' writes, so Execute's catch-up gate
	// must not wait for them (FailoverOptions.AllowDivergentOldPrimary).
	splitBrainWinner := false
	if action.SplitBrain && lastFailoverTarget == "" && !tm.bootstrapBlocksCrossSite() && len(tm.cfg.SitePriorities) > 0 {
		// A writable site that lacks transactions it issued itself is no
		// contender: it is fenced (fenceWritableOwnLossSites), and the
		// policy chooses among the others.
		writable, _ := tm.fenceWritableOwnLossSites(ctx, false)
		winner, losers := state.ResolveSplitBrain(writable, tm.cfg.SitePriorities)
		if winner != "" {
			tm.mu.RLock()
			winnerBlocked := tm.keyringRotationBlockedLocked(winner)
			winnerPending := tm.restoreReclonePendingLocked(winner)
			tm.mu.RUnlock()
			if winnerBlocked {
				tm.logger.Warn("promotion refused: split-brain winner is mid-keyring-rotation",
					"site", winner, "unsealReason", "Rotation")
				tm.recordKeyringPromotionDecision(nil, []string{winner})
				tm.incrementKeyringPromotionBlocked([]string{winner}, "refused")
				tm.clearKeyringRotationBlockedDirty()
				return
			}
			if winnerPending {
				tm.logger.Warn("promotion refused: candidate is pending a post-restore reclone",
					"sites", []string{winner})
				tm.recordRestoreReclonePromotionRefused([]string{winner})
				tm.clearKeyringRotationBlockedDirty()
				return
			}
			for _, loser := range losers {
				if site := tm.getSite(loser); site != nil && site.state == state.StateWritable {
					tm.logger.Warn("split-brain auto-resolve: fencing non-preferred site per spec.splitBrainPolicy.sitePriorities",
						"winner", winner, "fencedSite", loser)
					err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
						return site.mysql.SetSuperReadOnly(probeCtx, true)
					})
					if err != nil {
						tm.logger.Error("failed to fence non-preferred site", "site", loser, "error", err)
					} else {
						metrics.SplitBrainAutoResolveTotal.WithLabelValues(winner).Inc()
					}
				}
			}
			promote = winner
			splitBrainWinner = true
			tm.mu.Lock()
			tm.splitBrainHeld = winner
			tm.mu.Unlock()
		}
	}
	// A split-brain winner the fence gate held back is promoted on the
	// gate's retry, although the losers it fenced make the topology show a
	// single writable site now (V7).
	if promote == "" && !action.SplitBrain && lastFailoverTarget == "" && !tm.bootstrapBlocksCrossSite() && len(tm.cfg.SitePriorities) > 0 {
		if winner := tm.heldSplitBrainWinner(); winner != "" {
			tm.logger.Info("split-brain auto-resolve: promoting the policy's winner the fence gate held back", "winner", winner)
			promote, splitBrainWinner = winner, true
		}
	}
	if promote == "" && len(action.PromotionCandidates) > 0 {
		promote = tm.pickFreshestCandidate(ctx, action.PromotionCandidates)
		if promote == "" {
			tm.logger.Warn("promotion candidates present but GTID picker returned no winner — no reachable candidate?",
				"candidates", action.PromotionCandidates)
			// A candidate whose GTID read timed out, or that is refused until
			// it is recloned, produces no further transition. Re-evaluate.
			tm.armCrossSiteRetryForAfter(CrossSiteRetryNoCandidate, tm.clock.Now().Add(failoverRetryBackoff))
		}
	}

	if promote == "" && action.Reason == "NoPrimary" {
		if refused := tm.restoreReclonePendingCandidates(); len(refused) > 0 {
			tm.logger.Warn("promotion refused: candidate is pending a post-restore reclone",
				"sites", refused)
			tm.recordRestoreReclonePromotionRefused(refused)
		}
		if refused := tm.ownLossCandidates(); len(refused) > 0 {
			tm.refuseOwnLossPromotion(refused)
		}
	}
	if promote == "" && (strings.Contains(action.Alert, "UnsealReason=Rotation") || len(tm.rotationBlockedCandidates()) > 0 && action.Reason == "NoPrimary") {
		refused := tm.rotationBlockedCandidates()
		if len(refused) > 0 {
			tm.logger.Warn("promotion refused: every remaining candidate is mid-keyring-rotation",
				"sites", refused)
			tm.recordKeyringPromotionDecision(nil, refused)
			tm.incrementKeyringPromotionBlocked(refused, "refused")
			tm.clearKeyringRotationBlockedDirty()
		}
		return
	}

	if promote != "" {
		tm.mu.RLock()
		promotedSite := tm.promotedSite
		tm.mu.RUnlock()
		lastFailover := tm.failoverCooldownFrom()
		if promotedSite != "" {
			tm.clearKeyringRotationBlockedDirty()
			tm.armCrossSiteRetryFor(CrossSiteRetryPromotionUnobserved)
			return
		}
		if promote == attemptCandidate || tm.unresolvedAttemptCandidate(promote) {
			// Its earlier attempt may have landed: promoting it again
			// would record a second failover for one promotion, and the
			// resolution, not a new attempt, decides what it is.
			tm.logger.Warn("promotion refused: an emergency promotion attempt to the candidate is unresolved",
				"site", promote)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFailoverFailed, tm.clock.Now().Add(failoverRetryBackoff))
			return
		}
		// Inside the cooldown only the last failover's target may be promoted
		// again (repromotionAt).
		now, retryAt, repromotion := tm.clock.Now(), lastFailover.Add(tm.failoverCooldown), false
		if at, _, ok := tm.repromotionAt(promote, lastFailover); ok && now.Before(retryAt) && at.Before(retryAt) {
			retryAt, repromotion = at, true
		}
		if !lastFailover.IsZero() && now.Before(retryAt) {
			// The cooldown only delays the decision. A primary that stays
			// down produces no further transition, so retry at expiry.
			tm.logger.Info("failover blocked by anti-flap cooldown",
				"lastFailover", lastFailover, "cooldown", tm.failoverCooldown, "retryAt", retryAt)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryCooldown, retryAt)
			return
		}

		candidate := tm.getSite(promote)
		if candidate == nil {
			tm.logger.Error("promotion requested for unknown site", "site", promote)
			return
		}
		// A group created with initFromBackup gets its first writable site
		// from the seed step (maybeStartFreshDeployBootstrap), which runs
		// once every site answers, fences the other sites and publishes
		// the seed for the sidecars. Until then nothing is promoted: a
		// candidate that merely answered before the others (their pods
		// were still starting) is not the survivor of a failed primary.
		// Promoting it recorded a failover, which ends the seed step for
		// good; its sidecar's startup safety net fenced it again at once,
		// because no active site was published yet; and the re-assert then
		// refused the seed over the first-boot transactions each fresh
		// server holds under its own server_uuid. The group stayed without
		// a writable site and its restore never started.
		if tm.initRestoreUnseeded() {
			tm.logger.Warn("promotion refused: the initFromBackup restore has not succeeded and its seed is not published yet",
				"site", candidate.name)
			return
		}
		// Nothing is cloned while an initFromBackup restore has not
		// succeeded, so only its seed holds the restored data. Promoting
		// any other site would record it as the failover target, and once
		// the restore succeeded the group would serve that empty server.
		seed := tm.initRestoreSeedSite()
		if seed != "" && candidate.name != seed {
			tm.logger.Warn("promotion refused: the initFromBackup restore has not succeeded and only its seed holds the restored data",
				"site", candidate.name, "seed", seed)
			return
		}
		// The seed that wins a split brain is writable and stays the primary:
		// the losers are fenced, and that is all. Its promotion would end a
		// binlog replay that runs on it (RESET REPLICA ALL), and record a
		// failover to data that the retry of a failed restore replaces, after
		// which no seed is chosen again. The next poll decides again while a
		// loser is not observed fenced: fenceReturningOldPrimary leaves servers
		// without data alone.
		if seed != "" && splitBrainWinner {
			tm.logger.Info("split-brain auto-resolve: the seed of the unfinished initFromBackup restore stays the primary without a promotion",
				"site", seed)
			tm.mu.Lock()
			tm.splitBrainHeld = ""
			tm.mu.Unlock()
			for i := range tm.sites {
				if s := &tm.sites[i]; s.name != seed && s.isPromotable() && s.state == state.StateWritable {
					tm.armCrossSiteRetryFor(CrossSiteRetryFenceGate)
					break
				}
			}
			return
		}
		if !candidate.isPromotable() {
			tm.logger.Error("promotion target is not a primary-candidate — refusing",
				"site", candidate.name, "role", string(APISiteRole(candidate.role)))
			return
		}
		tm.mu.RLock()
		blocked := tm.keyringRotationBlockedLocked(candidate.name)
		tm.mu.RUnlock()
		skipped := tm.rotationBlockedCandidates()
		filtered := skipped[:0]
		for _, name := range skipped {
			if name != candidate.name {
				filtered = append(filtered, name)
			}
		}
		skipped = filtered
		if blocked {
			tm.logger.Warn("promotion refused: candidate is mid-keyring-rotation",
				"site", candidate.name, "unsealReason", "Rotation")
			tm.recordKeyringPromotionDecision(nil, []string{candidate.name})
			tm.incrementKeyringPromotionBlocked([]string{candidate.name}, "refused")
			tm.clearKeyringRotationBlockedDirty()
			return
		}
		for _, name := range skipped {
			tm.logger.Warn("skipping promotion candidate: site is mid-keyring-rotation",
				"site", name, "unsealReason", "Rotation")
		}
		if len(skipped) > 0 {
			tm.recordKeyringPromotionDecision(skipped, nil)
			tm.incrementKeyringPromotionBlocked(skipped, "skipped")
		} else {
			tm.recordKeyringPromotionDecision(nil, nil)
		}
		tm.recordRestoreReclonePromotionRefused(nil)
		tm.recordOwnLossPromotionRefused(nil)
		tm.clearKeyringRotationBlockedDirty()

		// A site classified read-only whose latest probe answered
		// writable (someone lifted its fence in this poll) may be a
		// second writer the debounce has not confirmed: no site is
		// promoted over it until it is classified, as at an operator
		// start (pendingWritable). Confirmed Writable it is the serving
		// primary or a split-brain party; read-only again, the decision
		// runs as before (DST seed 355565, TwoWritersAtGrant).
		if site := tm.unconfirmedWritableSite(candidate.name); site != "" {
			tm.logUnconfirmedWritableDeferred(candidate.name, site)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, tm.clock.Now().Add(tm.cfg.PollIntervalDuration()))
			return
		}
		tm.endUnconfirmedWritableDeferral(candidate.name)

		// The suspect set: every site that may still be writable
		// (old_primary_set.go), each demoted and proven fenced before the
		// candidate gets writes. The first is the old primary of the
		// catch-up precedence, the one the catch-up refusal and the logs
		// name.
		members := tm.possibleOldPrimaries(candidate.name)
		var oldPrimaryChecker mysql.Checker
		oldPrimaryName := ""
		if len(members) > 0 {
			oldPrimaryName = members[0]
			if site := tm.getSite(oldPrimaryName); site != nil {
				oldPrimaryChecker = site.mysql
			}
		}

		if tm.deferAfterCatchUpRefusal(ctx, candidate.name, oldPrimaryName, oldPrimaryChecker, splitBrainWinner) {
			return
		}
		// A fence of an unresolved attempt's candidate, by its sidecar or by
		// this operator, does not end the attempt's session: its clears may
		// apply until their deadline (emergency_attempt.go), so no other
		// site is granted writes before it.
		if until := tm.attemptClearsLiveUntil(candidate.name); tm.clock.Now().Before(until) {
			tm.logger.Info("emergency failover deferred: an unresolved emergency promotion attempt's clears may still apply",
				"candidate", candidate.name, "until", until)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, until)
			return
		}
		waitFence, gone := tm.awaitOldPrimaryFence(ctx, members, candidate.name)
		if waitFence {
			return
		}
		// The candidate's own site may hold another pod that is still
		// writable (the old primary's, when the candidate is its site back
		// on a replacement pod): its writes wait for it like for a member.
		// A split-brain winner is one of the writers: its own pod, the one
		// the operator reads writable, is the pod being promoted (V7).
		//
		// The decision is made for the pod the last poll read: the promotion
		// refuses every other pod before it sends anything to it, and one it
		// cannot identify. "" when the site's server does not say which pod
		// it runs in.
		tm.mu.RLock()
		onlyPod, selfPod := candidate.polledPod, candidate.polledPod
		selfWritable := splitBrainWinner && candidate.lastAnswerWritable
		if selfWritable {
			selfPod = candidate.writablePod
		}
		tm.mu.RUnlock()
		var grant fenceProof
		if tm.fenceGateEnabled() {
			if wait, retryAt, _ := tm.candidatePodsWait(candidate.name, selfPod, selfWritable, &grant); wait {
				tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, retryAt)
				return
			}
		}
		if onlyPod != "" {
			// A stored end of this very pod would let another one in beside
			// it after a restart (last_writer.go).
			if err := tm.storedEndCleared(ctx, candidate.name, onlyPod); err != nil {
				tm.logger.Error("emergency failover held: the last-writer record says the candidate's pod has ended, and could not be stored again",
					"candidate", candidate.name, "pod", onlyPod, "error", err)
				tm.armCrossSiteRetryForAfter(CrossSiteRetryFailoverFailed, tm.clock.Now().Add(failoverRetryBackoff))
				return
			}
		}

		tm.logger.Info("initiating failover", "candidate", candidate.name, "oldPrimary", oldPrimaryName, "oldPrimaries", members)
		if tm.beforePromotionClaim != nil {
			tm.beforePromotionClaim(candidate.name)
		}
		began, rotationBlocked := tm.beginAutoPromotionOf(candidate.name)
		if rotationBlocked {
			// A rotation was admitted after the eligibility check above;
			// beginAutoPromotionOf re-armed the dirty bit, so the next poll
			// re-runs the decision without this candidate.
			tm.logger.Warn("promotion refused: candidate is mid-keyring-rotation",
				"site", candidate.name, "unsealReason", "Rotation")
			tm.recordKeyringPromotionDecision(nil, []string{candidate.name})
			tm.incrementKeyringPromotionBlocked([]string{candidate.name}, "refused")
			return
		}
		if !began {
			// Another actor claimed the sites after the checks above;
			// decide again once it has let go.
			reason := CrossSiteRetryClaimRefused
			if tm.plannedClaimHeld() {
				reason = CrossSiteRetryPlannedFailover
			}
			tm.armCrossSiteRetryFor(reason)
			return
		}
		defer tm.finishDeploymentTopologyChange()
		if repromotion {
			tm.logger.Info("failover: promoting the last failover's target again before the cooldown",
				"site", candidate.name, "lastFailover", lastFailover, "cooldown", tm.failoverCooldown)
		}
		if tm.simYield != nil {
			tm.simYield(YieldPromotionClaimedForSim + ":" + candidate.name)
		}

		// Withdraw any lingering demotion targeting the candidate before
		// granting it writes so its sidecar does not immediately re-fence.
		var refreshCandidate func()
		var admitCandidate func(string) error
		if grant.members[candidate.name].path == legacyPathDeadline {
			refreshCandidate = func() { tm.lookupGoneWitnessPods(ctx) }
			admitCandidate = func(pod string) error {
				return tm.admitLegacyCandidate(candidate.name, pod)
			}
		} else {
			tm.withdrawDemotion(candidate.name, "the site is being promoted")
		}

		olds := make([]OldPrimary, 0, len(members))
		for _, name := range members {
			if site := tm.getSite(name); site != nil {
				olds = append(olds, OldPrimary{Site: name, Checker: site.mysql, Gone: gone[name]})
			}
		}
		var publish func()
		// candidateWritable: the promotion found the candidate writable
		// already (a split-brain winner): it grants no writes, and is no
		// legacy-path grant to label.
		candidateWritable := false
		tm.mu.Lock()
		tm.promotedPodNoted = ""
		tm.mu.Unlock()
		if tm.fenceGateEnabled() {
			publish = func() { tm.publishDemotion(members, candidate.name) }
		}
		// The attempt marker (emergency_attempt.go): durable before the
		// clears, so a promotion whose answer is lost is resolved by the
		// next poll of this or any later leader. nil without a store.
		hooks, attemptRun := tm.newEmergencyAttempt(ctx, candidate.name, selfPod, members, &grant, &candidateWritable)
		promotionGtid, err := tm.failover.executeEmergency(ctx, candidate.mysql, oldPrimaryChecker, candidate.name,
			FailoverOptions{
				OldPrimarySite:           oldPrimaryName,
				OldPrimaries:             olds,
				AllowDivergentOldPrimary: splitBrainWinner,
				PublishDemotion:          publish,
				OldPrimaryFenceGate:      tm.fenceGateFor(candidate.name, &grant, selfWritable),
				CandidatePodGate:         tm.candidatePodGateFor(candidate.name, selfWritable, &grant),
				refreshCandidate:         refreshCandidate,
				admitCandidate:           admitCandidate,
				CandidatePod:             selfPod,
				OnlyPod:                  onlyPod,
				ObserveOldPrimary: func(site string, probe mysql.IdentityProbe, start, end time.Time) {
					tm.observeSQL(site, probe, start, end)
				},
				ObservePromoted: func(probe mysql.IdentityProbe, identified bool, start, end time.Time) {
					if identified {
						tm.notePromotionConfirmed(candidate.name, probe, start, end)
					}
				},
				ObserveCandidate: func(probe mysql.IdentityProbe, identified bool) {
					candidateWritable = identified && probe.Writable()
				},
				BeforeOldPrimaryRelease: func(site string) {
					tm.withdrawDemotion(site, "the failover was refused and the old primary keeps its writes")
				},
				ReleaseCheck: tm.releaseCheck,
			}, hooks)
		if err != nil {
			// A refusal before the clears removes the marker, unless the
			// marker itself was the reason: that one is reused.
			tm.settleAttemptAfterRefusal(ctx, attemptRun, err)
		}
		if notDurable := (*AttemptMarkerNotDurableError)(nil); errors.As(err, &notDurable) {
			tm.refuseAttemptNotDurable(attemptRun, notDurable)
			return
		}
		if undiscoverable := (*PromotionSessionUndiscoverableError)(nil); errors.As(err, &undiscoverable) {
			// Refused before anything was sent to the candidate: the
			// marker was removed above (or was never written).
			tm.refusePromotionSessionUndiscoverable(attemptRun, undiscoverable)
			return
		}
		if unproven := (*LeadershipUnprovenError)(nil); errors.As(err, &unproven) {
			tm.logger.Error("emergency promotion held: leadership not provably valid",
				"attempt", attemptRun.id(), "heldSince", unproven.HeldSince)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFailoverFailed, tm.clock.Now().Add(failoverRetryBackoff))
			return
		}
		if refusal := (*CandidateNotCaughtUpError)(nil); errors.As(err, &refusal) {
			tm.recordCatchUpRefusal(refusal)
			return
		}
		if notFenced := (*OldPrimaryNotFencedError)(nil); errors.As(err, &notFenced) {
			// The old primary answers writable and keeps its writes: its
			// sidecar must not fence it on a demotion an earlier attempt
			// published.
			tm.withdrawDemotion(notFenced.OldPrimarySite, "the old primary answers writable and the failover was refused")
		}
		if again := (*OldPrimaryRunningAgainError)(nil); errors.As(err, &again) {
			// Nothing was promoted. Decide again now: the gate no longer
			// says mysqld is stopped, so the next attempt fences the old
			// primary and catches up with it.
			tm.logger.Warn("emergency failover: the old primary's mysqld may be running again; retrying with the operator's own fence",
				"oldPrimary", again.OldPrimarySite, "candidate", candidate.name)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, tm.clock.Now())
			return
		}
		if wait := (*OldPrimaryFenceUnprovenError)(nil); errors.As(err, &wait) {
			// Nothing was sent to the candidate. The demotion stays
			// published; the next attempt runs when the verdict may change.
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, wait.RetryAt)
			return
		}
		if unconfirmed := (*PromotionUnconfirmedError)(nil); errors.As(err, &unconfirmed) {
			if unconfirmed.ClearsAcknowledged {
				// Both clears acknowledged: the candidate is writable even
				// though the confirming read failed. An ambiguous or held
				// clear may never have applied, and naming its candidate
				// the active site would persist an authority the attempt's
				// resolution can find not landed, after which the
				// re-assert would target a site that never took writes
				// past the last primary. A landed one is named by
				// commitEmergencyPromotion when the resolution records it.
				tm.deploymentPromotionExecuted(candidate.name)
			}
			tm.logger.Error("promotion succeeded but writable confirmation failed; DNS not flipped",
				"site", candidate.name, "error", unconfirmed.Err, "recorded", unconfirmed.ClearsAcknowledged,
				"attempt", attemptRun.id())
			if unconfirmed.ClearsAcknowledged {
				// The server the promotion identified and gated
				// acknowledged both clears; only the read that confirms
				// them failed. The candidate is the primary: record the
				// failover as a confirmed one would (anti-flap cooldown,
				// target, watermark), so a restart, the re-assert and the
				// split-brain rule never take the old primary for the
				// last target while the candidate takes writes. Its pod is
				// the one that acknowledged them (#415): named before the
				// commit, so no other pod of the site is taken for the
				// primary's. DNS follows from the next poll that reads it
				// writable (reconcileDNS).
				tm.notePromotionAcknowledged(candidate.name, unconfirmed.Hostname, unconfirmed.AckAt)
				if tm.commitEmergencyPromotion(ctx, attemptRun, candidate.name, promotionGtid, candidateWritable, grant) &&
					tm.EmergencyFailoverCallback != nil {
					tm.EmergencyFailoverCallback(ctx, candidate.name, oldPrimaryName)
				}
				return
			}
			// The clears may have landed (one errored, or the candidate
			// answered read-only or from another pod): the marker stays,
			// its candidate is a possible writer, and the next poll
			// resolves it before any other decision.
			tm.noteAttemptUnconfirmed(attemptRun, unconfirmed.Error())
			// Nothing was recorded, and the demotion stays published. With
			// the old primary still unreachable and the candidate read-only
			// no state transition follows and the re-assert refuses, so the
			// decision is retried like a failed failover (V15).
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFailoverFailed, tm.clock.Now().Add(failoverRetryBackoff))
			return
		}
		if err != nil {
			if attemptRun.sentClears() {
				tm.noteAttemptUnconfirmed(attemptRun, err.Error())
			}
			retryAt := tm.clock.Now().Add(failoverRetryBackoff)
			tm.logger.Error("failover failed", "error", err, "retryAt", retryAt)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFailoverFailed, retryAt)
			return
		}

		// Promotion + writable confirmation both succeeded: the candidate
		// is the authoritative primary now, regardless of whether DNS has
		// caught up. Record the failover state (anti-flap cooldown,
		// split-brain fencing target, status GTID) and count the failover
		// BEFORE the DNS flip so a DNS-provider outage cannot erase the
		// fact that a promotion happened. The DNS flip below is then
		// best-effort for state tracking — its failure is logged and the
		// success-only DNSFlipCount metric is left unincremented, but the
		// operator no longer forgets the promotion. The commit also labels
		// a legacy-path grant (a candidate that was writable already, a
		// split-brain winner, was granted nothing) and clears the
		// demotion: the candidate is the active site now and rule #1
		// fences the old primaries from here on.
		tm.commitEmergencyPromotion(ctx, attemptRun, candidate.name, promotionGtid, candidateWritable, grant)

		if err := tm.applyDNS(ctx, candidate.name, candidate.lbIP); err != nil {
			tm.logger.Error("DNS flip failed after successful promotion", "site", candidate.name, "error", err)
			// Not fatal, and nothing to remember: reconcileDNS re-derives the
			// desired target from live topology on every poll, so DNS heals to
			// whichever site is primary once the write is permitted again.
			// The MySQL promotion state above is already durable.
		}

		// Best-effort: ask the Dragonfly subsystem (when wired) to
		// follow the MySQL promotion. The callback hands the work to its
		// own goroutine and never blocks the topology poll.
		if tm.EmergencyFailoverCallback != nil {
			tm.EmergencyFailoverCallback(ctx, candidate.name, oldPrimaryName)
		}
		return
	}
	tm.clearKeyringRotationBlockedDirty()
}

// heldSplitBrainWinner returns the split-brain winner whose promotion the
// fence gate held back (splitBrainHeld), while it is still the group's only
// writable site, no failover was recorded since, and the published demotion
// of the losers names it as the candidate; otherwise it forgets it and
// returns "".
func (tm *TopologyManager) heldSplitBrainWinner() string {
	tm.mu.RLock()
	winner := tm.splitBrainHeld
	recorded := tm.lastFailoverTarget != ""
	// The policy as this manager's configuration has it now (a replacement
	// inherits the winner, Sol-7): still a promotable site the policy
	// names.
	if s := tm.getSite(winner); winner != "" && (s == nil || !s.isPromotable() || !slices.Contains(tm.cfg.SitePriorities, winner)) {
		recorded = true
	}
	writable := 0
	winnerWritable := false
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable {
			writable++
			winnerWritable = winnerWritable || tm.sites[i].name == winner
		}
	}
	tm.mu.RUnlock()
	if winner == "" {
		return ""
	}
	candidate := tm.demotionCandidate()
	if !recorded && writable == 1 && winnerWritable && candidate == winner {
		return winner
	}
	if !recorded && writable == 0 && candidate == winner {
		// No site reads writable (a manager that just replaced the one
		// that held the winner has not observed it yet, Sol-7): nothing
		// to promote now, and nothing shows the resolution is moot.
		return ""
	}
	tm.mu.Lock()
	if tm.splitBrainHeld == winner {
		tm.splitBrainHeld = ""
	}
	tm.mu.Unlock()
	return ""
}

// fenceSitesExcept sets super_read_only=ON on every writable site other than
// keep. Best-effort: failures are logged and retried by the caller's cadence.
// quiet demotes the per-attempt lines to Debug (used by the poll-driven retry
// between its rate-limited Info windows).
func (tm *TopologyManager) fenceSitesExcept(ctx context.Context, keep string, quiet bool) {
	for i := range tm.sites {
		if tm.sites[i].name == keep {
			continue
		}
		if tm.sites[i].state != state.StateWritable {
			continue
		}
		if quiet {
			tm.logger.Debug("fencing returning old primary (split brain after failover)", "site", tm.sites[i].name)
		} else {
			tm.logger.Info("fencing returning old primary (split brain after failover)", "site", tm.sites[i].name)
		}
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			return tm.sites[i].mysql.SetSuperReadOnly(probeCtx, true)
		})
		if err != nil {
			if quiet {
				tm.logger.Debug("failed to fence returning old primary", "site", tm.sites[i].name, "error", err)
			} else {
				tm.logger.Error("failed to fence returning old primary", "site", tm.sites[i].name, "error", err)
			}
		}
	}
}

// fenceReturningOldPrimary is the poll-driven retry of split-brain fencing in
// applyCrossSiteAction. It runs only when the observations show a split-brain
// and no stronger process (planned failover, in-place restore, topology-
// relevant bootstrap, ordered update) owns the cluster. Two variants:
//
//   - Failover history known: fence every writable site except the failover
//     target (the returning-old-primary case).
//   - No history but spec.splitBrainPolicy.sitePriorities configured: fence
//     the policy losers, deferring to the transition-driven path in
//     applyCrossSiteAction for the promotion stamp. Bootstrap precedence is
//     preserved — an empty-site pair or a fresh deploy is a clone/bootstrap
//     concern and must not have its recipient or seed fenced from here.
//
// Both are required to be poll-driven: fencing is best-effort, and a fence
// attempt that fails transiently would otherwise never be retried, because a
// stable split-brain produces no further state transitions. Returns true when
// a fence was attempted so Poll surfaces it through the status callback.
func (tm *TopologyManager) fenceReturningOldPrimary(ctx context.Context, action state.CrossSiteAction) bool {
	// EvalCrossSite reports SplitBrain=false whenever a writable
	// non-promotable site needs fencing first (its FenceSites early return),
	// which would leave a concurrent split-brain among primary-candidates
	// unfenced for as long as the reader fence keeps failing. Count writable
	// candidates directly so this retry is gated by the actual hazard, not
	// by the reader's fencing progress.
	writableCandidates := 0
	tm.mu.RLock()
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable && tm.sites[i].isPromotable() {
			writableCandidates++
		}
	}
	lastFailoverTarget := tm.lastFailoverTarget
	tm.mu.RUnlock()
	if candidate, _ := tm.unresolvedAttemptAuthority(); candidate != "" {
		// The newest authority (emergency_attempt.go).
		lastFailoverTarget = candidate
	}
	if !action.SplitBrain && writableCandidates < 2 {
		return false
	}
	if tm.isTopologyFrozen() || tm.plannedClaimHeld() || tm.bootstrapBlocksCrossSite() || tm.isUpdating() {
		return false
	}
	// Markers that could not be read may name any writable site as the
	// newest authority: the retry keeps nobody and fences nobody until a
	// poll reads them, as the transition-driven decision does.
	if tm.crossSiteHeldByUnreadMarkers() {
		return false
	}

	keep := ""
	if lastFailoverTarget != "" {
		// The history branch protects the failover target's authority by
		// fencing everything else — which only makes sense while the target
		// IS a live writable authority. A rehydrated target that names no
		// configured site, or one that is currently not writable (crashed
		// after promotion, demoted, still recovering), must not cause every
		// OTHER writable site to be fenced into a zero-primary outage.
		// Fall through to the priorities policy instead of giving up
		// entirely, so a stale target cannot disable both resolution paths.
		// A target that carries an own-loss report is no authority either:
		// the path below fences it.
		var reported bool
		if keep, reported = tm.splitBrainKeepSite(lastFailoverTarget); keep == "" {
			tm.logger.Debug("split-brain fence retry: failover target is not a live promotable writable authority; deferring to priorities policy",
				"target", lastFailoverTarget, "ownTransactionsLost", reported)
		}
	}
	if keep == "" {
		// Whatever the policy, a writable site with an own-loss report is
		// fenced while another site is writable: the operator has it on
		// record as a site that must not issue transactions.
		tm.mu.Lock()
		quietLoss := !tm.lastFenceRetryLog.IsZero() && tm.clock.Since(tm.lastFenceRetryLog) < 30*time.Second
		tm.mu.Unlock()
		writable, fencedLossy := tm.fenceWritableOwnLossSites(ctx, quietLoss)
		if fencedLossy && !quietLoss {
			tm.mu.Lock()
			tm.lastFenceRetryLog = tm.clock.Now()
			tm.mu.Unlock()
		}
		if len(tm.cfg.SitePriorities) == 0 {
			return fencedLossy // the rest is manual resolution by design
		}
		// Mirror applyCrossSiteAction's fresh-deploy precedence with the
		// read-only, data-aware isFreshDeploy check. An empty writable site
		// among the losers is NOT a reason to defer: fencing a clone
		// recipient is exactly what detectAndFenceEmptyWritableSite does
		// before cloning it, so deferring here would only leave the
		// split-brain running while a stuck bootstrap made no progress.
		if tm.bootstrap != nil && tm.bootstrapCfg.ReplUser != "" && tm.isFreshDeploy(ctx) {
			return fencedLossy
		}
		winner, losers := state.ResolveSplitBrain(writable, tm.cfg.SitePriorities)
		if winner == "" {
			return fencedLossy
		}
		tm.mu.RLock()
		winnerBlocked := tm.keyringRotationBlockedLocked(winner) || tm.restoreReclonePendingLocked(winner)
		tm.mu.RUnlock()
		if winnerBlocked {
			return fencedLossy
		}
		// Poll-driven retry of the policy resolution: same documented log
		// message as the transition-driven path, rate-limited to the shared
		// 30s window. The split_brain_auto_resolve_total metric counts
		// resolution EVENTS and is incremented only by the transition-driven
		// path — this retry re-attempts the same resolution, so incrementing
		// here would inflate the count at poll frequency.
		tm.mu.Lock()
		quiet := !tm.lastFenceRetryLog.IsZero() && tm.clock.Since(tm.lastFenceRetryLog) < 30*time.Second
		if !quiet {
			tm.lastFenceRetryLog = tm.clock.Now()
		}
		tm.mu.Unlock()
		attempted := fencedLossy
		for _, loser := range losers {
			site := tm.getSite(loser)
			if site == nil || site.state != state.StateWritable {
				continue
			}
			attempted = true
			if quiet {
				tm.logger.Debug("split-brain auto-resolve: fencing non-preferred site per spec.splitBrainPolicy.sitePriorities",
					"winner", winner, "fencedSite", loser)
			} else {
				tm.logger.Warn("split-brain auto-resolve: fencing non-preferred site per spec.splitBrainPolicy.sitePriorities",
					"winner", winner, "fencedSite", loser)
			}
			err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
				return site.mysql.SetSuperReadOnly(probeCtx, true)
			})
			if err != nil {
				if quiet {
					tm.logger.Debug("failed to fence non-preferred site", "site", loser, "error", err)
				} else {
					tm.logger.Error("failed to fence non-preferred site", "site", loser, "error", err)
				}
			}
		}
		return attempted
	}

	attempted := false
	for i := range tm.sites {
		if tm.sites[i].name != keep && tm.sites[i].state == state.StateWritable {
			attempted = true
			break
		}
	}
	if attempted {
		tm.mu.Lock()
		quiet := !tm.lastFenceRetryLog.IsZero() && tm.clock.Since(tm.lastFenceRetryLog) < 30*time.Second
		if !quiet {
			tm.lastFenceRetryLog = tm.clock.Now()
		}
		tm.mu.Unlock()
		tm.fenceSitesExcept(ctx, keep, quiet)
	}
	return attempted
}

// splitBrainKeepSite returns target, the recorded failover target, when it
// is the site a split brain is resolved in favour of: a configured,
// writable primary-candidate without an own-loss report. Otherwise it
// returns "", and reported says whether a report is the reason.
//
// The failover record says which site the operator made the primary. It
// does not say that the site still holds what it issued: a target that
// restarted on older data is refused by the re-assert and reported, an
// administrator promotes the site that holds everything (as the failover
// page tells them to), and the record still names the first one. If that
// site then turns up writable, keeping it would fence the sound primary
// and leave the one that issues its lost GTIDs again.
func (tm *TopologyManager) splitBrainKeepSite(target string) (keep string, reported bool) {
	site := tm.getSite(target)
	if site == nil || site.state != state.StateWritable || !site.isPromotable() {
		return "", false
	}
	if tm.ownLossSite(target) {
		return "", true
	}
	return target, false
}

// fenceWritableOwnLossSites fences every writable site that carries an
// own-loss report while a primary-candidate without one is writable, and returns
// the writable sites without a report: the only ones a split-brain policy
// may choose from. A site with a report was fenced by the operator and
// made writable by someone else; every write it takes is issued under a
// GTID that may already name another transaction, so it never wins a
// split brain, whatever the failover record or the priorities say, and is
// not left writable beside another site. Every report counts, also one
// restored from status: it is evidence the operator had. When every
// writable site carries a report nothing is fenced: no site is provably
// the one to keep, and that state needs an administrator (the refusal is
// recorded: PromotionRefusedOwnTransactionsLost); the same when the only
// other writable sites are not primary-candidates (they are fenced by
// their own path). It reports whether a fence was attempted.
func (tm *TopologyManager) fenceWritableOwnLossSites(ctx context.Context, quiet bool) (sound []state.SiteObservation, attempted bool) {
	writable := tm.writableObservations()
	var lossy []string
	tm.mu.RLock()
	for _, obs := range writable {
		if tm.ownLossLocked(obs.Name) {
			lossy = append(lossy, obs.Name)
		} else {
			sound = append(sound, obs)
		}
	}
	tm.mu.RUnlock()
	if len(lossy) == 0 {
		return sound, false
	}
	if !slices.ContainsFunc(sound, func(o state.SiteObservation) bool { return o.Role == state.SiteRolePrimaryCandidate }) {
		tm.refuseOwnLossPromotion(lossy)
		return sound, false
	}
	for _, name := range lossy {
		site := tm.getSite(name)
		if site == nil {
			continue
		}
		if quiet {
			tm.logger.Debug("split-brain: fencing a writable site that lacks transactions it issued itself", "site", name)
		} else {
			tm.logger.Warn("split-brain: fencing a writable site that lacks transactions it issued itself", "site", name)
		}
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			return site.mysql.SetSuperReadOnly(probeCtx, true)
		})
		if err != nil {
			if quiet {
				tm.logger.Debug("failed to fence a writable site that lacks transactions it issued itself", "site", name, "error", err)
			} else {
				tm.logger.Error("failed to fence a writable site that lacks transactions it issued itself", "site", name, "error", err)
			}
		}
	}
	return sound, true
}

// previousPrimary returns the name of the most likely "old primary" —
// the last failover target if it is different from newPrimary, or
// otherwise the first writable site other than newPrimary. Returns ""
// if there is no plausible old primary to fence.
func (tm *TopologyManager) previousPrimary(newPrimary string) string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if tm.lastFailoverTarget != "" && tm.lastFailoverTarget != newPrimary {
		return tm.lastFailoverTarget
	}
	for i := range tm.sites {
		if tm.sites[i].name == newPrimary {
			continue
		}
		if tm.sites[i].state == state.StateWritable {
			return tm.sites[i].name
		}
	}
	// A group that has never failed over has no target, and its lost
	// primary is not writable in the operator's view any more: the last
	// site it saw as the unique writable primary is the one to fence (and,
	// if it answers, the one the candidate must catch up with).
	if tm.lastActiveSite != "" && tm.lastActiveSite != newPrimary {
		for i := range tm.sites {
			if tm.sites[i].name == tm.lastActiveSite && tm.sites[i].isPromotable() {
				return tm.lastActiveSite
			}
		}
	}
	return ""
}

// writableObservations returns observations for every currently writable site.
func (tm *TopologyManager) writableObservations() []state.SiteObservation {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	var out []state.SiteObservation
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable {
			out = append(out, tm.sites[i].observation())
		}
	}
	return out
}

// pickFreshestCandidate queries GTID_EXECUTED from every candidate in
// parallel and returns the name of the replica with the most-caught-up
// set. GTID freshness is the primary selector (minimise data loss on
// promotion); ties or incomparable sets fall back to candidate order,
// which the caller has already sorted by priority list + declared
// order, except that the last failover's target wins a tie of equal sets
// while the cooldown lets only it through (repromotionPreferred).
// Unreachable candidates are skipped; returns "" when no candidate can be
// reached or parsed.
func (tm *TopologyManager) pickFreshestCandidate(ctx context.Context, candidates []string) string {
	type candidateInfo struct {
		pos  int
		name string
		gtid mysql.GTIDSet
		ok   bool
		// uuid is the candidate's server_uuid, "" when its checker cannot
		// report it.
		uuid string
	}

	infos := make([]candidateInfo, len(candidates))
	var wg sync.WaitGroup
	for i, name := range candidates {
		site := tm.getSite(name)
		if site == nil {
			infos[i] = candidateInfo{pos: i, name: name}
			continue
		}
		infos[i] = candidateInfo{pos: i, name: name}
		checker := site.mysql
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			snap, identityKnown, err := readSiteGTIDSnapshot(queryCtx, checker)
			if err != nil {
				tm.logger.Warn("failover picker: failed to query GTID", "site", infos[i].name, "error", err)
				return
			}
			parsed, err := mysql.ParseGTIDSet(snap.GtidExecuted)
			if err != nil {
				tm.logger.Warn("failover picker: failed to parse GTID", "site", infos[i].name, "error", err)
				return
			}
			infos[i].gtid = parsed
			infos[i].ok = true
			if identityKnown {
				infos[i].uuid = snap.ServerUUID
			}
		}()
	}
	// The other sites are read too (a disaster-recovery site, a reader,
	// the failed primary if it answers again): one of them may hold
	// transactions a candidate issued and no longer has
	// (refuseOwnLossCandidate). They never hold the decision for longer
	// than ownLossWitnessGrace.
	collectWitnesses := tm.readOwnLossWitnesses(ctx, candidates)
	wg.Wait()
	witnesses := collectWitnesses()

	tm.mu.RLock()
	lastPromotionRaw := tm.promotionGtidExecuted
	groupHasData := tm.groupHasData
	watermarkUnavailable := tm.promotionWatermarkUnavailable
	tm.mu.RUnlock()
	if watermarkUnavailable != "" {
		// Which candidates hold the last promotion's history cannot be
		// judged without its watermark, and an older one would pass a
		// candidate that lacks it.
		tm.logger.Error("failover picker: refusing every candidate: the last promotion's watermark is unavailable",
			"fg", tm.cfg.Name, "reason", watermarkUnavailable)
		for i := range infos {
			infos[i].ok = false
		}
	}
	for i := range infos {
		if !infos[i].ok {
			continue
		}
		if reason := promotionDataRegression(infos[i].gtid, lastPromotionRaw, groupHasData); reason != "" {
			tm.logger.Error("failover picker: refusing candidate whose data regressed",
				"site", infos[i].name, "gtid", infos[i].gtid.String(),
				"promotionGtid", lastPromotionRaw, "reason", reason)
			infos[i].ok = false
		}
	}
	// A candidate that lacks transactions it issued itself, by the
	// evidence of any site that answers, is no candidate: its next write
	// would be issued under a GTID that already names another
	// transaction.
	sets := make(map[string]mysql.GTIDSet, len(infos)+len(witnesses))
	for name, set := range witnesses {
		sets[name] = set
	}
	for i := range infos {
		if infos[i].ok {
			sets[infos[i].name] = infos[i].gtid
		}
	}
	var lostCandidates []string
	for i := range infos {
		if !infos[i].ok || infos[i].uuid == "" {
			continue
		}
		if tm.refuseOwnLossCandidate(infos[i].name, infos[i].uuid, infos[i].gtid, sets) {
			infos[i].ok = false
			lostCandidates = append(lostCandidates, infos[i].name)
		}
	}
	if len(lostCandidates) > 0 {
		tm.refuseOwnLossPromotion(lostCandidates)
		tm.RequestStatusRefresh()
	}

	// A candidate with a recorded divergence block holds transactions the
	// primary it was compared against lacks. Freshness alone would prefer
	// it whenever it is a superset, which is exactly when its extras are in
	// question, so candidates are partitioned: the freshest clean candidate
	// wins, and a divergent one is promoted only when no clean candidate
	// remains. Emergency failover is never refused for divergence.
	divergent := make([]*siteRecovery, len(infos))
	tm.mu.RLock()
	for i := range infos {
		if rec := tm.recovery[infos[i].name]; rec != nil && rec.state == v1beta1.RecoveryStateBlocked {
			copied := *rec
			divergent[i] = &copied
		}
	}
	tm.mu.RUnlock()
	// A candidate whose emergency promotion was refused because the server
	// does not list its promotion session by its tag
	// (refusePromotionSessionUndiscoverable) would be refused again: it is
	// passed over when another eligible candidate holds every transaction
	// it holds (an equal set or a superset), one without such a refusal and
	// not divergent unless it is divergent itself. That candidate then goes
	// through every check this one would have. Without such a candidate the
	// refused one stays selectable and its refusal stands: availability is
	// never bought with transactions only it holds.
	tm.mu.RLock()
	refused := make([]mysql.PromotionUndiscoverableReason, len(infos))
	for i := range infos {
		if site := tm.getSite(infos[i].name); site != nil {
			refused[i] = site.promotionSession.refused
		}
	}
	tm.mu.RUnlock()
	for i := range infos {
		if !infos[i].ok || refused[i] == "" {
			continue
		}
		for j := range infos {
			if j == i || !infos[j].ok || refused[j] != "" || (divergent[j] != nil && divergent[i] == nil) {
				continue
			}
			if infos[j].gtid.Contains(infos[i].gtid) {
				tm.logger.Warn("failover picker: passing over a candidate whose promotion session is not discoverable",
					"site", infos[i].name, "reason", string(refused[i]), "alternative", infos[j].name,
					"gtid", infos[i].gtid.String(), "alternativeGtid", infos[j].gtid.String())
				infos[i].ok = false
				break
			}
		}
	}
	preferred := tm.repromotionPreferred()
	freshest := func(wantDivergent bool) int {
		best := -1
		for i := range infos {
			if !infos[i].ok || (divergent[i] != nil) != wantDivergent {
				continue
			}
			if best < 0 {
				best = i
				continue
			}
			// A strictly-newer GTID set wins over the current best;
			// otherwise keep the earlier (higher-priority) candidate.
			if infos[i].gtid.Contains(infos[best].gtid) && !infos[best].gtid.Contains(infos[i].gtid) {
				best = i
			}
		}
		// Equal sets only: with incomparable ones the target would win over
		// a site that holds transactions it lacks.
		for i := range infos {
			if best >= 0 && i != best && infos[i].ok && infos[i].name == preferred && (divergent[i] != nil) == wantDivergent &&
				infos[i].gtid.Contains(infos[best].gtid) && infos[best].gtid.Contains(infos[i].gtid) {
				return i
			}
		}
		return best
	}
	best := freshest(false)
	if skipped := freshest(true); best >= 0 && skipped >= 0 {
		tm.logger.Warn("failover picker: skipping divergent candidate",
			"site", infos[skipped].name, "divergentTransactions", divergent[skipped].divergentCount,
			"divergentGtid", truncateGtidSet(divergent[skipped].divergentGtid), "selected", infos[best].name)
	} else if best < 0 && skipped >= 0 {
		best = skipped
		tm.logger.Error("failover picker: promoting a divergent candidate; no other candidate remains",
			"site", infos[best].name, "divergentTransactions", divergent[best].divergentCount,
			"divergentGtid", truncateGtidSet(divergent[best].divergentGtid), "comparedTo", divergent[best].comparedTo)
	}
	if best < 0 {
		return ""
	}
	tm.logger.Info("failover picker: selected promotion target by GTID freshness",
		"site", infos[best].name, "gtid", infos[best].gtid.String(), "candidates", candidates)
	return infos[best].name
}

// SetLastFailoverForTest allows tests to manipulate the cooldown timer
// without sleeping. This should only be used in tests.
func (tm *TopologyManager) SetLastFailoverForTest(t time.Time) {
	tm.lastFailover = t
}

// Stopped reports whether Stop was called, or the manager was retired or
// replaced (retire, inheritFenceGate). A stopped manager answers no
// /active-site request: its view (and the demotion it may publish) is no
// longer the group's, and a replacement or a new leader may be deciding.
func (tm *TopologyManager) Stopped() bool {
	return tm.stopped.Load()
}

// Stop cancels the TopologyManager's context, causing the Run loop to exit.
// It is safe to call even if the manager is not running.
func (tm *TopologyManager) Stop() {
	tm.stopped.Store(true)
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.cancelFunc != nil {
		tm.cancelFunc()
		tm.cancelFunc = nil
	}
}

func (tm *TopologyManager) getSite(name string) *siteTracker {
	for i := range tm.sites {
		if tm.sites[i].name == name {
			return &tm.sites[i]
		}
	}
	return nil
}

// BootstrapPhase returns the current bootstrap phase (empty string if no
// bootstrap has run). Intended for tests and status reporting.
func (tm *TopologyManager) BootstrapPhase() BootstrapPhase {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.bootstrapPhase
}

// SetAutoBootstrapSuppressed toggles the gate that prevents the
// fresh-deploy clone path from racing a one-shot initFromBackup
// restore. The runner calls this on every sync based on the CR's
// status.restore.phase.
func (tm *TopologyManager) SetAutoBootstrapSuppressed(v bool) {
	tm.mu.Lock()
	tm.autoBootstrapSuppressed = v
	if !v {
		tm.initRestoreSeed = ""
	}
	tm.mu.Unlock()
}

func (tm *TopologyManager) isAutoBootstrapSuppressed() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.autoBootstrapSuppressed
}

// SetAppliedGeneration records that the manager's configuration is current
// for the CR's metadata.generation gen: the generation it was built from,
// or a newer one whose configuration equals the running one and has been
// resynchronised (its setters applied). A newer generation asks the next
// Poll for a status write, so status.observedGeneration and the conditions
// reach it although no topology state changed. An older one is ignored.
func (tm *TopologyManager) SetAppliedGeneration(gen int64) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if gen <= tm.appliedGeneration {
		return
	}
	tm.appliedGeneration = gen
	tm.statusRefreshRequested = true
}

// AppliedGeneration returns the generation SetAppliedGeneration last
// recorded.
func (tm *TopologyManager) AppliedGeneration() int64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.appliedGeneration
}

// RequestStatusRefresh makes the next Poll write a status snapshot built
// from the current topology even if nothing in it changed, so conditions
// that also depend on the CR's own status are recomputed. A failed write
// is retried like any other (statusWriteFailed).
func (tm *TopologyManager) RequestStatusRefresh() {
	tm.mu.Lock()
	tm.statusRefreshRequested = true
	tm.mu.Unlock()
}

// SetInitRestoreSeed records the site an unfinished initFromBackup
// restore loads into, as read from the persisted status
// (initRestoreSeedSite). It only takes effect while
// SetAutoBootstrapSuppressed(true) holds; call it after that. An empty
// site keeps what this process already knows: status.activeSite reads ""
// while the seed is fenced, which is exactly when the authority matters.
func (tm *TopologyManager) SetInitRestoreSeed(site string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if !tm.autoBootstrapSuppressed || site == "" {
		return
	}
	if seed := tm.getSite(site); seed == nil || !seed.isPromotable() {
		return
	}
	tm.initRestoreSeed = site
}

// initRestoreUnseeded reports whether the group is a new one that waits
// for its initFromBackup restore and has never had a writable site: the
// restore is unfinished, no seed is known for it (neither published by
// this process in seedFreshDeploy nor recorded in status,
// SetInitRestoreSeed), no failover is on record and no active site was
// ever named. A group that has had a primary is not in that state,
// whatever its restore record says, and fails over as usual.
func (tm *TopologyManager) initRestoreUnseeded() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.autoBootstrapSuppressed && tm.initRestoreSeed == "" && tm.lastFailoverTarget == "" && tm.lastActiveSite == ""
}

// initRestoreSeedSite returns the seed of an unfinished initFromBackup
// restore, or "" when none is recorded or no restore is unfinished.
func (tm *TopologyManager) initRestoreSeedSite() string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if !tm.autoBootstrapSuppressed {
		return ""
	}
	return tm.initRestoreSeed
}

// SetTopologyFrozen toggles the gate that blocks every cross-site
// action (promotion, reclone, auto-bootstrap, returning-old-primary
// fencing) while an in-place restore is actively mutating the cluster.
// The runner sets this from the CR's status.restoreInPlace.phase.
//
// This is a stronger signal than SetAutoBootstrapSuppressed: polling
// and metrics emission continue normally so the operator still has
// visibility into site health, but decisions that would reshape the
// cluster are deferred until the in-place restore reconciler clears
// the flag.
func (tm *TopologyManager) SetTopologyFrozen(v bool) {
	tm.mu.Lock()
	tm.topologyFrozen = v
	tm.mu.Unlock()
}

// isTopologyFrozen reports whether an in-place restore is currently
// holding the topology manager still.
func (tm *TopologyManager) isTopologyFrozen() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.topologyFrozen
}

// WritablePeers probes every site other than except and returns those
// observed writable and those whose probe failed. A rollback must not give
// the source its writes back while another site already accepts them.
//
// The probes run concurrently: probed one after another under the caller's
// single deadline, a hung peer earlier in site order would use up the budget
// and push a writable peer behind it into unknown, which the rollback does
// not stop on.
func (tm *TopologyManager) WritablePeers(ctx context.Context, except string) (writable, unknown []string) {
	type probeResult struct {
		probed   bool
		readOnly bool
		err      error
	}
	results := make([]probeResult, len(tm.sites))
	var wg sync.WaitGroup
	for i := range tm.sites {
		site := &tm.sites[i]
		if site.name == except {
			continue
		}
		wg.Add(1)
		go func(i int, site *siteTracker) {
			defer wg.Done()
			var ro bool
			err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
				var err error
				ro, err = site.mysql.CheckReadOnly(probeCtx)
				return err
			})
			results[i] = probeResult{probed: true, readOnly: ro, err: err}
		}(i, site)
	}
	wg.Wait()
	for i, res := range results {
		switch {
		case !res.probed:
		case res.err != nil:
			unknown = append(unknown, tm.sites[i].name)
		case !res.readOnly:
			writable = append(writable, tm.sites[i].name)
		}
	}
	return writable, unknown
}

// GetSiteGtidExecuted returns the named site's current GTID_EXECUTED.
func (tm *TopologyManager) GetSiteGtidExecuted(ctx context.Context, name string) (string, error) {
	site := tm.getSite(name)
	if site == nil {
		return "", errSiteNotFound
	}
	gtid, err := site.mysql.GetGtidExecuted(ctx)
	if err != nil {
		return "", fmt.Errorf("read GTID_EXECUTED on %q: %w", name, err)
	}
	return gtid, nil
}

// EnsurePartialRevokes turns partial_revokes ON on every site and returns
// an error naming the first site where that could not be confirmed. A
// partial revoke replicated to a site with it OFF stops that site's SQL
// thread, so callers issue one only after this returns nil.
func (tm *TopologyManager) EnsurePartialRevokes(ctx context.Context) error {
	for i := range tm.sites {
		site := &tm.sites[i]
		if err := site.mysql.EnsurePartialRevokes(ctx); err != nil {
			return fmt.Errorf("site %q: %w", site.name, err)
		}
	}
	return nil
}

// KillSiteAppConnections kills non-replication application connections
// on the named site and returns the count killed. Used by the
// planned-failover Draining loop to drain in-flight transactions.
func (tm *TopologyManager) KillSiteAppConnections(ctx context.Context, name string) (int, error) {
	site := tm.getSite(name)
	if site == nil {
		return 0, errSiteNotFound
	}
	killed, err := site.mysql.KillAppConnections(ctx)
	if err != nil {
		return 0, fmt.Errorf("kill app connections on %q: %w", name, err)
	}
	return killed, nil
}

// errSiteNotFound is returned by the planned-failover primitives when a
// name does not match any configured site. Sentinel so callers can
// decide whether to retry (transient lookup failure is impossible — the
// topology manager only forgets sites when it restarts).
var errSiteNotFound = fmt.Errorf("planned-failover: site not found in topology manager")

// KeyringGate is consulted before a clone into a site that may be
// running encryption-at-rest. RequestKeyringUnseal returns true when the
// site's keyring is already writable and the clone may proceed; false
// means the operator has recorded the unseal request and the caller
// should retry after the pod has rolled. NotifyCloneComplete releases
// the Clone hold after bootstrap finishes so the site can reseal.
//
// Implemented by MysqlFailoverGroupReconciler. Nil in tests that do not
// exercise the gate. RequestKeyringUnseal is a no-op when encryption is
// disabled, so production always wires the gate.
type KeyringGate interface {
	RequestKeyringUnseal(ctx context.Context, nn types.NamespacedName, site string) (bool, error)
	NotifyCloneComplete(ctx context.Context, nn types.NamespacedName, site string) error
}

// CloneUnsealInspector is implemented by a KeyringGate that can tell,
// without changing anything, whether a clone into a site waits for the
// site's pod to roll onto the writable keyring (the reconciler). The
// ordered update rolls such a site even when it is not a direct replica
// (UpdateTarget.CloneRecipient), and asks again right before it writes the
// site's Deployment. A gate without it never makes a site eligible.
type CloneUnsealInspector interface {
	CloneUnsealRollState(ctx context.Context, nn types.NamespacedName, site string) (CloneUnsealRollState, error)
	// ReportCloneRecipientHeld records (a Warning Event) that the roll of
	// site waits because its MySQL does not answer.
	ReportCloneRecipientHeld(ctx context.Context, nn types.NamespacedName, site string, st CloneUnsealRollState, why string)
}

// CloneUnsealRollState is what CloneUnsealInspector reports about a site.
type CloneUnsealRollState struct {
	// AwaitingRoll is true when encryption at rest is on, the site is
	// Unsealed for a clone (UnsealReason=Clone), and its Deployment does
	// not render the writable keyring yet. The fields below are set only
	// with it.
	AwaitingRoll bool
	// PodUIDs are the UIDs of the site's pods that may hold a mysqld
	// (every pod of its Deployment that has not Succeeded or Failed).
	PodUIDs []string
	// Diagnostics describe what Kubernetes reports about each of those
	// pods (node, mysql container state), for the administrator. They are
	// never taken as proof that a mysqld stopped.
	Diagnostics []string
	// Held is true when the site is Unsealed for a clone
	// (UnsealReason=Clone), read uncached.
	Held bool
	// Rolling is true when the site's Deployment is rolling out a new
	// template or its new pods are not yet available: the controller has
	// not observed its generation, it has fewer updated or more total
	// replicas than desired, or its Progressing condition does not report
	// NewReplicaSetAvailable (a stalled rollout, ProgressDeadlineExceeded,
	// is not rolling). A Deployment without that condition counts as
	// rolling while it has fewer Ready replicas than desired.
	Rolling bool
	// ResealDue is true when the site is Escrowed after an abandoned clone
	// hold (UnsealReason=CloneAbandoned) and its Deployment still renders
	// the writable keyring: its seal roll is due (UpdateTarget.Reseal).
	ResealDue bool
	// NeverInitialized is true, with AwaitingRoll, when the site has at
	// least one pod and every one of them is a sealed pod whose mysql
	// container last refused to initialize a data directory it proved
	// empty (podRefusedSealedFirstBoot, which says what that proves and
	// what it assumes). Such a recipient has no mysqld to fence, and the
	// ordered update rolls it although its MySQL does not answer, unless
	// it answered in the same attempt.
	NeverInitialized bool
}

// NeverInitializedSiteInspector is implemented by a KeyringGate that can
// tell that a site lost its data volume while sealed: every pod of the
// site refused to initialize the empty data directory on the read-only
// keyring, so its MySQL will never answer until the site is cloned into on
// a writable keyring. detectEmptySite takes such a site as an empty one.
type NeverInitializedSiteInspector interface {
	SealedSiteNeverInitialized(ctx context.Context, nn types.NamespacedName, site string) (bool, error)
}

// cloneUnsealIntent is a clone deferred until its recipient's pod rolls
// onto the writable keyring (startBootstrapByName). It is bound to the
// clone that recorded it: the recipient, the donor (the active site), the
// clone's source, and for a reclone the pending request. It lets the
// ordered update roll that recipient only while all of them still hold
// (cloneUnsealIntentLiveLocked).
type cloneUnsealIntent struct {
	site, donor, source string
	// poll is the poll (TopologyManager.pollSeq) that recorded it.
	poll uint64
}

// SetKeyringGate wires the encryption-at-rest clone gate. Safe to call
// with nil to disable gating.
func (tm *TopologyManager) SetKeyringGate(g KeyringGate) {
	tm.mu.Lock()
	tm.keyringGate = g
	tm.mu.Unlock()
}

func (tm *TopologyManager) getKeyringGate() KeyringGate {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.keyringGate
}

// SetRecloneSite requests that the given site be recloned from the current
// primary. Called by the runner when it detects the reclone annotation.
// The topology manager processes this during the next poll cycle.
func (tm *TopologyManager) SetRecloneSite(site string) bool {
	return tm.SetRecloneSiteFor(site, "")
}

// SetRecloneSiteFor is SetRecloneSite for a request owned by a restore
// reclone queue (owner = its confirm token; "" for an administrator). A
// repeated request for the same site adopts the owner only while that
// site's clone has not started: a clone already running began before the
// owner asked, so it must not count as the owner's reclone.
func (tm *TopologyManager) SetRecloneSiteFor(site, owner string) bool {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.recloneCompletedSite == site {
		return false
	}
	if tm.reclonePendingSite == site {
		running := tm.bootstrapRecipient == site &&
			(tm.bootstrapPhase == BootstrapPhaseCloning || tm.bootstrapPhase == BootstrapPhaseRestarting || tm.bootstrapPhase == BootstrapPhaseSetupRepl)
		if owner != "" && tm.reclonePendingOwner == "" && !running {
			tm.reclonePendingOwner = owner
		}
		if tm.reclonePendingOwner == recloneOwnerOwnLoss && !running {
			// The operator's own request for a site that lost its
			// transactions: an administrator's or a restore queue's
			// request for the same site takes it over, so its annotation
			// is consumed and its queue told when the clone ends.
			tm.reclonePendingOwner = owner
			return true
		}
		return false
	}
	tm.setReclonePendingLocked(site, owner)
	return true
}

// isBootstrapping reports whether an auto-bootstrap is currently running.
func (tm *TopologyManager) isBootstrapping() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	switch tm.bootstrapPhase {
	case BootstrapPhaseCloning, BootstrapPhaseRestarting, BootstrapPhaseSetupRepl:
		return true
	}
	return false
}

// bootstrapBlocksCrossSite reports whether the in-flight bootstrap (if
// any) is one that must suppress cross-site actions.
//
// A clone into a promotable or dr-only site does suppress: that site is
// part of the replication topology the failover decision reasons about,
// it goes unreachable across the CLONE INSTANCE restart, and promoting
// or fencing around it mid-clone risks diverging data.
//
// A clone into a non-promotable reader does NOT suppress. A reader can
// never be a failover target, so a reader clone carries no information
// about where the primary should live. Suppressing on it means losing a
// reader's disk can block promoting a new primary — the group stays in
// NoPrimary with no writable site for as long as the reader takes to
// clone, which for a large dataset is unbounded. Readers are already
// treated as non-blocking elsewhere for the same reason: detectEmptySite
// deliberately skips readers in its reachability guard so "a missing
// reader must not block recovery of a promotable site".
func (tm *TopologyManager) bootstrapBlocksCrossSite() bool {
	if !tm.isBootstrapping() {
		return false
	}
	tm.mu.RLock()
	recipient := tm.bootstrapRecipient
	tm.mu.RUnlock()
	if recipient == "" {
		// Recipient unknown (older state or a bootstrap started before
		// this field was tracked): fall back to the conservative
		// behaviour of suppressing.
		return true
	}
	site := tm.getSite(recipient)
	if site == nil {
		return true
	}
	// Only an explicit read-only reader is exempt. Any other role — including
	// one this build does not recognise — keeps the conservative behaviour,
	// so a misconfigured or newly-introduced role cannot silently open the
	// cross-site path during a topology-relevant clone.
	return site.role != state.SiteRoleReadOnly
}

// cloningReaderSite returns the name of the non-promotable reader whose
// in-flight clone the current poll cycle is deliberately tolerating, or ""
// when no such clone is running.
//
// Callers that already passed bootstrapBlocksCrossSite use this to exclude
// that one site from peer checks which would otherwise re-block the very
// path the carve-out exists to keep open — a reader is unreachable across
// its CLONE INSTANCE restart and its GTID set is unreadable while the clone
// overwrites it. The exclusion is deliberately scoped to the single site
// being cloned, and only while that clone is in flight: every other site,
// and that same reader at any other time, is checked exactly as before.
func (tm *TopologyManager) cloningReaderSite() string {
	if !tm.isBootstrapping() {
		return ""
	}
	tm.mu.RLock()
	recipient := tm.bootstrapRecipient
	tm.mu.RUnlock()
	if recipient == "" {
		return ""
	}
	site := tm.getSite(recipient)
	if site == nil || site.role != state.SiteRoleReadOnly {
		return ""
	}
	return recipient
}

// isUpdating reports whether an ordered update is currently running,
// including a replaced manager's that is still unwinding: cross-site
// actions (failover, fencing, re-assert) must not act on sites it may be
// between fencing and promoting.
func (tm *TopologyManager) isUpdating() bool {
	tm.mu.RLock()
	running := tm.deploymentUpdateRunning || tm.predecessorUpdateInFlight || tm.recloneExitRoll != ""
	tm.mu.RUnlock()
	return running || tm.updater != nil && tm.updater.IsUpdating()
}

// CrossSiteRetryReason attributes why TopologyManager armed its cross-site
// retry flag (K177), so tests and DST observe deferrals directly instead of
// matching log lines.
type CrossSiteRetryReason string

const (
	CrossSiteRetryRestore             CrossSiteRetryReason = "restore"
	CrossSiteRetryPlannedFailover     CrossSiteRetryReason = "plannedFailover"
	CrossSiteRetryBootstrapOrUpdate   CrossSiteRetryReason = "bootstrapOrUpdate"
	CrossSiteRetryNoCandidate         CrossSiteRetryReason = "noCandidate"
	CrossSiteRetryPromotionUnobserved CrossSiteRetryReason = "promotionUnobserved"
	CrossSiteRetryCooldown            CrossSiteRetryReason = "cooldown"
	CrossSiteRetryClaimRefused        CrossSiteRetryReason = "claimRefused"
	CrossSiteRetryFenceGate           CrossSiteRetryReason = "fenceGate"
	CrossSiteRetryFailoverFailed      CrossSiteRetryReason = "failoverFailed"
	CrossSiteRetryCatchUp             CrossSiteRetryReason = "catchUp"
	CrossSiteRetryPrimaryObservation  CrossSiteRetryReason = "primaryObservation"
	CrossSiteRetryClaimReleased       CrossSiteRetryReason = "claimReleased"
	// CrossSiteRetryAttemptStore: an emergency promotion was held because
	// its attempt marker was not durable; retried the next poll.
	CrossSiteRetryAttemptStore CrossSiteRetryReason = "attemptStore"
	// CrossSiteRetryPromotionSession: an emergency promotion was held
	// because the candidate's server does not list its session by the
	// promotion's program_name, or the check could not read it
	// (PromotionSessionUndiscoverableError); retried the next poll.
	CrossSiteRetryPromotionSession CrossSiteRetryReason = "promotionSession"
)

func (tm *TopologyManager) armCrossSiteRetryFor(reason CrossSiteRetryReason) {
	tm.armCrossSiteRetryForAfter(reason, time.Time{})
}

// armCrossSiteRetryForAfter arms the deferred-decision retry no earlier than
// notBefore. Arming twice keeps the later bound so a cooldown is not cut short.
func (tm *TopologyManager) armCrossSiteRetryForAfter(reason CrossSiteRetryReason, notBefore time.Time) {
	tm.mu.Lock()
	tm.crossSiteRetry = true
	if notBefore.After(tm.crossSiteRetryNotBefore) {
		tm.crossSiteRetryNotBefore = notBefore
	}
	tm.crossSiteRetryReason = reason
	obs := tm.onCrossSiteRetry
	tm.mu.Unlock()
	if obs != nil && reason != "" {
		obs(reason)
	}
}

func (tm *TopologyManager) clearCrossSiteRetry() {
	tm.mu.Lock()
	tm.crossSiteRetry = false
	tm.crossSiteRetryNotBefore = time.Time{}
	tm.crossSiteRetryReason = ""
	tm.mu.Unlock()
}

// crossSiteRetryReady reports whether a deferred cross-site decision is
// waiting and every guard that deferred it has been released. While a guard
// is still held the flag stays armed and nothing is re-evaluated, so a long
// update does not log a suppression on every poll.
//
// now skips the time bound: a fence-gate wake runs the retry the gate
// armed as soon as a sidecar's report proves the fence.
func (tm *TopologyManager) crossSiteRetryReady(now bool) bool {
	tm.mu.RLock()
	armed := tm.crossSiteRetry
	notBefore := tm.crossSiteRetryNotBefore
	tm.mu.RUnlock()
	if !armed || !now && tm.clock.Now().Before(notBefore) {
		return false
	}
	return !tm.isTopologyFrozen() && !tm.plannedClaimHeld() &&
		!tm.bootstrapBlocksCrossSite() && !tm.isUpdating()
}

// hasUpdatableFollower reports whether a drifted non-active site can be
// rolled now. It matches requireDirectReplica: threads up and pointed at
// the current primary. A wrong-source replica is "healthy" in the debounce
// sense but is retained as unsafe. The recipient of a clone that waits for
// its keyring unseal (cloneRecipient, "" for none) is rolled whatever its
// replication: its data is about to be replaced, and it is usually being
// recloned because it does not replicate (UpdateTarget.CloneRecipient).
func (tm *TopologyManager) hasUpdatableFollower(activeName, activeHost string, drifted map[string]bool, cloneRecipient string, reseal map[string]bool) bool {
	for i := range tm.sites {
		if tm.sites[i].name == activeName || !drifted[tm.sites[i].name] {
			continue
		}
		if tm.sites[i].name == cloneRecipient || reseal[tm.sites[i].name] {
			return true
		}
		if tm.sites[i].isHealthyReplica() &&
			canonicalSourceHost(tm.sites[i].sourceHost) == canonicalSourceHost(activeHost) {
			return true
		}
	}
	return false
}

// checkUpdate detects spec drift and triggers an ordered rolling
// update. Returns true if an update was started this cycle.
//
// For N sites, the update is ordered: all non-active sites are updated
// one at a time, and the active site is updated last (after a planned
// handoff — currently still pending in the non-active rollout set).
func (tm *TopologyManager) checkUpdate(ctx context.Context) bool {
	if tm.startUpdate(ctx) {
		return true
	}
	tm.recheckUpdateStall(ctx)
	return false
}

// recordHandoffPromotion records a maintenance handoff of the primary role
// from source to target: the failover record, the metric and DNS.
//
// The handoff set super_read_only=ON on the source and read its GTID set
// under the fence before it promoted target, and the ordered update
// replaces the source's pod right after, so the polls that follow often
// cannot read it. A Writable state from the last poll before the handoff
// would then stand until FailureThreshold probes failed: two writable sites
// in status and a SPLIT BRAIN alert, and the pending promotion cleared as
// superseded by the fenced source, with DNS pointed back at it. The first
// poll after the handoff therefore takes a source it cannot read as read
// only (handoffFencedSource); one that answers keeps its answer.
func (tm *TopologyManager) recordHandoffPromotion(ctx context.Context, source, target, promotionGTID string) error {
	targetSite := tm.getSite(target)
	now := tm.clock.Now()
	if _, err := tm.recordPromotionBy(ctx, now, now, target, promotionGTID, source, ""); err != nil {
		return err
	}
	metrics.FailoversTotal.WithLabelValues(target).Inc()
	if targetSite != nil {
		if dnsErr := tm.applyDNS(ctx, target, targetSite.lbIP); dnsErr != nil {
			tm.logger.Error("ordered update: DNS flip failed after handoff", "site", target, "error", dnsErr)
		}
	}
	return nil
}

// Avoid the pod lookups and deployment reservation on every poll of a
// cold manager. The claim still checks the floor at admission.
func (tm *TopologyManager) deferUpdateForSafetyNet(active string) bool {
	h := tm.lockFenceHolder()
	until := h.clearFloorLocked()
	wait := h.clock.Now().Before(until)
	logWait := wait && !h.fence.updateFloorLogged
	h.fence.updateFloorLogged = wait
	h.fence.mu.Unlock()
	if logWait {
		tm.logger.Info("ordered update deferred: safety-net clears may still land after operator start",
			"active", active, "until", until.UTC().Format(time.RFC3339Nano))
	}
	return wait
}

func (tm *TopologyManager) startUpdate(ctx context.Context) bool {
	if tm.updater == nil || tm.ApplyUpdate == nil {
		return false
	}
	if tm.isUpdating() || tm.isBootstrapping() {
		return false
	}

	tm.mu.Lock()
	activeName := tm.activeSiteLocked()
	followersOnly := false
	if activeName != "" && len(tm.specDriftSites) > 0 {
		var blocked bool
		followersOnly, blocked = tm.updateGrantRestrictionLocked(activeName)
		if blocked {
			tm.blockedByGrantLocked()
			tm.mu.Unlock()
			return false
		}
	}
	initRestoreUnfinished := tm.autoBootstrapSuppressed
	updateAuthorityEpoch := tm.authorityEpoch
	driftSites := append([]string(nil), tm.specDriftSites...)
	refusedSites := append([]string(nil), tm.specRefusedSites...)
	stallRetryAt := tm.updateStallRetryAt
	keyringRetryAt := tm.keyringRollRetryAt
	cloneRetryAt := tm.cloneRecipientRetryAt
	refusedRetryAt := tm.deploymentRefusedRetryAt
	cloneRecipient := ""
	if activeName != "" {
		if in := tm.cloneUnsealIntentLiveLocked(activeName, true); in != nil {
			cloneRecipient = in.site
		}
	}
	reseal := map[string]bool{}
	for _, site := range tm.resealSites {
		if site != activeName && site != cloneRecipient {
			reseal[site] = true
		}
	}
	tm.mu.Unlock()
	if activeName == "" {
		return false
	}
	if len(driftSites) == 0 {
		return false
	}
	if tm.clock.Now().Before(stallRetryAt) || tm.clock.Now().Before(keyringRetryAt) || tm.clock.Now().Before(cloneRetryAt) ||
		tm.clock.Now().Before(refusedRetryAt) {
		return false
	}
	if tm.deferUpdateForSafetyNet(activeName) {
		return false
	}
	drifted := make(map[string]bool, len(driftSites))
	for _, name := range driftSites {
		if followersOnly && name == activeName {
			continue // leave primary drift queued until the grant settles
		}
		drifted[name] = true
	}
	if len(drifted) == 0 {
		return false
	}
	activeSite := tm.getSite(activeName)
	active := UpdateTarget{
		Name: activeName, Host: activeSite.host, Checker: activeSite.mysql, Promotable: true, Drifted: drifted[activeName],
		SelectorRefused: slices.Contains(refusedSites, activeName),
		ReplUser:        tm.bootstrapCfg.ReplUser, ReplPassword: tm.bootstrapCfg.ReplPassword, UseSSL: tm.bootstrapCfg.UseSSL,
		PodReady:           tm.podReadyProbe(activeName),
		KeyringRollBlocked: tm.keyringRollProbe(activeName),
		PreflushRestore:    tm.preflushRestore(activeName),
		PreflushObserved:   tm.preflushObserved(),
		RestoreUnfinished:  initRestoreUnfinished,
	}
	followers := make([]UpdateTarget, 0, len(tm.sites)-1)
	for i := range tm.sites {
		site := &tm.sites[i]
		if site.name == activeName {
			continue
		}
		tm.mu.RLock()
		block := tm.handoffBlockLocked(site.name)
		tm.mu.RUnlock()
		followers = append(followers, UpdateTarget{
			Name: site.name, Host: site.host, Checker: site.mysql, Promotable: site.isPromotable(),
			Drifted: drifted[site.name], SelectorRefused: slices.Contains(refusedSites, site.name), ExpectedSource: activeSite.host,
			RotationBlocked: block.rotation, ReclonePending: block.reclonePending,
			DivergenceBlocked:     block.divergence.state == v1beta1.RecoveryStateBlocked,
			DivergentTransactions: block.divergence.divergentCount, DivergentGtid: block.divergence.divergentGtid,
			PodReady:           tm.podReadyProbe(site.name),
			HandoffBlocked:     tm.liveHandoffRefusal(site.name),
			KeyringRollBlocked: tm.keyringRollProbe(site.name),
			PreflushRestore:    tm.preflushRestore(site.name),
			PreflushObserved:   tm.preflushObserved(),
			CloneRecipient:     site.name == cloneRecipient,
			Reseal:             reseal[site.name],
			CloneRecipientValid: func() func(context.Context) (CloneUnsealRollState, error) {
				switch {
				case site.name == cloneRecipient:
					return tm.cloneRecipientWriteCheck(site.name, activeName)
				case reseal[site.name]:
					return tm.resealWriteCheck(site.name, activeName)
				}
				return nil
			}(),
			CloneRecipientHeld: func() func(context.Context, CloneUnsealRollState, string) {
				if site.name != cloneRecipient {
					return nil
				}
				return tm.cloneRecipientHeldHook(site.name)
			}(),
		})
	}
	if active.Drifted && active.RestoreUnfinished {
		// The active site is the seed of an initFromBackup restore. Only its
		// followers may be updated.
		if !tm.hasUpdatableFollower(activeName, activeSite.host, drifted, cloneRecipient, reseal) {
			tm.noteRestoreSeedHeld(activeName, driftSites)
			return false
		}
	} else if drifted[activeName] {
		if tm.bootstrapCfg.ReplUser == "" {
			return false
		}
		haveStandby := false
		var divergentStandbys []UpdateTarget
		for i := range tm.sites {
			if tm.sites[i].name == activeName || !tm.sites[i].isPromotable() || !tm.sites[i].isHealthyReplica() {
				continue
			}
			if canonicalSourceHost(tm.sites[i].sourceHost) != canonicalSourceHost(activeSite.host) {
				continue
			}
			tm.mu.RLock()
			block := tm.handoffBlockLocked(tm.sites[i].name)
			tm.mu.RUnlock()
			if block.rotation || block.reclonePending || tm.sites[i].name == cloneRecipient {
				continue
			}
			if target := followerTarget(followers, tm.sites[i].name); target != nil && target.DivergenceBlocked {
				divergentStandbys = append(divergentStandbys, *target)
				continue
			}
			haveStandby = true
			break
		}
		if !haveStandby && len(divergentStandbys) > 0 {
			tm.warnDivergentUpdateStall(activeName, divergentStandbys)
		}
		if !haveStandby {
			// A drifted follower that is not a healthy replica (divergent,
			// unreachable, threads down) will fail requireDirectReplica and
			// must not keep restarting the plan every poll. Only a replica
			// that can actually be rolled unblocks this path.
			if !tm.hasUpdatableFollower(activeName, activeSite.host, drifted, cloneRecipient, reseal) {
				tm.logger.Info("ordered update: deferring active-site update; no healthy promotable standby",
					"active", activeName, "driftSites", driftSites)
				return false
			}
			tm.logger.Info("ordered update: updating drifted followers; active site has no healthy promotable standby",
				"active", activeName, "driftSites", driftSites)
		}
	} else if !tm.hasUpdatableFollower(activeName, activeSite.host, drifted, cloneRecipient, reseal) {
		// Follower-only drift on sites that are not healthy direct replicas
		// would be retained as unsafe by every attempt. Restarting such an
		// attempt every poll would also keep old-primary recovery, which is
		// what heals those sites, standing down for the update.
		tm.noteFollowerDriftDeferred(activeName, driftSites)
		return false
	}

	tm.logger.Info("ordered update: spec drift detected, starting ordered update",
		"driftSites", driftSites, "active", activeName)
	tm.mu.Lock()
	// A planned failover owns the sites while its claim (or hold) is
	// held; an update started now could only be refused at its claim.
	if tm.deploymentUpdatePending || tm.retired || tm.predecessorUpdateInFlight || tm.plannedClaimHeldLocked() {
		tm.mu.Unlock()
		return false
	}
	tm.deploymentUpdatePending = true
	tm.updateWorkers.Add(1)
	tm.mu.Unlock()

	applyUpdate := tm.ApplyUpdate
	go func() {
		defer tm.updateWorkers.Done()
		defer func() {
			tm.mu.Lock()
			tm.deploymentUpdatePending = false
			tm.mu.Unlock()
		}()
		// A site already on the new template whose pod is not Ready stops
		// the update before anything is rolled. Checked here, off the poll
		// loop (it reads the API server) and before lease admission, so a
		// stall that persists costs one probe per retry and nothing else.
		if err := tm.updater.requireUpdatedPodsReady(ctx, active, followers); err != nil {
			var stall *PodNotReadyError
			if errors.As(err, &stall) && tm.recordUpdateStall(stall, err) {
				tm.emitStatusSnapshot()
			}
			return
		}
		// Lease admission may wait for the API server, but the emergency poll
		// loop must remain free to observe a primary failure in the meantime.
		endDeploymentUpdate, allowed := tm.beginDeploymentUpdate(ctx)
		if !allowed {
			return
		}
		defer endDeploymentUpdate()
		// Claim the MySQL mutation window only after slow lease admission. An
		// emergency that ran while admission waited invalidates this plan.
		// The claim is published at the follower-mutation barrier, so no
		// recovery drain, old-primary recovery or source repoint admitted
		// before it is still running when the update touches MySQL.
		claimed, admitErr := tm.claimOrderedUpdate(ctx, updateAuthorityEpoch, activeName)
		if admitErr != nil || !claimed {
			return
		}
		defer func() {
			tm.finishDeploymentTopologyChange()
			tm.mu.Lock()
			tm.deploymentUpdateRunning = false
			tm.mu.Unlock()
		}()
		// A grant that reopened while lease admission waited can also
		// restrict the final claim to follower changes.
		if tm.pendingGrantSite("") != "" {
			active.Drifted = false
		}
		processed, err := tm.updater.ExecuteTargets(ctx, active, followers, applyUpdate, func(target, promotionGTID string) error {
			return tm.recordHandoffPromotion(ctx, activeName, target, promotionGTID)
		})
		var keyringHeld *KeyringRollHeldError
		var cloneHeld *CloneRecipientHeldError
		if errors.As(err, &keyringHeld) {
			// Logged per site by the updater. The escrow that ends the
			// hold takes seconds, so retry soon, not at poll frequency.
			tm.mu.Lock()
			tm.keyringRollRetryAt = tm.clock.Now().Add(keyringRollHoldRetry)
			tm.mu.Unlock()
		} else if errors.As(err, &cloneHeld) {
			// Logged and reported (an Event) per site by the updater.
			tm.mu.Lock()
			tm.cloneRecipientRetryAt = tm.clock.Now().Add(cloneRecipientHoldRetry)
			tm.mu.Unlock()
		} else if apierrors.IsInvalid(err) {
			// The group's spec renders a Deployment the API server
			// refuses. Every attempt would take the lease and the
			// follower-mutation claim only to fail the same way, so wait
			// before the next; the spec has to be fixed.
			tm.logger.Error("ordered update: the API server refused a site's Deployment as invalid; fix the group spec",
				"error", err, "retryIn", deploymentRefusedRetry.String())
			tm.mu.Lock()
			tm.deploymentRefusedRetryAt = tm.clock.Now().Add(deploymentRefusedRetry)
			tm.mu.Unlock()
		} else if err != nil {
			tm.logger.Error("ordered update failed", "error", err)
			// Only the audit records divergence; let it look at the
			// refused candidate on the next poll instead of after its
			// interval, so the update stops retrying a doomed handoff.
			var divergent *DivergentCandidateError
			if errors.As(err, &divergent) {
				tm.wakeGTIDAudit(divergent.Candidate)
			}
		}
		completed := make(map[string]bool, len(processed)+1)
		for _, name := range processed {
			completed[name] = true
		}
		var stall *PodNotReadyError
		if errors.As(err, &stall) {
			tm.recordUpdateStall(stall, err)
			if stall.Rolled {
				// Its Deployment carries the new template, as the runner's
				// next drift check will also find. Left queued, the next
				// attempt would roll it again and sit out the rollout
				// wait instead of stopping on its pod at once.
				completed[stall.Site] = true
			}
		} else {
			tm.clearUpdateStall()
		}
		tm.mu.Lock()
		remaining := tm.specDriftSites[:0]
		for _, name := range tm.specDriftSites {
			if !completed[name] {
				remaining = append(remaining, name)
			}
		}
		tm.specDriftSites = remaining
		tm.mu.Unlock()
		// Trigger a status callback to clear the Updating condition.
		if tm.StatusCallback != nil {
			tm.emitStatusSnapshot()
		}
	}()

	return true
}

func followerTarget(followers []UpdateTarget, name string) *UpdateTarget {
	for i := range followers {
		if followers[i].Name == name {
			return &followers[i]
		}
	}
	return nil
}

// orderedUpdateStallRetry is how long checkUpdate waits after the ordered
// update stopped on a pod that is not Ready before it tries again.
const orderedUpdateStallRetry = 30 * time.Second

// deploymentRefusedRetry is how long checkUpdate waits after the API
// server refused a site's Deployment as invalid before it tries again.
const deploymentRefusedRetry = time.Minute

// keyringRollHoldRetry is how long checkUpdate waits after an attempt held
// sites for their keyring before it tries again.
const keyringRollHoldRetry = 10 * time.Second

// keyringGateTimeoutMax caps keyringGateTimeout.
const keyringGateTimeoutMax = 3 * time.Second

// keyringGateTimeout bounds the keyring gate's work for one clone
// admission (its reads, and its status writes), which runs on the poll
// loop: the poll interval, at least a second and at most
// keyringGateTimeoutMax. A gate that does not answer in time delays the
// next probe of each site by at most about one poll interval (3s at most;
// failure detection takes failureThreshold probes), and the clone waits
// for a later poll. A healthy API server answers the gate's few requests
// in well under a second.
func (tm *TopologyManager) keyringGateTimeout() time.Duration {
	d := tm.cfg.PollIntervalDuration()
	if d < time.Second {
		d = time.Second
	}
	if d > keyringGateTimeoutMax {
		d = keyringGateTimeoutMax
	}
	return d
}

// noteCloneUnsealWait records that the clone of recipient from donor
// (source as in startBootstrapByName) waits for the recipient's pod to roll
// onto the writable keyring, when the gate confirms that this is what it
// waits for: the site is Unsealed for the clone and its Deployment does not
// render the writable keyring yet. A deferral for anything else (a
// rotation, a missing encryption status, a pod that has rolled and is not
// Ready yet) drops any record for recipient instead.
func (tm *TopologyManager) noteCloneUnsealWait(ctx context.Context, gate KeyringGate, nn types.NamespacedName, donor, recipient, source string) {
	awaiting := false
	if inspector, ok := gate.(CloneUnsealInspector); ok {
		st, err := inspector.CloneUnsealRollState(ctx, nn, recipient)
		if err != nil {
			tm.logger.Warn("could not read whether the clone recipient's pod must roll", "recipient", recipient, "error", err)
		}
		awaiting = err == nil && st.AwaitingRoll
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if !awaiting {
		if tm.cloneUnseal != nil && tm.cloneUnseal.site == recipient {
			tm.cloneUnseal = nil
		}
		return
	}
	tm.cloneUnseal = &cloneUnsealIntent{site: recipient, donor: donor, source: source, poll: tm.pollSeq}
}

// clearCloneUnsealWait drops the record of recipient: its keyring is
// ready, or the request for its clone was withdrawn.
func (tm *TopologyManager) clearCloneUnsealWait(recipient string) {
	tm.mu.Lock()
	tm.clearCloneUnsealWaitLocked(recipient)
	tm.mu.Unlock()
}

func (tm *TopologyManager) clearCloneUnsealWaitLocked(recipient string) {
	if tm.cloneUnseal != nil && tm.cloneUnseal.site == recipient {
		tm.cloneUnseal = nil
	}
}

// cloneUnsealIntentLiveLocked returns the recorded clone deferral when it
// still stands for an update whose active site is active: the recipient is
// not the active site and the donor is; the clone is still admissible (no
// restore holds the recipient); a reclone's request is still
// pending; and, when fresh is set, the deferral was recorded by this poll
// or the one before (every poll repeats it while the clone waits, before
// or after the update check depending on the clone's source). A record
// that no longer stands is dropped. Must hold tm.mu for writing.
func (tm *TopologyManager) cloneUnsealIntentLiveLocked(active string, fresh bool) *cloneUnsealIntent {
	in := tm.cloneUnseal
	if in == nil {
		return nil
	}
	live := in.site != active && in.donor == active &&
		tm.bootstrapAdmissionRefusedLocked(in.site) == "" &&
		(in.source != "reclone" || tm.reclonePendingSite == in.site)
	if !live {
		tm.cloneUnseal = nil
		return nil
	}
	if fresh && in.poll+1 < tm.pollSeq {
		return nil
	}
	return in
}

// cloneRecipientWriteCheck returns the UpdateTarget.CloneRecipientValid
// check for site: asked right before the ordered update writes the site's
// Deployment, it refuses unless the clone deferral that made the site
// eligible still stands for the active site the update was planned with
// (whatever poll last repeated it: the update holds the sites, so the clone
// does not get to repeat it) and the gate still reports the site Unsealed
// for the clone with a Deployment that has not rolled. It also reports
// which pods of the site run a mysqld.
func (tm *TopologyManager) cloneRecipientWriteCheck(site, active string) func(context.Context) (CloneUnsealRollState, error) {
	return func(ctx context.Context) (CloneUnsealRollState, error) {
		tm.mu.Lock()
		in := tm.cloneUnsealIntentLiveLocked(active, false)
		current := tm.activeSiteLocked()
		tm.mu.Unlock()
		if in == nil || in.site != site {
			return CloneUnsealRollState{}, fmt.Errorf("the clone into %s that waited for this roll was withdrawn, started or superseded", site)
		}
		if current != active {
			return CloneUnsealRollState{}, fmt.Errorf("the active site moved from %s to %q", active, current)
		}
		inspector, ok := tm.getKeyringGate().(CloneUnsealInspector)
		if !ok {
			return CloneUnsealRollState{}, fmt.Errorf("no clone gate can confirm that %s waits for a roll", site)
		}
		nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
		st, err := inspector.CloneUnsealRollState(ctx, nn, site)
		if err != nil {
			return st, fmt.Errorf("cannot confirm that %s waits for a roll: %w", site, err)
		}
		if !st.AwaitingRoll {
			return st, fmt.Errorf("%s is no longer Unsealed for a clone with a Deployment that has not rolled", site)
		}
		return st, nil
	}
}

// resealWriteCheck returns the UpdateTarget.CloneRecipientValid check for
// a reseal target (UpdateTarget.Reseal): asked right before the ordered
// update writes the site's Deployment, it refuses unless the active site
// is still the one the update was planned with and the gate still reports
// the site Escrowed after an abandoned clone hold with its seal roll due.
func (tm *TopologyManager) resealWriteCheck(site, active string) func(context.Context) (CloneUnsealRollState, error) {
	return func(ctx context.Context) (CloneUnsealRollState, error) {
		tm.mu.RLock()
		current := tm.activeSiteLocked()
		tm.mu.RUnlock()
		if current != active || site == active {
			return CloneUnsealRollState{}, fmt.Errorf("the active site moved from %s to %q", active, current)
		}
		inspector, ok := tm.getKeyringGate().(CloneUnsealInspector)
		if !ok {
			return CloneUnsealRollState{}, fmt.Errorf("no clone gate can confirm that %s waits for its seal roll", site)
		}
		nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
		st, err := inspector.CloneUnsealRollState(ctx, nn, site)
		if err != nil {
			return st, fmt.Errorf("cannot confirm that %s waits for its seal roll: %w", site, err)
		}
		if !st.ResealDue {
			return st, fmt.Errorf("%s is no longer escrowed after an abandoned clone with its seal roll due", site)
		}
		return st, nil
	}
}

// cloneRecipientHeldHook returns the UpdateTarget.CloneRecipientHeld
// callback for site, or nil when the gate cannot report.
func (tm *TopologyManager) cloneRecipientHeldHook(site string) func(context.Context, CloneUnsealRollState, string) {
	inspector, ok := tm.getKeyringGate().(CloneUnsealInspector)
	if !ok {
		return nil
	}
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	return func(ctx context.Context, st CloneUnsealRollState, why string) {
		inspector.ReportCloneRecipientHeld(ctx, nn, site, st, why)
	}
}

// cloneRecipientHoldRetry is how long checkUpdate waits after an attempt
// held an unreachable clone recipient (CloneRecipientHeldError) before it
// tries again: the hold ends when the recipient answers, or when every pod
// of it shows the sealed first-boot refusal (podRefusedSealedFirstBoot).
const cloneRecipientHoldRetry = 30 * time.Second

// keyringRollProbe returns the UpdateTarget.KeyringRollBlocked check for
// site, or nil when the runner wired none.
func (tm *TopologyManager) keyringRollProbe(site string) func(context.Context) error {
	check := tm.KeyringRollRefusal
	if check == nil {
		return nil
	}
	return func(ctx context.Context) error { return check(ctx, site) }
}

// podReadyProbe returns the UpdateTarget.PodReady probe for site, or nil
// when the runner wired none.
func (tm *TopologyManager) podReadyProbe(site string) func(context.Context) (PodReadiness, error) {
	probe := tm.PodReady
	if probe == nil {
		return nil
	}
	return func(ctx context.Context) (PodReadiness, error) { return probe(ctx, site) }
}

// preflushRestore returns site's PreflushRestore for an UpdateTarget, or
// nil (no planned pre-flush) when the runner wired none.
func (tm *TopologyManager) preflushRestore(site string) func(context.Context) (mysql.DirtyPageRestore, error) {
	restore := tm.PreflushRestore
	if restore == nil {
		return nil
	}
	return func(ctx context.Context) (mysql.DirtyPageRestore, error) { return restore(ctx, site) }
}

// preflushObserved records a planned pre-flush's outcome in the group's
// metrics, unless the manager's site metrics are halted: the runner is
// stopping it and deletes its series (clearManagedSiteGauges), and a
// late observation from an update worker would create them again for
// good.
func (tm *TopologyManager) preflushObserved() func(PreflushResult) {
	return func(res PreflushResult) {
		tm.restartCostMu.Lock()
		defer tm.restartCostMu.Unlock()
		if tm.siteMetricsHalted() {
			return
		}
		metrics.ObserveOrderedUpdatePreflush(tm.cfg.Namespace, tm.cfg.Name, res.Site, res.Outcome, res.Duration)
	}
}

// recordUpdateStall records that the ordered update stopped on a pod that
// is not Ready and holds off the next attempt for orderedUpdateStallRetry.
// It reports whether the stall's text changed.
func (tm *TopologyManager) recordUpdateStall(stall *PodNotReadyError, err error) bool {
	msg := stall.Error()
	tm.mu.Lock()
	changed := tm.updateStall != msg
	tm.updateStall, tm.updateStallSite = msg, stall.Site
	tm.updateStallRetryAt = tm.clock.Now().Add(orderedUpdateStallRetry)
	tm.updateStallGen++
	tm.mu.Unlock()
	tm.logger.Warn("ordered update: stalled; site pod not Ready",
		"site", stall.Site, "pod", stall.Pod, "reason", stall.Reason, "error", err)
	return changed
}

// clearUpdateStall drops a recorded pod stall and reports whether there
// was one.
func (tm *TopologyManager) clearUpdateStall() bool {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return tm.clearUpdateStallLocked()
}

func (tm *TopologyManager) clearUpdateStallLocked() bool {
	had := tm.updateStall != ""
	tm.updateStall, tm.updateStallSite = "", ""
	tm.updateStallRetryAt = time.Time{}
	tm.updateStallGen++
	return had
}

// recheckUpdateStall clears a recorded stall once the site it names has a
// Ready pod again, when no update attempt will do so: the stalled site may
// have been the last one to roll (nothing drifts any more), or another
// precondition keeps checkUpdate from starting. Without it the Updating
// condition would keep reporting a stall that has resolved itself, for
// example after a Secret the sidecar needed was fixed. Ready is the probe's
// verdict, Ready continuously for podStableFor, so a crash-looping pod
// caught between crashes does not clear the stall. A probe that is not
// Ready leaves the recorded stall text alone. It probes off the poll loop,
// at most once per orderedUpdateStallRetry.
func (tm *TopologyManager) recheckUpdateStall(ctx context.Context) {
	tm.mu.Lock()
	site, gen := tm.updateStallSite, tm.updateStallGen
	due := tm.updateStall != "" && !tm.updateStallChecking && !tm.deploymentUpdatePending &&
		!tm.clock.Now().Before(tm.updateStallRetryAt)
	if due {
		tm.updateStallChecking = true
	}
	probe := tm.PodReady
	tm.mu.Unlock()
	if !due || tm.isUpdating() {
		if due {
			tm.mu.Lock()
			tm.updateStallChecking = false
			tm.mu.Unlock()
		}
		return
	}
	tm.stallRechecks.Add(1)
	go func() {
		defer tm.stallRechecks.Done()
		ready := probe == nil
		if probe != nil {
			probeCtx, cancel := context.WithTimeout(ctx, podReadinessProbeTimeout)
			pr, err := probe(probeCtx, site)
			cancel()
			ready = err == nil && pr.Ready
		}
		tm.mu.Lock()
		tm.updateStallChecking = false
		cleared := false
		if tm.updateStallGen == gen {
			if ready {
				cleared = tm.clearUpdateStallLocked()
			} else {
				tm.updateStallRetryAt = tm.clock.Now().Add(orderedUpdateStallRetry)
			}
		}
		tm.mu.Unlock()
		if cleared {
			tm.logger.Info("ordered update: stalled site pod is Ready", "site", site)
			tm.emitStatusSnapshot()
		}
	}()
}

// noteRestoreSeedHeld logs, at most every recoveryRetryDelay, that the drift
// of the initFromBackup restore's seed waits for the restore.
func (tm *TopologyManager) noteRestoreSeedHeld(active string, driftSites []string) {
	tm.mu.Lock()
	quiet := !tm.lastFollowerDriftDeferredLog.IsZero() && tm.clock.Since(tm.lastFollowerDriftDeferredLog) < recoveryRetryDelay
	if !quiet {
		tm.lastFollowerDriftDeferredLog = tm.clock.Now()
	}
	tm.mu.Unlock()
	if !quiet {
		tm.logger.Info(restoreSeedHeldLog, "active", active, "driftSites", driftSites)
	}
}

// noteFollowerDriftDeferred logs, at most every recoveryRetryDelay, that
// follower-only drift waits because no drifted follower is a healthy
// direct replica of the active site.
func (tm *TopologyManager) noteFollowerDriftDeferred(active string, driftSites []string) {
	tm.mu.Lock()
	quiet := !tm.lastFollowerDriftDeferredLog.IsZero() && tm.clock.Since(tm.lastFollowerDriftDeferredLog) < recoveryRetryDelay
	if !quiet {
		tm.lastFollowerDriftDeferredLog = tm.clock.Now()
	}
	tm.mu.Unlock()
	if !quiet {
		tm.logger.Info("ordered update: deferring follower update; no drifted follower is a healthy direct replica",
			"active", active, "driftSites", driftSites)
	}
}

// warnDivergentUpdateStall reports, at most once per recoveryRetryDelay,
// that the active site's update waits because every otherwise eligible
// standby is divergent. The stall is intended: the update resumes once the
// standby is recloned or the primary contains its extra transactions.
func (tm *TopologyManager) warnDivergentUpdateStall(active string, standbys []UpdateTarget) {
	tm.mu.Lock()
	quiet := !tm.lastDivergentStallLog.IsZero() && tm.clock.Since(tm.lastDivergentStallLog) < recoveryRetryDelay
	if !quiet {
		tm.lastDivergentStallLog = tm.clock.Now()
	}
	tm.mu.Unlock()
	if quiet {
		return
	}
	for _, s := range standbys {
		tm.logger.Warn("ordered update: active-site update stalled; standby is divergent",
			"active", active, "site", s.Name, "divergentTransactions", s.DivergentTransactions,
			"divergentGtid", truncateGtidSet(s.DivergentGtid), "reason", divergentStandbyMessage(s))
	}
}

// emitStatusSnapshot sends a TopologySnapshot through the status callback
// using current state. Safe to call from any goroutine.
func (tm *TopologyManager) emitStatusSnapshot() {
	if tm.StatusCallback == nil {
		return
	}
	// Collect replication status for read-only sites.
	ctx := context.Background()
	siteRepl := make([]*mysql.ReplicaStatus, len(tm.sites))
	read := make([]bool, len(tm.sites))
	for i := range tm.sites {
		if tm.sites[i].state == state.StateReadOnly {
			rs, err := tm.sites[i].mysql.ShowReplicaStatus(ctx)
			if err == nil {
				siteRepl[i], read[i] = rs, true
			}
		}
	}
	snap := tm.buildSnapshot(siteRepl)
	// The snapshot carries this read, not the last poll's: a site whose
	// read failed here has no replica status in it, which is Unknown, not
	// Broken (a read that found no replication).
	for i := range snap.Sites {
		if i < len(read) {
			snap.Sites[i].ReplicaStatusRead = read[i]
		}
	}
	tm.StatusCallback(snap)
}

// SpecDriftSites returns the sites whose ordered update is still
// pending: their Deployment spec-hash differed from the desired one and
// the updater has not processed them yet.
func (tm *TopologyManager) SpecDriftSites() []string {
	sites, _ := tm.SpecDriftView()
	return sites
}

// SpecDriftView is SpecDriftSites plus whether the runner has computed
// the set yet; a new manager learns it at the runner's next sync.
func (tm *TopologyManager) SpecDriftView() (sites []string, known bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return append([]string(nil), tm.specDriftSites...), tm.specDriftKnown
}

// specDriftComputed reports whether the runner has computed the drift set.
func (tm *TopologyManager) specDriftComputed() bool {
	_, known := tm.SpecDriftView()
	return known
}

// SetSpecRefusedSites records which sites' Deployments are refused for
// their selector. The ordered updater never takes them as running the
// current template, nor as a handoff target.
func (tm *TopologyManager) SetSpecRefusedSites(sites []string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.specRefusedSites = sites
}

// SetSpecHeldSites records which sites differ from the desired render but
// wait for the group's admission to the paced rollout.
func (tm *TopologyManager) SetSpecHeldSites(sites []string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.specHeldSites = sites
}

// SetSpecRemountOnlySites records which drift sites differ only by a
// storage remount request.
func (tm *TopologyManager) SetSpecRemountOnlySites(sites []string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.specRemountOnlySites = sites
}

// SitesAwaitingRollout returns the sites whose pods do not run the desired
// render yet: those an ordered update is still to process, and those held
// for the paced rollout. A site waiting only for a storage remount runs
// the desired render already and is not listed: its archiver's state is
// what its pods will keep after the restart.
func (tm *TopologyManager) SitesAwaitingRollout() []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	sites := make([]string, 0, len(tm.specDriftSites)+len(tm.specHeldSites))
	for _, name := range tm.specDriftSites {
		if !slices.Contains(tm.specRemountOnlySites, name) {
			sites = append(sites, name)
		}
	}
	for _, name := range tm.specHeldSites {
		if !slices.Contains(sites, name) {
			sites = append(sites, name)
		}
	}
	return sites
}

// SetSpecDriftSites records which sites have spec drift (Deployment hash != desired hash).
// Called by the runner after detecting drift.
func (tm *TopologyManager) SetSpecDriftSites(sites []string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.specDriftSites = sites
	tm.specDriftKnown = true
}

// maybeStartFreshDeployBootstrap starts the fresh-deploy bootstrap when no
// failover has happened in this cluster's lifetime, auto-bootstrap is
// enabled and idle, and isFreshDeploy holds. It reports whether it started.
//
// While an initFromBackup restore is in flight (autoBootstrapSuppressed) it
// only seeds: the restore Job loads the dump into the seed, which therefore
// has to be the writable, published primary, while cloning the other sites
// from it has to wait until the load finished. Without the seed step
// nothing would lift the fence the seed boots with (read_only=ON, plus the
// sidecar's super_read_only until the operator names it active), and the
// load would fail with ERROR 1290. Once the restore succeeds the
// suppression lifts and the poll's auto-clone (detectEmptySite) clones the
// empty sites from the seed, now the confirmed active primary.
func (tm *TopologyManager) maybeStartFreshDeployBootstrap(ctx context.Context, lastFailoverTarget string) bool {
	if lastFailoverTarget != "" || tm.bootstrap == nil || tm.bootstrapCfg.ReplUser == "" {
		return false
	}
	tm.mu.RLock()
	phase := tm.bootstrapPhase
	suppressed := tm.autoBootstrapSuppressed
	tm.mu.RUnlock()
	if !bootstrapIdlePhase(phase) || !tm.isFreshDeploy(ctx) {
		return false
	}
	if suppressed {
		seed := tm.seedFreshDeploy(ctx)
		if seed != "" {
			tm.logger.Info("fresh-deploy seed published; cloning deferred until the initFromBackup restore succeeds",
				"seed", seed)
		}
		return seed != ""
	}
	tm.startBootstrap(ctx)
	return true
}

// retryFreshDeployBootstrap repeats applyCrossSiteAction's all-read-only
// fresh-deploy check on polls without a transition. Every site read-only is
// a stable state, so a check that failed on the transition poll (a site
// that answered read_only but not yet SHOW REPLICA STATUS, a seed whose
// fence could not be lifted) would otherwise never run again, and the
// group would wait for a primary forever.
func (tm *TopologyManager) retryFreshDeployBootstrap(ctx context.Context, action state.CrossSiteAction) {
	if action.Reason != "NoPrimary" || tm.isTopologyFrozen() || tm.plannedClaimHeld() ||
		tm.bootstrapBlocksCrossSite() || tm.isUpdating() {
		return
	}
	if tm.attemptHold() != "" {
		// An unresolved emergency promotion attempt is history.
		return
	}
	tm.mu.RLock()
	lastFailoverTarget := tm.lastFailoverTarget
	tm.mu.RUnlock()
	tm.maybeStartFreshDeployBootstrap(ctx, lastFailoverTarget)
}

// isFreshDeploy reports whether every site is reachable, none has ever had
// replication configured, AND none holds data. This is the signature of a
// fresh deployment — as opposed to a "true" split-brain where at least one
// site previously had replication set up and may now hold diverged writes.
//
// A fresh site is normally read-only: mysqld boots read_only=ON, and the
// sidecar's startup safety net adds super_read_only until the operator
// names an active site. It can be writable when its pod predates the
// read_only=ON flag (mid-upgrade) or someone cleared read_only by hand.
// Both are fresh.
//
// The emptiness requirement is load-bearing, not cosmetic: a populated
// cluster can reach the all-writable, no-metadata state through restart
// amnesia — a failover whose status write was rejected, an operator restart
// that rehydrated the stale CR (no lastFailoverTarget), and an old primary
// that respawned writable. The promoted primary's own RESET REPLICA ALL
// erased its channel metadata, so metadata absence alone cannot distinguish
// that cluster from a fresh one — and treating it as fresh would seed by
// sitePriorities and CLONE the newer side from the stale one, destroying
// every post-failover write. A site with user schemas (or a non-empty GTID
// set when the schema check is unavailable) is never part of a fresh deploy.
func (tm *TopologyManager) isFreshDeploy(ctx context.Context) bool {
	// A handoff can reset the only channel on a schema-empty group.
	// A possible writer on the lost endpoint is history in its own right.
	if tm.pendingGrantSite("") != "" {
		return false
	}
	for i := range tm.sites {
		if st := tm.sites[i].state; st != state.StateWritable && st != state.StateReadOnly {
			return false
		}
	}
	for i := range tm.sites {
		// Every probe is bounded: this runs on the split-brain retry path, so a
		// single stalled MySQL must not hold the poll (and every site behind it)
		// hostage. Same discipline as detectEmptySite.
		var rs *mysql.ReplicaStatus
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			var probeErr error
			rs, probeErr = tm.sites[i].mysql.ShowReplicaStatus(probeCtx)
			return probeErr
		})
		if err != nil {
			tm.logger.Warn("fresh-deploy check: could not read replica status", "site", tm.sites[i].name, "error", err)
			return false
		}
		if rs != nil {
			return false
		}
		var raw string
		err = withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			var probeErr error
			raw, probeErr = tm.sites[i].mysql.GetGtidExecuted(probeCtx)
			return probeErr
		})
		if err != nil {
			tm.logger.Warn("fresh-deploy check: could not read GTID set", "site", tm.sites[i].name, "error", err)
			return false
		}
		gtid, err := mysql.ParseGTIDSet(raw)
		if err != nil {
			return false
		}
		hasData := !gtid.IsEmpty()
		if checker, ok := tm.sites[i].mysql.(userSchemaChecker); ok {
			var hs bool
			schemaErr := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
				var probeErr error
				hs, probeErr = checker.HasUserSchemas(probeCtx)
				return probeErr
			})
			if schemaErr == nil {
				hasData = hs
			}
		}
		if hasData {
			// Poll-frequency path during a split-brain, so Debug — but the
			// refusal must be discoverable when someone asks why a deploy
			// did not bootstrap.
			tm.logger.Debug("fresh-deploy check: site holds data; refusing fresh-deploy bootstrap (restart amnesia or populated cluster)",
				"site", tm.sites[i].name)
			return false
		}
	}
	return true
}

type userSchemaChecker interface {
	HasUserSchemas(context.Context) (bool, error)
}

// detectEmptySite looks for exactly one donor/recipient pair where a
// single site is reachable but has no replication metadata and a genuinely
// fresh datadir. A freshly initialized MySQL datadir may have local GTIDs
// from setup statements, so GTID emptiness alone is not a reliable
// emptiness signal — and neither is "no user schemas" alone: a cluster that
// has never created one (or dropped its last) still has returning members
// that share the cluster's GTID UUIDs and must not be cloned over. Schema
// absence is consulted only when the site's GTIDs share no UUID with the
// donor. Works for any number of sites; the donor is the writable site, and
// the recipient is any reachable empty site, or an unreachable one whose
// every pod refused to initialize its empty data directory on the sealed
// keyring (sealedNeverInitializedSites: a sealed site that lost its data
// volume, which is never cloned into on that shortcut once its pod has
// rolled; see SealedSiteNeverInitialized). When multiple sites are empty
// the operator clones one per poll cycle. Returns ("", "") when no eligible
// pair exists.
func (tm *TopologyManager) detectEmptySite(ctx context.Context) (donor, empty string) {
	active, err := tm.answeringActivePrimary(ctx)
	if err != nil {
		// A freshly recreated empty candidate can be writable (a pod that
		// predates the read_only=ON boot flag). Identify and fence that empty
		// recipient before establishing unique donor authority.
		return tm.detectAndFenceEmptyWritableSite(ctx)
	}

	// An encrypted site that lost its data volume while sealed never
	// answers: its pods refuse to initialize the empty data directory on
	// the read-only keyring. It is empty, and the clone into it is what
	// rolls it onto a writable keyring.
	neverInitialized := tm.sealedNeverInitializedSites(ctx, active.name)

	// Preserve the core-site reachability guard, but a missing reader must not
	// block recovery of a promotable or dr-only site.
	for i := range tm.sites {
		if tm.sites[i].role == state.SiteRoleReadOnly || neverInitialized[tm.sites[i].name] {
			continue
		}
		switch tm.sites[i].state {
		case state.StateUnreachable, state.StateUnknown:
			return "", ""
		}
	}

	// Candidates are populated before dr-only sites, and readers last.
	for _, role := range []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRoleDROnly, state.SiteRoleReadOnly} {
		for i := range tm.sites {
			site := &tm.sites[i]
			if site.name == active.name || site.role != role {
				continue
			}
			if !neverInitialized[site.name] && site.state != state.StateWritable && site.state != state.StateReadOnly {
				continue
			}
			// A site already under recovery must never be auto-cloned: the
			// divergence comparison (or in-progress rejoin) owns it. Without
			// this guard a RecoveryBlocked schemaless member would be wiped
			// on the same poll that correctly reported the block.
			tm.mu.RLock()
			rec := tm.recovery[site.name]
			inRecovery := rec != nil && (rec.state == v1beta1.RecoveryStateBlocked || rec.state == v1beta1.RecoveryStateInProgress)
			probeFailed := site.probeFailed
			tm.mu.RUnlock()
			if inRecovery {
				continue
			}
			if neverInitialized[site.name] {
				return active.name, site.name
			}
			if probeFailed {
				continue
			}
			var rs *mysql.ReplicaStatus
			var gtid mysql.GTIDSet
			var hasSchemas bool
			probeErr := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
				var err error
				rs, err = site.mysql.ShowReplicaStatus(probeCtx)
				if err != nil {
					return err
				}
				raw, err := site.mysql.GetGtidExecuted(probeCtx)
				if err != nil {
					return err
				}
				gtid, err = mysql.ParseGTIDSet(raw)
				if err != nil {
					return err
				}
				hasSchemas = !gtid.IsEmpty()
				if checker, ok := site.mysql.(userSchemaChecker); ok {
					hasSchemas, err = checker.HasUserSchemas(probeCtx)
				}
				return err
			})
			if probeErr != nil {
				if site.role == state.SiteRoleReadOnly {
					continue
				}
				return "", ""
			}
			// Mirror initiateRecovery's empty-datadir discriminator: schema
			// absence only counts for a read-only site whose GTID UUIDs are
			// foreign to the donor. sharesHistory fails safe toward "not
			// empty" on donor probe failure so an unreachable primary cannot
			// open a clone-over window. The ReadOnly gate matches the prior
			// freshInitialized check so a writable anomaly is not silently
			// adopted as a clone recipient.
			emptyDatadir := gtid.IsEmpty()
			if !emptyDatadir && site.state == state.StateReadOnly && !tm.sharesHistory(ctx, gtid, active) {
				emptyDatadir = !hasSchemas
			}
			if rs == nil && emptyDatadir {
				return active.name, site.name
			}
		}
	}
	return "", ""
}

// sealedNeverInitializedSites returns the sites other than active whose
// MySQL does not answer and whose pods all refused to initialize an empty
// data directory on a sealed keyring (NeverInitializedSiteInspector). It
// asks the gate only about sites that do not answer, within the keyring
// gate's bound; a gate that does not answer in time names none.
func (tm *TopologyManager) sealedNeverInitializedSites(ctx context.Context, active string) map[string]bool {
	inspector, ok := tm.getKeyringGate().(NeverInitializedSiteInspector)
	if !ok {
		return nil
	}
	var out map[string]bool
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	for i := range tm.sites {
		site := &tm.sites[i]
		tm.mu.RLock()
		probeFailed := site.probeFailed
		tm.mu.RUnlock()
		if site.name == active || (!probeFailed && site.state != state.StateUnreachable && site.state != state.StateUnknown) {
			continue
		}
		gateCtx, cancel := context.WithTimeout(ctx, tm.keyringGateTimeout())
		never, err := inspector.SealedSiteNeverInitialized(gateCtx, nn, site.name)
		cancel()
		if err != nil {
			tm.logger.Warn("could not read whether an unreachable site lost its data volume while sealed", "site", site.name, "error", err)
			continue
		}
		if never {
			if out == nil {
				out = map[string]bool{}
			}
			out[site.name] = true
		}
	}
	return out
}

func (tm *TopologyManager) detectAndFenceEmptyWritableSite(ctx context.Context) (string, string) {
	var donor, recipient *siteTracker
	for i := range tm.sites {
		site := &tm.sites[i]
		if site.state != state.StateWritable || site.role == state.SiteRoleReadOnly {
			continue
		}
		tm.mu.RLock()
		// With two writable sites the verdict here picks the site that is
		// fenced and cloned over, so it takes a read of its own whatever
		// earlier reads of this poll ran into.
		probeFailed, single := site.probeFailed, tm.activeSiteLocked() != ""
		tm.mu.RUnlock()
		if probeFailed || (single && tm.silentThisPoll(site)) {
			return "", ""
		}
		var rs *mysql.ReplicaStatus
		var hasSchemas bool
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			var err error
			rs, err = site.mysql.ShowReplicaStatus(probeCtx)
			if err != nil || rs != nil {
				return err
			}
			raw, err := site.mysql.GetGtidExecuted(probeCtx)
			if err != nil {
				return err
			}
			gtid, err := mysql.ParseGTIDSet(raw)
			if err != nil {
				return err
			}
			hasSchemas = !gtid.IsEmpty()
			if checker, ok := site.mysql.(userSchemaChecker); ok {
				hasSchemas, err = checker.HasUserSchemas(probeCtx)
			}
			return err
		})
		if err != nil || rs != nil {
			return "", ""
		}
		if hasSchemas {
			if donor != nil || !site.isPromotable() {
				return "", ""
			}
			donor = site
		} else {
			if recipient != nil {
				return "", ""
			}
			recipient = site
		}
	}
	if donor == nil || recipient == nil || donor.host == "" {
		return "", ""
	}
	var readOnly bool
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		if err := recipient.mysql.SetSuperReadOnly(probeCtx, true); err != nil {
			return err
		}
		var err error
		readOnly, err = recipient.mysql.CheckReadOnly(probeCtx)
		return err
	})
	if err != nil || !readOnly || tm.confirmWritable(ctx, donor) != nil {
		return "", ""
	}
	return donor.name, recipient.name
}

// selectSeedSite determines which site should be seeded as the initial
// primary during fresh-deploy bootstrap. The winner is the highest-
// priority primary-candidate in cfg.SitePriorities, falling back to the
// first primary-candidate in declared order.
func (tm *TopologyManager) selectSeedSite() string {
	for _, name := range tm.cfg.SitePriorities {
		if site := tm.getSite(name); site != nil && site.isPromotable() {
			return site.name
		}
	}
	for i := range tm.sites {
		if tm.sites[i].isPromotable() {
			return tm.sites[i].name
		}
	}
	return ""
}

// startBootstrap kicks off the async bootstrap goroutine for a
// fresh-deploy scenario: the first primary-candidate is chosen as the
// initial primary, and every other site is cloned from it one per poll
// cycle (this function schedules the first clone; subsequent cycles
// pick up additional empty sites via detectEmptySite → auto-clone).
// Caller must hold no locks.
func (tm *TopologyManager) startBootstrap(ctx context.Context) {
	seed := tm.seedFreshDeploy(ctx)
	if seed == "" {
		return
	}

	// Pick any non-seed site as the first clone recipient. We prefer
	// primary-candidate sites first so that post-fresh-deploy there is
	// at least one replica ready for failover before dr-only followers
	// are cloned; they will be picked up on subsequent poll cycles.
	recipient := ""
	for i := range tm.sites {
		if tm.sites[i].name == seed {
			continue
		}
		if tm.sites[i].isPromotable() {
			recipient = tm.sites[i].name
			break
		}
	}
	if recipient == "" {
		for i := range tm.sites {
			if tm.sites[i].name != seed {
				recipient = tm.sites[i].name
				break
			}
		}
	}
	if recipient == "" {
		err := fmt.Errorf("no recipient site available for bootstrap")
		tm.mu.Lock()
		tm.markBootstrapFailedLocked("", "", err)
		tm.mu.Unlock()
		tm.emitBootstrapStatus()
		return
	}

	tm.startBootstrapByName(ctx, seed, recipient, "fresh-deploy")
}

// seedFreshDeploy is the first half of the fresh-deploy bootstrap: it
// fences every non-seed site, lifts the seed's fence and publishes the
// seed as the active site. It returns the seed's name, or "" when it did
// not complete (logged; the next poll retries). Caller must hold no locks.
func (tm *TopologyManager) seedFreshDeploy(ctx context.Context) string {
	tm.mu.RLock()
	blocked := tm.awaitingPrimaryObservation || tm.topologyFrozen
	tm.mu.RUnlock()
	if blocked {
		return ""
	}
	seed := tm.selectSeedSite()
	if seed == "" {
		err := fmt.Errorf("no primary-candidate site available to seed")
		tm.mu.Lock()
		tm.markBootstrapFailedLocked("", "", err)
		tm.mu.Unlock()
		tm.emitBootstrapStatus()
		return ""
	}
	seedSite := tm.getSite(seed)
	for i := range tm.sites {
		if tm.sites[i].name == seed {
			continue
		}
		var readOnly bool
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			if err := tm.sites[i].mysql.SetSuperReadOnly(probeCtx, true); err != nil {
				return err
			}
			var err error
			readOnly, err = tm.sites[i].mysql.CheckReadOnly(probeCtx)
			return err
		})
		if err != nil {
			tm.logger.Error("fresh-deploy bootstrap: failed to fence non-seed site", "site", tm.sites[i].name, "error", err)
			return ""
		}
		if !readOnly {
			tm.logger.Error("fresh-deploy bootstrap: non-seed fence not confirmed", "site", tm.sites[i].name, "error", err)
			return ""
		}
	}
	if seedSite == nil || !seedSite.isPromotable() || seedSite.host == "" {
		tm.logger.Error("fresh-deploy bootstrap: seed authority could not be confirmed", "site", seed)
		return ""
	}
	pod, ok := tm.liftSeed(ctx, seedSite)
	if !ok {
		return ""
	}
	// Publish the seed as the active site now, not after RecoveryThreshold
	// polls observe it writable. Until then /active-site would answer "",
	// and a seed sidecar whose startup safety net is still pending fences
	// on that answer. The pending promotion reports the seed in the
	// meantime, the same as after a failover; lastActiveSite lets
	// checkPrimaryReassert restore the seed if a fence lands anyway.
	tm.mu.Lock()
	tm.authorityEpoch++
	tm.authorityChanges++
	tm.nameActiveSiteLocked(seed, true)
	if tm.autoBootstrapSuppressed {
		tm.initRestoreSeed = seed
	}
	tm.deploymentAuthorityLocked(seed)
	tm.promotedSite = seed
	tm.promotedAt = tm.clock.Now()
	seedSite.writablePod = pod
	// An operator that restarts before a poll observed the seed writable
	// still knows which site had the writes, and lifts it from a fence.
	tm.lastPrimarySite, tm.lastPrimaryPod, tm.lastPrimaryAt = seed, pod, tm.promotedAt
	tm.mu.Unlock()
	// The other sites' demotions end only now that the answers name the
	// seed: a failed lift leaves them fenced.
	for _, site := range tm.demotionPendingSites() {
		tm.withdrawDemotion(site, "the group is new and "+seed+" is its first primary")
	}
	return seed
}

// liftSeed makes the seed of a new group writable on one connection and
// returns the pod that connection reached ("" when the server cannot be
// identified). Every other site was fenced before.
func (tm *TopologyManager) liftSeed(ctx context.Context, seed *siteTracker) (pod string, ok bool) {
	failed := func(msg string, err error) (string, bool) {
		tm.logger.Error("fresh-deploy bootstrap: "+msg, "site", seed.name, "error", err)
		return "", false
	}
	var sess mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		sess, err = seed.mysql.PinSession(probeCtx)
		return err
	}); err != nil {
		return failed("could not make the seed writable", err)
	}
	defer func() { _ = sess.Close() }()
	start := tm.clock.Now()
	id, err := probeSessionIdentity(ctx, sess)
	if err != nil {
		return failed("could not make the seed writable", err)
	}
	if id.identified {
		pod = tm.observeSQL(seed.name, id.probe, start, tm.clock.Now())
		tm.fence.mu.Lock()
		only, writable := tm.peerPodsNotWritableLocked(seed.name, pod, tm.clock.Now())
		tm.fence.mu.Unlock()
		if !only {
			return failed("could not make the seed writable", fmt.Errorf("pods %s of the site answer writable", strings.Join(writable, ", ")))
		}
	}
	if id.identified || tm.pendingGrantSite("") != "" {
		if err := tm.writerAdmits(ctx, seed.name, pod); err != nil {
			return failed("could not make the seed writable", err)
		}
	}
	// A site that answered late was taken for a lost primary, and its
	// demotion is still published. The failover it belongs to ends here:
	// every site is empty and every other one is fenced. Left standing, the
	// demotion, or a hold of the seed's fence, would have the seed's own
	// sidecar fence it again (#425).
	withdraw, err := tm.admitDirectLift(seed.name, pod, "the group is new and "+seed.name+" is its first primary")
	if err != nil {
		return failed("could not make the seed writable", err)
	}
	// The seed's sidecar may have fenced it on startup. The operator is the
	// authority that lifts that fence, as it does for a promoted candidate.
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		if err := sess.SetSuperReadOnly(probeCtx, false); err != nil {
			withdraw()
			return err
		}
		return sess.SetReadOnly(probeCtx, false)
	}); err != nil {
		return failed("could not make the seed writable", err)
	}
	start = tm.clock.Now()
	confirmed, err := probeSessionIdentity(ctx, sess)
	if err == nil && !confirmed.probe.Writable() {
		err = fmt.Errorf("site %q still read_only after it was seeded", seed.name)
	}
	if err != nil {
		return failed("seed authority could not be confirmed", err)
	}
	if confirmed.identified {
		pod = tm.observeSQL(seed.name, confirmed.probe, start, tm.clock.Now())
	}
	return pod, true
}

// setReclonePendingLocked sets (site "" clears) the pending reclone
// request and moves its identity (recloneRequestSeq). Must hold tm.mu.
func (tm *TopologyManager) setReclonePendingLocked(site, owner string) {
	tm.reclonePendingSite, tm.reclonePendingOwner = site, owner
	tm.recloneRequestSeq++
}

// cloneInFlightLocked reports whether a bootstrap into site has been
// committed and has not ended. Must hold tm.mu.
func (tm *TopologyManager) cloneInFlightLocked(site string) bool {
	switch tm.bootstrapPhase {
	case BootstrapPhaseCloning, BootstrapPhaseRestarting, BootstrapPhaseSetupRepl:
		return tm.bootstrapRecipient == site
	}
	return false
}

// SetCloneHeldSites replaces the sites the group's status shows held
// Unsealed for a clone. The runner calls it on every sync, after it has
// handed the group's reclone request to the manager.
func (tm *TopologyManager) SetCloneHeldSites(sites []string) {
	tm.mu.Lock()
	tm.cloneHeldSites = append([]string(nil), sites...)
	tm.mu.Unlock()
}

// SetResealSites replaces the sites the group's status shows escrowed
// after an abandoned clone hold and waiting for their seal roll.
func (tm *TopologyManager) SetResealSites(sites []string) {
	tm.mu.Lock()
	tm.resealSites = append([]string(nil), sites...)
	tm.mu.Unlock()
}

// pendingRecloneRequest returns the identity of the pending reclone of
// site, or 0 when none is pending for it.
func (tm *TopologyManager) pendingRecloneRequest(site string) uint64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if site == "" || tm.reclonePendingSite != site {
		return 0
	}
	return tm.recloneRequestSeq
}

// startBootstrapByName kicks off the async bootstrap goroutine for the
// named donor/recipient pair. Caller must hold no locks. A reclone is
// admitted for the request pending for recipient now; checkReclone passes
// the one it read instead (startBootstrapFor).
func (tm *TopologyManager) startBootstrapByName(ctx context.Context, donor, recipient, source string) bool {
	var request uint64
	if source == "reclone" {
		request = tm.pendingRecloneRequest(recipient)
	}
	return tm.startBootstrapFor(ctx, donor, recipient, source, request)
}

// startBootstrapFor is startBootstrapByName for a reclone admitted for the
// pending request request (recloneRequestSeq; ignored for other sources).
func (tm *TopologyManager) startBootstrapFor(ctx context.Context, donor, recipient, source string, request uint64) bool {
	donorSite := tm.getSite(donor)
	recipientSite := tm.getSite(recipient)
	if donorSite == nil || recipientSite == nil {
		tm.logger.Error("bootstrap aborted: unknown site", "donor", donor, "recipient", recipient)
		return false
	}
	// Reserve the admission under mu before the slow donor confirmation
	// and keyring unseal below. An in-place restore's quiescence check
	// (restoreMutationInFlight) sees the reservation and waits, and the
	// commit below re-checks the freeze and the restore block under the
	// same lock, so a clone can never start after a restore has frozen the
	// topology or queued the recipient.
	tm.mu.Lock()
	if source != "reclone" || (request != 0 && tm.reclonePendingSite == recipient && tm.recloneRequestSeq == request) {
		// Asked for, even if it cannot be admitted now: its keyring hold
		// is wanted (releaseAbandonedCloneHolds).
		tm.noteCloneHoldWantedLocked(recipient)
	}
	if refused := tm.bootstrapAdmissionRefusedLocked(recipient); refused != "" || tm.bootstrapAdmitting != "" ||
		tm.cloneHoldReleasing == recipient || tm.predecessorCloneHoldSweep {
		tm.mu.Unlock()
		if refused != "" {
			tm.noteBootstrapRefused(recipient, source, refused)
		}
		return false
	}
	tm.bootstrapAdmitting = recipient
	tm.mu.Unlock()
	committed := false
	defer func() {
		if !committed {
			tm.mu.Lock()
			tm.bootstrapAdmitting = ""
			tm.mu.Unlock()
		}
	}()
	if donorSite.host == "" {
		err := fmt.Errorf("bootstrap: donor host not configured for site %s", donor)
		tm.mu.Lock()
		// Nothing was done to the recipient: its identity is the one the
		// poll last read.
		tm.markBootstrapFailedLocked(recipient, tm.cachedServerUUIDLocked(recipient), err)
		tm.mu.Unlock()
		tm.emitBootstrapStatus()
		return false
	}
	// While another actor holds the sites, wait quietly (it logs its own
	// progress) and do not unseal the recipient for a clone that would be
	// refused; claimBootstrap below decides.
	tm.mu.RLock()
	exitSite := ""
	if source == "reclone" {
		exitSite = tm.recloneExitForLocked(recipient, request)
	}
	busy := tm.bootstrapClaimRefusedForLocked(exitSite) != ""
	tm.mu.RUnlock()
	if busy {
		return false
	}
	if source != "fresh-deploy" {
		confirmed, err := tm.recloneDonor(ctx, recipient, exitSite != "")
		if err != nil || confirmed.name != donorSite.name {
			tm.logger.Error("bootstrap aborted: donor is not the confirmed active primary", "donor", donor, "error", err)
			return false
		}
	}

	// Encryption-at-rest: a clone recipient must have a writable keyring
	// before CLONE INSTANCE runs. Deferring here (rather than failing)
	// is deliberate — the reconciler unseals the site and rolls its pod,
	// and the next poll cycle picks the bootstrap back up.
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	if gate := tm.getKeyringGate(); gate != nil {
		// The gate reads the group uncached and may write its status (the
		// hold's stamp or acquisition) on the poll loop: one deadline
		// bounds all of it, so a slow API server defers the clone instead
		// of the next probe of the primary.
		timeout := tm.keyringGateTimeout()
		gateCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		ready, err := gate.RequestKeyringUnseal(gateCtx, nn, recipient)
		if err != nil {
			if gateCtx.Err() != nil && ctx.Err() == nil {
				tm.logger.Warn("bootstrap deferred: the keyring gate did not answer in time",
					"recipient", recipient, "source", source, "timeout", timeout, "error", err)
				return false
			}
			tm.logger.Error("bootstrap deferred: keyring unseal request failed",
				"recipient", recipient, "error", err)
			return false
		}
		if !ready {
			tm.noteCloneUnsealWait(gateCtx, gate, nn, donor, recipient, source)
			tm.logger.Info("bootstrap deferred: waiting for the recipient keyring to be unsealed",
				"recipient", recipient, "source", source)
			if exitSite != "" {
				// The ordered update cannot roll this recipient: it needs an
				// active site, and the attempt's hold refuses its claim.
				tm.startRecloneExitRoll(ctx, donorSite, recipientSite, request)
			}
			return false
		}
	}
	tm.clearCloneUnsealWait(recipient)
	recloneOwner, why := tm.claimBootstrap(recipient, source, request)
	if why == bootstrapRefusedRestoreHold || why == bootstrapRefusedInitRestore {
		tm.noteBootstrapRefused(recipient, source, why)
		return false
	}
	if why == bootstrapRefusedRequestGone {
		tm.logger.Info("bootstrap not started: the reclone request was withdrawn or replaced during admission",
			"recipient", recipient, "source", source)
		return false
	}
	if why != "" {
		tm.logger.Info("bootstrap deferred: another topology change holds the sites",
			"recipient", recipient, "source", source, "reason", why)
		return false
	}
	committed = true

	tm.logger.Info("starting bootstrap",
		"source", source,
		"donor", donor,
		"recipient", recipient,
		"donorHost", donorSite.host)

	tm.emitBootstrapStatus()

	tm.detachedWork.Add(1)
	go func() {
		defer tm.detachedWork.Done()
		// Until runBootstrap observes the recipient, a failure of this
		// attempt records the poll's cached server_uuid: nothing has been
		// done to the site yet.
		tm.mu.Lock()
		tm.bootstrapAttemptSite, tm.bootstrapAttemptServerUUID = "", ""
		tm.mu.Unlock()
		allowSkipClone := source != "reclone"
		var err error
		if source != "fresh-deploy" {
			confirmed, confirmErr := tm.recloneDonor(ctx, recipient, exitSite != "" && tm.recloneExitStill(recipient))
			if confirmErr != nil {
				err = fmt.Errorf("bootstrap donor authority lost before clone: %w", confirmErr)
			} else if confirmed.name != donorSite.name {
				err = fmt.Errorf("bootstrap donor authority moved from %s to %s", donorSite.name, confirmed.name)
			}
		}
		// The operator's own reclone of a site that lacks its own
		// transactions is checked once more against the donor, as late as
		// this goroutine can: the keyring unseal above may have taken a
		// pod roll. A check that fails starts no clone and is no failure.
		withdrawn := err == nil && source == "reclone" && recloneOwner == recloneOwnerOwnLoss &&
			!tm.verifyOwnLossReclone(ctx, donorSite, recipientSite)
		if err == nil && !withdrawn {
			// The reclone that supersedes an unresolvable emergency
			// promotion attempt takes its donor read-only while no site is
			// writable, and only while that exit still holds; every other
			// clone needs a writable donor.
			var readOnlyDonor func() bool
			if exitSite != "" {
				readOnlyDonor = func() bool {
					return tm.recloneExitStill(recipient) && tm.readOnlyDonorObjection(recipient, donor) == ""
				}
			}
			// From here the clone lowers the recipient's super_read_only:
			// no attempt naming the recipient is resolved (and fenced)
			// until the bootstrap is over, and one being resolved now is
			// finished first.
			release := tm.ownCloneRecipient(recipient)
			err = tm.runBootstrapWith(ctx, donorSite.mysql, recipientSite.mysql, donorSite.host, recipient, allowSkipClone, readOnlyDonor)
			release()
		}
		if gate := tm.getKeyringGate(); gate == nil {
			// No hold to release.
		} else if tm.cloneRestartUnconfirmed(ctx, recipientSite.mysql, recipient) {
			// A clone issued into the recipient may still be copying or
			// waiting for its restart (the bootstrap failed, or this
			// manager is stopping). Sealing the site now would kill the
			// copy, or make the start that installs it keep the old
			// server_uuid. The hold is released when the clone has its
			// outcome (settleCloneIdentity), also by a later manager.
			tm.logger.Info("clone restart not confirmed; keeping the recipient's keyring hold",
				"recipient", recipient, "source", source)
		} else {
			completed := err == nil && !withdrawn
			notifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			notifyErr := tm.releaseCloneHoldOf(notifyCtx, gate, nn, recipient, completed)
			cancel()
			if notifyErr != nil {
				tm.logger.Error("could not release clone keyring hold",
					"recipient", recipient, "error", notifyErr)
				tm.mu.Lock()
				tm.cloneHoldReleaseSite, tm.cloneHoldReleaseCompleted = recipient, completed
				tm.mu.Unlock()
			}
		}
		var recloneCallbackErr error
		if source == "reclone" && tm.RecloneCompleteCallback != nil && recloneOwner != recloneOwnerOwnLoss {
			outcome := RecloneOutcome{Owner: recloneOwner, Err: err}
			if callbackErr := tm.RecloneCompleteCallback(ctx, recipient, outcome); callbackErr != nil {
				tm.logger.Error("could not consume reclone annotation after bootstrap attempt",
					"recipient", recipient, "error", callbackErr)
				recloneCallbackErr = callbackErr
			}
		}
		tm.mu.Lock()
		if source == "reclone" && tm.reclonePendingSite == recipient {
			tm.setReclonePendingLocked("", "")
		}
		if source == "reclone" && err == nil && recloneCallbackErr != nil {
			tm.recloneCompletedSite = recipient
			tm.recloneCompletedOwner = recloneOwner
		}
		if withdrawn {
			// Nothing was cloned and nothing failed.
			tm.bootstrapPhase = BootstrapPhaseNone
			tm.bootstrapRecipient = ""
			tm.mu.Unlock()
			tm.emitBootstrapStatus()
			return
		}
		if err != nil {
			tm.markBootstrapFailedLocked(recipient, tm.attemptServerUUIDLocked(recipient), err)
			// The operator asks again for a site that lacks its own
			// transactions, later each time (ownLossRecloneBackoff).
			tm.noteOwnLossCloneFailedLocked(recipient)
			tm.logger.Error("bootstrap failed", "source", source, "error", err)
		} else {
			tm.bootstrapPhase = BootstrapPhaseDone
			recipientSite.sourceHost = ""
			recipientSite.sourceConvergenceState = ""
			recipientSite.sourceConvergenceReason = ""
			recipientSite.servingHealthy = false
			tm.logger.Info("bootstrap completed successfully", "source", source)
		}
		tm.mu.Unlock()
		tm.emitBootstrapStatus()
	}()
	return true
}

// runBootstrap performs the clone, waits for the MySQL restart, and
// sets up replication of recipient from donor.
func (tm *TopologyManager) runBootstrap(ctx context.Context, primary, replica mysql.Checker, primaryHost, replicaSite string, allowSkipClone bool) error {
	return tm.runBootstrapWith(ctx, primary, replica, primaryHost, replicaSite, allowSkipClone, nil)
}

// runBootstrapWith is runBootstrap with readOnlyDonor, the authorization
// of a read-only donor that BootstrapReplica asks for
// (BootstrapOpts.ReadOnlyDonorAuthorized; nil: the donor must be
// writable).
func (tm *TopologyManager) runBootstrapWith(ctx context.Context, primary, replica mysql.Checker, primaryHost, replicaSite string, allowSkipClone bool,
	readOnlyDonor func() bool) error {
	// A clone an earlier attempt issued into this recipient and never saw
	// the end of (the manager stopped, or its wait ran out) gets its
	// server_uuid check now, before this attempt skips the clone or
	// issues another.
	tm.settleCloneIdentity(ctx, replica, replicaSite)
	// Nothing has been done to the recipient yet: its identity is the one
	// the poll last read.
	tm.mu.Lock()
	tm.bootstrapAttemptSite = replicaSite
	tm.bootstrapAttemptServerUUID = tm.cachedServerUUIDLocked(replicaSite)
	tm.mu.Unlock()

	// Check if the clone already completed (e.g. prior bootstrap succeeded at
	// CLONE but failed at SetupReplication). If the primary's GTID set contains
	// the replica's, the data is already in sync and we can skip directly to
	// replication setup.
	if allowSkipClone && tm.canSkipClone(ctx, primary, replica, replicaSite) {
		tm.logger.Info("replica already has primary data (prior clone detected), skipping clone phase")
		// The prior clone may have installed since the poll last read the
		// recipient's server_uuid: a failure from here records the one
		// read now, or none.
		installed, readErr := readServerUUID(ctx, replica)
		if readErr != nil {
			installed = ""
		}
		tm.mu.Lock()
		tm.bootstrapAttemptServerUUID = installed
		tm.bootstrapPhase = BootstrapPhaseSetupRepl
		tm.mu.Unlock()
		tm.emitBootstrapStatus()
		return tm.setupReplicationForBootstrap(ctx, replica, primaryHost)
	}

	// The clone_status row from before this attempt, so the outcome check
	// below cannot mistake an earlier clone's result for this one's.
	prevClone, prevErr := replica.CloneStatus(ctx)
	if prevErr != nil {
		tm.logger.Warn("could not read clone status before clone", "error", prevErr)
	}

	// The recipient's identity before the clone: the launcher gives it a
	// new server_uuid on the restart, and the check after the clone
	// compares against this one.
	uuidBefore := tm.cloneServerUUIDBefore(ctx, replica, replicaSite)
	// The identity the site gives up is one it issued transactions under:
	// it is remembered here and stored with the clone identity record
	// below, by the same write (groupCloneIdentityStore.Record).
	tm.knownSiteServerUUIDs(replicaSite, uuidBefore)
	// Durably, before the clone is issued: a clone can finish after this
	// manager is gone, and the check must still be made; and a volume
	// that later comes back from before this clone must be recognised by
	// the server_uuid recorded now.
	tm.mu.Lock()
	tm.bootstrapAttemptServerUUID = uuidBefore
	tm.mu.Unlock()
	if err := tm.recordCloneIdentity(ctx, replicaSite, uuidBefore, prevClone, prevErr); err != nil {
		return fmt.Errorf("clone not started: %w", err)
	}

	// From here the clone may install, and with it a new server_uuid,
	// whatever this attempt sees of it: the identity is unknown until the
	// attempt reads the installed one.
	tm.mu.Lock()
	tm.bootstrapAttemptServerUUID = ""
	tm.mu.Unlock()

	// Phase 1: Clone from primary.
	err := tm.bootstrap.BootstrapReplica(ctx, BootstrapOpts{
		Primary:      primary,
		Replica:      replica,
		PrimaryHost:  primaryHost,
		ReplicaSite:  replicaSite,
		ReplUser:     tm.bootstrapCfg.ReplUser,
		ReplPassword: tm.bootstrapCfg.ReplPassword,
		UseSSL:       tm.bootstrapCfg.UseSSL,
		CloneTimeout: tm.cloneTimeout(),

		ReadOnlyDonorAuthorized: readOnlyDonor,
	})
	if err != nil && !isCloneConnectionDrop(err) {
		return fmt.Errorf("clone: %w", err)
	}
	if err != nil {
		tm.logger.Info("clone returned expected connection drop, waiting for restart", "error", err)
	}

	// Phase 2: Wait for MySQL to come back online after the post-clone restart.
	tm.mu.Lock()
	tm.bootstrapPhase = BootstrapPhaseRestarting
	tm.mu.Unlock()
	tm.emitBootstrapStatus()

	waitErr := util.RetryWithBackoff(ctx, tm.logger, 10, 2*time.Second, func() error {
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, checkErr := replica.CheckReadOnly(probeCtx)
		return checkErr
	})
	if waitErr != nil {
		return fmt.Errorf("wait for replica restart: %w", waitErr)
	}

	if verifyErr := tm.verifyCloneOutcome(ctx, primary, replica, prevClone); verifyErr != nil {
		fenceErr := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			return replica.SetSuperReadOnly(probeCtx, true)
		})
		if fenceErr != nil {
			tm.logger.Warn("failed to re-fence clone recipient after failed clone", "error", fenceErr)
		}
		return fmt.Errorf("clone: %w", verifyErr)
	}
	installed := tm.cloneCompletedInProcess(ctx, replica, replicaSite, uuidBefore)
	tm.mu.Lock()
	tm.bootstrapAttemptServerUUID = installed
	tm.mu.Unlock()
	// The recipient is a copy of the donor now: whatever it lacked of its
	// own transactions it holds again.
	tm.clearOwnLossAfterClone(replicaSite)

	// Phase 3: Configure and start replication.
	tm.mu.Lock()
	tm.bootstrapPhase = BootstrapPhaseSetupRepl
	tm.mu.Unlock()
	tm.emitBootstrapStatus()

	if err := tm.bootstrap.SetupReplication(ctx, replica, ReplicationSetupOpts{
		SourceHost:   primaryHost,
		ReplUser:     tm.bootstrapCfg.ReplUser,
		ReplPassword: tm.bootstrapCfg.ReplPassword,
		UseSSL:       tm.bootstrapCfg.UseSSL,
	}); err != nil {
		return fmt.Errorf("setup replication: %w", err)
	}

	return nil
}

// cloneOutcomePollInterval is how often verifyCloneOutcome re-reads the
// recipient's clone_status while waiting for a terminal state.
const cloneOutcomePollInterval = 2 * time.Second

// verifyCloneOutcome confirms that the CLONE INSTANCE just issued against
// recipient completed. A dropped client connection is ambiguous: it is how a
// successful clone ends (the recipient restarts) and also how a killed or
// aborted clone ends, after MySQL has already dropped all user data.
// performance_schema.clone_status survives the restart and records the
// outcome, so wait for a row newer than prev in a terminal state. As an
// independent check, a recipient left with an empty GTID set while the donor
// has history was wiped, not cloned.
func (tm *TopologyManager) verifyCloneOutcome(ctx context.Context, donor, recipient mysql.Checker, prev *mysql.CloneStatus) error {
	deadline := time.Now().Add(tm.cloneTimeout())
	for {
		var st *mysql.CloneStatus
		readErr := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			var err error
			st, err = recipient.CloneStatus(probeCtx)
			return err
		})
		switch {
		case readErr != nil:
			// The recipient may still be restarting.
		case st == nil:
			tm.logger.Warn("clone status unavailable on recipient; verifying by GTID only")
		case prev != nil && st.BeginTime == prev.BeginTime:
			// Still the previous clone's row: this attempt has not been recorded yet.
		case st.State == mysql.CloneStateFailed:
			return fmt.Errorf("clone failed on recipient (error %d: %s)", st.ErrorNo, st.ErrorMessage)
		case st.State == mysql.CloneStateCompleted:
		default:
			readErr = fmt.Errorf("clone state %q", st.State)
		}
		if readErr == nil && (st == nil || st.State == mysql.CloneStateCompleted) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("clone outcome not confirmed before timeout (last: %v)", readErr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(cloneOutcomePollInterval):
		}
	}

	var donorRaw, recipientRaw string
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		if donorRaw, err = donor.GetGtidExecuted(probeCtx); err != nil {
			return err
		}
		recipientRaw, err = recipient.GetGtidExecuted(probeCtx)
		return err
	}); err != nil {
		return fmt.Errorf("read GTID sets after clone: %w", err)
	}
	donorGtid, err := mysql.ParseGTIDSet(donorRaw)
	if err != nil {
		return fmt.Errorf("parse donor GTID after clone: %w", err)
	}
	recipientGtid, err := mysql.ParseGTIDSet(recipientRaw)
	if err != nil {
		return fmt.Errorf("parse recipient GTID after clone: %w", err)
	}
	if !donorGtid.IsEmpty() && recipientGtid.IsEmpty() {
		return fmt.Errorf("recipient has no data after clone (empty gtid_executed; donor has %s)", donorGtid.String())
	}
	return nil
}

// canSkipClone returns true when the donor/primary GTID set contains the
// recipient/replica GTID set, meaning the recipient is equal to or behind the
// donor and cannot contain extra divergent transactions. Recipient supersets,
// disjoint sets, empty sets, and malformed sets force a destructive clone.
func (tm *TopologyManager) canSkipClone(ctx context.Context, primary, replica mysql.Checker, replicaSite string) bool {
	pRaw, err := primary.GetGtidExecuted(ctx)
	if err != nil {
		return false
	}
	rSnap, identityKnown, err := readSiteGTIDSnapshot(ctx, replica)
	if err != nil {
		return false
	}
	pGtid, err := mysql.ParseGTIDSet(pRaw)
	if err != nil || pGtid.IsEmpty() {
		return false
	}
	rGtid, err := mysql.ParseGTIDSet(rSnap.GtidExecuted)
	if err != nil || rGtid.IsEmpty() {
		return false
	}
	if !pGtid.Contains(rGtid) {
		return false
	}
	// A recipient that lacks transactions it issued itself is a subset
	// too, and replication would never fill that hole: clone.
	if identityKnown {
		uuids := tm.noteSiteServerUUID(ctx, replicaSite, rSnap.ServerUUID)
		if lost := ownLostTransactions(pGtid, rGtid, uuids); !lost.IsEmpty() {
			tm.logger.Warn("clone not skipped: the recipient lacks transactions it issued itself",
				"site", replicaSite, "lostTransactions", lost.TransactionCount(), "lostGtid", truncateGtidSet(lost.String()))
			return false
		}
	}
	return true
}

// setupReplicationForBootstrap runs only the replication setup phase of bootstrap.
func (tm *TopologyManager) setupReplicationForBootstrap(ctx context.Context, replica mysql.Checker, primaryHost string) error {
	if err := tm.bootstrap.SetupReplication(ctx, replica, ReplicationSetupOpts{
		SourceHost:   primaryHost,
		ReplUser:     tm.bootstrapCfg.ReplUser,
		ReplPassword: tm.bootstrapCfg.ReplPassword,
		UseSSL:       tm.bootstrapCfg.UseSSL,
	}); err != nil {
		return fmt.Errorf("setup replication: %w", err)
	}
	return nil
}

// promotionDataRegression returns why promoting a candidate with GTID set
// candidate would discard committed history, or "" when it would not. An
// empty set in a group known to hold data means the datadir was wiped (a
// failed CLONE drops all user data before copying); a set that does not
// contain the GTID recorded at the last promotion means the candidate never
// caught up with history the group has already acknowledged. Either way the
// candidate must be recloned, not promoted: promoting it silently replaces
// the data set.
func promotionDataRegression(candidate mysql.GTIDSet, lastPromotionRaw string, groupHasData bool) string {
	if candidate.IsEmpty() {
		if groupHasData || strings.TrimSpace(lastPromotionRaw) != "" {
			return "empty gtid_executed in a group that holds data"
		}
		return ""
	}
	if lastPromotionRaw == "" {
		return ""
	}
	last, err := mysql.ParseGTIDSet(lastPromotionRaw)
	if err != nil || last.IsEmpty() {
		return ""
	}
	if !candidate.Contains(last) {
		return "gtid_executed does not contain the last promotion GTID"
	}
	return ""
}

// isCloneConnectionDrop reports whether an error from CLONE INSTANCE looks
// like the expected connection drop caused by the post-clone MySQL restart.
// A clone that never started (mysql.ErrCloneNotStarted: its session broke
// before CLONE INSTANCE was sent) is not one, whatever its message says.
func isCloneConnectionDrop(err error) bool {
	if err == nil || errors.Is(err, mysql.ErrCloneNotStarted) {
		return false
	}
	msg := err.Error()
	for _, needle := range []string{
		"invalid connection",
		"connection reset",
		"broken pipe",
		"EOF",
		"bad connection",
		"Lost connection",
		// Error 3707: mysqld is not managed by a supervisor process (e.g. Docker
		// without mysqld_safe). The clone data transfer succeeded but the
		// automatic restart failed — Kubernetes will restart the container.
		"Restart server failed",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

// checkRecovery detects an old primary that has come back after a
// failover and either auto-rejoins it (no divergence) or blocks with
// metadata (divergence detected). For N sites we scan every read-only
// non-active site and pick the first one that needs recovery; multiple
// divergent sites are reported sequentially across poll cycles.
// Returns true if recovery state changed this cycle.
func (tm *TopologyManager) checkRecovery(ctx context.Context, siteRepl []*mysql.ReplicaStatus) bool {
	return tm.checkRecoveryWithConvergence(ctx, siteRepl, nil)
}

func (tm *TopologyManager) checkRecoveryWithConvergence(ctx context.Context, siteRepl []*mysql.ReplicaStatus, convergenceHandled map[string]struct{}) bool {
	if tm.isBootstrapping() {
		return false
	}
	if tm.isTopologyFrozen() {
		return false
	}
	if tm.clearHealthyRecoverySites(ctx, siteRepl) {
		return true
	}
	if tm.bootstrapCfg.ReplUser == "" {
		return false
	}
	// Deliberately NOT gated on lastFailoverTarget: a primary can change
	// hands without a recorded failover — e.g. the old primary's pod crashed
	// and came back fenced while a replica respawned writable and was adopted
	// as the de-facto primary, or the failover record was lost to a status-
	// write outage plus operator restart. The orphaned ex-primary (read-only,
	// no replication metadata) still needs recovery. Safety comes from the
	// gates below, not from history: a unique directly-confirmed writable
	// primary must exist, empty sites are left to bootstrap/auto-clone, and
	// the GTID comparison in initiateRecovery blocks on any divergence.

	// Recovery fences, kills sessions and rewrites replication. Stand down
	// while a handoff owns the sites or a promotion is not yet observed;
	// each attempt below re-checks under the admission barrier.
	if tm.followerMutationSuppressed() {
		tm.pauseRecoveryDrains()
		tm.noteRecoveryDeferred(true)
		return false
	}
	tm.noteRecoveryDeferred(false)

	// Recovery is destructive to replication metadata, so it uses the same
	// unique, directly confirmed, promotable authority gate as convergence and
	// clone/reclone paths.
	active, err := tm.polledActivePrimary(ctx)
	if err != nil {
		return false
	}
	activeIdx := -1
	for i := range tm.sites {
		if &tm.sites[i] == active {
			activeIdx = i
			break
		}
	}
	if activeIdx < 0 {
		return false
	}

	// Scan non-active sites for one that looks like an old primary. A site
	// skipped as fresh may still have ended its recovery state.
	anyChanged := false
	for i := range tm.sites {
		if i == activeIdx {
			continue
		}
		other := &tm.sites[i]
		if _, handled := convergenceHandled[other.name]; handled {
			continue
		}
		if other.state != state.StateReadOnly {
			continue
		}
		if tm.restorePeerHeldSite(other.name) {
			// Awaiting its post-restore reclone, replication held stopped:
			// recovery would point it at the primary and start it.
			continue
		}
		var repl *mysql.ReplicaStatus
		if i < len(siteRepl) {
			repl = siteRepl[i]
		}
		if repl != nil && replicaStatusHealthy(repl) {
			continue
		}
		// Rate-limit per site: a blocked divergence report is re-verified on
		// the recovery retry cadence rather than frozen forever — the site
		// can diverge *further* after the report was recorded (e.g. it
		// respawned writable, took a few writes, and was re-fenced), and a
		// stale status.divergentGtid under-reports what a human must extract
		// before discarding the site. The re-check also auto-recovers if the
		// divergence has since been resolved externally (the new primary now
		// contains the old one's set). RecoveryInProgress uses the same
		// stabilization window before retrying the idempotent sequence.
		// Copy the field, not the pointer: stampRecoveryBackoff mutates
		// retryAfter in place under tm.mu, so a *siteRecovery that escapes the
		// critical section is no longer mu-protected.
		tm.mu.RLock()
		var retryAfter time.Time
		if rec := tm.recovery[other.name]; rec != nil {
			retryAfter = rec.retryAfter
		}
		tm.mu.RUnlock()
		if !retryAfter.IsZero() && tm.clock.Now().Before(retryAfter) {
			continue
		}
		// Read-only with no active replication while another site is the
		// confirmed primary: start (or re-verify) recovery. One recovery
		// mutation per poll cycle; additional sites are picked up on
		// subsequent polls. A site that is merely SKIPPED (empty datadir,
		// failed pre-probe) must NOT consume the cycle — `continue`, so a
		// persistently-skipped site cannot starve a divergent site behind
		// it in scan order out of ever being reported.
		release, admitted := tm.beginFollowerMutation()
		if !admitted {
			tm.pauseRecoveryDrains()
			tm.noteRecoveryDeferred(true)
			return anyChanged
		}
		tm.mu.RLock()
		decidedEpoch := tm.authorityEpoch
		tm.mu.RUnlock()
		attemptCtx, cancel := context.WithTimeout(ctx, recoveryAttemptTimeout)
		changed, acted, rewrite := tm.initiateRecovery(attemptCtx, i, activeIdx, siteRepl)
		cancel()
		release()
		if rewrite {
			// Persist RecoveryInProgress before the rewrite starts, so an
			// operator restart inside STOP/RESET/CHANGE/START finds it. The
			// write runs outside the admitted section: a slow API server
			// must not hold a handoff at the barrier.
			if tm.StatusCallback != nil {
				tm.StatusCallback(tm.buildSnapshot(siteRepl))
			}
			tm.rewriteOldPrimary(ctx, i, activeIdx, decidedEpoch)
		}
		anyChanged = anyChanged || changed
		if acted {
			return anyChanged
		}
	}
	return anyChanged
}

// checkPrimaryReassert detects and heals the "promoted primary got
// fenced back to read-only and nothing is writable" wedge.
//
// After a successful promotion the new primary's own sidecar can
// re-fence it: the sidecar's fencing lease may still be stale when the
// promotion lands — e.g. the operator restarted after a full-site
// outage and promoted before its auxiliary Service endpoint became
// Ready, so the sidecar's operator probes kept failing while the
// operator was already driving MySQL. The group then settles with
// every site reachable and read-only. EvalCrossSite deliberately
// refuses to elect a primary from that state (all-read-only without
// history is a startup condition that needs human input) and
// checkRecovery requires a writable active site, so nothing restores
// the target and the group stays wedged until a human runs SET GLOBAL
// read_only=OFF.
//
// The topology manager, however, has the history the pure state matrix
// refuses to assume: lastFailoverTarget names the site this operator
// (or a predecessor, via status rehydration) made authoritative. A group
// that has never failed over uses the last site seen as its unique active
// primary instead (see lastActiveSite): mysqld boots read_only=ON, so that
// primary comes back read-only from any restart, and a fresh-deploy seed's
// sidecar can fence it before the operator reports it active. A site the
// operator only observed is lifted from that boot read_only, never from a
// fence (super_read_only). When
// that site is reachable, read-only, and promotable, every other site
// is also reachable and read-only, and the target is GTID-complete (it
// contains every peer's GTID_EXECUTED and the recorded promotion GTID
// set), restoring its writability cannot lose transactions or create a
// second primary. Any unreachable site instead leaves the decision to
// the normal unreachable+read-only promotion path in EvalCrossSite.
//
// While an initFromBackup restore has not succeeded, the restore seed
// (initRestoreSeed, rehydrated from the persisted status after an operator
// restart) is the authority when no failover is recorded, and is lifted
// from any fence: a seed whose mysqld or sidecar restarted mid-load comes
// back fenced, already holds loaded schemas (so the fresh-deploy seeding
// no longer applies), and the restore cannot proceed without it. Its peers
// were never cloned, so the GTID-completeness check accepts a peer whose
// only transactions are its own first-boot setup, provided it has no user
// schemas and no replication history.
//
// Called once per poll cycle. Returns true when a re-assert was
// attempted (successful or not) so Poll surfaces the attempt through
// the status callback; attempts are rate-limited by failoverCooldown.
func (tm *TopologyManager) checkPrimaryReassert(ctx context.Context) bool {
	// A clone into a non-promotable reader must not hold this wedge-healing
	// path shut: re-asserting the promoted primary's writability is exactly
	// what rescues a group stuck with no writable site, and a reader clone
	// says nothing about where the primary belongs. See
	// bootstrapBlocksCrossSite.
	if tm.bootstrapBlocksCrossSite() || tm.isUpdating() || tm.isTopologyFrozen() || tm.plannedClaimHeld() {
		return false
	}

	tm.mu.RLock()
	if tm.awaitingPrimaryObservation {
		tm.mu.RUnlock()
		return false
	}
	tm.fence.mu.Lock()
	target, authority, named, restoreSeed := tm.reassertAuthorityLocked()
	var replaced *grantSender
	if authority == "lastPrimary" && tm.lastFailoverTarget != "" {
		replaced = tm.fence.unrecorded[tm.lastFailoverTarget].sender
	}
	tm.fence.mu.Unlock()
	restoring := tm.autoBootstrapSuppressed
	promotedSite := tm.promotedSite
	lastReassert := tm.lastReassert
	promotionGtidStr := tm.promotionGtidExecuted
	watermarkUnavailable := tm.promotionWatermarkUnavailable
	tm.mu.RUnlock()

	// Without the last promotion's watermark we cannot prove that the
	// target still has the transactions needed to reopen it for writes.
	if watermarkUnavailable != "" {
		return false
	}
	// demotionPending takes tm.mu.RLock itself. A queued writer would
	// block a second read lock while waiting for the first to be released.
	if !named && target != "" && tm.demotionPending() == target {
		// The operator itself demoted this observed primary, so its
		// sidecar set super_read_only=ON. Allow re-assert (subject to
		// full GTID-completeness checks below) if SQL healed before
		// any candidate was promoted, avoiding an indefinite NO PRIMARY wedge.
		named = true
	}
	if target == "" {
		return false
	}
	// While an emergency promotion attempt is unresolved its candidate may
	// hold writes the target lacks: no other site is lifted until the
	// attempt resolves, and the candidate itself is never lifted while it
	// is unresolved (emergency_attempt.go, attemptBlocksLift).
	if candidate := tm.attemptBlocksLift(target); candidate != "" {
		tm.logger.Debug("primary re-assert refused: an emergency promotion attempt is unresolved",
			"site", target, "candidate", candidate)
		return false
	}
	// A pending promotion is still being confirmed by
	// reconcilePendingPromotionLocked; let that pipeline finish (or
	// expire) before second-guessing the topology.
	if promotedSite != "" {
		return false
	}
	undoRetry, retryDeferred := false, false
	if !lastReassert.IsZero() && tm.clock.Since(lastReassert) < tm.failoverCooldown {
		// A lift this re-assert confirmed writable that was undone since
		// (the target's sidecar fenced it again: no site is writable now)
		// is no failed attempt: it is retried after the retry backoff, a
		// bounded number of times per cooldown, rather than leaving the
		// group without a primary for the whole cooldown.
		tm.mu.RLock()
		// A lift deferred after it had cleared super_read_only
		// (deferReassertLift) is retried the same way: nothing was lifted.
		undone := (tm.reassertConfirmed == target || tm.reassertDeferred == target) && tm.reassertUndoRetries < maxReassertUndoRetries
		retryDeferred = tm.reassertConfirmed != target
		tm.mu.RUnlock()
		if !undone || tm.clock.Since(lastReassert) < failoverRetryBackoff {
			return false
		}
		undoRetry = true
	}

	// The cloning reader can be unreachable during the CLONE INSTANCE
	// restart and its GTIDs are being overwritten. Skip its pinned reads,
	// GTID comparison and pending clear waits. Both grant checks still
	// count any evidence that the reader is writable.
	skipCloningReader := tm.cloningReaderSite()

	var targetSite *siteTracker
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name == target {
			targetSite = s
			continue
		}
		if s.name == skipCloningReader {
			continue
		}
		// A writable site means there is no wedge (split-brain repair
		// belongs to applyCrossSiteAction); an unreachable or unknown
		// site hands the decision to the normal promotion path.
		if s.state != state.StateReadOnly {
			return false
		}
	}
	if targetSite == nil || targetSite.state != state.StateReadOnly || !targetSite.isPromotable() {
		return false
	}
	tm.mu.RLock()
	targetBlocked := tm.keyringRotationBlockedLocked(target)
	targetPending := tm.restoreReclonePendingLocked(target)
	// A report of lost own transactions on the target is settled by the
	// comparison below, whatever its kind: this function reads every peer
	// (it refuses unless each answers read-only), which is the one rule
	// that ends a report (ownLossRecord). The target is refused, under a
	// witness's report, when a peer holds transactions it issued and
	// lacks, and the report ends when none does. Left standing it would
	// keep a target that is complete again read-only for good: with no
	// writable site, recovery and the audit compare nothing.
	targetLost := tm.ownLoss[target] != nil
	tm.mu.RUnlock()
	if targetBlocked {
		tm.logger.Warn("primary re-assert refused: target is mid-keyring-rotation",
			"site", target, "unsealReason", "Rotation")
		tm.incrementKeyringPromotionBlocked([]string{target}, "refused")
		return false
	}
	if targetPending {
		tm.logger.Warn("promotion refused: candidate is pending a post-restore reclone",
			"sites", []string{target})
		tm.recordRestoreReclonePromotionRefused([]string{target})
		return false
	}

	// Stop any further naming of a peer before sampling the deadlines.
	// A deferred attempt consumes neither a pinned session nor a retry.
	barrier := tm.beginReassertBarrier(target, replaced)
	if barrier == nil {
		return false
	}
	defer tm.endReassertBarrier(barrier)
	notePending := func(b ReleaseBlockers) {
		for _, site := range b.PendingClears {
			until := tm.peerClearsSettledAt(site)
			tm.logReassertClearDeferred(target, site, until, b.PendingProofs...)
			tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, until)
		}
	}
	if b := tm.checkReassertRelease(barrier, skipCloningReader); len(b.PendingClears) != 0 {
		notePending(b)
		return false
	}
	tm.clearReassertDeferrals(target)

	// Planned failover (F2): a source a planned run left fenced is lifted
	// only while it is the server that run's fence intent names. An observed
	// site is re-asserted from a fence too (R3, #391), so a source that is
	// another server is refused, not demoted to an observed site.
	// The refusal waits until the comparisons below have run: what they
	// find (a peer holding transactions the target issued) is reported
	// either way.
	f2Refused := (authority == "lastActiveSite" || authority == "lastPrimary") && !tm.plannedNamedSourceIsFenceServer(ctx, targetSite)
	if f2Refused {
		named = false
	}
	// A restore seed is the source the empty peers will be cloned from,
	// never a replica: one with replication configured is not the seed
	// this authority describes.
	if restoreSeed && !tm.neverReplicated(ctx, targetSite) {
		tm.logger.Warn("primary re-assert refused: the initFromBackup restore seed has replication configured",
			"site", target)
		return false
	}

	// One pinned session carries every read of the target that the lift
	// rests on, and the lift itself: the server identified here, whose set
	// the comparisons below decide on, is the server made writable.
	var tsess mysql.Session
	if err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		tsess, err = targetSite.mysql.PinSession(probeCtx)
		return err
	}); err != nil {
		tm.logger.Warn("primary re-assert: failed to read target GTID_EXECUTED", "site", target, "error", err)
		return false
	}
	defer func() { _ = tsess.Close() }()
	idStart := tm.clock.Now()
	targetID, err := probeSessionIdentity(ctx, tsess)
	if err != nil {
		tm.logger.Warn("primary re-assert: failed to read target GTID_EXECUTED", "site", target, "error", err)
		return false
	}
	targetPod := ""
	if targetID.identified {
		targetPod = tm.observeSQL(target, targetID.probe, idStart, tm.clock.Now())
	}
	if targetID.probe.Writable() {
		// Writable already: not the wedge this path heals.
		return false
	}
	gtidCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	targetSnap, targetIdentityKnown, err := readSessionGTIDSnapshot(gtidCtx, tsess)
	cancel()
	if err != nil {
		tm.logger.Warn("primary re-assert: failed to read target GTID_EXECUTED", "site", target, "error", err)
		return false
	}
	targetGtidStr := targetSnap.GtidExecuted
	targetGtid, err := mysql.ParseGTIDSet(targetGtidStr)
	if err != nil {
		tm.logger.Warn("primary re-assert: failed to parse target GTID_EXECUTED", "site", target, "error", err)
		return false
	}
	if targetLost && !targetIdentityKnown {
		// The comparison that would settle the report cannot be made
		// without the target's server_uuid: the report stands.
		tm.refuseOwnLossPromotion([]string{target})
		return false
	}
	// A source a planned run named is lifted from its fence only as the
	// server that fence was meant for, on this read too: the one that read
	// the server_uuid with the set the comparisons below decide on.
	planNamed := named && authority == "lastActiveSite"
	if planNamed && !tm.reassertNamedSourceCheck(target, targetSnap.ServerUUID, targetIdentityKnown, targetGtid, false) {
		return false
	}
	if promotionGtidStr != "" {
		promotionGtid, perr := mysql.ParseGTIDSet(promotionGtidStr)
		if perr != nil {
			// The operator wrote this value from MySQL itself, so a parse
			// failure means corruption or manual status tampering. The
			// safety argument depends on the recorded invariant being
			// trustworthy — refuse rather than silently skip the gate.
			tm.logger.Warn("primary re-assert refused: recorded promotion GTID set failed to parse — status corrupted or manually edited?",
				"site", target, "promotionGtid", promotionGtidStr, "error", perr)
			return false
		}
		if !targetGtid.Contains(promotionGtid) {
			tm.logger.Warn("primary re-assert refused: target no longer contains the recorded promotion GTID set (wiped or restored since promotion?)",
				"site", target, "promotionGtid", promotionGtidStr, "targetGtid", targetGtidStr)
			return false
		}
	}
	var peers []reassertPeer
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name == target || s.name == skipCloningReader {
			continue
		}
		// The tracker state above is debounced: a peer that turned writable
		// still reads ReadOnly until RecoveryThreshold polls observe it.
		// Re-asserting the target then would make a second writable site,
		// so check the peer's live state too.
		// Each peer is read on a pinned session: its read-only answer, its
		// set and whether it is fresh describe one server, and every other pod of the peer the
		// operator heard must not answer writable either.
		peer, rerr, gerr := tm.readReassertPeer(ctx, s)
		if peer.session != nil {
			defer func() { _ = peer.session.Close() }()
		}
		if rerr != nil {
			tm.logger.Debug("primary re-assert deferred: peer is not confirmed read-only",
				"site", s.name, "error", rerr)
			return false
		}
		if gerr != nil {
			tm.logger.Warn("primary re-assert: failed to read peer GTID_EXECUTED", "site", s.name, "error", gerr)
			return false
		}
		peerGtidStr := peer.gtid
		peerGtid, gerr := mysql.ParseGTIDSet(peerGtidStr)
		if gerr != nil {
			tm.logger.Warn("primary re-assert: failed to parse peer GTID_EXECUTED", "site", s.name, "error", gerr)
			return false
		}
		peerFullGtid := peerGtid
		// What the peer holds under a server_uuid of the target that no
		// clone has superseded (liveServerUUIDs) and the target lacks, the
		// target lost: it came back without part of its own history (an
		// older volume), and under the server_uuid it runs under now it
		// would issue those GTIDs a second time. It is reported and kept out of
		// promotion and replication until it is recloned from whichever
		// site becomes the primary. This is asked of the peer's whole set,
		// before its recorded divergence is set aside below: a divergence
		// that consists of the target's own transactions is the target's
		// lost tail, and the peer's block would clear by itself once the
		// target had issued those numbers again. A peer that awaits its
		// post-restore reclone is no evidence (ownLossWitnessExcludedLocked).
		tm.mu.RLock()
		witness := !tm.ownLossWitnessExcludedLocked(s.name)
		var recorded string
		if rec := tm.recovery[s.name]; rec != nil && rec.state == v1beta1.RecoveryStateBlocked {
			recorded = rec.divergentGtid
		}
		tm.mu.RUnlock()
		if targetIdentityKnown && witness {
			if lost := ownLostOnWitness(peerGtid, targetGtid, tm.liveSiteServerUUIDs(target, targetSnap.ServerUUID)); !lost.IsEmpty() {
				uuids := tm.noteSiteServerUUID(ctx, target, targetSnap.ServerUUID)
				tm.mu.Lock()
				changed, lossLog := tm.settleOwnLossLocked(target, lost, s.name, divergenceDetectedByRecovery, uuids, true)
				tm.mu.Unlock()
				if lossLog != nil {
					lossLog()
				}
				tm.logger.Warn("primary re-assert refused: a peer holds transactions the target issued itself and lacks",
					"site", target, "peer", s.name, "lostTransactions", lost.TransactionCount(), "lostGtid", truncateGtidSet(lost.String()))
				tm.refuseOwnLossPromotion([]string{target})
				if changed {
					tm.RequestStatusRefresh()
				}
				return false
			}
		}
		// A peer's recorded divergence is already reported and stays on the
		// peer, which keeps its block and is re-audited against the
		// re-asserted primary. Holding it against the target would wedge a
		// group whose emergency failover deliberately chose a clean
		// candidate over that peer. Anything beyond the recorded set still
		// refuses.
		if recorded != "" {
			if set, perr := mysql.ParseGTIDSet(recorded); perr == nil {
				peerGtid = peerGtid.Subtract(set)
			}
		}
		if !targetGtid.Contains(peerGtid) {
			// While an initFromBackup restore has not succeeded nothing is
			// cloned, so a peer of the restore seed is the fresh server it
			// booted as: its only transactions are its own first-boot
			// setup (users, under its own server_uuid), which the clone
			// that follows the restore overwrites anyway. Such a peer
			// holds nothing the seed must contain. Anything more (user
			// schemas, replication history) still needs a human.
			//
			// The same is true of a peer no clone has reached yet beside any
			// other target, by the rule auto-clone overwrites it by
			// (detectEmptySite): no channel, no user schemas and no
			// transaction under a server_uuid the target knows. Without a
			// writable donor it is never cloned, so holding its setup
			// against the target would keep the group read-only for good.
			// A restore whose seed is not recorded is left alone: nothing
			// says the target is the server the restore loads.
			if (restoreSeed || !restoring && !peerFullGtid.HasCommonUUIDs(targetGtid)) && peer.fresh {
				peer.exempt = peerFullGtid
				peers = append(peers, peer)
				tm.logger.Info("primary re-assert: the peer is fresh; its own setup transactions are not held against the target",
					"site", target, "peer", s.name)
				continue
			}
			tm.logger.Warn("primary re-assert refused: peer has transactions the target lacks — divergence needs human review",
				"site", s.name, "peerGtid", peerGtidStr, "targetGtid", targetGtidStr)
			return false
		}
		peer.exempt = peerFullGtid.Subtract(peerGtid)
		peers = append(peers, peer)
	}
	// Every peer answered and none holds transactions the target issued
	// and lacks, nor anything else the target lacks: a report on it ends.
	if targetLost && tm.clearOwnLossNoHolder(target) {
		tm.RequestStatusRefresh()
	}
	if f2Refused {
		return false
	}
	// The pod condition (plans/final.md §4.5): the pod the lift makes
	// writable must be the site's only possible writer. A session that
	// cannot identify its server (a test fake, the simulation) has no pod
	// to check.
	podCheck := ""
	if targetID.identified {
		tm.mu.RLock()
		lastSite, lastPod := tm.lastPrimarySite, tm.lastPrimaryPod
		tm.mu.RUnlock()
		tm.fence.mu.Lock()
		v := tm.reassertPodCheckLocked(target, targetPod, lastSite, lastPod, tm.clock.Now())
		tm.fence.mu.Unlock()
		if !v.ok {
			tm.logReassertDeferred(target, targetPod, v)
			return false
		}
		podCheck = v.podCheck
	}
	if planNamed {
		// What the source no longer holds of the set it was fenced with,
		// no site holds: reported as lost (reassertNamedSourceCheck).
		tm.reassertNamedSourceCheck(target, targetSnap.ServerUUID, targetIdentityKnown, targetGtid, true)
	}

	// Admission is taken before the cooldown is stamped: a refused topology
	// change touches no MySQL state, so charging it against the cooldown would
	// block the next poll for failoverCooldown without an attempt having run.
	// It re-checks the rotation block in the same critical section as the
	// claim (see beginAutoPromotionOf).
	if tm.beforePromotionClaim != nil {
		tm.beforePromotionClaim(target)
	}
	began, rotationBlocked := tm.beginAutoPromotionOf(target)
	if rotationBlocked {
		tm.logger.Warn("primary re-assert refused: target is mid-keyring-rotation",
			"site", target, "unsealReason", "Rotation")
		tm.incrementKeyringPromotionBlocked([]string{target}, "refused")
		return false
	}
	if !began {
		return false
	}
	defer tm.finishDeploymentTopologyChange()
	if tm.simYield != nil {
		tm.simYield(YieldPromotionClaimedForSim + ":" + target)
	}
	// The pod about to be lifted is stored as the only one that may hold
	// writes, before it is (last_writer.go): a restart between the lift and
	// the next poll must not let another pod in beside it. Nothing is
	// stamped when it cannot be stored; and when a write was waited for, the
	// reads above are old, so the next poll reads again and lifts.
	if targetID.identified {
		wrote, err := tm.writerAhead(ctx, target, targetPod, podCheck)
		if err != nil {
			tm.logger.Error("primary re-assert held", "site", target, "pod", targetPod, "error", err)
			return false
		}
		if wrote {
			return false
		}
	}
	// The lift is a write grant: the peers were read above, and an
	// observation since that one of them turned writable (a sidecar's
	// report or relay, write_grant_evidence.go) defers it. Not stamped:
	// nothing was sent.
	if b := tm.checkReassertRelease(barrier, skipCloningReader); b.blocked() {
		notePending(b)
		if len(b.Writable) > 0 {
			tm.logReassertWritableDeferred(target, b.Writable, b.PendingProofs...)
		}
		return false
	}

	// Stamp the attempt before mutating MySQL so failures are also
	// rate-limited by the cooldown instead of retried at poll frequency.
	tm.mu.Lock()
	tm.lastReassert = tm.clock.Now()
	if undoRetry {
		tm.reassertUndoRetries++
	} else {
		tm.reassertUndoRetries = 0
	}
	tm.reassertConfirmed, tm.reassertDeferred = "", ""
	tm.mu.Unlock()
	switch {
	case undoRetry && retryDeferred:
		tm.logger.Info("primary re-assert: its last lift was deferred; re-asserting again before the cooldown",
			"site", target)
	case undoRetry:
		tm.logger.Info("primary re-assert: its last lift was undone; re-asserting again before the cooldown",
			"site", target)
	}

	reassertFields := []any{"site", target, "authority", authority}
	if targetID.identified {
		reassertFields = append(reassertFields, "pod", targetPod, "podCheck", podCheck)
	}
	tm.logger.Warn("re-asserting fenced promoted primary: no site is writable and the last failover target is GTID-complete; restoring writability",
		reassertFields...)
	// Its sidecar would fence it again while a demotion of it stands. With
	// the pod named ActivePod (writablePod, set below from the
	// confirmation), the site's other pods stay fenced: their safety nets
	// do not clear and they are not renewed.
	tm.withdrawDemotion(target, "the operator re-asserts it as the primary")

	if err := tsess.SetSuperReadOnly(ctx, false); err != nil {
		tm.logger.Error("primary re-assert: failed to clear super_read_only", "site", target, "error", err)
		tm.unnameReassertTarget(target)
		return true
	}
	if tm.simYield != nil {
		tm.simYield(YieldPromotionMidForSim + ":" + target)
	}
	// read_only=OFF is the grant itself (the target takes no application
	// write at read_only=ON): checked again right before it. Deferred,
	// the target goes back behind super_read_only.
	for _, peer := range peers {
		if err := tm.reproveReassertPeer(ctx, peer, targetGtid); err != nil {
			tm.logger.Info("primary re-assert deferred: a peer's fence is not proven right before the lift",
				"site", target, "peer", peer.site, "error", err)
			tm.endReassertBarrier(barrier)
			tm.deferReassertLift(ctx, tsess, target, targetID, nil)
			return true
		}
	}
	// No sidecar can clear the target before this final proof. Name it
	// in the same snapshot, immediately before sending read_only=OFF.
	b, approved := tm.finishReassertProof(barrier, targetPod, skipCloningReader)
	if !approved {
		notePending(b)
		tm.endReassertBarrier(barrier)
		tm.deferReassertLift(ctx, tsess, target, targetID, b.Writable, b.PendingProofs...)
		return true
	}
	if len(b.legacyPeers) > 0 {
		tm.recordLegacyReassertion(target, authority, b.legacyPeers)
	}
	if err := tsess.SetReadOnly(ctx, false); err != nil {
		tm.logger.Error("primary re-assert: failed to clear read_only", "site", target, "error", err)
		tm.unnameReassertTarget(target)
		return true
	}
	tm.deploymentPromotionExecuted(target)
	confirmStart := tm.clock.Now()
	confirmed, err := probeSessionIdentity(ctx, tsess)
	if err == nil && !confirmed.probe.Writable() {
		err = fmt.Errorf("site %q still read_only after the re-assert", target)
	}
	if err != nil {
		tm.logger.Error("primary re-assert: writable confirmation failed", "site", target, "error", err)
		return true
	}
	if confirmed.identified {
		tm.notePromotedPod(target, confirmed.probe, true, confirmStart, tm.clock.Now())
	}
	var proven []string
	for _, peer := range peers {
		// A labelled deadline only authorizes this lift. Reading the
		// replacement did not prove that the original grant ended.
		if slices.ContainsFunc(b.legacyPeers, func(key string) bool { return strings.HasPrefix(key, peer.site+"/") }) {
			continue
		}
		proven = append(proven, peer.site)
	}
	tm.forgetOtherUnrecordedGrants(target, proven...)
	tm.mu.Lock()
	tm.reassertConfirmed = target
	tm.mu.Unlock()
	metrics.PrimaryReassertTotal.WithLabelValues(target).Inc()
	// Name the target. A boot read-only target that is not named is
	// re-asserted only while super_read_only is off, and after a total
	// loss every pod's sidecar runs its startup safety net, which fences
	// a site /active-site does not name; it answers "" until
	// RecoveryThreshold polls read the target writable. That fence used
	// to wedge the group with no writable site (scenario 11, #236). Named,
	// the next re-assert lifts it. The first poll that reads the target
	// writable takes it as Writable (promotionAwaitingPoll), which
	// shortens the window. No pending promotion is recorded: it would
	// hold off an emergency failover if the target dies again.
	tm.mu.Lock()
	tm.authorityChanges++
	tm.nameActiveSiteLocked(target, true)
	tm.promotionAwaitingPoll = target
	tm.mu.Unlock()
	tm.wakePollAfterPromotion()

	// Best-effort DNS flip: idempotent when DNS already points at the
	// target, and heals the case where the original promotion recorded
	// its state but the flip itself failed. A failure here is not fatal —
	// MySQL is writable again, and reconcileDNS re-derives the target from
	// live topology on every poll, so DNS catches up on its own once the
	// write is permitted.
	if err := tm.applyDNS(ctx, target, targetSite.lbIP); err != nil {
		tm.logger.Error("primary re-assert: DNS flip failed after restoring writability — the poll-driven DNS reconcile will keep retrying",
			"site", target, "error", err)
	}
	return true
}

// neverReplicated reports whether site has no replication channel, as every
// site of a new group boots and as an unfinished initFromBackup restore keeps
// its seed. It fails safe (false) when the probe fails.
func (tm *TopologyManager) neverReplicated(ctx context.Context, site *siteTracker) bool {
	var rs *mysql.ReplicaStatus
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var probeErr error
		rs, probeErr = site.mysql.ShowReplicaStatus(probeCtx)
		return probeErr
	})
	return err == nil && rs == nil
}

// superReadOnlyChecker is implemented by checkers that can read
// super_read_only, which CheckReadOnly folds into read_only.
type superReadOnlyChecker interface {
	CheckSuperReadOnly(context.Context) (bool, error)
}

// clearHealthyRecoverySites clears recovery markers whose site is now
// writable or is a healthy, source-converged replica. Before a recovered
// replica is marked done, the operator performs the post-fence drain that
// closes stale sessions surviving the sidecar's best-effort eviction. This
// also covers RecoveryInProgress restored after an operator restart. A
// RecoveryBlocked marker on a read-only site is never cleared here: thread
// health is not a containment proof. On the confirmed primary it becomes a
// DivergentPromotion note.
func (tm *TopologyManager) clearHealthyRecoverySites(ctx context.Context, siteRepl []*mysql.ReplicaStatus) bool {
	cleared := false
	for i := range tm.sites {
		name := tm.sites[i].name
		tm.mu.RLock()
		rec := tm.recovery[name]
		var recState v1beta1.SiteRecoveryState
		if rec != nil {
			recState = rec.state
		}
		isRecordedTarget := name == tm.lastFailoverTarget
		tm.mu.RUnlock()
		if recState == "" {
			continue // probe-backoff marker, not a recovery state
		}
		if tm.sites[i].state == state.StateWritable {
			if recState == v1beta1.RecoveryStateBlocked {
				// A remembered target is not authority by itself. Preserve the
				// divergence report through split-brain and only clear it when
				// this site is the unique, directly confirmed writable target.
				active, err := tm.confirmedActivePrimary(ctx)
				if !isRecordedTarget || err != nil || active.name != name {
					tm.mu.Lock()
					rec.drainStartedAt = time.Time{}
					rec.drainComplete = false
					tm.mu.Unlock()
					continue
				}
				// The divergent site is the primary now: its extra
				// transactions are authoritative history. The block no
				// longer applies (there is nothing to compare it with but
				// itself), so record the fact durably instead of dropping it.
				tm.mu.Lock()
				note := DivergentPromotion{Site: name, DivergentGtid: rec.divergentGtid,
					DivergentTransactions: rec.divergentCount, ComparedTo: rec.comparedTo}
				tm.pendingDivergentPromotion = &note
				tm.mu.Unlock()
				tm.logger.Error("divergent site promoted; its extra transactions are now part of the primary's history",
					"site", name, "divergentTransactions", note.DivergentTransactions,
					"divergentGtid", truncateGtidSet(note.DivergentGtid), "comparedTo", note.ComparedTo)
			}
			tm.mu.Lock()
			delete(tm.recovery, name)
			tm.mu.Unlock()
			metrics.DivergentTransactions.WithLabelValues(name).Set(0)
			tm.logger.Info("recovery state cleared (site is writable)", "site", name)
			cleared = true
			continue
		}
		if tm.sites[i].state != state.StateReadOnly {
			continue
		}
		if recState == v1beta1.RecoveryStateBlocked {
			// Healthy threads do not prove the site holds nothing the
			// primary lacks: #202's demoted site replicated normally with
			// 221 extra transactions. Only a fresh containment proof clears
			// a block (the replica audit, or old-primary recovery's own
			// re-check for a site without a channel).
			continue
		}
		if i >= len(siteRepl) || !replicaStatusHealthy(siteRepl[i]) {
			continue
		}
		if tm.sites[i].sourceConvergenceState != sourceConvergenceConverged {
			continue
		}
		tm.mu.RLock()
		drained := rec.drainComplete
		tm.mu.RUnlock()
		if !drained {
			// A kill pass is a follower mutation: it must not run while a
			// planned failover or ordered update is using this site's
			// sessions. The drain resumes, with a fresh budget, afterwards.
			release, admitted := tm.beginFollowerMutation()
			if !admitted {
				tm.pauseRecoveryDrains()
				tm.noteRecoveryDeferred(true)
				continue
			}
			done := tm.advanceSiteAppConnectionDrain(ctx, &tm.sites[i])
			release()
			if !done {
				continue
			}
		}
		tm.mu.Lock()
		if tm.ownLoss[name] == nil {
			tm.noteOldPrimaryRecoveredLocked(name)
		}
		delete(tm.recovery, name)
		tm.mu.Unlock()
		metrics.DivergentTransactions.WithLabelValues(name).Set(0)
		tm.logger.Info("recovery state cleared (site is now replicating)", "site", name)
		cleared = true
	}
	return cleared
}

func replicaStatusHealthy(repl *mysql.ReplicaStatus) bool {
	return repl != nil && repl.IORunning && repl.SQLRunning && repl.SourceHost != ""
}

// stampRecoveryBackoff records a probe backoff for a site whose recovery
// attempt failed before reaching a decision, preserving any existing state.
// A bare marker (state "") is invisible in status and exists only to
// rate-limit re-probing.
func (tm *TopologyManager) stampRecoveryBackoff(name string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if rec := tm.recovery[name]; rec != nil {
		rec.retryAfter = tm.clock.Now().Add(recoveryRetryDelay)
		return
	}
	tm.recovery[name] = &siteRecovery{retryAfter: tm.clock.Now().Add(recoveryRetryDelay)}
}

// endRecoveryOfFreshSite drops what recovery recorded about site, which came
// back with a fresh data directory, and paces the next look at it. A
// recovery state left standing would describe data that is gone, and
// auto-clone skips a site under recovery. It is dropped only when the site
// says that it holds no user schemas: an empty GTID set alone is also what
// RESET BINARY LOGS AND GTIDS leaves on a diverged site. Returns whether the
// reported state changed.
func (tm *TopologyManager) endRecoveryOfFreshSite(ctx context.Context, site *siteTracker) bool {
	tm.mu.RLock()
	rec := tm.recovery[site.name]
	recorded := rec != nil
	reported := recorded && rec.state != ""
	tm.mu.RUnlock()
	if !recorded {
		return false
	}
	if reported {
		checker, ok := site.mysql.(userSchemaChecker)
		if !ok {
			return false
		}
		if hasSchemas, err := checker.HasUserSchemas(ctx); err != nil || hasSchemas {
			return false
		}
	}
	tm.mu.Lock()
	// The drain marker goes too: a site cloned later and fenced again as an
	// old primary is fenced and drained again.
	tm.recovery[site.name] = &siteRecovery{retryAfter: tm.clock.Now().Add(recoveryRetryDelay)}
	tm.mu.Unlock()
	if reported {
		metrics.DivergentTransactions.WithLabelValues(site.name).Set(0)
		tm.logger.Info("recovery state cleared (the site is fresh, left to auto-clone)", "site", site.name)
	}
	return reported
}

// sharesHistory reports whether gtid carries any GTID UUID the new primary
// also has — i.e. whether the site ever participated in this cluster's
// transaction history. A probe failure answers "shares" so an unreachable or
// slow new primary can never demote a returning old primary to a fresh-datadir
// verdict; recovery's own bounded comparison is the safe place to decide, and
// looks at the site again before it records a divergence.
func (tm *TopologyManager) sharesHistory(ctx context.Context, gtid mysql.GTIDSet, newPrimary *siteTracker) bool {
	var raw string
	err := tm.pollRead(ctx, newPrimary, func(probeCtx context.Context) error {
		var probeErr error
		raw, probeErr = newPrimary.mysql.GetGtidExecuted(probeCtx)
		return probeErr
	})
	if err != nil {
		// Debug, not Warn: the conservative "shares" verdict lets the caller
		// proceed, and the caller's own read of the same GTID fails moments
		// later at ERROR with a probe backoff. One unreachable new primary
		// should produce one log line per cycle, not two.
		tm.logger.Debug("recovery: could not read new primary GTID for the fresh-datadir check",
			"site", newPrimary.name, "error", err)
		return true
	}
	newGtid, err := mysql.ParseGTIDSet(raw)
	if err != nil {
		return true
	}
	return gtid.HasCommonUUIDs(newGtid)
}

// initiateRecovery fences the old primary, compares GTID sets, and either
// auto-recovers (no divergence), blocks with metadata (divergence), or,
// for a site that lacks transactions it issued itself, records that and
// leaves the site without replication for its reclone
// (own_transactions_lost.go).
//
// Returns (changed, acted): acted=false means the site was merely SKIPPED
// (empty datadir, pre-probe failure) without spending the one-recovery-
// mutation-per-poll budget — the caller continues scanning other sites, so a
// persistently-skipped site can never starve a divergent site behind it in
// scan order. changed=true means recovery state changed this cycle.
// rewrite=true means no divergence was found and RecoveryInProgress was
// recorded: the caller persists it and then runs rewriteOldPrimary.
func (tm *TopologyManager) initiateRecovery(ctx context.Context, oldPrimaryIdx, newPrimaryIdx int, siteRepl []*mysql.ReplicaStatus) (changed, acted, rewrite bool) {
	oldPrimary := &tm.sites[oldPrimaryIdx]
	newPrimary := &tm.sites[newPrimaryIdx]

	// An empty site is a bootstrap/auto-clone concern, not a returning old
	// primary: replicating it from scratch would depend on the donor
	// retaining every binlog since server init, which CLONE exists to avoid.
	// "Empty" matches detectEmptySite: GTID emptiness, or no user schemas
	// only when the site's GTID UUIDs share nothing with the new primary
	// (server-init noise under a brand-new server_uuid). Checked before the
	// defensive fence so pre-bootstrap empty sites are not mutated at poll
	// frequency.
	preGtidStr, preErr := oldPrimary.mysql.GetGtidExecuted(ctx)
	if preErr != nil {
		tm.logger.Error("recovery: failed to get old primary GTID", "site", oldPrimary.name, "error", preErr)
		// Back off rather than re-probing (and re-logging at ERROR) every poll.
		// The scan still advances past this site — acted=false — so a site that
		// cannot answer the pre-probe never starves a divergent site behind it.
		tm.stampRecoveryBackoff(oldPrimary.name)
		return false, false, false
	}
	empty := false
	if preGtid, parseErr := mysql.ParseGTIDSet(preGtidStr); parseErr == nil {
		empty = preGtid.IsEmpty()
		// A non-empty GTID set is only fresh-datadir noise when none of its
		// UUIDs appear in the new primary's history: server initialization
		// commits local transactions under a brand-new server_uuid, which is
		// why GTID emptiness alone cannot spot a wiped site. "No user schemas"
		// cannot stand in for it either — a cluster that has not created one
		// yet, or dropped its last, still has real old primaries. Taking the
		// schema answer unconditionally sent a returning old primary that
		// shared every cluster GTID down the auto-clone path, skipping the
		// divergence comparison that is the whole point of recovery: a
		// diverged site would have been cloned over instead of reported as
		// RecoveryBlocked. A returning member always shares the cluster's
		// UUIDs; a fresh datadir never does.
		if !empty && !tm.sharesHistory(ctx, preGtid, newPrimary) {
			if checker, ok := oldPrimary.mysql.(userSchemaChecker); ok {
				if hasSchemas, err := checker.HasUserSchemas(ctx); err == nil {
					empty = !hasSchemas
				}
			}
		}
	}
	if empty {
		return tm.endRecoveryOfFreshSite(ctx, oldPrimary), false, false
	}

	tm.mu.RLock()
	rec := tm.recovery[oldPrimary.name]
	drainStarted := rec != nil && (!rec.drainStartedAt.IsZero() || rec.drainComplete)
	tm.mu.RUnlock()
	if !drainStarted {
		tm.logger.Info("initiating old primary recovery", "oldPrimary", oldPrimary.name, "newPrimary", newPrimary.name)

		// Defensive fence. From here on the cycle's recovery budget is spent,
		// and every failure exit stamps a probe backoff so one persistently-
		// failing site cannot monopolize the budget at poll frequency.
		if err := oldPrimary.mysql.SetSuperReadOnly(ctx, true); err != nil {
			tm.logger.Error("recovery: failed to fence old primary", "site", oldPrimary.name, "error", err)
			tm.stampRecoveryBackoff(oldPrimary.name)
			return false, true, false
		}
	}

	// Promotion is complete before recovery is considered, and the defensive
	// fence above guarantees survivors cannot write. Each poll performs one
	// drain pass; GTID comparison and recovery mutation resume only after the
	// drain completes or its best-effort timeout expires.
	if !tm.advanceSiteAppConnectionDrain(ctx, oldPrimary) {
		return false, true, false
	}
	// Re-read after the fence: this is the authoritative set the divergence
	// comparison runs against (the fence guarantees it can no longer grow).
	// It is read with the server's identity, so the set is known to be
	// that server's: the comparison below also asks which of its own
	// transactions the site lacks.
	oldSnap, oldIdentityKnown, err := readSiteGTIDSnapshot(ctx, oldPrimary.mysql)
	if err != nil {
		tm.logger.Error("recovery: failed to get old primary GTID", "site", oldPrimary.name, "error", err)
		tm.stampRecoveryBackoff(oldPrimary.name)
		return false, true, false
	}
	oldGtidStr := oldSnap.GtidExecuted
	start := tm.clock.Now()
	newGtidStr, err := newPrimary.mysql.GetGtidExecuted(ctx)
	tm.notePollRead(newPrimary, start, err)
	if err != nil {
		tm.logger.Error("recovery: failed to get new primary GTID", "site", newPrimary.name, "error", err)
		tm.stampRecoveryBackoff(oldPrimary.name)
		return false, true, false
	}

	oldGtid, err := mysql.ParseGTIDSet(oldGtidStr)
	if err != nil {
		tm.logger.Error("recovery: failed to parse old primary GTID", "site", oldPrimary.name, "error", err)
		tm.stampRecoveryBackoff(oldPrimary.name)
		return false, true, false
	}
	newGtid, err := mysql.ParseGTIDSet(newGtidStr)
	if err != nil {
		tm.logger.Error("recovery: failed to parse new primary GTID", "site", newPrimary.name, "error", err)
		tm.stampRecoveryBackoff(oldPrimary.name)
		return false, true, false
	}

	if oldGtid.IsEmpty() {
		// Reached only after the defensive fence has already run, so without a
		// backoff the site would be re-fenced at poll frequency (the pre-probe
		// empty guard above is what normally keeps empty sites off this path).
		tm.stampRecoveryBackoff(oldPrimary.name)
		return false, false, false
	}

	// What the site lacks of the transactions it issued itself. Its
	// receiver would drop them (they carry its own server_id), so a site
	// with a non-empty set is never rejoined by replication, whatever
	// else the comparison finds (own_transactions_lost.go). A checker
	// that cannot report the server's identity (a test double) is not
	// compared.
	var lost mysql.GTIDSet
	var ownUUIDs []string
	if oldIdentityKnown {
		ownUUIDs = tm.noteSiteServerUUID(ctx, oldPrimary.name, oldSnap.ServerUUID)
		lost = ownLostTransactions(newGtid, oldGtid, ownUUIDs)
	}

	if newGtid.Contains(oldGtid) {
		if tm.restorePeerHeldSite(oldPrimary.name) {
			// Awaiting its post-restore reclone, replication held stopped:
			// do not record a recovery that the replication gate refuses.
			tm.logger.Info("old primary recovery deferred: replication held by an in-place restore", "site", oldPrimary.name)
			return false, false, false
		}
		if oldIdentityKnown {
			tm.mu.Lock()
			if !lost.IsEmpty() {
				// Not rejoined: replication is not configured, the site
				// stays fenced, and requestOwnLossReclone reclones it. The
				// marker only paces the next comparison; a divergence
				// block that no longer holds is dropped with it, before
				// the report is recorded, so the report (its log line and
				// its Event) does not give the remedy of a blocked site.
				rec := tm.recovery[oldPrimary.name]
				if rec == nil {
					rec = &siteRecovery{}
					tm.recovery[oldPrimary.name] = rec
				}
				wasRecovering := rec.state != ""
				rec.state = ""
				rec.retryAfter = tm.clock.Now().Add(recoveryRetryDelay)
				rec.divergentGtid, rec.divergentCount = "", 0
				rec.detectedBy, rec.comparedTo = "", ""
				lossChanged, lossLog := tm.settleOwnLossLocked(oldPrimary.name, lost, newPrimary.name, divergenceDetectedByRecovery, ownUUIDs, false)
				tm.mu.Unlock()
				metrics.DivergentTransactions.WithLabelValues(oldPrimary.name).Set(0)
				if lossLog != nil {
					lossLog()
				}
				return lossChanged || wasRecovering, true, false
			}
			_, lossLog := tm.settleOwnLossLocked(oldPrimary.name, lost, newPrimary.name, divergenceDetectedByRecovery, ownUUIDs, false)
			tm.mu.Unlock()
			if lossLog != nil {
				lossLog()
			}
		}
		tm.logger.Info("no GTID divergence, auto-recovering old primary as replica", "site", oldPrimary.name)
		tm.mu.Lock()
		rec := tm.recovery[oldPrimary.name]
		if rec == nil {
			rec = &siteRecovery{}
			tm.recovery[oldPrimary.name] = rec
		}
		rec.state = v1beta1.RecoveryStateInProgress
		rec.retryAfter = tm.clock.Now().Add(recoveryRetryDelay)
		rec.divergentGtid = ""
		rec.divergentCount = 0
		rec.detectedBy, rec.comparedTo = "", ""
		tm.mu.Unlock()
		metrics.DivergentTransactions.WithLabelValues(oldPrimary.name).Set(0)
		// The caller persists RecoveryInProgress and then runs the rewrite
		// (rewriteOldPrimary) as its own admitted section.
		return true, true, true
	}

	// The look for a fresh datadir above answers "not fresh" when one of its
	// reads failed. A site whose history is foreign to the new primary is
	// looked at again, on the sets just compared, before its own setup
	// transactions are recorded as a divergence: nothing clears that block
	// of a site that is then recognised as empty, and auto-clone skips it.
	if !oldGtid.HasCommonUUIDs(newGtid) {
		if checker, ok := oldPrimary.mysql.(userSchemaChecker); ok {
			hasSchemas, err := checker.HasUserSchemas(ctx)
			if err != nil {
				tm.logger.Error("recovery: could not tell whether the site is fresh; comparing again later",
					"site", oldPrimary.name, "error", err)
				tm.stampRecoveryBackoff(oldPrimary.name)
				return false, true, false
			}
			if !hasSchemas {
				// acted: the fence and the drain spent this poll's recovery.
				return tm.endRecoveryOfFreshSite(ctx, oldPrimary), true, false
			}
		}
	}

	divergent := oldGtid.Subtract(newGtid)
	count := divergent.TransactionCount()

	tm.mu.RLock()
	var prevState v1beta1.SiteRecoveryState
	var prevDivergentGtid string
	if prev := tm.recovery[oldPrimary.name]; prev != nil {
		prevState, prevDivergentGtid = prev.state, prev.divergentGtid
	}
	tm.mu.RUnlock()
	sameReport := prevState == v1beta1.RecoveryStateBlocked && prevDivergentGtid == divergent.String()
	// The periodic re-verification confirms an unchanged report every
	// recoveryRetryDelay; re-emitting the WARN each time would fill the log
	// with duplicates of a fact already surfaced. Warn on new or changed
	// divergence only.
	if !sameReport {
		tm.logger.Warn("divergence detected",
			"site", oldPrimary.name,
			"divergentTransactions", count,
			"divergentGtid", divergent.String(),
			"oldPrimaryGtid", oldGtidStr,
			"newPrimaryGtid", newGtidStr,
			"detectedBy", divergenceDetectedByRecovery,
			"primary", newPrimary.name)
	}

	tm.mu.Lock()
	// Blocked reports are periodically re-verified (see
	// checkRecoveryWithConvergence) so further divergence refreshes the
	// report; rate-limit the re-check to the recovery retry cadence.
	set := divergent.String()
	rec = tm.recovery[oldPrimary.name]
	wasBlocked := rec != nil && rec.state == v1beta1.RecoveryStateBlocked
	reportChanged := !wasBlocked ||
		(rec.divergentGtid != "" && rec.divergentGtid != set) ||
		rec.divergentCount != count ||
		(rec.comparedTo != "" && newPrimary.name != "" && rec.comparedTo != newPrimary.name)
	if rec == nil {
		rec = &siteRecovery{}
		tm.recovery[oldPrimary.name] = rec
	}
	rec.state = v1beta1.RecoveryStateBlocked
	rec.retryAfter = tm.clock.Now().Add(recoveryRetryDelay)
	rec.divergentGtid = set
	rec.divergentCount = count
	rec.detectedBy = divergenceDetectedByRecovery
	rec.comparedTo = newPrimary.name
	if reportChanged {
		tm.noteDivergenceDetectedLocked(oldPrimary.name, set, count, divergenceDetectedByRecovery, newPrimary.name)
	}
	// A site can both hold transactions the primary lacks and lack some
	// it issued. The block wins: those transactions need an
	// administrator's decision, so nothing is cloned over them. The loss
	// is reported beside it, and the reclone that resolves the block
	// repairs it too.
	lossChanged := false
	var lossLog func()
	if oldIdentityKnown {
		lossChanged, lossLog = tm.settleOwnLossLocked(oldPrimary.name, lost, newPrimary.name, divergenceDetectedByRecovery, ownUUIDs, false)
	}
	tm.mu.Unlock()
	if lossLog != nil {
		lossLog()
	}

	metrics.DivergentTransactions.WithLabelValues(oldPrimary.name).Set(float64(count))
	// Transactions the site holds and the primary lacks may be ones
	// another site issued and no longer has.
	witnessChanged := tm.crossCheckOwnLoss(ctx, oldPrimary, divergent, newPrimary.name)
	return !sameReport || lossChanged || witnessChanged, true, false
}

// executeRecovery reconfigures the old primary as a replica of the new primary.
func (tm *TopologyManager) executeRecovery(ctx context.Context, oldPrimaryIdx, newPrimaryIdx int) {
	oldPrimary := &tm.sites[oldPrimaryIdx]
	newPrimaryHost := tm.sites[newPrimaryIdx].host
	ctx, cancel := context.WithTimeout(ctx, recoveryAttemptTimeout)
	defer cancel()

	err := tm.withReplicaStartGate(oldPrimary.name, func() error {
		return tm.failover.RecoverOldPrimary(ctx, oldPrimary.mysql, newPrimaryHost,
			tm.bootstrapCfg.ReplUser, tm.bootstrapCfg.ReplPassword, tm.bootstrapCfg.UseSSL)
	})
	if errors.Is(err, errRestorePeerHeld) {
		tm.logger.Info("old primary recovery deferred: replication held by an in-place restore", "site", oldPrimary.name)
		return
	}
	if err != nil {
		tm.logger.Error("old primary recovery failed", "site", oldPrimary.name, "error", err)
		return
	}

	metrics.DivergentTransactions.WithLabelValues(oldPrimary.name).Set(0)
	tm.logger.Info("old primary recovery complete", "site", oldPrimary.name, "source", newPrimaryHost)
}

// bootstrapAdmissionRefusedLocked says why a clone into recipient must not
// start, "" when it may: an in-place restore froze the topology, or queued
// the recipient in an Armed (the restore runs) or Held (the primary is no
// trusted donor) queue; or the group's initFromBackup restore has not
// succeeded, so the seed holds part of a load, or settings and a redo log
// that are not back. A Draining site's clone is the reclone that takes it
// over. Caller holds tm.mu.
func (tm *TopologyManager) bootstrapAdmissionRefusedLocked(recipient string) string {
	switch {
	case tm.topologyFrozen || slices.Contains(tm.restoreRecloneBlocked, recipient):
		return bootstrapRefusedRestoreHold
	case tm.autoBootstrapSuppressed:
		return bootstrapRefusedInitRestore
	}
	return ""
}

// noteBootstrapRefused logs a refused clone. One an in-place restore refused
// is logged once per site and surfaced to the runner, which emits a
// BootstrapRefusedRestoreHold Event.
func (tm *TopologyManager) noteBootstrapRefused(recipient, source, why string) {
	if why == bootstrapRefusedInitRestore {
		// Only a request that raced the start of the restore gets here:
		// checkReclone defers, and the automatic clones are not planned.
		tm.logger.Warn("bootstrap refused: the initFromBackup restore has not succeeded", "recipient", recipient, "source", source)
		return
	}
	tm.mu.Lock()
	first := tm.bootstrapRefusedSite != recipient
	tm.bootstrapRefusedSite = recipient
	tm.mu.Unlock()
	if first {
		tm.logger.Warn("bootstrap refused: the recipient is held by an in-place restore", "recipient", recipient, "source", source)
		tm.emitStatusSnapshot()
	}
}

// releaseCloneHold retries NotifyCloneComplete after a bootstrap whose
// release write failed. It never starts a clone.
func (tm *TopologyManager) releaseCloneHold(ctx context.Context) {
	tm.releaseAbandonedCloneHolds(ctx)
	tm.mu.RLock()
	site, completed := tm.cloneHoldReleaseSite, tm.cloneHoldReleaseCompleted
	tm.mu.RUnlock()
	if site == "" {
		return
	}
	if tm.isBootstrapping() {
		tm.mu.RLock()
		recipient := tm.bootstrapRecipient
		tm.mu.RUnlock()
		if recipient == site {
			return
		}
	}
	gate := tm.getKeyringGate()
	if gate == nil {
		tm.mu.Lock()
		if tm.cloneHoldReleaseSite == site {
			tm.cloneHoldReleaseSite = ""
		}
		tm.mu.Unlock()
		return
	}
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	notifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	err := tm.releaseCloneHoldOf(notifyCtx, gate, nn, site, completed)
	cancel()
	if err != nil {
		tm.logger.Error("retrying clone keyring hold release", "site", site, "error", err)
		return
	}
	tm.mu.Lock()
	if tm.cloneHoldReleaseSite == site {
		tm.cloneHoldReleaseSite = ""
	}
	tm.mu.Unlock()
}

// CloneHoldAbandoner is implemented by a KeyringGate that can release a
// Clone keyring hold whose bootstrap did not complete (the reconciler).
// Unlike NotifyCloneComplete, which follows a completed clone, it puts a
// site whose pod never rolled straight back to Sealed against the escrow
// it was sealed against (nothing was written to its keyring), and marks a
// site whose pod rolled UnsealReason=CloneAbandoned, which lets the
// ordered update reseal it although it is not a direct replica
// (UpdateTarget.Reseal).
type CloneHoldAbandoner interface {
	ReleaseAbandonedCloneHold(ctx context.Context, nn types.NamespacedName, site string) error
}

// releaseCloneHoldOf releases site's Clone keyring hold at the end of its
// bootstrap, or for a clone a later look settled. completed is true only
// for a bootstrap that completed: the recipient is a fresh clone of the
// donor that replicates from it, and resealing it is the ordered update's
// normal seal roll (NotifyCloneComplete). Any other end (the clone failed,
// was withdrawn before it ran, or was settled by a later look) may leave a
// site that does not replicate, which only the reseal of an abandoned hold
// can roll back to the sealed rendering. A hold that cannot be released
// that way (no usable escrow, pod never rolled) is kept, as
// releaseAbandonedCloneHolds would keep it.
func (tm *TopologyManager) releaseCloneHoldOf(ctx context.Context, gate KeyringGate, nn types.NamespacedName, site string, completed bool) error {
	if !completed {
		if abandoner, ok := gate.(CloneHoldAbandoner); ok {
			err := abandoner.ReleaseAbandonedCloneHold(ctx, nn, site)
			if errors.Is(err, errAbandonedCloneHoldKept) {
				tm.logger.Warn("abandoned clone keyring hold kept", "site", site, "reason", err.Error())
				return nil
			}
			return err
		}
	}
	return gate.NotifyCloneComplete(ctx, nn, site)
}

// cloneHoldUnclaimedPolls is how many polls in a row nothing may have
// wanted a Clone keyring hold before releaseAbandonedCloneHolds releases
// it, and cloneHoldReleaseGracePolls how many polls a manager runs before
// it releases any: the requests that want a hold (a reclone annotation, the
// restore queue, the operator's own reclone, an auto-clone) are read again
// from durable state in the first polls after a start.
// cloneHoldSweepBudget bounds one sweep's API work as a whole.
const (
	cloneHoldUnclaimedPolls    = 2
	cloneHoldReleaseGracePolls = 3
	cloneHoldSweepBudget       = 30 * time.Second
)

// cloneHoldClaimedLocked reports whether something wants site's Clone
// keyring hold now: a reclone of it pending (also one being admitted), a
// clone of it asked for (noteCloneHoldWantedLocked) or deferred for its
// keyring this poll or the last, or a clone into it being admitted or in
// flight. Must hold tm.mu.
func (tm *TopologyManager) cloneHoldClaimedLocked(site string) bool {
	if seen, ok := tm.cloneHoldWanted[site]; ok && seen+1 >= tm.pollSeq {
		return true
	}
	return tm.reclonePendingSite == site ||
		(tm.cloneUnseal != nil && tm.cloneUnseal.site == site && tm.cloneUnseal.poll+1 >= tm.pollSeq) ||
		tm.bootstrapAdmitting == site || tm.cloneInFlightLocked(site)
}

// noteCloneHoldWantedLocked records that a clone of site was asked for in
// this poll (startBootstrapFor), whether or not it could be admitted. It is
// the hold's ownership, kept apart from the ordered update's eligibility
// (cloneUnseal), which a clone loses while another actor holds the sites.
// Must hold tm.mu for writing.
func (tm *TopologyManager) noteCloneHoldWantedLocked(site string) {
	if tm.cloneHoldWanted == nil {
		tm.cloneHoldWanted = map[string]uint64{}
	}
	tm.cloneHoldWanted[site] = tm.pollSeq
}

// cloneHoldUndecidableLocked reports whether this poll cannot tell that a
// hold is unwanted: the actors whose clone would claim it cannot ask now.
// An ordered update is pending or running (it may be rolling a recipient,
// or waiting for its pod to become Ready), a bootstrap is being admitted or
// is in flight, the topology is frozen for an in-place restore, or the
// auto-clone is suppressed. Such a poll restarts the count. Must hold
// tm.mu.
func (tm *TopologyManager) cloneHoldUndecidableLocked() bool {
	return tm.deploymentUpdatePending || tm.deploymentUpdateRunning || tm.predecessorUpdateInFlight || tm.predecessorCloneHoldSweep ||
		tm.bootstrapAdmitting != "" || !bootstrapIdlePhase(tm.bootstrapPhase) ||
		tm.topologyFrozen || tm.autoBootstrapSuppressed
}

// releaseAbandonedCloneHolds releases a Clone keyring hold that no clone
// will use (#322). The keyring gate holds a recipient Unsealed for its
// clone when the clone is first deferred, before admission, and only a
// bootstrap released it: a reclone dropped before its clone started
// (withdrawn, cancelled by the restore queue, replaced, refused at
// admission) left the site Unsealed, EncryptionAtRestReady degraded, for
// good.
//
// It works from durable state, not from the events that dropped a request,
// so it also cleans up after an operator restart: the held sites come from
// the group's status (SetCloneHeldSites), and whether something wants a
// hold from the requests the manager rebuilds from the group
// (cloneHoldClaimedLocked). A manager's first cloneHoldReleaseGracePolls
// polls do not count; after them a hold is released once nothing has
// wanted it for cloneHoldUnclaimedPolls polls in a row in which that could
// be told (cloneHoldUndecidableLocked) and the site's Deployment was not
// rolling or waiting for its pod to become Ready
// (CloneUnsealRollState.Rolling): a clone whose recipient is being rolled
// for it cannot ask for it meanwhile. It is kept while the recorded clone
// identities cannot be read, or while an earlier clone into the site has
// no outcome: that clone's settlement releases it.
//
// The poll loop only starts a sweep (sweepCloneHolds), at most one at a
// time; the sweep's API reads and writes run off the loop, so a slow API
// server never delays the next probe of the primary. While the sweep
// releases a site's hold, startBootstrapFor admits no clone into that site
// (cloneHoldReleasing), and the sweep checks the claims again, under the
// same lock, right before. A request that arrives after a release has the
// gate hold the site again.
func (tm *TopologyManager) releaseAbandonedCloneHolds(ctx context.Context) {
	abandoner, ok := tm.getKeyringGate().(CloneHoldAbandoner)
	if !ok {
		return
	}
	inspector, ok := abandoner.(CloneUnsealInspector)
	if !ok {
		return
	}
	tm.mu.Lock()
	if tm.cloneHoldSweeping || tm.retired {
		// A sweep that has not finished leaves this poll uncounted.
		tm.mu.Unlock()
		return
	}
	if tm.cloneHoldUnclaimed == nil {
		tm.cloneHoldUnclaimed = map[string]int{}
	}
	held := map[string]bool{}
	undecidable := tm.cloneHoldUndecidableLocked()
	var candidates []string
	for _, site := range tm.cloneHeldSites {
		held[site] = true
		if undecidable || tm.cloneHoldClaimedLocked(site) {
			tm.cloneHoldUnclaimed[site] = 0
			continue
		}
		if tm.pollSeq <= cloneHoldReleaseGracePolls || tm.cloneHoldKept[site] {
			continue
		}
		candidates = append(candidates, site)
	}
	for site := range tm.cloneHoldUnclaimed {
		if !held[site] {
			delete(tm.cloneHoldUnclaimed, site)
		}
	}
	for site := range tm.cloneHoldKept {
		if !held[site] {
			delete(tm.cloneHoldKept, site)
		}
	}
	for site, seen := range tm.cloneHoldWanted {
		if !held[site] && seen+1 < tm.pollSeq {
			delete(tm.cloneHoldWanted, site)
		}
	}
	if len(candidates) == 0 {
		tm.mu.Unlock()
		return
	}
	tm.cloneHoldSweeping = true
	tm.cloneHoldSweeps.Add(1)
	tm.mu.Unlock()
	slices.Sort(candidates)
	go tm.sweepCloneHolds(ctx, abandoner, inspector, candidates)
}

// sweepCloneHolds is the off-loop part of releaseAbandonedCloneHolds: one
// pass over the held sites nothing claimed at the poll that started it,
// bounded as a whole by cloneHoldSweepBudget.
func (tm *TopologyManager) sweepCloneHolds(ctx context.Context, abandoner CloneHoldAbandoner, inspector CloneUnsealInspector, candidates []string) {
	defer func() {
		tm.mu.Lock()
		tm.cloneHoldSweeping = false
		tm.mu.Unlock()
		tm.cloneHoldSweeps.Done()
	}()
	deadline := time.Now().Add(cloneHoldSweepBudget)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	nn := types.NamespacedName{Namespace: tm.cfg.Namespace, Name: tm.cfg.Name}
	// stillUnwanted re-checks, under tm.mu, what the poll checked.
	stillUnwanted := func(site string) bool {
		return !tm.retired && !tm.cloneHoldUndecidableLocked() && !tm.cloneHoldClaimedLocked(site)
	}
	for _, site := range candidates {
		if ctx.Err() != nil {
			return
		}
		st, err := inspector.CloneUnsealRollState(ctx, nn, site)
		if err != nil {
			tm.logger.Debug("could not read whether an abandoned clone hold's site is rolling", "site", site, "error", err)
			continue
		}
		tm.mu.Lock()
		if !st.Held {
			tm.mu.Unlock()
			continue
		}
		if st.Rolling || !stillUnwanted(site) {
			tm.cloneHoldUnclaimed[site] = 0
			tm.mu.Unlock()
			continue
		}
		tm.cloneHoldUnclaimed[site]++
		due := tm.cloneHoldUnclaimed[site] >= cloneHoldUnclaimedPolls
		tm.mu.Unlock()
		if !due {
			continue
		}
		if _, err := tm.loadCloneIdentities(ctx); err != nil {
			tm.logger.Warn("abandoned clone keyring hold kept: the recorded clone identities cannot be read", "site", site, "error", err)
			continue
		}
		if p, ok := tm.pendingCloneIdentity(site); ok && !p.decided && !p.restarted {
			// A clone issued into the site earlier has no outcome yet;
			// its settlement (settlePendingCloneIdentities) releases the
			// hold.
			continue
		}
		tm.mu.Lock()
		if !stillUnwanted(site) || tm.cloneHoldReleasing != "" {
			tm.cloneHoldUnclaimed[site] = 0
			tm.mu.Unlock()
			continue
		}
		tm.cloneHoldReleasing = site
		tm.mu.Unlock()
		// Not cut short when the manager stops: the runner joins this
		// sweep before a replacement admits clones, and the join must
		// mean no write is in flight. The budget still bounds it.
		writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), time.Until(deadline))
		err = abandoner.ReleaseAbandonedCloneHold(writeCtx, nn, site)
		cancelWrite()
		tm.mu.Lock()
		tm.cloneHoldReleasing = ""
		tm.mu.Unlock()
		if errors.Is(err, errAbandonedCloneHoldKept) {
			tm.logger.Warn("abandoned clone keyring hold kept", "site", site, "reason", err.Error())
			tm.mu.Lock()
			if tm.cloneHoldKept == nil {
				tm.cloneHoldKept = map[string]bool{}
			}
			tm.cloneHoldKept[site] = true
			tm.mu.Unlock()
			continue
		}
		if err != nil {
			tm.logger.Error("retrying the release of an abandoned clone keyring hold", "site", site, "error", err)
			continue
		}
		tm.logger.Info("released the keyring hold of a clone that never started", "site", site)
		tm.dropCloneHeld(site)
	}
}

// waitCloneHoldSweeps blocks until no clone-hold sweep is running. On a
// retired manager, which starts no further sweep, it is a join: once it
// returns, no write of its sweeps is in flight.
func (tm *TopologyManager) waitCloneHoldSweeps() {
	tm.cloneHoldSweeps.Wait()
}

// joinWork blocks until every goroutine Run's polls started off the poll
// loop has returned: ordered updates, stall rechecks, clone-hold sweeps,
// reclone tail steps, bootstraps and the server_uuid history load. Polls
// are what start them, so call it only once Run has returned; then it is a
// join: when it returns no goroutine of this manager can send another
// request. A request already sent may still complete on its server (a
// statement mysqld keeps executing after its context was cancelled, an API
// write the server commits), as after a crash. The reads a poll leaves
// behind after a timeout (site samples, own-loss witnesses) write nothing,
// and a FlushBinaryLogs past its 1s bound at most rotates a binary log.
func (tm *TopologyManager) joinWork() {
	tm.updateWorkers.Wait()
	tm.stallRechecks.Wait()
	tm.cloneHoldSweeps.Wait()
	tm.recloneTailWorkers.Wait()
	tm.detachedWork.Wait()
}

// cloneHoldSweepRunning reports whether a clone-hold sweep is running.
func (tm *TopologyManager) cloneHoldSweepRunning() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.cloneHoldSweeping
}

// setPredecessorCloneHoldSweep sets or clears the guard that keeps this
// manager from admitting clones while a predecessor's sweep may still
// write.
func (tm *TopologyManager) setPredecessorCloneHoldSweep(v bool) {
	tm.mu.Lock()
	was := tm.predecessorCloneHoldSweep
	tm.predecessorCloneHoldSweep = v
	tm.mu.Unlock()
	if was && !v {
		tm.logger.Info("a replaced topology manager's clone-hold sweep ended; clones may be admitted")
	}
}

// dropCloneHeld forgets site's hold until the runner reads it again.
func (tm *TopologyManager) dropCloneHeld(site string) {
	tm.mu.Lock()
	tm.cloneHeldSites = slices.DeleteFunc(tm.cloneHeldSites, func(s string) bool { return s == site })
	delete(tm.cloneHoldUnclaimed, site)
	tm.mu.Unlock()
}

// checkReclone processes a pending reclone annotation. If a reclone was
// requested for a specific site, validates preconditions and initiates the
// bootstrap. Returns true if a reclone was started.
func (tm *TopologyManager) checkReclone(ctx context.Context) bool {
	// A poll that does not reach the pre-reclone wait (the request is
	// gone, dropped or deferred) leaves no step of it in flight.
	waitDriven := false
	defer func() {
		if !waitDriven {
			tm.pauseRecloneArchiveTail()
		}
	}()
	tm.mu.RLock()
	site := tm.reclonePendingSite
	owner := tm.reclonePendingOwner
	request := tm.recloneRequestSeq
	completedSite := tm.recloneCompletedSite
	completedOwner := tm.recloneCompletedOwner
	tm.mu.RUnlock()
	if completedSite != "" {
		if tm.RecloneCompleteCallback == nil {
			return false
		}
		if err := tm.RecloneCompleteCallback(ctx, completedSite, RecloneOutcome{Owner: completedOwner}); err != nil {
			tm.logger.Error("reclone complete; annotation cleanup will retry",
				"site", completedSite, "error", err)
			return false
		}
		tm.mu.Lock()
		if tm.recloneCompletedSite == completedSite {
			tm.recloneCompletedSite = ""
			tm.recloneCompletedOwner = ""
		}
		tm.mu.Unlock()
		return false
	}

	if site == "" {
		tm.clearRecloneArchiveTail()
		return false
	}

	if tm.isBootstrapping() {
		tm.logger.Info("reclone request deferred, bootstrap already in progress", "site", site)
		return false
	}

	if tm.isTopologyFrozen() {
		tm.logger.Info("reclone request deferred, in-place restore in progress", "site", site)
		return false
	}

	if tm.isAutoBootstrapSuppressed() {
		tm.logger.Info("reclone request deferred, the initFromBackup restore has not succeeded", "site", site)
		return false
	}

	if tm.restoreRecloneBlockedSite(site) {
		// A request that predates the queue's Armed or Held state (an
		// annotation consumed earlier, or one re-read after a restart)
		// must not clone from a primary the queue does not trust.
		tm.logger.Warn("reclone request dropped: the site awaits its post-restore reclone and its queue clones nothing now", "site", site)
		tm.mu.Lock()
		if tm.reclonePendingSite == site {
			tm.setReclonePendingLocked("", "")
		}
		tm.mu.Unlock()
		return false
	}

	if tm.bootstrap == nil || tm.bootstrapCfg.ReplUser == "" {
		tm.logger.Error("reclone requested but bootstrap is not configured (missing replication credentials)")
		tm.mu.Lock()
		tm.setReclonePendingLocked("", "")
		tm.mu.Unlock()
		return false
	}

	recipient := tm.getSite(site)
	if recipient == nil {
		tm.logger.Error("reclone requested for unknown site", "site", site)
		tm.mu.Lock()
		tm.setReclonePendingLocked("", "")
		tm.mu.Unlock()
		return false
	}

	// An administrator's reclone of the candidate of the supersedable
	// attempts that alone hold the group runs past their hold, from the
	// site the re-assert lifts once they are superseded when no site is
	// writable (attempt_reclone_exit.go).
	tm.mu.RLock()
	exit := tm.recloneExitForLocked(site, request) != ""
	tm.mu.RUnlock()
	donor, donorErr := tm.recloneDonor(ctx, site, exit)
	if donorErr != nil {
		if exit {
			tm.logger.Error("reclone of the emergency promotion attempt's candidate deferred: no donor", "site", site, "error", donorErr)
		} else {
			tm.logger.Error("reclone requested but no writable primary found")
		}
		return false
	}
	if exit {
		tm.logger.Warn("reclone of the emergency promotion attempt's candidate admitted: it discards the candidate's data and supersedes the attempt",
			"site", site, "donor", donor.name)
	}
	if donor.name == recipient.name {
		tm.logger.Error("cannot reclone the active primary", "site", site)
		tm.mu.Lock()
		tm.setReclonePendingLocked("", "")
		tm.mu.Unlock()
		return false
	}

	// CLONE wipes the recipient's binary logs: let its sidecar archive the
	// tail first, bounded (PITR only). Not while another actor holds the
	// sites (a planned failover's claim, an ordered update): the clone
	// could not start anyway, and the rotation is a statement on a site
	// that actor owns. The wait's step checks once more right before it
	// sends the rotation, which narrows the window without closing it
	// (recloneTailStepReport says why that is harmless), and
	// startBootstrapByName decides again below.
	tm.mu.RLock()
	exitSite := ""
	if exit {
		exitSite = tm.recloneExitForLocked(site, request)
	}
	busy := tm.bootstrapClaimRefusedForLocked(exitSite) != ""
	tm.mu.RUnlock()
	if busy {
		return false
	}
	// The operator's own request for a site that lacks its own
	// transactions rests on what is read now, in the poll that starts the
	// clone, not on the report that led to it: the recipient is fenced
	// and compared with the donor before anything is done to it (the
	// rotation of the wait below included), in every poll of the wait.
	if owner == recloneOwnerOwnLoss && !tm.verifyOwnLossReclone(ctx, donor, recipient) {
		return false
	}
	waitDriven = true
	if !tm.recloneArchiveTailSettled(ctx, recipient) {
		return false
	}

	if tm.recloneForSim != nil {
		// A simulation models the clone's effect itself
		// (SetRecloneRunnerForSim); everything up to here is the
		// production path.
		return tm.finishRecloneForSim(donor.name, recipient)
	}
	// Admitted for the request read above: one withdrawn or replaced
	// since (the archive tail wait, the donor check and the keyring gate
	// all take time) is not cloned (claimBootstrap).
	if !tm.startBootstrapFor(ctx, donor.name, recipient.name, "reclone", request) {
		return false
	}
	tm.clearRecloneArchiveTail()
	metrics.RecloneOperations.WithLabelValues(site).Inc()
	return true
}

// emitBootstrapStatus notifies the runner that the bootstrap phase changed.
// It uses a dedicated BootstrapStatusCallback so that only the Bootstrapping
// condition is updated on the CR.
func (tm *TopologyManager) emitBootstrapStatus() {
	if err := tm.persistBootstrapStatus(); err != nil {
		tm.logger.Warn("bootstrap status not written; the next status write carries it", "error", err)
	}
}

// persistBootstrapStatus writes the manager's bootstrap state through
// BootstrapStatusCallback and reports whether it is stored. Degraded=
// BootstrapFailed is recomputed from the phase on a full status write, so
// it also asks the next Poll for one. Without a callback (a manager no
// runner drives) there is nothing to store it in, and it reports nil.
func (tm *TopologyManager) persistBootstrapStatus() error {
	tm.RequestStatusRefresh()
	if tm.BootstrapStatusCallback == nil {
		return nil
	}
	return tm.BootstrapStatusCallback(tm.BootstrapView())
}

// BootstrapView is the manager's bootstrap state as status reports it:
// the Bootstrapping condition's inputs, status.bootstrapFailure, and what
// the topology problems attribute to a clone. The status writers compare
// the view they write with the manager's live one (bootstrapView.equal),
// so a write computed from an older view never replaces a newer one.
type BootstrapView struct {
	Phase           string
	Error           string
	Source          string
	Target          string
	Recipient       string
	FailureResolved bool
	Failure         *v1beta1.BootstrapFailureStatus
}

// Equal reports whether v and o are the same bootstrap state.
func (v BootstrapView) Equal(o BootstrapView) bool {
	if v.Phase != o.Phase || v.Error != o.Error || v.Source != o.Source || v.Target != o.Target ||
		v.Recipient != o.Recipient || v.FailureResolved != o.FailureResolved || (v.Failure == nil) != (o.Failure == nil) {
		return false
	}
	if v.Failure == nil {
		return true
	}
	a, b := *v.Failure, *o.Failure
	if (a.FailedAt == nil) != (b.FailedAt == nil) || a.FailedAt != nil && !a.FailedAt.Equal(b.FailedAt) {
		return false
	}
	a.FailedAt, b.FailedAt = nil, nil
	return a == b
}

// bootstrapViewLocked samples BootstrapView. Caller holds mu.
func (tm *TopologyManager) bootstrapViewLocked() BootstrapView {
	v := BootstrapView{
		Phase:           string(tm.bootstrapPhase),
		Source:          tm.bootstrapSource,
		Target:          tm.bootstrapTargetLocked(),
		Recipient:       tm.bootstrapRecipientLocked(),
		FailureResolved: tm.bootstrapFailureResolvedLocked(),
		Failure:         tm.bootstrapFailureLocked(),
	}
	if tm.bootstrapErr != nil {
		v.Error = tm.bootstrapErr.Error()
	}
	return v
}

// BootstrapView returns the manager's bootstrap state, sampled in one
// critical section.
func (tm *TopologyManager) BootstrapView() BootstrapView {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.bootstrapViewLocked()
}

// SetBootstrapView puts v in the snapshot's bootstrap fields.
func (s *TopologySnapshot) SetBootstrapView(v BootstrapView) {
	s.BootstrapPhase, s.BootstrapError, s.BootstrapSource = v.Phase, v.Error, v.Source
	s.BootstrapTarget, s.BootstrapRecipient = v.Target, v.Recipient
	s.BootstrapFailureResolved, s.BootstrapFailure = v.FailureResolved, v.Failure
}

// BootstrapView returns the bootstrap state the snapshot carries.
func (s TopologySnapshot) BootstrapView() BootstrapView {
	return BootstrapView{
		Phase: s.BootstrapPhase, Error: s.BootstrapError, Source: s.BootstrapSource,
		Target: s.BootstrapTarget, Recipient: s.BootstrapRecipient,
		FailureResolved: s.BootstrapFailureResolved, Failure: s.BootstrapFailure,
	}
}

// bootstrapTargetLocked is TopologySnapshot.BootstrapTarget. Caller holds
// mu.
func (tm *TopologyManager) bootstrapTargetLocked() string {
	if tm.bootstrapPhase != BootstrapPhaseFailed {
		return ""
	}
	return tm.bootstrapFailedTarget
}

// bootstrapRecipientLocked is TopologySnapshot.BootstrapRecipient. Caller
// holds mu.
func (tm *TopologyManager) bootstrapRecipientLocked() string {
	switch tm.bootstrapPhase {
	case BootstrapPhaseCloning, BootstrapPhaseRestarting, BootstrapPhaseSetupRepl:
		return tm.bootstrapRecipient
	}
	return ""
}

// bootstrapFailureResolvedLocked is TopologySnapshot.BootstrapFailureResolved.
// Caller holds mu.
func (tm *TopologyManager) bootstrapFailureResolvedLocked() bool {
	return tm.bootstrapPhase == BootstrapPhaseFailed && tm.bootstrapFailureResolved
}

// latchBootstrapFailureResolutionLocked records that the failed
// bootstrap's target has recovered by another path: it replicates
// (Healthy or Lagging) or is the writable site. From then on the failure
// no longer stands, so a later, unrelated replication error or outage of
// that site reports its own reason, not the old clone error and its
// reclone remedy. It reports whether it latched. Caller holds mu, after
// the poll's replication states are computed.
func (tm *TopologyManager) latchBootstrapFailureResolutionLocked() bool {
	if tm.bootstrapPhase != BootstrapPhaseFailed || tm.bootstrapFailureResolved || tm.bootstrapFailedTarget == "" {
		return false
	}
	site := tm.getSite(tm.bootstrapFailedTarget)
	if site == nil {
		return false
	}
	// A target that reports another server_uuid than it had at the
	// failure was cloned (or rebuilt) since: the failure is over, whatever
	// the site does now. A failed clone keeps its server_uuid.
	rebuilt := tm.bootstrapFailedServerUUID != "" && site.serverUUID != "" &&
		normalizeServerUUID(site.serverUUID) != normalizeServerUUID(tm.bootstrapFailedServerUUID)
	if !rebuilt && !(site.state == state.StateWritable || site.replicationState.Running()) {
		return false
	}
	tm.bootstrapFailureResolved = true
	return true
}

// maxBootstrapFailureMessageBytes bounds status.bootstrapFailure.message
// (the CRD's maxLength).
const maxBootstrapFailureMessageBytes = 1024

// markBootstrapFailedLocked records a failed bootstrap into target (""
// when it failed before choosing one). serverUUID is the target's identity
// as the failed attempt last knew it, "" when it cannot know it: a later
// sample that reports another one proves the site was rebuilt since and
// resolves the failure, so a value from before a clone the attempt itself
// installed would resolve the failure as soon as the poll read the
// clone's identity (attemptServerUUIDLocked). Caller holds mu.
func (tm *TopologyManager) markBootstrapFailedLocked(target, serverUUID string, err error) {
	tm.bootstrapPhase = BootstrapPhaseFailed
	tm.bootstrapFailureResolved = false
	tm.bootstrapErr = err
	tm.bootstrapFailedTarget = target
	tm.bootstrapFailedAt = tm.clock.Now()
	tm.bootstrapFailedServerUUID = ""
	if target != "" {
		tm.bootstrapFailedServerUUID = serverUUID
	}
}

// cachedServerUUIDLocked is site's server_uuid as the poll last read it
// ("" when unknown). Caller holds mu.
func (tm *TopologyManager) cachedServerUUIDLocked(site string) string {
	if s := tm.getSite(site); s != nil {
		return s.serverUUID
	}
	return ""
}

// attemptServerUUIDLocked is the server_uuid a failed bootstrap attempt
// into site records: what runBootstrap last observed on it ("" from the
// moment a clone was issued until the attempt read the installed
// identity), or the poll's cached value when runBootstrap never worked on
// the site (nothing was done to it). Caller holds mu.
func (tm *TopologyManager) attemptServerUUIDLocked(site string) string {
	if tm.bootstrapAttemptSite == site {
		return tm.bootstrapAttemptServerUUID
	}
	return tm.cachedServerUUIDLocked(site)
}

// bootstrapFailureLocked is TopologySnapshot.BootstrapFailure: the failed
// bootstrap while its failure stands (not resolved, and its target still
// configured), or nil. Caller holds mu.
func (tm *TopologyManager) bootstrapFailureLocked() *v1beta1.BootstrapFailureStatus {
	if tm.bootstrapPhase != BootstrapPhaseFailed || tm.bootstrapFailureResolved {
		return nil
	}
	if tm.bootstrapFailedTarget != "" && tm.getSite(tm.bootstrapFailedTarget) == nil {
		return nil
	}
	rec := &v1beta1.BootstrapFailureStatus{
		Site:       tm.bootstrapFailedTarget,
		Source:     tm.bootstrapSource,
		ServerUUID: tm.bootstrapFailedServerUUID,
	}
	if tm.bootstrapErr != nil {
		rec.Message = truncateUTF8(tm.bootstrapErr.Error(), maxBootstrapFailureMessageBytes)
	}
	if !tm.bootstrapFailedAt.IsZero() {
		t := metav1.NewTime(tm.bootstrapFailedAt.UTC().Truncate(time.Second))
		rec.FailedAt = &t
	}
	return rec
}

// BootstrapFailure returns status.bootstrapFailure as the manager holds it
// now (nil while no failure stands), for the bootstrap-only status write.
func (tm *TopologyManager) BootstrapFailure() *v1beta1.BootstrapFailureStatus {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.bootstrapFailureLocked()
}

// RestoreBootstrapFailure restores a failed bootstrap recorded in
// status.bootstrapFailure by an earlier operator, so the failure keeps
// standing across the restart. It restores nothing, and reports false,
// when a bootstrap has started or finished in this manager since (its
// phase is not None), or this manager already holds a failure, or the
// target is no longer configured.
//
// The stored status.sites[].serverUUID is not evidence against the
// record: the bootstrap-only status write that stored the failure (with
// the identity the attempt observed, possibly one its own clone
// installed) can be newer than the full write that stored the sites. Only
// a live sample decides: a restored failure is held to the same rules as
// one this manager saw, so the first poll that finds the target
// replicating, writable, or under another server_uuid than the recorded
// one resolves it, and the next bootstrap replaces it.
func (tm *TopologyManager) RestoreBootstrapFailure(rec *v1beta1.BootstrapFailureStatus) bool {
	if rec == nil {
		return false
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.bootstrapPhase != BootstrapPhaseNone {
		return false
	}
	if rec.Site != "" && tm.getSite(rec.Site) == nil {
		return false
	}
	tm.bootstrapPhase = BootstrapPhaseFailed
	tm.bootstrapFailureResolved = false
	tm.bootstrapSource = rec.Source
	tm.bootstrapFailedTarget = rec.Site
	tm.bootstrapFailedServerUUID = rec.ServerUUID
	tm.bootstrapFailedAt = time.Time{}
	if rec.FailedAt != nil {
		tm.bootstrapFailedAt = rec.FailedAt.Time
	}
	tm.bootstrapErr = nil
	if rec.Message != "" {
		tm.bootstrapErr = errors.New(rec.Message)
	}
	return true
}

// carryBootstrapFailure takes over the standing bootstrap failure of the
// manager this one replaces in the same process (a spec or credential
// change), which is newer than the status this manager was started from.
// It reports whether prev held one to carry.
func (tm *TopologyManager) carryBootstrapFailure(prev *TopologyManager) bool {
	if prev == nil || prev == tm {
		return false
	}
	rec := prev.BootstrapFailure()
	if rec == nil {
		return false
	}
	return tm.RestoreBootstrapFailure(rec)
}
