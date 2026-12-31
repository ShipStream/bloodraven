package sidecar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// Fencer abstracts MySQL operations needed by the fencing monitor.
// cloneDetector is implemented by Fencers that can tell whether a CLONE
// statement is executing on the server.
type cloneDetector interface {
	CloneInProgress(ctx context.Context) (bool, error)
}

type Fencer interface {
	IsReadOnly(ctx context.Context) (bool, error)
	IsSuperReadOnly(ctx context.Context) (bool, error)
	// FenceSuperReadOnly sets super_read_only ON as
	// internalmysql.FenceSuperReadOnly does: no write to a read-only
	// server that runs a master key rotation (DeferredRotation), a write
	// bounded by a 2s server-side lock wait otherwise, and the outcome
	// typed. Safety nets use FencePrecautionary; the watchdog and the
	// fence rules FenceRequired.
	FenceSuperReadOnly(ctx context.Context, mode internalmysql.FenceMode) (internalmysql.FenceOutcome, error)
	KillConnections(ctx context.Context) (int, error)
}

// FencingMonitor polls Bloodraven and every peer sidecar, and self-
// fences (sets super_read_only=ON) a writable MySQL when one of these
// holds:
//
//  1. Topology mismatch: the operator-authoritative active site
//     disagrees with this sidecar's own site. Fires immediately,
//     regardless of lease timing. Closes the "stale primary returns
//     after a failover while the operator is unreachable to it but
//     reachable to the peer" gap (WISHLIST item #4).
//
//     The view may also name the pod of the active site the operator last
//     observed writable (ActiveSiteAnswer.ActivePod). A view that names
//     this site and another pod of it fences this pod the same way
//     (activePodMismatch): it is the old pod of a replaced primary, or a
//     replacement the operator has not promoted (issue #394).
//
//  2. Demotion: the operator's view (direct, or relayed by a peer) names
//     this site in its demotion set (ActiveSiteAnswer.Demotes): an
//     emergency failover is moving away from it. The operator publishes
//     that before it promotes anything, so the old primary fences before
//     the peer can be writable (issue #316). Every member of the set fences;
//     the other sites relay it.
//
//  3. Operator lease (topology mode): no operator answer naming this site
//     (and this pod, or no pod) active and not demoting it, directly or
//     relayed by a peer, for longer than leaseTimeout,
//     unless every peer reports that it cannot reach the operator either
//     (an operator outage, during which nothing can be promoted, so the
//     primary keeps serving). A reachable peer alone no longer keeps the
//     site writable: the operator may be promoting that peer.
//
//  4. Lease expiry (lease-only mode, without topology): both the operator
//     AND every peer are unreachable beyond leaseTimeout.
//
// Topology-aware fencing (rules 1 to 3) is only active when mySite,
// namespace, and group are all non-empty AND a TopologyCache is attached;
// rule 3 also needs the operator's address. Otherwise the monitor degrades
// to rule 4, which matches historical behavior and keeps single-site test
// harnesses simple.
//
// When the fence must be in place and its super_read_only write does not
// land, the monitor kills mysqld (WithKiller): a hung or stopped mysqld
// would otherwise run its clients' queued statements the moment it
// resumes, before any SQL fence (issue #318). The watchdog (RunWatchdog)
// does the same on its own goroutine within FenceTiming.FenceBudget, so the
// operator can rely on that bound whatever the main loop is waiting on.
//
// With WithSafetyNet, the monitor also finishes the startup safety net
// when startup could not, and re-applies it after a long MySQL outage
// (see resolveSafetyNet). Every MySQL call and every HTTP request in a
// tick is bounded, so a hung mysqld costs the loop a few seconds per tick
// and never stops it.
//
// Beside the tick, the operator watch (RunOperatorWatch) asks the operator
// every second while the operator may be failing over away from this site,
// so a demotion arrives, and the proof of the fence leaves, within about a
// second; learning a demotion runs the watchdog at once. Reports name the
// pod and echo the demotion's token once a fence is confirmed after it
// (protocol 3). After SIGTERM (BeginTermination) the monitor keeps fencing
// until it has reported that its pod's mysqld stopped.
type FencingMonitor struct {
	mysql          Fencer
	killer         MySQLDKiller
	bloodravenAddr string
	peerAddrs      []string
	checkInterval  time.Duration
	leaseTimeout   time.Duration
	timing         FenceTiming

	// mu guards the state the watchdog and the HTTP server read: the lease
	// timestamps, the peer reports, the operator's reachability, what the
	// monitor knows of mysqld, and safetyNetPending. Fields written only by
	// the monitor goroutine and read by nobody else are not guarded. Tests
	// that drive Check or evaluate directly may set guarded fields without
	// it while nothing else runs.
	mu               sync.Mutex
	lastBloodravenOK time.Time
	// leaseAnchor is the latest moment of an operator answer that rearm
	// may run the lease from (noteLeaseAnchorLocked): every renewal by
	// the operator's word (a direct answer, a relay, the startup answer,
	// the watch) and every accepted direct answer that neither demotes
	// this site nor names another pod of it (answerAnchorsLease). Never a
	// grant of the monitor's own (the startup grace, rearm itself).
	leaseAnchor time.Time
	lastPeerOK  map[string]time.Time
	peers       map[string]*peerState
	// operatorReachable is whether the latest /active-site request was
	// answered (true before the first); reachableSince is the start of the
	// current run of answered requests: the first answered one after a
	// failure, or the process's start. After a failure an answer of an
	// operator that has not classified its sites yet starts no run
	// (ActiveSiteAnswer.endsOutage).
	operatorReachable bool
	reachableSince    time.Time
	// lastSeenWritable is true when the latest answered probe said
	// read_only=OFF. A failed probe leaves it as it was: a mysqld that hung
	// while writable may still commit. killArmed allows one kill until
	// mysqld answers again, so a mysqld that is slow to start after a kill
	// is not killed again. fenceState and fenceStateAt are the FenceReport.
	lastSeenWritable bool
	killArmed        bool
	fenceState       FenceState
	fenceStateAt     time.Time
	// writableSeenAt is the start of the latest probe recorded that read
	// MySQL writable. A read-only observation from a probe that started
	// before it (the watchdog's deferral, answered after a newer evaluate
	// read) is older than that read and is not recorded over it.
	writableSeenAt time.Time
	// proofGen is the demotion generation (demoteGen) that was current
	// when the operation that last confirmed a proving fenceState began: a
	// fence write or a super_read_only read, a kill, or a /proc scan that
	// found the killed mysqld gone. A demotion's token is echoed only for a
	// proof whose generation is still current, so an operation that began
	// before the monitor learned the demotion (a fence write whose answer
	// was delayed past a withdrawal and a new publication) never answers it.
	// fenceStateAt of a killed or absent state is also refreshed by weaker
	// evidence (a failed probe without a /proc check), which does not touch
	// proofGen. A fenced state is dated only by a read of super_read_only
	// itself, or a write it confirmed: a read_only=ON answer keeps it, with
	// its time, and any read that finds super_read_only OFF withdraws it
	// (noteFenceDownLocked).
	proofGen uint64
	// proofEnded: the operation that last confirmed a proving fenceState
	// began after the promotion sessions were ended under proofGen
	// (promotion_sessions.go). promoEnd is the latest such end (guarded
	// by mu; the ends run under writeMu).
	proofEnded bool
	promoEnd   promoEndRecord
	// promoEp is the fence episodes that owe an end of the promotion
	// sessions, and lastOperatorAnswer when the latest /active-site
	// request was answered (both guarded by mu; promotion_sessions.go).
	promoEp            promoEpisodeState
	lastOperatorAnswer time.Time

	// liftCheck is set while evaluate asks the operator again after MySQL
	// turned writable under a demotion of this site that this monitor had
	// proven fenced (recheckOperatorAfterLift); liftCheckGen is demoteGen
	// then. While both hold the watchdog leaves the fence to evaluate, which
	// decides on the operator's fresh answer within one request timeout.
	liftCheck    bool
	liftCheckGen uint64
	// liftSeenAt is when evaluate read MySQL writable under that demotion
	// (guarded by mu): the moment it must fence if the demotion stands.
	// The watchdog's fence or kill lands within the published fence
	// budget of it, the recheck's hold included (Sol-3); zero when no such
	// lift is pending.
	liftSeenAt time.Time

	// probeFailed is whether the monitor's latest read_only probe failed,
	// and probeTimedOut whether it failed by running out of time (a hung
	// mysqld) rather than by a refused connection (a stopped or booting
	// one). Both clear when a probe answers.
	probeFailed   bool
	probeTimedOut bool

	// refusedSpareReason and refusedSpareGen name the fence reason and
	// demotion generation under which the watchdog last spared a mysqld
	// that refused its fence write (spareRefusedMySQLD), so the line is
	// logged once per demotion and reason. Cleared when a fence write lands.
	refusedSpareReason string
	refusedSpareGen    uint64

	// killedProcs are the mysqld processes this monitor's latest kill
	// signalled, and killTracked whether that kill could name them
	// (MySQLDProcessLister). A mysqld running afterwards that is not one of
	// them started after the kill and booted read_only=ON: the monitor does
	// not kill it again (restartedAfterKill below), but reports unknown,
	// not killed, while it runs. Cleared when MySQL answers. restartNoted
	// limits the log line to one per kill. killSeq counts the kills, so a
	// /proc scan that a newer kill overtook does not commit its result.
	// killGen is the demotion generation the kill was made under: the
	// exception for a mysqld started after the kill holds only while that
	// publication stands.
	//
	// restartedAfterKill is set while such a mysqld runs (and has not
	// answered): it disarms the watchdog and the kill, so the restarted
	// mysqld is not killed again under the same publication, but it is no
	// evidence: the report says unknown until the restarted mysqld answers
	// and is fenced, or no mysqld runs. killState is the state the kill
	// reported (killed or absent), restored when no mysqld runs any more.
	killedProcs        []MySQLDProcess
	killTracked        bool
	killGen            uint64
	killState          FenceState
	killSeq            uint64
	restartedAfterKill bool
	restartNoted       bool

	// operatorProtocol is the FenceProtocol of the latest operator answer
	// (the startup request's, the tick's or the operator watch's); 0 before
	// the first. operatorProtocolSeq is the sequence number (nextViewSeq) of
	// the request that answer came from (0: the startup request), so a
	// delayed answer to an earlier request cannot overwrite a newer one's
	// protocol. The operator watch runs only for an operator that speaks
	// protocol 3: an older one would count its extra requests as the
	// sidecar having been served the operator's view (its served deadline).
	operatorProtocol    int
	operatorProtocolSeq uint64

	// demoteKnown is whether the cached view demotes this site, with
	// demoteToken its token ("" from an operator before protocol 3).
	// demoteGen counts the changes of that pair (a publication learned, or
	// the demotion gone); proofs are bound to it (proofGen).
	demoteKnown bool
	demoteToken string
	demoteGen   uint64

	// Termination (BeginTermination). termDone is closed when the sidecar
	// may stop.
	term     terminationState
	termDone chan struct{}

	// viewMu serializes every change the monitor makes to the topology
	// cache (the tick's operator answer, the operator watch, peer views,
	// rearm) and the demotion state derived from it, so an older answer
	// never overwrites a newer one. viewSeq numbers /active-site requests in
	// the order they are sent; viewApplied is the latest whose answer was
	// written to the cache. Lock order: viewMu, then mu.
	viewMu      sync.Mutex
	viewSeq     uint64
	viewApplied uint64
	// cachedDemotes holds, by site, each tokened member (of any site) of
	// the cache's demotion set, with viewSeq when the monitor first saw that
	// membership there: requests numbered after it were sent after the
	// monitor knew of it. Guarded by viewMu.
	cachedDemotes map[string]cachedDemotion
	// clearedOwnToken is the token of the latest demotion of this site that
	// a later answer cleared from the cache (withdrawn or superseded), so a
	// late answer still carrying it does not demote the site again.
	// Guarded by viewMu.
	clearedOwnToken string

	// pod is this sidecar's pod name (WithPod), reported with protocol 3.
	pod string

	// wdWake runs the watchdog at once (a demotion of this site was just
	// learned); watchWake runs the operator watch at once (a proof or a
	// termination to report). Both hold one pending signal.
	wdWake    chan struct{}
	watchWake chan struct{}

	// fenced is written by the monitor and watchdog goroutines and read by
	// the sidecar HTTP handler that reports self-fenced state, so it is
	// atomic rather than a plain bool. fencePending is monitor-goroutine-
	// only: it records an ambiguous SET whose confirmation probe also
	// failed, so a later tick can resolve the outcome without attributing
	// an older process's fence to this monitor.
	fenced       atomic.Bool
	fencePending bool
	// writeMu serializes the fence writes of the monitor and the watchdog.
	// killMu serializes kills (the monitor, the watchdog, termination), so
	// two of them cannot both find a kill armed before either records it.
	// Lock order: writeMu, then killMu, then mu.
	writeMu    sync.Mutex
	killMu     sync.Mutex
	logger     *slog.Logger
	httpClient *http.Client
	clock      clock.Clock
	// opClient is the client of every request to the operator's
	// /active-site (the tick's, the operator watch's and the startup safety
	// net's): it carries the aux token and follows no redirect. httpClient
	// serves the peers and never carries the token.
	opClient *operatorClient

	// Topology-aware fields. Populated by WithTopology; zero values
	// disable rules 1 to 3 above. mySite/namespace/group are the identity
	// this sidecar uses when hitting the operator's /active-site
	// endpoint and when comparing against the cached authoritative
	// answer.
	mySite    string
	namespace string
	group     string
	topology  *TopologyCache

	// operatorAnswered, operatorActiveSite, operatorActivePod and
	// operatorDemotes record what the operator itself, not a peer relay,
	// said on this tick's /active-site poll. Check resets them each tick.
	// The deferred safety net trusts only this direct answer, as
	// RunSafetyNet does at startup.
	operatorAnswered   bool
	operatorActiveSite string
	operatorActivePod  string
	// namedActive: the operator's latest answer that named an active site
	// named this pod (terminationState.wasActive). Guarded by mu.
	namedActive     bool
	operatorDemotes []Demotion
	// operatorAccepted: this tick's answer accepted the report it replies
	// to (ActiveSiteAnswer.ReportAccepted). The deferred safety net clears
	// the fence only on such an answer: the operator accounts for a clear
	// it let start (its safety-net clear bound) only from a report it
	// recorded.
	operatorAccepted bool
	// operatorSawSafetyNet records the report this tick's applied answer
	// replied to. A recovery probe can arm the net after the request.
	operatorSawSafetyNet bool
	// operatorAnswerSeq and operatorAnswerAt are the request sequence
	// number and the time of this tick's applied answer: resetView restores
	// a demotion from it only while no newer view replaced it (Sol-3).
	operatorAnswerSeq uint64
	operatorAnswerAt  time.Time

	// Deferred safety net, populated by WithSafetyNet. safetyNetPending
	// (guarded by mu) means the startup guarantee (super-fenced unless the
	// operator confirms this site is active) is not established yet:
	// RunSafetyNet could not reach MySQL, MySQL has since been unreachable
	// long enough to have restarted, or the monitor killed mysqld.
	// mysqlDownSince is when the current run of failed MySQL probes began,
	// and is zero while MySQL answers.
	safetyNetClearer SuperReadOnlyClearer
	safetyNetPending bool
	mysqlDownSince   time.Time

	// sawReadOnly is true when the latest MySQL probe answered read_only=ON
	// and no probe has failed since. A writable answer after it is an
	// operator promotion (only an actor with SUPER clears read_only), which
	// evaluate treats like the restore after a self-fence. A failed probe
	// clears it: mysqld may have restarted, and a restart is not a
	// promotion, even when it comes back writable (a pod that predates the
	// read_only=ON boot flag). Monitor goroutine only.
	sawReadOnly bool

	// heartbeat is the f.clock reading, in Unix nanoseconds, of the loop's
	// latest progress: Run's start and the start and end of every Check.
	// It is zero until the loop starts, and atomic because /livez reads it.
	heartbeat atomic.Int64

	// wdBusySince is when the watchdog first found the monitor holding
	// writeMu while a fence is required. Watchdog goroutine only.
	wdBusySince time.Time

	// Master key rotations (guarded by mu). ownRotations counts the
	// rotations this sidecar's keyring agent runs (BeginRotation), and
	// ownRotationSince is when the first of them started. deferredSessions
	// are the rotation sessions the latest fence attempt deferred or timed
	// out behind; nil once an attempt found none, and once no fence is
	// owed behind them any more (settleDeferralsLocked). netDeferLogged and
	// fenceDeferLogged (with fenceDeferReason) are the sessions the safety
	// net and the fence rules last logged a deferral for, so each logs
	// once per rotation.
	ownRotations     int
	ownRotationSince time.Time
	deferredSessions []uint64
	netDeferLogged   []uint64
	fenceDeferLogged []uint64
	fenceDeferReason string
	// fenceOwed: a required fence (the watchdog's, or a fence rule's on
	// the monitor's tick) was deferred, or timed out, behind a rotation
	// and has not landed since. It arms the watchdog's write (not its
	// kill) every second while a fence reason stands, so the fence is
	// raised once the rotation ends whether the server stays read-only or
	// turns writable. Cleared by a proof, a kill, a rearm, or the fence
	// reason's end. owedFailLogged limits the line of a retried write that
	// failed on a read-only server to one per episode.
	fenceOwed      bool
	owedFailLogged bool

	// graceWithheld (guarded by mu): the startup safety net read the
	// server writable and could not confirm its fence, so SeedStartupGrace
	// grants no lease grace (WithholdStartupGrace).
	graceWithheld bool
}

// peerState is what the monitor last heard from one peer.
type peerState struct {
	// attestedAt is the start of the tick whose answer from this peer said
	// it cannot reach the operator, and carried no demotion of this site.
	// Zero when the peer's latest answer did not, or predates protocol 2.
	// A missed answer leaves it as it was.
	attestedAt time.Time
	// site, fence and fenceAt are the peer's own report from its latest
	// protocol 2 answer; fenceAt is when its state was last confirmed, on
	// this sidecar's clock (the request's start, less the reported age).
	// pod is the peer's pod name from protocol 3 on.
	site    string
	pod     string
	fence   FenceState
	fenceAt time.Time
	// cannotAttest: the latest ping of this peer was not answered, or by a
	// sidecar before protocol 2, so the peer would not attest an operator
	// outage (attestedLocked). False before the first ping.
	cannotAttest bool
	// failing: its latest answer said that its MySQL is down or that it
	// terminates (PeerPing.MySQLDown). It may not attest much longer.
	failing bool
}

// SuperReadOnlyClearer is the one write the deferred safety net needs
// beyond Fencer: restoring writability when the operator confirms this
// site is active, as RunSafetyNet's last step does.
type SuperReadOnlyClearer interface {
	ClearSuperReadOnly(ctx context.Context) error
}

const (
	// MySQLProbeTimeout bounds each read the monitor issues against local
	// MySQL. A hung mysqld (SIGSTOP, long crash recovery, a CLONE restart)
	// costs one bounded probe per tick, never the loop.
	MySQLProbeTimeout = 5 * time.Second

	// httpRequestTimeout bounds each operator and peer request on the
	// monitor goroutine, whatever http.Client was injected.
	httpRequestTimeout = 2 * time.Second

	// fenceWriteTimeout bounds a super_read_only write or clear issued by
	// the monitor goroutine.
	fenceWriteTimeout = 5 * time.Second

	// evictionTimeout bounds the eviction of application sessions after a
	// fence has landed.
	evictionTimeout = 15 * time.Second

	// evaluateNoFenceMax is the longest a tick's MySQL work takes when it
	// does not fence: the read_only probe, then one super_read_only probe
	// and one write with its confirming read (the safety net, or an
	// ambiguous fence being resolved).
	evaluateNoFenceMax = 2*MySQLProbeTimeout + fenceWriteTimeout + fenceProbeTimeout

	// evaluateTimeout caps all MySQL work in one tick, eviction included.
	// Each step has its own shorter bound too; the cap keeps a tick bounded
	// if a later change adds a step.
	evaluateTimeout = evaluateNoFenceMax + evictionTimeout

	// deferredSafetyNetAnswerMaxAge is the oldest operator answer the
	// deferred safety net clears the fence on, from its arrival to the
	// start of the clear: a tick's peer pings, which follow the answer, and
	// its two MySQL reads before the clear. A tick that took longer (a
	// write lock held elsewhere, a step added later) asks again on the next
	// one instead, so DeferredSafetyNetClearBound holds whatever the tick
	// did in between.
	deferredSafetyNetAnswerMaxAge = httpRequestTimeout + 2*MySQLProbeTimeout

	// safetyNetOutageRearm is how long MySQL must stay unreachable before
	// the monitor re-arms the startup safety net. A mysqld gone this long
	// may have restarted. It boots read_only=ON, which stops application
	// users but not SUPER clients, and a pod that predates that flag boots
	// writable; the safety net adds super_read_only unless the operator
	// confirms this site is active. While sidecar liveness probed MySQL, an
	// outage this long (three failed 10s probes) restarted the sidecar and
	// re-ran the safety net as a side effect. The re-arm keeps that
	// protection without the restart, and without the gap in which no
	// fencing agent runs.
	safetyNetOutageRearm = 30 * time.Second

	// maxPeerPingBody bounds how much of a /peer/ping answer is read.
	maxPeerPingBody = 64 << 10
)

// DeferredSafetyNetClearBound bounds how long after the operator served an
// answer to a request whose report had the deferred safety net armed
// (SidecarReport.SafetyNetPending) a clear of the fence that answer allowed
// may still start and land: the request's timeout (a later answer is
// abandoned), the oldest answer the safety net clears on
// (deferredSafetyNetAnswerMaxAge), and the clear's own timeout.
const DeferredSafetyNetClearBound = httpRequestTimeout + deferredSafetyNetAnswerMaxAge + fenceWriteTimeout

// NewFencingMonitor creates a new FencingMonitor.
func NewFencingMonitor(
	mysql Fencer,
	bloodravenAddr string,
	peerAddrs []string,
	checkInterval time.Duration,
	leaseTimeout time.Duration,
	logger *slog.Logger,
) *FencingMonitor {
	return NewFencingMonitorFull(mysql, bloodravenAddr, peerAddrs, checkInterval, leaseTimeout, logger, clock.RealClock{}, nil)
}

// NewFencingMonitorFull creates a FencingMonitor with all injectable dependencies.
// Pass nil for httpClient to use a default client with a 2s timeout.
func NewFencingMonitorFull(
	mysql Fencer,
	bloodravenAddr string,
	peerAddrs []string,
	checkInterval time.Duration,
	leaseTimeout time.Duration,
	logger *slog.Logger,
	clk clock.Clock,
	httpClient *http.Client,
) *FencingMonitor {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 2 * time.Second}
	}
	// Filter empty entries so the monitor does not treat "" as a peer
	// that will never answer and keep the primary fenced forever.
	var cleaned []string
	for _, p := range peerAddrs {
		if p != "" {
			cleaned = append(cleaned, p)
		}
	}
	peers := make(map[string]*peerState, len(cleaned))
	for _, p := range cleaned {
		peers[p] = &peerState{}
	}
	return &FencingMonitor{
		mysql:          mysql,
		bloodravenAddr: bloodravenAddr,
		peerAddrs:      cleaned,
		checkInterval:  checkInterval,
		leaseTimeout:   leaseTimeout,
		timing:         FenceTiming{LeaseTimeout: leaseTimeout, CheckInterval: checkInterval, Peers: len(cleaned)},
		logger:         logger,
		clock:          clk,
		httpClient:     httpClient,
		opClient:       newOperatorClient(httpClient, auxTokenFile(), logger, clk.Now),
		lastPeerOK:     make(map[string]time.Time, len(cleaned)),
		peers:          peers,
		// Before the first /active-site request nothing says the operator
		// is down: a peer that asks during startup (the HTTP server starts
		// before the safety net) must not read an outage attestation.
		operatorReachable: true,
		termDone:          make(chan struct{}),
		wdWake:            make(chan struct{}, 1),
		watchWake:         make(chan struct{}, 1),
	}
}

// WithAuxTokenFile sets the file the aux token is read from on each operator
// request (BLOODRAVEN_AUX_TOKEN_FILE by default). For tests. Call before
// Run. Returns the receiver for chaining.
func (f *FencingMonitor) WithAuxTokenFile(path string) *FencingMonitor {
	f.opClient.tokenFile = path
	return f
}

// OperatorReport is what the operator last said about this sidecar's
// reports (/status operatorReport); nil before the first answer of an
// operator that authenticates them.
func (f *FencingMonitor) OperatorReport() *OperatorReportStatus {
	return f.opClient.reportStatus()
}

// WithPod sets the pod name this sidecar reports to the operator and its
// peers (protocol 3), so fence evidence is bound to this pod rather than to
// its site. Call once before Run. Returns the receiver for chaining.
func (f *FencingMonitor) WithPod(pod string) *FencingMonitor {
	f.pod = pod
	return f
}

// WithTopology enables topology-aware fencing. Call once after
// construction and before Run. Returns the receiver so it can be
// chained off NewFencingMonitor(...).
//
// mySite, namespace, and group identify this sidecar to the
// operator's /active-site endpoint. cache is shared with the sidecar
// HTTP server so peers can relay the view through /peer/ping and
// /peer/active-site. Passing "" for any identity field, or nil for cache,
// leaves topology-aware fencing disabled and the monitor continues to use
// the lease-expiry rule only.
func (f *FencingMonitor) WithTopology(mySite, namespace, group string, cache *TopologyCache) *FencingMonitor {
	f.mySite = mySite
	f.namespace = namespace
	f.group = group
	f.topology = cache
	return f
}

// WithKiller lets the monitor kill mysqld when a required fence does not
// land. Without it such a fence is reported as failed (FenceStateFailed).
func (f *FencingMonitor) WithKiller(k MySQLDKiller) *FencingMonitor {
	f.killer = k
	return f
}

// topologyEnabled reports whether the monitor has everything it
// needs to fetch and compare authoritative topology state.
func (f *FencingMonitor) topologyEnabled() bool {
	return f.topology != nil && f.mySite != "" && f.namespace != "" && f.group != ""
}

// operatorLease reports whether rule 3 (the operator lease) replaces
// rule 4: topology is enabled and there is an operator to hold it from.
func (f *FencingMonitor) operatorLease() bool {
	return f.topologyEnabled() && f.bloodravenAddr != ""
}

// Reasons the monitor must fence a writable MySQL (fenceReason).
const (
	fenceReasonMismatch = "topologyMismatch"
	fenceReasonDemoted  = "demoted"
	// fenceReasonActivePodMismatch: the view names this site active and
	// another pod of it (ActiveSiteAnswer.ActivePod).
	fenceReasonActivePodMismatch = "activePodMismatch"
	fenceReasonOperatorLost      = "operatorLeaseExpired"
	fenceReasonLeaseExpired      = "leaseExpired"
)

// fenceReason returns why a writable MySQL must be fenced now, or "".
func (f *FencingMonitor) fenceReason(now time.Time) string {
	if f.topologyEnabled() {
		snap := f.topology.Snapshot()
		if snap.ActiveSite != "" && snap.ActiveSite != f.mySite {
			return fenceReasonMismatch
		}
		if snap.ActiveSite == f.mySite && !PodMatches(snap.ActivePod, f.pod) {
			return fenceReasonActivePodMismatch
		}
		if _, member := snap.DemotionOf(f.mySite); member {
			return fenceReasonDemoted
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.operatorLease() {
		if now.Sub(f.lastBloodravenOK) <= f.leaseTimeout || f.attestedLocked(now) {
			return ""
		}
		return fenceReasonOperatorLost
	}
	bloodravenDown := now.Sub(f.lastBloodravenOK) > f.leaseTimeout
	// Peers: if no peers are configured, treat peers as "down" so the
	// operator-only signal drives fencing. Otherwise require *every*
	// peer to be silent beyond the lease.
	peersDown := true
	if len(f.peerAddrs) > 0 {
		latest := f.latestPeerSeenLocked()
		peersDown = latest.IsZero() || now.Sub(latest) > f.leaseTimeout
	}
	if bloodravenDown && peersDown {
		return fenceReasonLeaseExpired
	}
	return ""
}

// attestedLocked reports whether every peer recently reported that it
// cannot reach the operator either. With no peers nothing attests.
func (f *FencingMonitor) attestedLocked(now time.Time) bool {
	if len(f.peerAddrs) == 0 {
		return false
	}
	ttl := f.timing.AttestationTTL()
	for _, addr := range f.peerAddrs {
		p := f.peers[addr]
		if p == nil || p.attestedAt.IsZero() || now.Sub(p.attestedAt) > ttl {
			return false
		}
	}
	return true
}

// WithSafetyNet enables the deferred startup safety net. Call once after
// WithTopology and before Run. Returns the receiver for chaining.
//
// With it enabled, the monitor keeps RunSafetyNet's guarantee past the
// point where startup could establish it: MySQL stays super-fenced unless
// the operator confirms this site is active. ArmSafetyNet hands over a
// startup check that did not settle, and an outage of
// safetyNetOutageRearm or longer re-arms the check. It needs the same
// identity and operator address RunSafetyNet does, and stays disabled
// without them.
func (f *FencingMonitor) WithSafetyNet(clearer SuperReadOnlyClearer) *FencingMonitor {
	f.safetyNetClearer = clearer
	return f
}

func (f *FencingMonitor) safetyNetEnabled() bool {
	return f.safetyNetClearer != nil && f.bloodravenAddr != "" && f.topologyEnabled()
}

// ArmSafetyNet records that the startup safety net did not settle (the
// initial fence or the active-site clear was not confirmed), so the monitor
// finishes it once MySQL answers. Call before Run, from the goroutine that
// starts Run. It is a no-op while the safety net is disabled.
func (f *FencingMonitor) ArmSafetyNet() {
	if f.safetyNetEnabled() {
		f.mu.Lock()
		f.safetyNetPending = true
		// The startup fence did not land, so mysqld may be writable and
		// unresponsive: allow one kill if it must be fenced.
		f.killArmed = true
		f.mu.Unlock()
	}
}

// ArmSafetyNetBooting records that the startup safety net did not settle
// because mysqld refused connections (still booting with --read-only=ON).
// It leaves killArmed false so the watchdog does not SIGKILL a booting
// standby mysqld before it finishes initializing.
func (f *FencingMonitor) ArmSafetyNetBooting() {
	if f.safetyNetEnabled() {
		f.mu.Lock()
		f.safetyNetPending = true
		f.mu.Unlock()
	}
}

// ArmSafetyNetDeferred records that the startup safety net did not fence
// because the server reads read_only=ON and runs a master key rotation
// (internalmysql.FenceDeferredRotation): the monitor raises the fence once
// the rotation has ended, unless the operator confirms this site active.
// No kill is armed: the server takes no application writes. Call before
// Run, from the goroutine that starts it.
func (f *FencingMonitor) ArmSafetyNetDeferred(out internalmysql.FenceOutcome) {
	if !f.safetyNetEnabled() {
		return
	}
	f.observeMySQL(true)
	f.mu.Lock()
	f.safetyNetPending = true
	f.deferredSessions = slices.Clone(out.RotationSessions)
	f.netDeferLogged = slices.Clone(out.RotationSessions)
	f.mu.Unlock()
}

// ArmSafetyNetReadOnly records that the startup safety net did not fence
// a server it read read_only=ON (Server.SafetyNetReadOnly): its rotations
// could not be listed, so nothing was sent, or the write it sent failed.
// The monitor raises the fence on the first tick it can, unless the
// operator confirms this site active. No kill is armed, as for a deferral:
// the server takes no application writes, and a write retried behind a
// rotation that could not be listed may time out without the server ever
// having been writable. A later writable read or a demotion of this site
// arms the kill as always. Call before Run, from the goroutine that starts
// it.
func (f *FencingMonitor) ArmSafetyNetReadOnly() {
	if !f.safetyNetEnabled() {
		return
	}
	f.observeMySQL(true)
	f.mu.Lock()
	f.safetyNetPending = true
	f.mu.Unlock()
}

// ObserveWritable records that the safety net just cleared super_read_only on
// the confirmed active site, arming the watchdog immediately in case mysqld
// hangs before the first monitor probe.
func (f *FencingMonitor) ObserveWritable() {
	f.observeMySQL(false)
}

// SafetyNetPending reports whether the deferred safety net is armed.
func (f *FencingMonitor) SafetyNetPending() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.safetyNetPending
}

func (f *FencingMonitor) setSafetyNetPending(v bool) {
	f.mu.Lock()
	f.safetyNetPending = v
	f.settleDeferralsLocked()
	f.mu.Unlock()
}

func (f *FencingMonitor) beat() { f.heartbeat.Store(f.clock.Now().UnixNano()) }

// StallThreshold is how long the loop may go without progress before
// /livez reports it wedged. Every request and every MySQL call in a tick
// has its own timeout, so a healthy loop makes progress well inside this
// window even against a hung mysqld and unreachable peers. Exceeding it
// means a call ignored its context, and only a restart recovers from that.
func (f *FencingMonitor) StallThreshold() time.Duration {
	requests := 2 + 2*len(f.peerAddrs)
	maxCheck := time.Duration(requests)*httpRequestTimeout + evaluateTimeout
	return 2 * (f.checkInterval + maxCheck)
}

// LoopHealth reports how long ago the loop last made progress, and whether
// it has started. Safe to call from any goroutine.
func (f *FencingMonitor) LoopHealth() (sinceProgress time.Duration, started bool) {
	ns := f.heartbeat.Load()
	if ns == 0 {
		return 0, false
	}
	return f.clock.Now().Sub(time.Unix(0, ns)), true
}

// Stalled reports whether the loop started and then went longer than
// StallThreshold without progress. Safe to call from any goroutine.
func (f *FencingMonitor) Stalled() bool {
	since, started := f.LoopHealth()
	return started && since > f.StallThreshold()
}

// SeedStartupGrace stamps every reachability signal as seen right now, so
// the lease rules cannot fire until a full lease has elapsed since this
// call.
//
// Run does this before its first tick, which is the only thing that keeps a
// freshly started sidecar from fencing its own primary on tick one: an
// unseeded monitor reads a zero lastBloodravenOK, computes an unbounded
// silence, and self-fences immediately. Callers that drive Check directly
// instead of Run — deterministic harnesses — must call this first or they
// are testing a monitor no production process ever is.
//
// The grace does not extend the operator's view of this site's lease: the
// operator counts a sidecar's lease from the last answer it served, and a
// restarted sidecar cannot have been served one later than its start.
//
// After WithholdStartupGrace it seeds only the operator's reachability:
// the lease runs from the startup answer if that renewed it
// (NoteStartupAnswer), and is due at once otherwise; the next operator
// answer naming this site active renews it.
//
// SeedStartupGrace must not be called concurrently with Run or Check.
func (f *FencingMonitor) SeedStartupGrace(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.graceWithheld {
		// A server not known read-only whose startup fence did not land:
		// the lease runs from the last operator answer this process got
		// (the startup one, NoteStartupAnswer), not from its start.
		f.seedReachableLocked(now)
		return
	}
	f.lastBloodravenOK = now
	for _, addr := range f.peerAddrs {
		f.lastPeerOK[addr] = now
	}
	f.seedReachableLocked(now)
}

// seedReachableLocked starts the run of answered operator requests at the
// process's start: before its first request fails, this process has never
// reported the operator down to a peer, and its contact with the operator
// is counted from its start (operatorContactLostLocked).

// WithholdStartupGrace makes SeedStartupGrace grant no lease grace. The
// daemon calls it when the startup safety net could not confirm its fence
// and could not exclude that the server is writable
// (Server.StartupGraceWithheld): the grace is safe only for a server that
// is fenced or read-only, since a restarted sidecar's start is later than
// the last answer the operator served the site, so the grace would keep
// an unfenced writable server past the lease the operator counts. Call
// before Run, from the goroutine that starts it.
func (f *FencingMonitor) WithholdStartupGrace() {
	f.mu.Lock()
	f.graceWithheld = true
	f.mu.Unlock()
}

// NoteStartupAnswer applies the startup safety net's operator answer to
// the operator lease, by the rule the monitor's own answers follow
// (answerRenewsLease): an answer that names this site with this pod or no
// pod, does not demote it, and (naming no pod) accepted its report renews
// the lease from sent, the moment the startup request was sent. The
// operator counts this pod's lease from that answer, which it served no
// earlier. It grants nothing beyond what the answer renews, so it matters
// when the startup grace is withheld: a confirmed primary whose startup
// fence did not land keeps its lease from the operator's word, and is not
// fenced (or killed) by the lease rule before the monitor's first answer.
// Call before Run, from the goroutine that starts it.
func (f *FencingMonitor) NoteStartupAnswer(a ActiveSiteAnswer, sent time.Time) {
	if !f.operatorLease() || !f.answerRenewsLease(a) {
		return
	}
	f.mu.Lock()
	if sent.After(f.lastBloodravenOK) {
		f.lastBloodravenOK = sent
	}
	f.noteLeaseAnchorLocked(sent)
	f.mu.Unlock()
}
func (f *FencingMonitor) seedReachableLocked(since time.Time) {
	if f.lastOperatorAnswer.IsZero() {
		f.lastOperatorAnswer = since
	}
	if f.reachableSince.IsZero() {
		f.operatorReachable = true
		f.reachableSince = since
	}
}

// SetRunningSinceForSim makes the monitor report that its operator
// requests have all been answered since t, as a sidecar that was running
// before a deterministic simulation started would. Call before the first
// Check, and only from a simulation: a production sidecar's run starts at
// its own start.
func (f *FencingMonitor) SetRunningSinceForSim(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.operatorReachable = true
	f.reachableSince = t
}

// Run starts the fencing monitor loop. Blocks until ctx is cancelled.
func (f *FencingMonitor) Run(ctx context.Context) {
	f.SeedStartupGrace(f.clock.Now())
	f.beat()

	ticker := f.clock.NewTicker(f.checkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			f.Check(ctx)
		}
	}
}

// RunWatchdog runs WatchdogCheck every second, and at once when the monitor
// learns a demotion of this site, until ctx is cancelled. Start it after Run
// has seeded the startup grace.
func (f *FencingMonitor) RunWatchdog(ctx context.Context) {
	ticker := f.clock.NewTicker(watchdogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		case <-f.wdWake:
		}
		f.WatchdogCheck(ctx)
	}
}

// wake leaves one pending signal on a wake channel without blocking.
func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Check performs a single fencing check cycle. Exported for deterministic testing.
func (f *FencingMonitor) Check(ctx context.Context) {
	f.beat()
	defer f.beat()

	f.syncDemotionFromCache()
	start := f.clock.Now()
	f.operatorAnswered = false
	f.operatorActiveSite = ""
	f.operatorActivePod = ""
	f.operatorDemotes = nil
	f.operatorAccepted = false
	f.operatorSawSafetyNet = false
	f.operatorAnswerSeq, f.operatorAnswerAt = 0, time.Time{}
	if f.operatorLease() {
		// The /active-site answer is the operator contact rule 3 counts;
		// /healthz answers from any operator replica, leader or not.
		f.checkActiveSite(ctx)
	} else {
		f.checkBloodraven(ctx)
		if f.topologyEnabled() {
			f.checkActiveSite(ctx)
		}
	}
	if len(f.peerAddrs) == 1 {
		f.checkPeer(ctx, f.peerAddrs[0], start)
	} else if len(f.peerAddrs) > 1 {
		var wg sync.WaitGroup
		for _, addr := range f.peerAddrs {
			wg.Add(1)
			go func(peerAddr string) {
				defer wg.Done()
				f.checkPeer(ctx, peerAddr, start)
			}(addr)
		}
		wg.Wait()
	}
	f.evaluate(ctx)
}

func (f *FencingMonitor) checkBloodraven(ctx context.Context) {
	if f.bloodravenAddr == "" {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, httpRequestTimeout)
	defer cancel()
	url := fmt.Sprintf("http://%s/healthz", f.bloodravenAddr)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		f.logger.Warn("fencing: failed to create bloodraven request", "error", err)
		return
	}

	resp, err := f.httpClient.Do(req)
	if err != nil {
		f.logger.Debug("fencing: bloodraven unreachable", "addr", f.bloodravenAddr, "error", err)
		return
	}
	resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		f.mu.Lock()
		f.lastBloodravenOK = f.clock.Now()
		f.mu.Unlock()
	}
}

// checkPeer pings one peer. A protocol 2 peer answers with its PeerPing:
// its relayed view of the operator, whether it reaches the operator, and its
// own fence. A peer that predates it answers "pong", and its view is read
// from /peer/active-site when the operator did not answer this tick.
func (f *FencingMonitor) checkPeer(ctx context.Context, addr string, tickStart time.Time) {
	if addr == "" {
		return
	}
	var modern bool
	defer func() {
		f.mu.Lock()
		if ps := f.peers[addr]; ps != nil {
			ps.cannotAttest = !modern
		}
		f.mu.Unlock()
	}()

	reqCtx, cancel := context.WithTimeout(ctx, httpRequestTimeout)
	defer cancel()
	sent := f.clock.Now()
	url := fmt.Sprintf("http://%s/peer/ping", addr)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		f.logger.Warn("fencing: failed to create peer request", "peer", addr, "error", err)
		return
	}

	resp, err := f.httpClient.Do(req)
	if err != nil {
		f.logger.Debug("fencing: peer unreachable", "peer", addr, "error", err)
		return
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxPeerPingBody))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || readErr != nil {
		return
	}

	var ping PeerPing
	modern = json.Unmarshal(body, &ping) == nil && ping.Protocol >= FenceProtocolLease

	f.mu.Lock()
	f.lastPeerOK[addr] = f.clock.Now()
	ps := f.peers[addr]
	if ps == nil {
		ps = &peerState{}
		f.peers[addr] = ps
	}
	if !modern {
		ps.attestedAt, ps.failing = time.Time{}, false
		ps.site, ps.pod, ps.fence, ps.fenceAt = "", "", FenceStateUnknown, time.Time{}
		f.mu.Unlock()
		if f.topologyEnabled() && !f.operatorAnswered {
			f.checkPeerTopology(ctx, addr)
		}
		return
	}
	ps.failing = ping.MySQLDown
	ps.site = ping.Site
	ps.pod = ping.Pod
	ps.fence = ping.Fence.State
	ps.fenceAt = sent.Add(-time.Duration(ping.Fence.AgeMs) * time.Millisecond)
	demotesMe := false
	if ping.View != nil {
		_, demotesMe = ping.View.DemotionOf(f.mySite)
	}
	if !ping.OperatorReachable && !demotesMe {
		ps.attestedAt = tickStart
	} else {
		ps.attestedAt = time.Time{}
	}
	f.mu.Unlock()

	if ping.View != nil && f.topologyEnabled() {
		f.takePeerView(addr, *ping.View, sent)
	}
}

// takePeerView applies a peer's relayed view. A protocol 2 view that names
// this site active, with this pod or no pod, and does not demote it renews
// the operator lease from the moment the peer observed it; any view is
// adopted into the cache when the operator did not answer this tick and it
// is newer than the cache.
//
// The observation time is the request's start less the age the peer
// reports, so it is never later than the true one, whatever the two clocks
// read. A peer that sends no age is placed by its own clock, capped at now.
func (f *FencingMonitor) takePeerView(addr string, view TopologySnapshot, sent time.Time) {
	if view.ActiveSite == "" && len(view.Demotes) == 0 {
		return
	}
	observed := view.ObservedAt
	if view.AgeMs != nil {
		observed = sent.Add(-time.Duration(*view.AgeMs) * time.Millisecond)
	}
	if observed.IsZero() {
		return
	}
	// observedAt is the peer's clock. A view from our future (clock skew
	// or a forged response) would otherwise outrank every later view and
	// pin the cache, so it counts as observed now.
	if now := f.clock.Now(); observed.After(now) {
		observed = now
	}
	view.ObservedAt = observed

	if f.operatorLease() && view.Protocol >= FenceProtocolLease && f.relayRenewsLease(view) {
		f.mu.Lock()
		if observed.After(f.lastBloodravenOK) {
			f.lastBloodravenOK = observed
		}
		f.noteLeaseAnchorLocked(observed)
		f.mu.Unlock()
	}
	if f.operatorAnswered {
		return
	}
	if f.adoptPeerView(view) {
		f.logger.Info("fencing: adopted active-site view from peer",
			"peer", addr, "activeSite", view.ActiveSite, "observedAt", view.ObservedAt)
	}
}

// renewsLease reports whether an operator view renews this sidecar's
// operator lease: it does not name this site in its demotion set, and it
// names this site active with this pod or no pod. A direct answer
// (direct) also renews when it names no active site; a relayed one must
// name this site, as before.
//
// Audit of every assignment of lastBloodravenOK, the operator lease
// (issue #394): each one either comes from an answer addressed to this
// pod, or cannot let this pod write without the operator.
//
//   - SeedStartupGrace (startup grace): the startup safety net has already
//     set super_read_only, or read the server read-only, and clears it only
//     on the operator's direct word for this pod (RunSafetyNet,
//     resolveSafetyNet), so the grace keeps no unconfirmed pod writable; it
//     only spares a confirmed one a lease expiry before its first answer. A
//     server the safety net could not fence and may be writable gets no
//     grace (WithholdStartupGrace).
//   - NoteStartupAnswer: the startup request's own answer, by
//     answerRenewsLease, dated from the request's send.
//   - checkActiveSite (direct renewal) and takePeerView (relay renewal):
//     renewsLease, so only a pod the view addresses and only a site that
//     is not a member of the demotion set. The operator watch renews by the
//     same direct rule: from an answer that withdraws this site's membership
//     (applyOperatorAnswer), as the tick would from it, and from any other
//     that the tick would not drop, dated from the request's send
//     (renewFromWatch).
//   - rearm: only after MySQL turned writable, and only to leaseAnchor,
//     the latest answer that renewed the lease or anchors it
//     (answerAnchorsLease): the lift itself grants nothing, since a late
//     guarded clear or a human's write is no operator answer. Lease-only
//     mode (rule 4) rearms from now.
//   - checkBloodraven (/healthz): lease-only mode (rule 4) only, without
//     topology, where no answer names a site or a pod.
func (f *FencingMonitor) renewsLease(activeSite, activePod string, demotes []Demotion, direct bool) bool {
	if _, member := demotionOf(demotes, f.mySite); member {
		return false
	}
	if activeSite == "" {
		return direct
	}
	return activeSite == f.mySite && PodMatches(activePod, f.pod)
}

// relayRenewsLease reports whether a relayed operator view renews this
// sidecar's lease: renewsLease, and, for a view of an answer the operator
// did not accept (TopologySnapshot.Unaccounted), only when it names this
// pod. The operator accounts for a relayed renewal of every pod of a site
// (the unheard-pod bound) only from an answer to a request it accepted.
func (f *FencingMonitor) relayRenewsLease(view TopologySnapshot) bool {
	if !f.renewsLease(view.ActiveSite, view.ActivePod, view.Demotes, false) {
		return false
	}
	return !view.Unaccounted || (view.ActivePod != "" && view.ActivePod == f.pod)
}

// answerRenewsLease reports whether a direct operator answer renews this
// sidecar's lease: renewsLease, and, for an answer to a report the operator
// did not accept, only when it names this site and this pod. The operator
// counts every answer that names a pod as that pod's renewal, whoever
// asked; an answer that names no pod it counts for the asking pod only when
// it recorded the request.
func (f *FencingMonitor) answerRenewsLease(a ActiveSiteAnswer) bool {
	if !f.renewsLease(a.ActiveSite, a.ActivePod, a.Demotes, true) {
		return false
	}
	if a.ReportAccepted() {
		return true
	}
	return a.ActiveSite == f.mySite && f.pod != "" && a.ActivePod == f.pod
}

// answerAnchorsLease reports whether a direct operator answer is one rearm
// may run the lease from (leaseAnchor): one that renews it, or an accepted
// one that does not demote this site and names another site active. Such
// an answer renews nothing, but it was served before any demotion of this
// site that it does not list: every answer the operator serves while this
// site is a member of the demotion set lists it, and the fence gate bounds
// a member's lease from the moment it became one (the demotion's time plus
// the request timeout and the lease). So a lift that follows it (the
// target of a planned failover or a handoff is lifted while the answers
// still name the source) keeps a lease the gate has counted. An answer
// that names another pod of this site anchors nothing: the operator
// counts this pod's lease from its own renewals then (the re-assert's and
// the promotion's pod checks).
func (f *FencingMonitor) answerAnchorsLease(a ActiveSiteAnswer) bool {
	if f.answerRenewsLease(a) {
		return true
	}
	if !a.ReportAccepted() {
		return false
	}
	if _, member := a.DemotionOf(f.mySite); member {
		return false
	}
	return a.ActiveSite != "" && a.ActiveSite != f.mySite
}

// noteLeaseAnchorLocked moves leaseAnchor to t when t is later. The caller
// holds mu.
func (f *FencingMonitor) noteLeaseAnchorLocked(t time.Time) {
	if t.After(f.leaseAnchor) {
		f.leaseAnchor = t
	}
}

// Report is what this sidecar tells the operator with each /active-site
// request: its fence state and the latest one each protocol 2 peer reported,
// its pod, the token of the demotion its fence answers, whether it is
// terminating, and the fence timing it runs with.
func (f *FencingMonitor) Report() SidecarReport {
	now := f.clock.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	r := SidecarReport{
		Site:        f.mySite,
		Protocol:    FenceProtocol,
		Fence:       fenceReport(f.fenceState, f.fenceStateAt, now),
		Pod:         f.pod,
		DemoteToken: f.tokenProofLocked(),
		Terminating: f.term.active,
		// The echoed proof began after the promotion sessions were ended
		// under the same demotion, or mysqld is gone.
		PromotionSessionsEnded: f.tokenProofLocked() != "" && (f.proofEnded || isGone(f.fenceState)),
		// The answer may let the armed safety net clear the fence, which
		// the operator must know before it grants writes elsewhere on its
		// own fence of this site.
		SafetyNetPending: f.safetyNetPending,
	}
	f.timing.reportInto(&r)
	if f.term.active && !f.term.gone && isGone(f.fenceState) {
		// With Terminating, killed or absent means mysqld stopped for good;
		// only a scan since SIGTERM that found no mysqld says that.
		r.Fence, r.DemoteToken, r.PromotionSessionsEnded = FenceReport{State: FenceStateUnknown}, "", false
	}
	if f.operatorReachable && !f.reachableSince.IsZero() {
		if ms := now.Sub(f.reachableSince).Milliseconds(); ms > 0 {
			r.ReachableForMs = ms
		}
	}
	for _, addr := range f.peerAddrs {
		p := f.peers[addr]
		if p == nil || p.site == "" || p.fenceAt.IsZero() {
			continue
		}
		r.Peers = append(r.Peers, PeerFenceReport{Site: p.site, Pod: p.pod, Fence: fenceReport(p.fence, p.fenceAt, now)})
	}
	return r
}

// tokenProofLocked is the demotion token the report echoes: the token of
// the demotion of this site the monitor knows, when the fence state proves
// the fence and was confirmed by an operation that began after the monitor
// learned that demotion (proofGen is the current demoteGen). A fence from
// before the demotion, one only carried over since, or one whose operation
// a newer publication overtook, does not answer it.
func (f *FencingMonitor) tokenProofLocked() string {
	if !f.demoteKnown || f.demoteToken == "" || !f.fenceState.Proves() || f.proofGen != f.demoteGen {
		return ""
	}
	return f.demoteToken
}

func fenceReport(state FenceState, at, now time.Time) FenceReport {
	if at.IsZero() {
		return FenceReport{State: FenceStateUnknown}
	}
	age := now.Sub(at).Milliseconds()
	if age < 0 {
		age = 0
	}
	return FenceReport{State: state, AgeMs: age}
}

// PeerPing is this sidecar's /peer/ping answer.
func (f *FencingMonitor) PeerPing() PeerPing {
	now := f.clock.Now()
	f.mu.Lock()
	p := PeerPing{
		Protocol:          FenceProtocol,
		Site:              f.mySite,
		Pod:               f.pod,
		OperatorReachable: f.operatorReachable,
		Fence:             fenceReport(f.fenceState, f.fenceStateAt, now),
		MySQLDown:         f.probeFailed || f.term.active,
	}
	f.mu.Unlock()
	if f.topology != nil {
		if v, ok := relayView(f.topology.Snapshot(), now); ok {
			p.View = &v
		}
	}
	return p
}

// relayView is a cached view as a peer receives it, with its age; false
// when there is none to relay. A view without an active site is relayed
// only when it demotes a site: while the operator fails over away from a
// primary it cannot reach, it names no active site, and the demotion must
// still reach the old primary through its peers.
func relayView(snap TopologySnapshot, now time.Time) (TopologySnapshot, bool) {
	if (snap.ActiveSite == "" && len(snap.Demotes) == 0) || snap.ObservedAt.IsZero() {
		return TopologySnapshot{}, false
	}
	age := now.Sub(snap.ObservedAt).Milliseconds()
	if age < 0 {
		age = 0
	}
	snap.AgeMs = &age
	return snap, true
}

// checkActiveSite fetches the operator's authoritative view of the
// current active site for this failover group, and reports this sidecar's
// fence state with the request. On success the cache is overwritten
// (operator is always authoritative, so we never compare timestamps here).
// Failures are silent — the cache ages naturally and peer relays can keep
// it fresh.
func (f *FencingMonitor) checkActiveSite(ctx context.Context) {
	if f.bloodravenAddr == "" {
		return
	}
	answer, sent, ok := f.queryOperator(ctx)
	f.noteTerminationReport(sent)
	f.mu.Lock()
	if ok {
		f.noteOperatorProtocolLocked(sent.seq, answer.Protocol)
	} else {
		f.operatorReachable = false
	}
	f.mu.Unlock()
	if !ok {
		return
	}

	now := f.clock.Now()
	// An answer without an active site (e.g. quorum not yet established)
	// clears any older active-site view, so a stale cache cannot self-fence
	// a newly promoted site during the promotion-confirmation gap.
	//
	// The answer is applied first. One that is older than the cache (see
	// applyOperatorAnswer) authorizes nothing: it does not count as this
	// tick's operator answer, which the safety net may clear the fence on,
	// and does not renew the lease. What it says about this sidecar's
	// termination still counts.
	applied := f.applyOperatorAnswer(sent.seq, answer, now, false)
	// The end of an outage is published after the answer's view: a peer's
	// ping in between would find neither an attestation nor a view to renew
	// its lease from, and the primary could fence itself on it.
	f.mu.Lock()
	if !f.operatorReachable && answer.endsOutage() {
		f.operatorReachable, f.reachableSince = true, f.clock.Now()
	}
	f.mu.Unlock()
	f.noteTerminationAnswer(sent, answer)
	if !applied {
		return
	}
	f.operatorAnswered = true
	f.operatorActiveSite = answer.ActiveSite
	f.operatorActivePod = answer.ActivePod
	if answer.ActiveSite != "" {
		f.mu.Lock()
		f.namedActive = f.pod != "" && answer.ActiveSite == f.mySite && answer.ActivePod == f.pod
		f.mu.Unlock()
	}
	f.operatorDemotes = answer.Demotes
	f.operatorAccepted = answer.ReportAccepted()
	f.operatorSawSafetyNet = sent.report.SafetyNetPending
	f.operatorAnswerSeq, f.operatorAnswerAt = sent.seq, now
	renews, anchors := f.answerRenewsLease(answer), f.answerAnchorsLease(answer)
	if renews || anchors {
		f.mu.Lock()
		if renews {
			f.lastBloodravenOK = now
		}
		f.noteLeaseAnchorLocked(now)
		f.mu.Unlock()
	}
}

// sentReport is one /active-site request as sent: its place in the order
// of requests, when it was sent and the report it carried.
type sentReport struct {
	seq    uint64
	at     time.Time
	report SidecarReport
	// sent is false when no request went out (it could not be built).
	sent bool
}

// queryOperator sends one /active-site request with this sidecar's report.
func (f *FencingMonitor) queryOperator(ctx context.Context) (ActiveSiteAnswer, sentReport, bool) {
	ctx, cancel := context.WithTimeout(ctx, httpRequestTimeout)
	defer cancel()
	s := sentReport{seq: f.nextViewSeq(), at: f.clock.Now(), report: f.Report()}
	endpoint := activeSiteURL(f.bloodravenAddr, f.namespace, f.group, &s.report)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		f.logger.Warn("fencing: failed to create active-site request", "error", err)
		return ActiveSiteAnswer{}, s, false
	}
	s.sent = true

	resp, err := f.opClient.do(req)
	if err != nil {
		f.logger.Debug("fencing: operator /active-site unreachable", "error", err)
		return ActiveSiteAnswer{}, s, false
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		// 404 (group not found yet) or 503 (operator not ready) just
		// mean no authoritative view available — not a fencing signal
		// on its own. Log at debug.
		f.logger.Debug("fencing: operator /active-site non-200", "status", resp.StatusCode)
		return ActiveSiteAnswer{}, s, false
	}

	var body ActiveSiteAnswer
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		f.logger.Warn("fencing: decode /active-site response", "error", err)
		return ActiveSiteAnswer{}, s, false
	}
	f.opClient.noteAnswer(body, f.bloodravenAddr)
	// The operator answered: any demotion of this site it publishes
	// reaches this monitor, so the promotion sessions are ended on that
	// (promotion_sessions.go: operatorContactLostLocked).
	f.mu.Lock()
	if now := f.clock.Now(); now.After(f.lastOperatorAnswer) {
		f.lastOperatorAnswer = now
	}
	f.mu.Unlock()
	return body, s, true
}

// checkPeerTopology asks a peer sidecar that predates protocol 2 for its
// last-known authoritative view of the active site. This is the
// partition-tolerant path: if this sidecar's link to the operator is
// broken but a peer's link still works, the peer's cache stays fresh and
// we can adopt it. Adoption only happens when the peer's observedAt is
// strictly newer than our own, so a stale peer never drags us backwards.
// Check skips it in ticks where the operator answered.
func (f *FencingMonitor) checkPeerTopology(ctx context.Context, addr string) {
	if addr == "" {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, httpRequestTimeout)
	defer cancel()
	sent := f.clock.Now()
	endpoint := fmt.Sprintf("http://%s/peer/active-site", addr)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		f.logger.Warn("fencing: failed to create peer active-site request", "peer", addr, "error", err)
		return
	}

	resp, err := f.httpClient.Do(req)
	if err != nil {
		f.logger.Debug("fencing: peer /peer/active-site unreachable", "peer", addr, "error", err)
		return
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		// 404 means the peer predates this endpoint (rolling upgrade);
		// we silently fall back to operator-only topology data.
		return
	}

	var snap TopologySnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		f.logger.Warn("fencing: decode /peer/active-site response", "peer", addr, "error", err)
		return
	}
	if snap.ObservedAt.IsZero() && snap.AgeMs == nil {
		return
	}
	f.takePeerView(addr, snap, sent)
}

// latestPeerSeenLocked returns the most recent time at which any peer was
// observed healthy. Returns the zero time when no peers are configured.
func (f *FencingMonitor) latestPeerSeenLocked() time.Time {
	var latest time.Time
	for _, t := range f.lastPeerOK {
		if t.After(latest) {
			latest = t
		}
	}
	return latest
}

// observeMySQL records an answered read_only probe. A read-only answer is
// reported as fenced only once super_read_only is confirmed
// (confirmFenceForReport, the safety net, a fence write).
func (f *FencingMonitor) observeMySQL(readOnly bool) {
	f.observeMySQLAt(readOnly, f.clock.Now())
}

// observeMySQLAt is observeMySQL for a probe that started at at.
//
// A read-only answer keeps an established fenced state as it is, with the
// time of the read that proved it: read_only=ON says nothing about
// super_read_only (the operator lowers it for a follower's master key
// rotation and leaves read_only=ON), so it never makes a proof look newer
// than it is, and the operator never takes it for a fence confirmed after a
// demotion. Another state is dated when the probe answered, and a failed
// fence keeps its own time: a probe that began before the failure must not
// backdate it, or the operator would read the failure as older than it is.
//
// A read-only observation from a probe that started before the latest
// writable one recorded (writableSeenAt) is not recorded: the newer read
// stands, and the watchdog stays armed by it.
func (f *FencingMonitor) observeMySQLAt(readOnly bool, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.observeMySQLLocked(readOnly, false, at)
}

// observeMySQLLocked is observeMySQLAt under mu. sroOff: the same read
// found super_read_only OFF, so an established fenced state is not kept:
// it no longer holds. It reports whether the observation was recorded.
func (f *FencingMonitor) observeMySQLLocked(readOnly, sroOff bool, at time.Time) bool {
	if readOnly && at.Before(f.writableSeenAt) {
		return false
	}
	answered := f.clock.Now()
	f.lastSeenWritable = !readOnly
	f.killArmed = !readOnly
	f.probeFailed, f.probeTimedOut = false, false
	// The mysqld answering is not one a kill left behind.
	f.killedProcs, f.killTracked, f.restartedAfterKill = nil, false, false
	if readOnly {
		// Keep an already-proven FenceStateFenced, and its time, rather
		// than downgrading it to FenceStateReadOnly before
		// confirmFenceForReport reads super_read_only, unless this read
		// found the fence down.
		if f.fenceState != FenceStateFenced || sroOff {
			f.fenceState, f.fenceStateAt = FenceStateReadOnly, answered
		}
		return true
	}
	if at.After(f.writableSeenAt) {
		f.writableSeenAt = at
	}
	// Do not clear FenceStateFailed back to FenceStateWritable while a
	// fence is still failing; noteFenceState or a cleared fence supersedes
	// it. Its time stays the failure's.
	if f.fenceState != FenceStateFailed {
		f.fenceState, f.fenceStateAt = FenceStateWritable, answered
	}
	return true
}

// noteFenceDown records an answered read that found super_read_only OFF:
// an established fenced state no longer holds, and is withdrawn at once,
// whatever the operation that read it does next (a fence write that fails,
// a safety net that cannot list the rotations). flagsKnown says whether the
// same read found read_only too: the state becomes readOnly or writable
// then, and unknown otherwise. Other states, and what arms the watchdog,
// are left to the observations that record them (observeMySQLAt).
//
// It does not compare times with the proof: a proof confirmed while this
// read ran cannot be ordered against it, and keeping one that may predate
// the read would let the operator count a fence that is down. Withdrawing
// one that was newer costs one more read: the next tick or the watchdog
// confirms it again.
func (f *FencingMonitor) noteFenceDown(flagsKnown, readOnly bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.noteFenceDownLocked(flagsKnown, readOnly)
}

// noteFenceDownLocked is noteFenceDown under mu.
func (f *FencingMonitor) noteFenceDownLocked(flagsKnown, readOnly bool) {
	if f.fenceState != FenceStateFenced {
		return
	}
	switch {
	case !flagsKnown:
		f.fenceState, f.fenceStateAt = FenceStateUnknown, time.Time{}
	case readOnly:
		f.fenceState, f.fenceStateAt = FenceStateReadOnly, f.clock.Now()
	default:
		f.fenceState, f.fenceStateAt = FenceStateWritable, f.clock.Now()
	}
}

// noteFenceAttemptFlags records the flags a fence attempt that did not
// fence read: one whose probe answered read super_read_only OFF (an
// outcome that read it ON is AlreadyFenced), so an established fenced
// state is withdrawn (noteFenceDown). A deferral records its read itself
// (noteFenceDeferred).
func (f *FencingMonitor) noteFenceAttemptFlags(out internalmysql.FenceOutcome) {
	if out.Probed && !out.Fenced() {
		f.noteFenceDown(true, out.ReadOnly)
	}
}

// proofStamp is what a proving operation reads before it starts: the
// demotion generation and the time. Its result is bound to both: it answers
// a demotion's token only if the generation is still current when it
// completes, and its state is dated from the operation's start, so an
// operation that straddles a publication cannot pass the operator's
// timestamp rule (at >= the publication) either.
type proofStamp struct {
	gen uint64
	at  time.Time
}

// proofStart is the stamp of a proving operation about to start.
func (f *FencingMonitor) proofStart() proofStamp {
	now := f.clock.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	return proofStamp{gen: f.demoteGen, at: now}
}

// noteFenceState records a confirmed fence state. st is the stamp read
// before the operation that confirmed it began (zero for a state that does
// not prove, which is dated now). A proving state from an operation that a
// newer publication overtook still holds as a state, but does not answer
// that publication's token: the watchdog re-confirms it (reconfirmProof),
// and is woken for that.
func (f *FencingMonitor) noteFenceState(s FenceState, st proofStamp) {
	now := f.clock.Now()
	f.mu.Lock()
	if s == FenceStateFenced && f.demoteKnown && !f.promoEndedForLocked(st) {
		// Under a demotion a fence proves nothing until the promotion
		// sessions were ended before the operation that confirmed it
		// began (promotion_sessions.go): recorded read-only, which arms
		// the watchdog, whose write ends them first.
		f.fenceState, f.fenceStateAt = FenceStateReadOnly, now
		f.mu.Unlock()
		wake(f.wdWake)
		return
	}
	f.fenceState = s
	f.fenceStateAt = now
	stale := false
	if s.Proves() {
		f.proofEnded = s != FenceStateFenced || f.promoEndedForLocked(st)
		f.fenceStateAt = st.at
		f.lastSeenWritable = false
		f.killArmed = false
		f.restartedAfterKill = false
		f.proofGen = st.gen
		stale = st.gen != f.demoteGen
		f.liftSeenAt = time.Time{}
		// The fence is in place: nothing is owed behind a rotation.
		f.fenceOwed = false
		f.settleDeferralsLocked()
	}
	f.mu.Unlock()
	if s.Proves() {
		f.proofChanged()
	}
	if stale {
		wake(f.wdWake)
	}
}

// proofChanged runs the operator watch at once when a new proof may answer
// a demotion or a termination, so it reaches the operator without waiting
// for the watch's next second.
func (f *FencingMonitor) proofChanged() {
	f.mu.Lock()
	report := f.demoteKnown || f.term.active
	f.mu.Unlock()
	if report {
		wake(f.watchWake)
	}
}

// noteProbeFailed records a failed read_only probe, and whether it ran out
// of time: a mysqld that accepts connections and answers nothing is hung,
// while a refused connection is a stopped or booting one.
func (f *FencingMonitor) noteProbeFailed(err error) {
	f.mu.Lock()
	f.probeFailed = true
	f.probeTimedOut = probeTimedOut(err)
	f.mu.Unlock()
}

// probeTimedOut reports whether a probe error is its own deadline running
// out, not a refusal or the caller giving up.
func probeTimedOut(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (f *FencingMonitor) evaluate(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, evaluateTimeout)
	defer cancel()

	// Only the primary should self-fence. If MySQL is already read-only, skip.
	probeStart := f.clock.Now()
	readOnly, err := f.probeReadOnly(ctx)
	if err != nil {
		f.noteProbeFailed(err)
		f.noteMySQLUnreachable()
		// A required fence that cannot be written is the watchdog's: it
		// kills mysqld if it was writable.
		f.logger.Warn("fencing: could not check read_only status", "error", err)
		return
	}
	f.noteMySQLReachable()
	f.withdrawOwedFenceIfNotRequired()
	var freshFrom uint64
	if !readOnly && (f.sawReadOnly || f.fenced.Load()) {
		// Before the writable answer arms the watchdog (observeMySQLAt).
		freshFrom = f.recheckOperatorAfterLift(ctx)
	}
	f.observeMySQLAt(readOnly, probeStart)
	promoted := f.sawReadOnly && !readOnly
	f.sawReadOnly = readOnly
	if f.SafetyNetPending() && f.resolveSafetyNet(ctx, readOnly) {
		return
	}
	if f.fencePending {
		st := f.proofStart()
		superReadOnly, probeErr := f.probeSuperReadOnly(ctx)
		if probeErr != nil {
			f.logger.Warn("fencing: could not resolve pending super_read_only write", "error", probeErr)
			return
		}
		f.fencePending = false
		if !superReadOnly {
			f.noteFenceDown(true, readOnly)
		}
		if superReadOnly {
			f.fenced.Store(true)
			f.noteFenceState(FenceStateFenced, st)
			f.logger.Warn("SELF-FENCING: previously unconfirmed super_read_only write is now confirmed")
			f.logger.Error("SELF-FENCED: super_read_only=ON has been set, only Bloodraven can restore")
			return
		}
	}
	if f.fenced.Load() {
		if readOnly {
			f.confirmFenceForReport(ctx)
			return
		}
		// Writability after a self-fence means an actor with SUPER
		// privileges restored it — by contract ("only Bloodraven can
		// restore") that is the operator promoting or re-asserting this
		// site, or a guarded clear of an emergency promotion that installed
		// late. Every view from before the restore is stale: rearm drops
		// it and runs the lease from the operator's latest word for this
		// pod (leaseAnchor), not from the restore, which no operator
		// answer granted. An operator's lift was preceded by answers that
		// renewed the lease (a re-assert names its target from before the
		// lift; peers relay that), so it is not re-fenced on pre-outage
		// timestamps; a restore nobody announced is fenced once that word
		// is a lease old.
		f.logger.Info("fencing: MySQL is writable after prior self-fence; rearming monitor")
		f.fenced.Store(false)
		f.rearm(freshFrom)
	} else if promoted {
		// The same reasoning holds for a promotion this monitor did not
		// fence before. Every active-site view it holds predates the
		// promotion and may still name the old primary: the operator
		// answered that until it promoted this site. If the operator then
		// becomes unreachable before the next tick (a restart right after
		// a failover), rule #1 would fence the new primary on that view,
		// and with the old primary down nothing promotes it again. A live
		// operator's next answer is newer than the reset, so a mistaken
		// manual unfence is still fenced on the next tick. The lease runs
		// from the operator's latest word, not from the promotion (rearm).
		f.logger.Info("fencing: MySQL turned writable; discarding active-site view from before the promotion")
		f.rearm(freshFrom)
	}
	if readOnly {
		f.confirmFenceForReport(ctx)
		return
	}

	// A running CLONE is the operator replacing this site's data; the site
	// restarts afterwards and the safety net fences it then. Fencing now
	// would kill the clone after it has dropped the data.
	if cd, ok := f.mysql.(cloneDetector); ok {
		if cloning, err := cd.CloneInProgress(ctx); err == nil && cloning {
			f.logger.Info("fencing: clone in progress on this site; not fencing")
			return
		}
	}

	reasonAt := f.clock.Now()
	reason := f.fenceReason(reasonAt)
	f.notePromoEpisode(reason, reasonAt)
	switch reason {
	case "":
		return
	case fenceReasonMismatch:
		// Rule #1 — topology mismatch. If the cached authoritative
		// active site is known and disagrees with our site, fence
		// immediately. This catches the "stale primary returns from a
		// partition to find the operator has failed over to the peer"
		// scenario even when the peer is reachable.
		snap := f.topology.Snapshot()
		f.logger.Error("SELF-FENCING: topology mismatch — operator-authoritative active site disagrees with our site, setting super_read_only=ON",
			"site", f.mySite,
			"authoritativeActiveSite", snap.ActiveSite,
			"observedAt", snap.ObservedAt,
		)
	case fenceReasonActivePodMismatch:
		// The operator observed another pod of this site writable: this
		// one is the old pod of a replaced primary, or a replacement it has
		// not promoted.
		snap := f.topology.Snapshot()
		f.logger.Error("SELF-FENCING: the operator names another pod of this site active, setting super_read_only=ON",
			"site", f.mySite,
			"activePod", snap.ActivePod,
			"observedAt", snap.ObservedAt,
		)
	case fenceReasonDemoted:
		snap := f.topology.Snapshot()
		f.logger.Error("SELF-FENCING: the operator is failing over away from this site, setting super_read_only=ON",
			"site", f.mySite,
			"activeSite", snap.ActiveSite,
			"observedAt", snap.ObservedAt,
		)
	case fenceReasonOperatorLost:
		f.mu.Lock()
		lastOK := f.lastBloodravenOK
		f.mu.Unlock()
		f.logger.Error("SELF-FENCING: no operator answer naming this site active within the lease timeout, and not every peer reports the operator down, setting super_read_only=ON",
			"site", f.mySite,
			"bloodravenLastOk", lastOK,
			"peers", f.peerAddrs,
			"leaseTimeout", f.leaseTimeout,
		)
	default:
		f.mu.Lock()
		lastOK, latestPeer := f.lastBloodravenOK, f.latestPeerSeenLocked()
		f.mu.Unlock()
		f.logger.Error("SELF-FENCING: Bloodraven and every peer unreachable beyond lease timeout, setting super_read_only=ON",
			"bloodravenLastOk", lastOK,
			"latestPeerOk", latestPeer,
			"peers", f.peerAddrs,
			"leaseTimeout", f.leaseTimeout,
		)
	}
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	// A fence deferred behind a rotation (the server turned read-only
	// since the probe above) owes no kill: the server takes no
	// application writes, and the next tick or the watchdog fences it once
	// the rotation ends. Every other unconfirmed fence kills, as before.
	if out := f.doFence(ctx, reason); !out.Fenced() && out.Kind != internalmysql.FenceDeferredRotation {
		f.kill(reason)
	}
}

// confirmFenceForReport reads super_read_only on a read-only MySQL while a
// fence is required, so the report to the operator can prove the fence. A
// site that need not fence reports read-only without the extra read.
//
// The flags are read only once the episode's end of the promotion sessions
// is done (promotion_sessions.go): a server read-only now may still have a
// clear pending that its sessions evaluated in time.
func (f *FencingMonitor) confirmFenceForReport(ctx context.Context) {
	now := f.clock.Now()
	reason := f.fenceReason(now)
	f.notePromoEpisode(reason, now)
	if reason == "" {
		return
	}
	if ended, _ := f.endOwedPromotionSessions(ctx, reason, true); !ended {
		return
	}
	st := f.proofStart()
	superReadOnly, err := f.probeSuperReadOnly(ctx)
	if err != nil {
		return
	}
	if !superReadOnly {
		// The fence is down (an actor with SUPER lowered it, the
		// operator for a follower's master key rotation): a fenced state
		// established before no longer holds, and is not reported.
		f.noteFenceDown(true, true)
		// Out of the operator's contact, that may be a promotion's
		// super_read_only clear installed with its read_only clear
		// pending: its sessions are ended at once.
		if f.notePromoFenceDown(f.clock.Now()) {
			f.endOwedPromotionSessions(ctx, reason, true)
		}
		return
	}
	f.noteFenceState(FenceStateFenced, st)
}

// WatchdogCheck fences or kills a writable mysqld that must be fenced. It
// does not wait for the monitor's next tick: the operator's emergency
// failover gate counts on the fence being in place within
// FenceTiming.FenceBudget of the moment it is required (a lease expiry, or
// a demotion the monitor learned). It writes super_read_only with a short
// bound and kills mysqld when the write does not land, except a write the
// connection refused while a mysqld process runs (spareRefusedMySQLD): that
// mysqld is booting or stopping, and it is fenced once it answers.
// RunWatchdog calls it every second and at once when a demotion of this
// site is learned; deterministic harnesses call it directly.
//
// Under a demotion it also kills without a write when mysqld is known to be
// hung (its latest probe timed out and none answered since), since that
// write could only time out too, and it re-confirms a fence that was in
// place before the demotion, so the report can answer the demotion's token.
func (f *FencingMonitor) WatchdogCheck(ctx context.Context) {
	if !f.topologyEnabled() {
		return
	}
	f.syncDemotionFromCache()
	now := f.clock.Now()
	reason := f.fenceReason(now)
	f.notePromoEpisode(reason, now)
	if reason == "" {
		f.wdBusySince = time.Time{}
		f.mu.Lock()
		f.liftSeenAt = time.Time{}
		// No fence is required: one deferred behind a rotation is owed
		// no more.
		f.withdrawOwedFenceLocked()
		f.mu.Unlock()
		return
	}
	f.mu.Lock()
	held := f.liftCheck && f.liftCheckGen == f.demoteGen
	// The fence of a lift the recheck held is due by the budget counted
	// from the lift, not from the hold's end (Sol-3): the write gets what
	// is left of it, and the kill runs when nothing is.
	var due time.Time
	if !f.liftSeenAt.IsZero() {
		due = f.liftSeenAt.Add(watchdogInterval + watchdogFenceTimeout)
	}
	f.mu.Unlock()
	if held {
		// evaluate is asking the operator whether the lift it just read
		// stands (recheckOperatorAfterLift), and fences on its answer. The
		// demotion is the one this monitor proved fenced before the lift, so
		// no fence budget runs for it; a new publication, or a withdrawal,
		// changes demoteGen and ends the hold.
		f.wdBusySince = time.Time{}
		return
	}
	// A fence episode owes an end of the promotion sessions, whether or
	// not a write follows, within the fence budget: a failed end kills
	// mysqld (promotion_sessions.go). A write in progress runs its own.
	if ended, busy := f.endOwedPromotionSessions(ctx, reason, false); !ended && !busy {
		f.wdBusySince = time.Time{}
		return
	}
	// The cache may demote this site while naming another active site, so
	// the demotion is read from the monitor's record of it, not the reason.
	f.reconfirmProof(ctx)
	f.mu.Lock()
	demoted := f.demotedLocked(reason)
	// An explicit demotion naming this site must override an older
	// read-only sample when mysqld may have been promoted and hung before
	// the next local probe, unless this monitor already proved a fence/kill.
	// A required fence deferred behind a rotation (fenceOwed) is retried
	// every second too, on a server read read-only: it is written once the
	// rotation ends, and at once if the server turns writable. It arms the
	// write only; the kill needs one of the others (killArmedLocked).
	armed := f.killArmedLocked(reason) || f.fenceOwed
	if f.restartSuppressedLocked() {
		// A mysqld the container started after this publication's kill:
		// it booted read_only=ON and does not answer yet. Neither write to
		// it nor kill it again; the safety net fences it once it answers.
		armed = false
	}
	hung := f.probeFailed && f.probeTimedOut
	f.mu.Unlock()
	if !armed {
		f.wdBusySince = time.Time{}
		return
	}
	if demoted && hung {
		// The failover waits for this fence. A mysqld whose latest probe
		// ran out of time, with no answer since, would let the write run
		// out of time too: kill it now rather than after the write's bound.
		// A refused probe (stopped, booting) is not this case.
		f.wdBusySince = time.Time{}
		f.logger.Error("SELF-FENCING: mysqld is not answering and this site is demoted; killing it without a fence write",
			"site", f.mySite, "reason", reason)
		f.kill(reason)
		return
	}
	if !f.writeMu.TryLock() {
		// The monitor is writing (its own fence, or a safety net write),
		// bounded by fenceWriteTimeout. A write that outlasts that and the
		// watchdog's own bound has not landed in time.
		if f.wdBusySince.IsZero() {
			f.wdBusySince = now
			if due.IsZero() || now.Before(due) {
				return
			}
		}
		if !f.killable(reason) {
			// Only an owed fence on a read-only server: the monitor's
			// write decides it, and the next second retries.
			return
		}
		if now.Sub(f.wdBusySince) >= watchdogFenceTimeout || (!due.IsZero() && !now.Before(due)) {
			f.logger.Error("SELF-FENCING: fence write did not finish in time; killing mysqld",
				"site", f.mySite, "reason", reason)
			f.kill(reason)
			f.wdBusySince = time.Time{}
		}
		return
	}
	defer f.writeMu.Unlock()
	f.wdBusySince = time.Time{}

	writeTimeout := watchdogFenceTimeout
	if !due.IsZero() {
		if left := due.Sub(now); left < writeTimeout {
			writeTimeout = left
		}
		if writeTimeout <= 0 {
			f.logger.Error("SELF-FENCING: fence write did not finish in time; killing mysqld",
				"site", f.mySite, "reason", reason)
			f.kill(reason)
			return
		}
	}
	if !f.refusedSpareQuiet(reason) && !f.fenceDeferQuiet(reason) {
		f.logger.Error("SELF-FENCING: watchdog setting super_read_only=ON",
			"site", f.mySite, "reason", reason)
	}
	// The promotion sessions end first, within the write's bound: one that
	// outlives it leaves the fence unconfirmed, and mysqld is killed.
	endStart := f.clock.Now()
	if err := f.endPromotionSessions(ctx, writeTimeout, reason); err != nil {
		if !f.spareRefusedMySQLD(reason, err) && f.killable(reason) {
			f.logger.Error("SELF-FENCING: the operator's promotion sessions outlived the fence budget; killing mysqld",
				"site", f.mySite, "reason", reason, "error", err)
			f.kill(reason)
		}
		return
	}
	if writeTimeout -= f.clock.Since(endStart); writeTimeout <= 0 {
		f.logger.Error("SELF-FENCING: fence write did not finish in time; killing mysqld",
			"site", f.mySite, "reason", reason)
		f.kill(reason)
		return
	}
	st := f.proofStart()
	wctx, cancel := context.WithTimeout(ctx, writeTimeout)
	// Required: a writable server always gets the write, bounded by the
	// server's 2s lock wait, so a master key rotation never extends the
	// fence budget (the write gives up behind it and mysqld is killed). A
	// read-only server that rotates gets no write and no kill: it takes no
	// application writes, and the fence stays owed until the rotation ends.
	out, err := f.mysql.FenceSuperReadOnly(wctx, internalmysql.FenceRequired)
	cancel()
	if out.Kind == internalmysql.FenceDeferredRotation {
		if f.noteFenceDeferred(out, st.at, false, reason) {
			f.logger.Warn("SELF-FENCING: deferred behind a master key rotation on a read-only server",
				"site", f.mySite, "reason", reason, "sessions", out.RotationSessions)
		}
		return
	}
	f.noteRotationOutcome(out, true)
	f.noteFenceAttemptFlags(out)
	if out.Fenced() {
		f.clearRefusedSpare()
		f.fenced.Store(true)
		f.noteFenceState(FenceStateFenced, st)
		f.logger.Error("SELF-FENCED: super_read_only=ON has been set, only Bloodraven can restore")
		return
	}
	if out.Probed && !out.ReadOnly {
		// The attempt read the server writable: that arms the kill, as
		// the monitor's own read would (an owed fence on a server that
		// turned writable).
		f.observeMySQLAt(false, st.at)
	}
	if currentReason := f.fenceReason(f.clock.Now()); currentReason == "" {
		return
	}
	if f.spareRefusedMySQLD(reason, err) {
		// Nothing listens: a booting or stopping mysqld takes no
		// application writes. Killing a booting one can break its datadir
		// initialization; the next tick writes the fence once it answers.
		return
	}
	if !f.killable(reason) {
		// An owed fence whose write failed on a server not known writable
		// (read read-only, or not read): nothing arms a kill. The next
		// second retries it.
		if f.noteOwedFenceFailed() {
			f.logger.Error("SELF-FENCING FAILED: could not set super_read_only",
				"site", f.mySite, "reason", reason, "error", err)
		}
		return
	}
	f.logger.Error("SELF-FENCING: watchdog super_read_only write failed; killing mysqld",
		"site", f.mySite, "reason", reason, "error", err)
	f.kill(reason)
}

// killArmedLocked reports whether a failed required fence may end in a
// kill: mysqld was last read writable, a kill is armed (the startup fence
// did not land), or a demotion of this site stands that no proof answers.
// The caller holds mu.
func (f *FencingMonitor) killArmedLocked(reason string) bool {
	return f.lastSeenWritable || f.killArmed || (f.demotedLocked(reason) && !f.fenceState.Proves())
}

// killable is killArmedLocked, unless the running mysqld is one the
// container started after this publication's kill.
func (f *FencingMonitor) killable(reason string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.killArmedLocked(reason) && !f.restartSuppressedLocked()
}

// kill ends mysqld after a required fence did not land. A killed mysqld
// restarts read_only=ON, and the armed safety net adds super_read_only once
// it answers, unless the operator confirms this site active again. kill
// does nothing when no kill is armed: mysqld was not seen writable, or it
// was already killed and has not answered since.
func (f *FencingMonitor) kill(reason string) {
	f.killMu.Lock()
	defer f.killMu.Unlock()
	if !f.killable(reason) {
		return
	}
	f.killLocked(reason)
}

// killForPromotionSessions kills mysqld because a promotion session could
// not be ended (promotion_sessions.go): the server may be read-only and no
// kill armed, but a clear it evaluated may still install. Only a mysqld
// the container started after this publication's kill is spared.
func (f *FencingMonitor) killForPromotionSessions(reason string) {
	f.killMu.Lock()
	defer f.killMu.Unlock()
	f.mu.Lock()
	suppressed := f.restartSuppressedLocked()
	f.mu.Unlock()
	if suppressed {
		return
	}
	f.killLocked(reason)
}

// killLocked kills mysqld. The caller holds killMu.
func (f *FencingMonitor) killLocked(reason string) {
	if f.killer == nil {
		f.noteFenceState(FenceStateFailed, proofStamp{})
		f.logger.Error("SELF-FENCING FAILED: the fence did not land and this sidecar cannot kill mysqld",
			"site", f.mySite, "reason", reason)
		return
	}
	st := f.proofStart()
	n, procs, tracked, err := f.killMySQLD()
	if err != nil {
		f.noteFenceState(FenceStateFailed, proofStamp{})
		f.logger.Error("SELF-FENCING FAILED: could not kill mysqld",
			"site", f.mySite, "reason", reason, "processes", n, "error", err)
		return
	}
	state := FenceStateKilled
	if n == 0 {
		state = FenceStateAbsent
	}
	f.fenced.Store(true)
	f.mu.Lock()
	f.withdrawOwedFenceLocked()
	f.fenceState = state
	f.fenceStateAt = st.at
	f.proofGen = st.gen
	stale := st.gen != f.demoteGen
	f.lastSeenWritable = false
	f.killArmed = false
	f.liftSeenAt = time.Time{}
	f.killedProcs, f.killTracked, f.killGen, f.killState = procs, tracked, st.gen, state
	f.killSeq++
	// A killed mysqld runs no session: the episode owes no end.
	f.promoEnd = promoEndRecord{ok: true, gen: st.gen, episode: f.promoEp.episode, done: st.at}
	f.restartedAfterKill, f.restartNoted = false, false
	f.mu.Unlock()
	f.proofChanged()
	if stale {
		wake(f.wdWake)
	}
	if f.safetyNetEnabled() {
		f.setSafetyNetPending(true)
	}
	if n == 0 {
		f.logger.Error("SELF-FENCED: no mysqld process is running; it restarts read-only",
			"site", f.mySite, "reason", reason)
		return
	}
	f.logger.Error("SELF-FENCED: killed mysqld; it restarts read-only",
		"site", f.mySite, "reason", reason, "processes", n)
}

// rearm drops the cached active-site view, as at process startup, and runs
// the lease again. Called when an actor with SUPER made MySQL writable:
// every view held from before that is stale. Peer views older than the
// reset are not adopted afterwards (TopologyCache.Adopt needs a newer
// observation). A view the operator gave after MySQL was read writable
// (freshFrom, from recheckOperatorAfterLift; 0 for none) is not stale and
// is kept (resetView).
//
// With the operator lease the lease runs from leaseAnchor, the latest
// operator answer that renewed it or was served before any demotion of this
// site (answerAnchorsLease), never from the lift itself. The writable read
// is no operator grant: a guarded clear of an emergency promotion that the
// server evaluated before its deadline can install its value long after,
// while this sidecar is cut off from the operator, which has demoted the
// site and promotes another one once the lease it counts from that demotion
// has run out. A lease from the lift would outlast that bound by as long as
// the clear stalled. An operator's lift keeps its lease: the answers before
// it renewed it (an emergency candidate, a re-assert's target, a withdrawn
// demotion) or anchor it (a planned target, while the answers still name
// the source), and the next answer renews it. This also takes back the
// startup grace, which is the monitor's own: a server that turned writable
// after it holds no more lease than the operator's word gives it.
// Lease-only mode (rule 4, no topology) keeps the full window from now: no
// operator answer names a site or a pod there.
func (f *FencingMonitor) rearm(freshFrom uint64) {
	now := f.clock.Now()
	f.mu.Lock()
	if f.operatorLease() {
		f.lastBloodravenOK = f.leaseAnchor
	} else {
		f.lastBloodravenOK = now
	}
	for addr := range f.lastPeerOK {
		f.lastPeerOK[addr] = now
	}
	// A fence owed from before the lift is owed no more: any fence now
	// follows from a view newer than it.
	f.withdrawOwedFenceLocked()
	f.mu.Unlock()
	if f.topologyEnabled() {
		f.resetView(now, freshFrom)
	}
}

// recheckOperatorAfterLift asks the operator for its view once more when
// MySQL just turned writable (after a read-only probe or a self-fence)
// while the cached view demotes this site and this monitor had proven its
// fence for that demotion, and returns the first request sequence number
// sent after the lift (0 when it did not ask).
//
// The operator withdraws a site's demotion before it lifts that site's
// fence (the re-assert of a self-fenced primary, the release of an old
// primary, the candidate it promotes). The tick's request may have been
// answered before the withdrawal and MySQL read after the lift, so the
// cached membership is stale exactly when the lift is the operator's; a
// human's lift of a site the operator still demotes finds the demotion in
// the answer. evaluate applies the answer as the tick's (checkActiveSite)
// and then decides as usual: it fences on the demotion only if the answer
// still demotes this site, or when the operator did not answer (the cached
// membership stands). An answer that names another site, or another pod of
// this site, fences too, since rearm keeps it (resetView).
//
// Until it returns, the request and every other report say what the probe
// read (writable, no proof, no token), never the fence from before the
// lift, and the watchdog leaves the fence to evaluate for this demotion
// (liftCheck). That hold is bounded by the request timeout, and covers
// only a demotion this monitor proved fenced before the lift: the
// operator's gate already has that proof, so no fence budget runs for it.
// A publication learned meanwhile ends the hold. A fence that was never
// proven for the current demotion is not delayed: the watchdog fences it
// as before.
func (f *FencingMonitor) recheckOperatorAfterLift(ctx context.Context) uint64 {
	if !f.operatorLease() {
		return 0
	}
	now := f.clock.Now()
	f.mu.Lock()
	proven := f.demoteKnown && f.fenceState == FenceStateFenced && f.proofGen == f.demoteGen
	if proven {
		f.liftCheck, f.liftCheckGen = true, f.demoteGen
		f.fenceState, f.fenceStateAt = FenceStateWritable, now
		f.liftSeenAt = now
	}
	f.mu.Unlock()
	if !proven {
		return 0
	}
	defer func() {
		f.mu.Lock()
		f.liftCheck = false
		f.mu.Unlock()
	}()
	f.viewMu.Lock()
	freshFrom := f.viewSeq + 1
	f.viewMu.Unlock()
	f.checkActiveSite(ctx)
	return freshFrom
}

// probeReadOnly reads @@read_only within MySQLProbeTimeout.
func (f *FencingMonitor) probeReadOnly(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, MySQLProbeTimeout)
	defer cancel()
	return f.mysql.IsReadOnly(ctx)
}

// probeSuperReadOnly reads @@super_read_only within MySQLProbeTimeout.
func (f *FencingMonitor) probeSuperReadOnly(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, MySQLProbeTimeout)
	defer cancel()
	return f.mysql.IsSuperReadOnly(ctx)
}

// noteMySQLUnreachable records the start of a run of failed MySQL probes.
func (f *FencingMonitor) noteMySQLUnreachable() {
	f.sawReadOnly = false
	if f.mysqlDownSince.IsZero() {
		f.mysqlDownSince = f.clock.Now()
	}
	f.recheckGone()
}

// demotedLocked reports whether the fence is required by a demotion of this
// site: the reason says so, or the monitor knows of one (the view may also
// name another active site, which fenceReason reports first).
func (f *FencingMonitor) demotedLocked(reason string) bool {
	return reason == fenceReasonDemoted || f.demoteKnown
}

// isGone reports whether s says mysqld is not running (killed or absent).
func isGone(s FenceState) bool { return s == FenceStateKilled || s == FenceStateAbsent }

// recheckGone re-verifies a killed/absent state, and follows a mysqld the
// container started after the kill.
//
//   - No mysqld runs: the kill's state stands (restored if a restarted
//     mysqld had made it unknown), dated from the scan's start.
//   - After a kill that named its processes, under the same publication,
//     every running mysqld is not one it killed: that one started after the
//     kill and booted read_only=ON. It is not killed again
//     (restartedAfterKill disarms the watchdog), but the report says
//     unknown: a mysqld runs, and only its fence (the safety net, once it
//     answers) or its absence is evidence. A terminating sidecar does not
//     allow this exception, nor does a new publication: a mysqld that runs
//     then needs a fresh fence (it may have been made writable since).
//   - Otherwise (a killed process survives, or the scan is incomplete) the
//     state is unknown and the watchdog arms.
//
// Without a /proc view of the processes, fenceStateAt is refreshed as
// before, and the proof is not.
func (f *FencingMonitor) recheckGone() {
	st := f.proofStart()
	f.mu.Lock()
	pending := isGone(f.fenceState) || f.restartedAfterKill
	tracked, killed, terminating := f.killTracked, f.killedProcs, f.term.active
	sameDemotion := f.killGen == st.gen
	killSeq := f.killSeq
	f.mu.Unlock()
	if !pending {
		return
	}
	const (
		unverified = iota
		gone
		restartedAfter
	)
	outcome, restarted := unverified, []MySQLDProcess(nil)
	switch k := f.killer.(type) {
	case MySQLDProcessLister:
		procs, err := k.MySQLDProcesses()
		switch {
		case err != nil:
		case len(procs) == 0:
			outcome = gone
		case tracked && !terminating && sameDemotion && noneKilled(procs, killed):
			outcome, restarted = restartedAfter, procs
		}
	case MySQLDProcessChecker:
		if running, err := k.MySQLDRunning(); err == nil && !running {
			outcome = gone
		}
	default:
		f.mu.Lock()
		if isGone(f.fenceState) {
			f.fenceStateAt = f.clock.Now()
		}
		f.mu.Unlock()
		return
	}
	f.mu.Lock()
	if !isGone(f.fenceState) && !f.restartedAfterKill {
		f.mu.Unlock()
		return
	}
	if f.killSeq != killSeq || f.demoteGen != st.gen {
		// A kill, or a publication, came while the scan ran: the scan
		// judged processes against a kill or a demotion that no longer
		// stands. The next scan judges the current ones.
		f.mu.Unlock()
		return
	}
	stale, logRestart, proved := false, false, false
	switch outcome {
	case gone:
		if !isGone(f.fenceState) {
			f.fenceState = f.killState
			if !isGone(f.fenceState) {
				f.fenceState = FenceStateKilled
			}
		}
		f.restartedAfterKill = false
		f.fenceStateAt = st.at
		f.proofGen = st.gen
		stale = st.gen != f.demoteGen
		proved = true
	case restartedAfter:
		if isGone(f.fenceState) {
			f.fenceState, f.fenceStateAt = FenceStateUnknown, time.Time{}
		}
		f.restartedAfterKill = true
		logRestart = !f.restartNoted
		f.restartNoted = true
	default:
		if isGone(f.fenceState) {
			f.fenceState, f.fenceStateAt = FenceStateUnknown, time.Time{}
		}
		f.restartedAfterKill = false
	}
	f.mu.Unlock()
	if proved {
		f.proofChanged()
	}
	if stale {
		wake(f.wdWake)
	}
	if logRestart {
		f.logger.Info("fencing: mysqld restarted after the kill; it booted read-only and is not killed again",
			"site", f.mySite, "pids", processPIDs(restarted))
	}
}

// restartSuppressedLocked reports whether a mysqld started after this
// publication's kill runs and has not answered: the watchdog and the kill
// leave it alone.
func (f *FencingMonitor) restartSuppressedLocked() bool {
	return f.restartedAfterKill && f.killGen == f.demoteGen
}

// noneKilled reports whether no process in running is one of killed. The
// same pid with an unknown start time (0) on either side counts as the
// same process: a restart is only recognised when both start times differ.
func noneKilled(running, killed []MySQLDProcess) bool {
	for _, p := range running {
		if slices.ContainsFunc(killed, func(k MySQLDProcess) bool { return sameProcess(p, k) }) {
			return false
		}
	}
	return true
}

func sameProcess(a, b MySQLDProcess) bool {
	return a.PID == b.PID && (a.StartTime == b.StartTime || a.StartTime == 0 || b.StartTime == 0)
}

func processPIDs(procs []MySQLDProcess) []int {
	pids := make([]int, len(procs))
	for i, p := range procs {
		pids[i] = p.PID
	}
	return pids
}

// killMySQLD kills mysqld, naming the processes it signalled when the
// killer can (tracked).
func (f *FencingMonitor) killMySQLD() (n int, procs []MySQLDProcess, tracked bool, err error) {
	if l, ok := f.killer.(MySQLDProcessLister); ok {
		procs, err = l.KillMySQLDProcesses()
		return len(procs), procs, true, err
	}
	n, err = f.killer.KillMySQLD()
	return n, nil, false, err
}

// noteMySQLReachable ends a run of failed MySQL probes. If the run lasted
// safetyNetOutageRearm or longer, it re-arms the safety net, because the
// mysqld now answering may be a restarted one that came up writable.
//
// A pending ambiguous fence write is left to its own resolution path: it
// already decides whether this monitor's fence holds.
func (f *FencingMonitor) noteMySQLReachable() {
	if f.mysqlDownSince.IsZero() {
		return
	}
	down := f.clock.Now().Sub(f.mysqlDownSince)
	f.mysqlDownSince = time.Time{}
	if down < safetyNetOutageRearm || !f.safetyNetEnabled() || f.SafetyNetPending() || f.fencePending {
		return
	}
	f.setSafetyNetPending(true)
	f.logger.Warn("safety net: MySQL was unreachable long enough to have restarted; re-arming",
		"unreachableFor", down, "threshold", safetyNetOutageRearm)
}

// resolveSafetyNet finishes an armed safety net on a tick where MySQL
// answered. It applies RunSafetyNet's rule to the state MySQL is in now:
// super-fenced, unless the operator itself confirms on this tick that this
// site is active, names this pod or no pod, and does not demote it. A
// peer-relayed view is not enough, the same as at startup. It returns true when it handled the tick and
// false to hand the tick to the normal rules.
//
// While armed, the safety net takes precedence over the lease rules, since
// it fences in every case they would. The exception is a writable instance
// whose authoritative view names another active site or demotes it: that
// is rule #1 or #2, which also evicts sessions and records the self-fence.
// The tick goes to them rather than fencing twice. A view naming another pod
// of this site (activePodMismatch) is handled the same way.
//
// The fence here does not evict sessions or set self_fenced, the same as
// RunSafetyNet. Eviction on a site the operator has not ruled on could kill
// an in-flight promotion session (see doFence).
//
// The safety net never clears a fence this monitor set itself. Once a
// self-fence is in place, only the operator lifts it.
func (f *FencingMonitor) resolveSafetyNet(ctx context.Context, readOnly bool) bool {
	st := f.proofStart()
	superReadOnly, err := f.probeSuperReadOnly(ctx)
	if err != nil {
		f.logger.Warn("safety net: could not read super_read_only; will retry", "error", err)
		return true
	}
	if !superReadOnly {
		// A fenced state from before (a restart re-armed the net) no
		// longer holds, whatever the rest of this tick does.
		f.noteFenceDown(true, readOnly)
	}

	_, demoted := demotionOf(f.operatorDemotes, f.mySite)
	confirmsSite := f.operatorAnswered && f.operatorActiveSite == f.mySite && !demoted
	if confirmsSite && !f.operatorAccepted {
		// The operator did not record the report this answer replies to, so
		// it does not account for a clear the answer would start: an
		// unaccepted answer never clears a fence. A lone primary left
		// fenced is lifted by the operator's re-assert.
		reason := ""
		if st := f.OperatorReport(); st != nil {
			reason = st.RejectReason
		}
		f.logger.Info("safety net: the operator did not accept this sidecar's report; staying fenced",
			"site", f.mySite, "reason", reason)
		confirmsSite = false
	}
	if confirmsSite && !PodMatches(f.operatorActivePod, f.pod) {
		// The operator names this site and another pod of it: this one
		// stays fenced, as the rules below require.
		f.logger.Info("safety net: the operator names another pod of this site active, staying fenced",
			"site", f.mySite, "activePod", f.operatorActivePod)
		confirmsSite = false
	}
	if confirmsSite {
		switch {
		case !readOnly && !superReadOnly:
			f.logger.Info("safety net: operator confirms this is the active site; MySQL is already writable",
				"site", f.mySite)
		case f.fenced.Load():
			f.logger.Info("safety net: operator confirms this is the active site; leaving the self-fence for the operator to clear",
				"site", f.mySite)
		default:
			f.writeMu.Lock()
			// Re-check under the write lock: the operator watch or a peer may
			// have delivered a demotion of this site, or the watchdog fenced,
			// since this tick's answer. Either one must not be undone.
			f.mu.Lock()
			demoted, terminating := f.demoteKnown, f.term.active
			f.mu.Unlock()
			if terminating {
				// mysqld is about to stop: its replacement waits for this
				// pod's end, and nothing is gained by writes until then.
				f.writeMu.Unlock()
				f.logger.Info("safety net: this pod is terminating, staying fenced", "site", f.mySite)
				return true
			}
			selfFenced := f.fenced.Load()
			// The same for a newer view naming another pod of this site.
			if snap := f.topology.Snapshot(); snap.ActiveSite == f.mySite && !PodMatches(snap.ActivePod, f.pod) {
				f.writeMu.Unlock()
				f.logger.Info("safety net: the operator names another pod of this site active, staying fenced",
					"site", f.mySite, "activePod", snap.ActivePod)
				return true
			}
			if demoted || selfFenced {
				f.writeMu.Unlock()
				f.logger.Info("safety net: not clearing super_read_only: a demotion of this site or a self-fence arrived after the operator's answer",
					"site", f.mySite, "demoted", demoted, "selfFenced", selfFenced)
				if selfFenced {
					f.setSafetyNetPending(false)
				}
				return true
			}
			if !f.operatorSawSafetyNet {
				// Keep it armed for the next tick so the operator can
				// account for this clear before it answers.
				f.writeMu.Unlock()
				return true
			}
			// The operator bounds when a clear its answer allowed may land
			// (DeferredSafetyNetClearBound) and grants writes elsewhere on
			// its own fence of this site only after that: a clear later than
			// the bound allows waits for a newer answer.
			if age := f.clock.Since(f.operatorAnswerAt); age > deferredSafetyNetAnswerMaxAge {
				f.writeMu.Unlock()
				f.logger.Info("safety net: the operator's answer is too old to clear super_read_only on; asking again",
					"site", f.mySite, "answerAge", age, "maxAge", deferredSafetyNetAnswerMaxAge)
				return true
			}
			f.logger.Info("safety net: this is the active site, clearing super_read_only", "site", f.mySite)
			clearCtx, cancel := context.WithTimeout(ctx, fenceWriteTimeout)
			err := f.safetyNetClearer.ClearSuperReadOnly(clearCtx)
			cancel()
			if err != nil {
				f.writeMu.Unlock()
				f.logger.Error("safety net: failed to clear super_read_only on active site", "error", err)
				return true
			}
			// Recorded before the write lock is released, so a fence the
			// watchdog writes next is not overwritten by this observation.
			f.observeMySQL(false)
			f.mu.Lock()
			if f.term.active {
				// SIGTERM arrived while the clear ran.
				f.term.wasWritable = true
			}
			f.mu.Unlock()
			f.writeMu.Unlock()
		}
		f.setSafetyNetPending(false)
		return true
	}

	if superReadOnly {
		f.setSafetyNetPending(false)
		f.noteFenceState(FenceStateFenced, st)
		f.logger.Info("safety net: super_read_only=ON confirmed; staying fenced",
			"site", f.mySite, "activeSite", f.operatorActiveSite, "operatorAnswered", f.operatorAnswered)
		return true
	}

	if !readOnly && !f.fenced.Load() {
		if reason := f.fenceReason(f.clock.Now()); reason == fenceReasonMismatch || reason == fenceReasonActivePodMismatch || reason == fenceReasonDemoted {
			f.setSafetyNetPending(false)
			return false
		}
	}

	f.writeMu.Lock()
	fenceCtx, cancel := context.WithTimeout(ctx, fenceWriteTimeout)
	// Precautionary: nothing is sent to a read-only server that runs a
	// master key rotation, so no write waits behind it and stalls the
	// replica's applier; the net stays armed and raises the fence on the
	// first tick after the rotation. A writable server always gets the
	// write, bounded by the server's 2s lock wait.
	out, err := f.mysql.FenceSuperReadOnly(fenceCtx, internalmysql.FencePrecautionary)
	cancel()
	if out.Kind == internalmysql.FenceDeferredRotation {
		first := f.noteFenceDeferred(out, st.at, true, "")
		f.writeMu.Unlock()
		if first {
			f.logger.Info("safety net: master key rotation running; super_read_only deferred",
				"site", f.mySite, "sessions", out.RotationSessions)
		}
		return true
	}
	f.noteRotationOutcome(out, false)
	f.noteFenceAttemptFlags(out)
	f.writeMu.Unlock()
	if !out.Fenced() {
		// As in doFence, a write that was sent and not confirmed has an
		// unknown outcome, so ask the server. Anything short of a confirmed
		// fence stays armed and is retried on the next tick.
		var landed bool
		var probeErr error
		if out.Sent {
			landed, probeErr = f.fenceLanded(ctx)
		}
		if probeErr != nil || !landed {
			f.logger.Error("safety net: could not set super_read_only; will retry", "error", err, "probeError", probeErr)
			return true
		}
	}
	f.setSafetyNetPending(false)
	f.noteFenceState(FenceStateFenced, st)
	f.logger.Info("safety net: set super_read_only=ON after MySQL became reachable",
		"site", f.mySite, "activeSite", f.operatorActiveSite, "operatorAnswered", f.operatorAnswered)
	return true
}

// fenceProbeTimeout bounds the read that resolves an ambiguous fence
// write. Short: it runs after the fence sequence already spent its own
// budget, and a server too slow to answer one `SELECT @@read_only` is
// better left to the next tick than allowed to extend the stall.
const fenceProbeTimeout = 5 * time.Second

// doFence performs the actual SET GLOBAL super_read_only=ON +
// KILL-app-connections step and flips the fenced flag. Separated so
// every fencing rule shares the same write sequence. It returns the
// fence's outcome: Fenced() when the fence is known to be in place;
// DeferredRotation when the server reads read_only=ON and runs a master
// key rotation, so nothing was written and nothing is evicted (the fence
// stays owed, self_fenced is not set); otherwise the write failed or its
// outcome is unknown, and the caller may kill mysqld. The caller holds
// writeMu.
//
// The write and the eviction are bounded separately (fenceWriteTimeout,
// evictionTimeout), because both run on the monitor's own goroutine.
// Either one blocking on an unresponsive server would stop every
// subsequent fencing check for this site, and losing the tick loop is
// worse than losing this attempt: a fence that times out is retried on the
// next tick (or ends in a kill), whereas a wedged loop never fences again.
func (f *FencingMonitor) doFence(ctx context.Context, reason string) internalmysql.FenceOutcome {
	// A promotion session that outlives its end would install its clear
	// after this fence: the fence is not confirmed, and the caller kills.
	if err := f.endPromotionSessions(ctx, watchdogFenceTimeout, reason); err != nil {
		return internalmysql.FenceOutcome{}
	}
	st := f.proofStart()
	writeCtx, cancelWrite := context.WithTimeout(ctx, fenceWriteTimeout)
	out, err := f.mysql.FenceSuperReadOnly(writeCtx, internalmysql.FenceRequired)
	cancelWrite()
	if out.Kind == internalmysql.FenceDeferredRotation {
		if f.noteFenceDeferred(out, st.at, false, reason) {
			f.logger.Warn("SELF-FENCING: deferred behind a master key rotation on a read-only server",
				"site", f.mySite, "reason", reason, "sessions", out.RotationSessions)
		}
		return out
	}
	f.noteRotationOutcome(out, true)
	f.noteFenceAttemptFlags(out)
	if !out.Fenced() {
		// A write that reports an error may still have landed. Cancelling
		// the context tears down the client connection; it does not roll
		// back a SET GLOBAL the server already applied, and the same is
		// true of a connection lost while waiting for the reply. So an
		// error here means "unknown", not "did not fence".
		//
		// Resolve the ambiguity with a fresh super_read_only read. If that
		// probe is unavailable, remember this process's pending write and
		// retry the confirmation on the next monitor tick. Without that
		// marker, evaluate would see read_only=ON and return forever with
		// self_fenced=false, so a later operator promotion could be
		// immediately re-fenced against stale lease timestamps.
		landed, probeErr := f.fenceLanded(ctx)
		if probeErr != nil {
			if !out.Sent {
				// Nothing was written (no connection, or the lock wait
				// could not be set): no outcome to resolve, and nothing
				// to remember for a later tick.
				f.logger.Error("SELF-FENCING FAILED: could not set super_read_only", "error", err, "probeError", probeErr)
				return out
			}
			f.fencePending = true
			f.logger.Error("SELF-FENCING: super_read_only write outcome is unconfirmed; will probe again", "error", err, "probeError", probeErr)
			return out
		}
		if !landed {
			f.logger.Error("SELF-FENCING FAILED: could not set super_read_only", "error", err)
			return out
		}
		out.Kind, out.SuperReadOnly, out.WriteErr = internalmysql.FenceRaised, true, err
	}
	if out.WriteErr != nil {
		// The fence holds, so record it and emit the terminal event. The
		// eviction is skipped deliberately: the connection that carried
		// the write failed, and eviction is cleanup on a fence that already
		// holds — the same surviving-session cost documented below for a
		// partial eviction, with the same bound (reads only).
		f.fenced.Store(true)
		f.noteFenceState(FenceStateFenced, st)
		f.logger.Warn("SELF-FENCING: super_read_only write failed but the fence is in place; skipping connection eviction",
			"error", out.WriteErr)
		f.logger.Error("SELF-FENCED: super_read_only=ON has been set, only Bloodraven can restore")
		return out
	}
	// The fence *is* super_read_only=ON, so record it the moment that
	// write lands rather than after the eviction below. Eviction is
	// cleanup on a fence that already holds — a site draining a slow KILL
	// would otherwise report self_fenced=false while demonstrably fenced.
	f.fenced.Store(true)
	f.noteFenceState(FenceStateFenced, st)

	// KillConnections reports a partial eviction as (killed>0, err): the
	// sessions it could identify are gone, but it could not enumerate or
	// kill them all. Carry the count so the warning says how far the fence
	// got.
	//
	// Deliberately not retried on later ticks. A surviving session cannot
	// write — super_read_only=ON is set above and holds — so what is left
	// is a stale-read window, and closing it from here means issuing KILLs
	// against a site the operator may be promoting. There is no
	// interleaving that makes that safe from inside the sidecar: the
	// operator holds a persistent pooled connection to every site
	// (internal/mysql/checker.go), so its future promotion session can
	// already be in the process list at fence time, and killing it aborts
	// the promotion mid-sequence. Draining stragglers with retries is the
	// operator's job, where it can be sequenced after promotion and before
	// old-primary recovery is marked complete. Planned failover has its own
	// Draining phase; emergency failover and autonomous self-fence recovery
	// use spec.connectionDrainTimeout. Do not retry from the sidecar — only
	// the operator can prove that no promotion session is in flight.
	evictCtx, cancelEvict := context.WithTimeout(ctx, evictionTimeout)
	defer cancelEvict()
	if killed, err := f.mysql.KillConnections(evictCtx); err != nil {
		f.logger.Warn("SELF-FENCING: failed to kill connections after fencing", "error", err, "count", killed)
	} else {
		f.logger.Info("SELF-FENCING: killed app connections", "count", killed)
	}

	f.logger.Error("SELF-FENCED: super_read_only=ON has been set, only Bloodraven can restore")
	return out
}

// fenceLanded reports whether super_read_only is in place after a fence
// write that returned an error, so an ambiguous result is resolved by
// asking the server rather than by assuming. It returns the probe error
// separately so the caller can retry an unknown outcome on a later tick.
//
// The probe must read super_read_only itself. read_only is insufficient:
// another actor may set read_only without establishing the super fence,
// which must not be mistaken for this monitor's successful write.
//
// The probe gets its own context: the one that produced the error is
// spent. It stays a child of ctx so a shutting-down sidecar fails fast
// instead of spending the probe budget on its way out.
func (f *FencingMonitor) fenceLanded(ctx context.Context) (bool, error) {
	probeCtx, cancel := context.WithTimeout(ctx, fenceProbeTimeout)
	defer cancel()

	superReadOnly, err := f.mysql.IsSuperReadOnly(probeCtx)
	if err != nil {
		f.logger.Warn("fencing: could not confirm whether the super_read_only write landed", "error", err)
		return false, err
	}
	if !superReadOnly {
		f.noteFenceDown(false, false)
	}
	return superReadOnly, nil
}

// IsFenced reports whether this monitor has self-fenced and not yet
// rearmed. Safe to call from any goroutine.
func (f *FencingMonitor) IsFenced() bool {
	return f.fenced.Load()
}

// Rotation holds: why the sidecar's own master key rotation must not
// start (RotationHold).
const (
	rotationHoldSelfFenced = "selfFenced"
	rotationHoldSafetyNet  = "safetyNetPending"
	rotationHoldDemoted    = "demoted"
)

// RotationHold reports why the sidecar must not start a master key
// rotation now, or "" when it may: this monitor self-fenced, its safety
// net is armed, the operator demotes this site, or a fence rule applies
// (fenceReason). A rotation started then would leave a fence the sidecar
// owes queued behind it: on a writable server the fence write would time
// out and end in a kill of mysqld, and on a read-only one it would be
// deferred until the rotation ends. Safe to call from any goroutine.
func (f *FencingMonitor) RotationHold() string {
	if f.fenced.Load() {
		return rotationHoldSelfFenced
	}
	f.mu.Lock()
	pending, demoted := f.safetyNetPending, f.demoteKnown
	f.mu.Unlock()
	switch {
	case pending:
		return rotationHoldSafetyNet
	case demoted:
		return rotationHoldDemoted
	}
	return f.fenceReason(f.clock.Now())
}

// BeginRotation records that this sidecar starts a master key rotation,
// and EndRotation that it ended (whatever its outcome). /status reports a
// rotation in flight meanwhile.
func (f *FencingMonitor) BeginRotation() {
	f.mu.Lock()
	if f.ownRotations == 0 {
		f.ownRotationSince = f.clock.Now()
	}
	f.ownRotations++
	f.mu.Unlock()
}

// EndRotation: see BeginRotation.
func (f *FencingMonitor) EndRotation() {
	f.mu.Lock()
	if f.ownRotations > 0 {
		f.ownRotations--
	}
	if f.ownRotations == 0 {
		f.ownRotationSince = time.Time{}
	}
	f.mu.Unlock()
}

// RotationInFlight reports whether a master key rotation is known to run
// on this server: one this sidecar runs, or one the latest fence attempt
// deferred or timed out behind while that fence is still owed (the safety
// net pending, or a required fence retried by the watchdog: both list the
// rotations again on each attempt). Safe to call from any goroutine.
func (f *FencingMonitor) RotationInFlight() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ownRotations > 0 || len(f.deferredSessions) > 0
}

// noteRotationOutcome records what a fence attempt found of master key
// rotations. A deferral, or a write that timed out behind a rotation,
// keeps the sessions; a failed probe proves nothing and changes nothing;
// any other outcome ends the record, and the next deferral is logged
// again.
//
// A required fence (doFence's, the watchdog's) that timed out behind a
// rotation stays owed (fenceOwed), as a deferred one does
// (noteFenceDeferred).
func (f *FencingMonitor) noteRotationOutcome(out internalmysql.FenceOutcome, required bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.noteRotationOutcomeLocked(out, required)
}

func (f *FencingMonitor) noteRotationOutcomeLocked(out internalmysql.FenceOutcome, required bool) {
	switch out.Kind {
	case internalmysql.FenceDeferredRotation, internalmysql.FenceTimedOutBehindRotation:
		f.deferredSessions = slices.Clone(out.RotationSessions)
		if required {
			f.fenceOwed = true
		}
	case internalmysql.FenceProbeFailed:
	default:
		f.deferredSessions = nil
		f.netDeferLogged = nil
		f.fenceDeferLogged, f.fenceDeferReason = nil, ""
	}
}

// settleDeferralsLocked forgets the rotations a fence deferred behind once
// no fence is owed behind them: the safety net is not pending and no
// required fence is owed. Nothing lists the rotations again then, so
// /status would otherwise report one in flight long after it ended. The
// caller holds mu.
func (f *FencingMonitor) settleDeferralsLocked() {
	if f.safetyNetPending || f.fenceOwed {
		return
	}
	f.deferredSessions = nil
	f.netDeferLogged = nil
	f.fenceDeferLogged, f.fenceDeferReason = nil, ""
}

// withdrawOwedFenceLocked ends an owed required fence (no fence reason
// stands any more, a kill ended mysqld, or a lift rearmed the monitor).
// The caller holds mu.
func (f *FencingMonitor) withdrawOwedFenceLocked() {
	f.fenceOwed, f.owedFailLogged = false, false
	f.settleDeferralsLocked()
}

// withdrawOwedFenceIfNotRequired ends an owed fence once no fence reason
// stands. The watchdog does so every second; the monitor's tick does too,
// for a monitor that runs without one (no topology).
func (f *FencingMonitor) withdrawOwedFenceIfNotRequired() {
	f.mu.Lock()
	owed := f.fenceOwed
	f.mu.Unlock()
	if !owed || f.fenceReason(f.clock.Now()) != "" {
		return
	}
	f.mu.Lock()
	f.withdrawOwedFenceLocked()
	f.mu.Unlock()
}

// noteOwedFenceFailed records that the watchdog's retry of an owed fence
// failed on a server not known writable, and reports whether it is the
// first failure of this episode, so it is logged once.
func (f *FencingMonitor) noteOwedFenceFailed() (first bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	first = !f.owedFailLogged
	f.owedFailLogged = true
	return first
}

// noteFenceDeferred records a fence deferred behind a rotation on a
// server that reads read_only=ON (at is when the attempt started). The
// attempt read super_read_only OFF, so the state reported is readOnly: a
// fenced state established before is not kept, since it no longer holds.
// A read that started before a newer one found MySQL writable is not
// recorded over it (observeMySQLLocked). A required fence's deferral
// (!net) stays owed: the watchdog retries it (fenceOwed). It reports
// whether the deferral is new for the safety net (net) or for the fence
// rules under reason, so the caller logs it once per rotation.
func (f *FencingMonitor) noteFenceDeferred(out internalmysql.FenceOutcome, at time.Time, net bool, reason string) (first bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.noteRotationOutcomeLocked(out, !net)
	f.observeMySQLLocked(true, true, at)
	if net {
		first = !sameSessions(f.netDeferLogged, out.RotationSessions)
		f.netDeferLogged = slices.Clone(out.RotationSessions)
		return first
	}
	first = f.fenceDeferReason != reason || !sameSessions(f.fenceDeferLogged, out.RotationSessions)
	f.fenceDeferLogged, f.fenceDeferReason = slices.Clone(out.RotationSessions), reason
	return first
}

// fenceDeferQuiet reports whether the fence rules are deferring under
// reason, so the watchdog's per-second attempt is not logged again while
// the rotation runs.
func (f *FencingMonitor) fenceDeferQuiet(reason string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fenceDeferReason == reason && len(f.fenceDeferLogged) > 0 && len(f.deferredSessions) > 0
}

// sameSessions reports whether a and b list the same sessions, in any
// order.
func sameSessions(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for _, id := range a {
		if !slices.Contains(b, id) {
			return false
		}
	}
	return true
}

// activeSiteURL is the /active-site URL for a request carrying report.
func activeSiteURL(addr, namespace, group string, report *SidecarReport) string {
	return fmt.Sprintf("http://%s/active-site?%s", addr, ActiveSiteQuery(namespace, group, report).Encode())
}
