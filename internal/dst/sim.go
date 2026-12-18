// Package dst is a deterministic simulation testing (DST) engine for the
// Bloodraven failover control loop.
//
// It runs the real TopologyManager — the production Poll cycle, failover
// controller, recovery, source convergence, DNS reconcile, and primary
// re-assert logic — against an in-memory model of a multi-site MySQL
// cluster. Every trial is driven by a seeded PRNG: the fault schedule
// (crashes, operator↔site and directed site↔site partitions, ambiguous
// writes, operator restarts, rogue fencing) is generated up front from
// the seed, execution consumes no
// randomness, and the fake clock advances one poll interval per cycle.
// A failing trial therefore replays exactly from its seed, and its fault
// schedule can be shrunk to a minimal reproduction.
//
// The model is deliberately small but semantically faithful where the
// operator's correctness depends on it: GTID sets advance as vectors of
// contiguous per-UUID transaction ranges, replication is a two-stage
// fetch/apply pump with relay-log backlog, super_read_only implies
// read_only (and read_only=OFF clears super_read_only), RESET REPLICA
// ALL requires stopped threads and purges relay logs, and errant
// transactions break the IO thread the way error 1236 does. Faults the
// model cannot express (e.g. CLONE semantics) are excluded and the
// corresponding operator features are disabled in trials.
package dst

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// GTID vectors
// ---------------------------------------------------------------------------

// gtidVec is a GTID set restricted to contiguous [1..n] ranges per server
// UUID. The simulated workload only ever appends to a site's own stream and
// replication applies in order, so every set that arises in the model is
// exactly representable. Rendered strings are parsed by the operator with the
// production mysql.ParseGTIDSet.
type gtidVec map[string]int64

func (v gtidVec) clone() gtidVec {
	out := make(gtidVec, len(v))
	for u, n := range v {
		out[u] = n
	}
	return out
}

// contains reports whether v covers every transaction in o.
func (v gtidVec) contains(o gtidVec) bool {
	for u, n := range o {
		if n > 0 && v[u] < n {
			return false
		}
	}
	return true
}

// deficit returns the total number of transactions in o missing from v.
func (v gtidVec) deficit(o gtidVec) int64 {
	var d int64
	for u, n := range o {
		if n > v[u] {
			d += n - v[u]
		}
	}
	return d
}

func (v gtidVec) String() string {
	uuids := make([]string, 0, len(v))
	for u, n := range v {
		if n > 0 {
			uuids = append(uuids, u)
		}
	}
	sort.Strings(uuids)
	parts := make([]string, 0, len(uuids))
	for _, u := range uuids {
		if v[u] == 1 {
			parts = append(parts, u+":1")
		} else {
			parts = append(parts, fmt.Sprintf("%s:1-%d", u, v[u]))
		}
	}
	return strings.Join(parts, ",")
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

// EventKind labels a model-level occurrence. Only main-thread occurrences
// (operator mutations, DNS writes, harness fault ops) are evented so event
// order is deterministic; concurrent read probes are not.
type EventKind string

const (
	EvSetSuperRO   EventKind = "setSuperReadOnly"
	EvSetRO        EventKind = "setReadOnly"
	EvPromote      EventKind = "promote"
	EvStopReplica  EventKind = "stopReplica"
	EvResetReplica EventKind = "resetReplicaAll"
	EvChangeSource EventKind = "changeSource"
	EvStartReplica EventKind = "startReplica"
	EvStartSQL     EventKind = "startReplicaSQL"
	EvDrain        EventKind = "waitRelayDrain"
	EvKillConns    EventKind = "killAppConns"
	// EvFlushBinlog is an operator FLUSH BINARY LOGS (see
	// simChecker.FlushBinaryLogs). Outcome "" rotated; "failed" and
	// "unreachable" did not; "timeout" was abandoned at the operator's
	// bound (Detail late=true: the server rotates at the next tick anyway).
	EvFlushBinlog EventKind = "flushBinaryLogs"
	EvDNSSet      EventKind = "dnsSet"
	EvStateWrite  EventKind = "failoverStateWrite"

	// Sidecar FencingMonitor actions. Distinct from the operator's own
	// EvSetSuperRO so invariants that ask "did the OPERATOR fence this
	// site" cannot be satisfied by a sidecar that happened to fence it.
	EvSidecarFence EventKind = "sidecarSelfFence"
	EvSidecarKill  EventKind = "sidecarKillConns"

	// Pinned-session lifecycle. EvPinSession is recorded only for a
	// planned-failover or update actor (the actors whose statements must
	// all reach one server); pooled calls are never evented as pins.
	EvPinSession EventKind = "pinSession"

	// Harness-injected fault events.
	EvCrash           EventKind = "fault.crash"
	EvRecoverSite     EventKind = "fault.recover"
	EvPartOpSite      EventKind = "fault.partitionOperatorSite"
	EvHealOpSite      EventKind = "fault.healOperatorSite"
	EvPartPair        EventKind = "fault.partitionPair"
	EvHealPair        EventKind = "fault.healPair"
	EvPartOneWay      EventKind = "fault.partitionOneWay"
	EvHealOneWay      EventKind = "fault.healOneWay"
	EvOperatorRestart EventKind = "fault.operatorRestart"
	EvOperatorArm     EventKind = "fault.armOperatorCrash"
	EvOperatorDie     EventKind = "fault.operatorDied"
	EvAmbiguous       EventKind = "fault.ambiguousMutations"
	EvFailMutations   EventKind = "fault.failMutations"
	EvFlushFail       EventKind = "fault.failFlush"
	EvFlushSlow       EventKind = "fault.slowFlush"
	EvStallApply      EventKind = "fault.stallApply"
	EvHealApply       EventKind = "fault.healApply"
	EvStallFetch      EventKind = "fault.stallFetch"
	EvHealFetch       EventKind = "fault.healFetch"
	EvDrainStall      EventKind = "fault.drainStall"
	EvHealDrain       EventKind = "fault.healDrain"
	EvWedgeFence      EventKind = "fault.rogueFence"
	EvRogueWritable   EventKind = "fault.rogueWritable"
	EvStatusOutage    EventKind = "fault.statusWriteOutage"
	EvStatusHeal      EventKind = "fault.statusWriteHeal"
	EvStateOutage     EventKind = "fault.failoverStateOutage"
	EvStateHeal       EventKind = "fault.failoverStateHeal"
	EvDNSOutage       EventKind = "fault.dnsOutage"
	EvDNSHeal         EventKind = "fault.dnsHeal"
	EvReplacePod      EventKind = "fault.replacePod"
	EvRestartSite     EventKind = "fault.restartSite"
)

// Event is one model-level occurrence during a trial.
type Event struct {
	Poll   int
	Seq    int
	Site   string
	Kind   EventKind
	Detail string
	// Outcome is "" (applied cleanly), "failed" (rejected without applying),
	// or "ambiguous" (applied but an error was returned to the operator).
	Outcome string
	// Actor is the operator-side actor whose ctx issued the statement (see
	// WithActor). "" is an untagged ctx, which is the topology manager's
	// Poll in every trial that predates the actors.
	Actor Actor
	// Incarnation is the site's server incarnation the statement reached
	// (bumped by a crash or a pod replacement).
	Incarnation int
}

func (e Event) String() string {
	s := fmt.Sprintf("p%03d %s %s", e.Poll, e.Site, e.Kind)
	if e.Detail != "" {
		s += " " + e.Detail
	}
	if e.Outcome != "" {
		s += " [" + e.Outcome + "]"
	}
	// The topology manager is the default actor; naming it on every line
	// would only add noise to repro logs that predate the actors.
	if e.Actor != "" && e.Actor != ActorTM {
		s += " by=" + string(e.Actor)
	}
	return s
}

// Violation is an invariant breach detected during or after a trial.
type Violation struct {
	Invariant string
	Poll      int
	Detail    string
}

func (v Violation) String() string {
	return fmt.Sprintf("%s @p%03d: %s", v.Invariant, v.Poll, v.Detail)
}

// ---------------------------------------------------------------------------
// Site + cluster model
// ---------------------------------------------------------------------------

// siteData is the full state of one simulated MySQL server. All access goes
// through Cluster.mu.
type siteData struct {
	name string
	host string
	lbIP string
	uuid string

	// serverUUID is the identity @@server_uuid reports and the GTID stream
	// the site's own writes land in. It starts as uuid and changes only when
	// a pod replacement brings up a regressed (restored) data directory,
	// which MySQL boots with a fresh auto.cnf.
	serverUUID string
	// pod numbers the site's pods (session_identity.go): a pod
	// replacement starts the next one, a crash and its recovery keep it.
	pod int
	// incarnation counts server processes: a crash or a pod replacement
	// starts a new one. A pinned session captures it at pin time and fails
	// every later call once it moves (the connection broke), however the
	// address resolves now.
	incarnation int
	// clonedAt is the incarnation the site's last clone created (0 when
	// it was never cloned into): the streams it owned before that are
	// superseded (supersededByClone).
	clonedAt int
	// history is a bounded log of executed-set snapshots, one per tick,
	// that a regressing pod replacement rolls back to.
	history []gtidVec

	crashed       bool
	readOnly      bool
	superReadOnly bool
	// killed: the site's sidecar killed its mysqld (crashed is set too),
	// and the container starts it again at restartAt (Tick); the pod, and
	// its sidecar, run meanwhile.
	killed    bool
	restartAt int

	// Replication channel state. ioWant/sqlWant are the thread run flags
	// (START/STOP REPLICA); the *effective* running state additionally
	// requires reachability of the source and no sticky thread error.
	replConfigured bool
	sourceHost     string
	ioWant         bool
	sqlWant        bool
	ioErr          string
	sqlErr         string

	executed  gtidVec // applied transactions (durable)
	retrieved gtidVec // fetched into relay log (durable, purged by RESET REPLICA ALL)

	// The binary log, as far as a rotation shows: binlogSeq counts the
	// files opened by FLUSH BINARY LOGS and binlogPrev is the active
	// file's Previous_gtids header, the executed set when it was opened
	// (nil: the file the site started the trial with).
	binlogSeq  int
	binlogPrev gtidVec

	hasData bool

	// The InnoDB master keys of the server's identity (follower_keys.go):
	// how many, whether a rotation runs on the server now, and how many
	// the operator's rotations stored.
	innodbKeys      int
	keyRotating     bool
	rotationsStored int
	// wrap-up P3: a rotation OpSidecarRotation holds until this poll
	// (sidecar_rotation.go). Its K=1 partition is the site's
	// opLinkRotation cause (Cluster.opLinkCauses).
	rotationHeldUntil int
}

// Cluster is the shared virtual MySQL cluster plus fault state. The operator
// interacts with it only through simChecker/simDNS; the harness mutates fault
// state and pumps workload+replication between polls.
type Cluster struct {
	mu     sync.Mutex
	sites  []*siteData
	byName map[string]*siteData
	byHost map[string]*siteData
	byLBIP map[string]string // lb ip -> site name

	// Fault state.
	//
	// opLinkDown is whether a site is cut off from the operator: the
	// union of opLinkCauses, the independent faults that cut it (each heal
	// releases only its own cause).
	opLinkDown   map[string]bool
	opLinkCauses map[string]opLinkCause
	// dirLinkDown is whether from cannot reach to (key: dirKey(from, to)):
	// the union of dirLinkCauses, as opLinkDown is of opLinkCauses.
	dirLinkDown   map[string]bool
	dirLinkCauses map[string]dirLinkCause
	ambiguousMuts map[string]int // site -> next N mutations apply-but-error
	failMuts      map[string]int // site -> next N mutations error-without-apply
	// FLUSH BINARY LOGS faults, counted apart from failMuts/ambiguousMuts so
	// a flush never uses up a fault meant for a promotion statement.
	// flushFail: the next N flushes fail without rotating. flushSlow: the
	// next N block until the caller gives up; with flushLate the server
	// still rotates afterwards (lateFlushes, applied by the next Tick).
	flushFail   map[string]int
	flushSlow   map[string]int
	flushLate   map[string]bool
	lateFlushes map[string]int
	// pinBreak: the Nth statement on a pinned session to the site breaks
	// that connection (OpBreakPinnedSession, session_faults.go).
	pinBreak map[string]int
	// advanceClock moves the trial's fake clock; a slow flush uses it to
	// take simulated time (nil: no clock wired, a slow flush only blocks).
	advanceClock func(time.Duration)
	fetchStalled map[string]bool
	applyStalled map[string]bool
	drainStalled map[string]bool
	dnsDenied    bool
	statusDenied bool
	// stateDenied rejects writes to the out-of-band anti-flap store. It is
	// a SEPARATE knob from statusDenied on purpose: the two durable paths
	// have different RBAC rules and different admission chains in
	// production, so a trial in which only one is denied is the realistic
	// case, and the one the durable store exists to survive.
	stateDenied bool

	// acked accumulates every transaction acknowledged to the simulated
	// application, across all primaries the trial ever had.
	acked gtidVec

	// Event capture. pollEvents always holds the current poll's events (for
	// per-poll invariants); the full log is kept only in capture mode.
	capture    bool
	events     []Event
	pollEvents []Event
	seq        int
	// nextSeq mirrors seq for readers that cannot take c.mu (SeqNow).
	nextSeq atomic.Int64
	// pollGrants are the write grants that landed since BeginPoll
	// (grants.go); onGrant lets the trial runner stamp each one, with
	// c.mu held.
	pollGrants []GrantRecord
	grants     []GrantRecord // every grant, in capture mode only
	onGrant    func(g *GrantRecord)
	poll       int
	// stmtIssuedSeq and stmtIssuedEvidence are c.seq and writableEvidence
	// when the statement being applied was issued (before a slow
	// statement's yield): what the operator could know when it sent it
	// (grants.go, GrantRecord.IssuedSeq and Evidence).
	stmtIssuedSeq      int
	stmtIssuedEvidence map[string]int
	// stmtLate marks the grant being applied as GrantRecord.Late.
	stmtLate bool
	// writableEvidence is, per site, c.seq when the operator process last
	// learned that the site answers writable (grants.go,
	// noteWritableEvidenceLocked): what it learned follows every event
	// numbered below it. The harness forgets it when the process is
	// replaced (ForgetOperatorEvidence).
	writableEvidence map[string]int
	// writableStart is, per site, the event that began its current
	// writable period (grants.go, noteWritableStartLocked); absent for the
	// trial's first primary.
	writableStart map[string]WritableStart

	// Mid-Execute operator death. crashCountdown counts operator mutations
	// down to the fatal one; -1 means unarmed. operatorDead gates every
	// operator-side interaction with the model afterwards.
	crashCountdown int
	crashPreApply  bool
	operatorDead   bool

	// Model-detected violations (checked at mutation time).
	violations []Violation

	// Planned-failover actor hooks (nil in trials without actors).
	//
	// yield is called by a slow statement between issue and apply and again
	// between apply and acknowledgement, with c.mu released (see
	// simChecker.mutate). slow decides which statements are slow.
	yield func(point string)
	slow  func(site string, kind EventKind, actor Actor) bool
	// onMutation observes every applied (or applied-ambiguous) mutation
	// after it lands, with c.mu held. The planned monitor uses it.
	onMutation func(e Event, before, after SiteTruth)
	// onEvent observes every event as it is recorded, with c.mu held, so
	// attempts that did not land are visible too.
	onEvent func(e Event)

	// wrap-up P2: the emergency promotion attempt faults and session ids
	// (emergency_attempt.go).
	attempt attemptSim
}

// SiteSpec configures one simulated site.
type SiteSpec struct {
	Name           string
	Host           string
	LoadBalancerIP string
	UUID           string
}

// NewCluster builds a cluster in a converged steady state: the first site is
// the writable primary holding baselineTxns transactions, every other site is
// a fenced read-only replica of it, fully caught up.
func NewCluster(specs []SiteSpec, baselineTxns int64) *Cluster {
	c := &Cluster{
		byName:        make(map[string]*siteData),
		byHost:        make(map[string]*siteData),
		byLBIP:        make(map[string]string),
		opLinkDown:    make(map[string]bool),
		opLinkCauses:  make(map[string]opLinkCause),
		dirLinkDown:   make(map[string]bool),
		dirLinkCauses: make(map[string]dirLinkCause),
		ambiguousMuts: make(map[string]int),
		failMuts:      make(map[string]int),
		flushFail:     make(map[string]int),
		flushSlow:     make(map[string]int),
		flushLate:     make(map[string]bool),
		lateFlushes:   make(map[string]int),
		fetchStalled:  make(map[string]bool),
		applyStalled:  make(map[string]bool),
		drainStalled:  make(map[string]bool),
		acked:         make(gtidVec),

		crashCountdown: -1,
	}
	primaryUUID := specs[0].UUID
	base := gtidVec{primaryUUID: baselineTxns}
	for i, sp := range specs {
		s := &siteData{
			name:     sp.Name,
			host:     sp.Host,
			lbIP:     sp.LoadBalancerIP,
			uuid:     sp.UUID,
			executed: base.clone(),
			hasData:  baselineTxns > 0,

			serverUUID: sp.UUID,
			// An encrypted group: every server has its InnoDB master key.
			innodbKeys: 1,
		}
		if i == 0 {
			s.readOnly = false
			s.superReadOnly = false
			s.retrieved = make(gtidVec)
		} else {
			s.readOnly = true
			s.superReadOnly = true
			s.replConfigured = true
			s.sourceHost = specs[0].Host
			s.ioWant = true
			s.sqlWant = true
			s.retrieved = base.clone()
		}
		c.sites = append(c.sites, s)
		c.byName[sp.Name] = s
		c.byHost[canonicalHost(sp.Host)] = s
		c.byLBIP[sp.LoadBalancerIP] = sp.Name
	}
	c.acked = base.clone()
	return c
}

func canonicalHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	h = strings.TrimSuffix(h, ":3306")
	return strings.TrimSuffix(h, ".")
}

// dirKey identifies the directed link from → to. It is ordered: dirKey("a","b")
// and dirKey("b","a") are distinct, so a one-way cut is representable.
func dirKey(from, to string) string {
	return from + ">" + to
}

// SetCapture enables full event logging (used when reproducing a failure).
func (c *Cluster) SetCapture(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.capture = on
}

// BeginPoll stamps the poll index and resets the per-poll event window.
func (c *Cluster) BeginPoll(p int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.poll = p
	c.pollEvents = c.pollEvents[:0]
	c.pollGrants = c.pollGrants[:0]
}

// PollEvents returns a copy of the events recorded since BeginPoll.
func (c *Cluster) PollEvents() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Event, len(c.pollEvents))
	copy(out, c.pollEvents)
	return out
}

// Events returns the full captured event log (capture mode only).
func (c *Cluster) Events() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Event, len(c.events))
	copy(out, c.events)
	return out
}

// Violations returns model-detected violations so far.
func (c *Cluster) Violations() []Violation {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Violation, len(c.violations))
	copy(out, c.violations)
	return out
}

// event must be called with c.mu held.
func (c *Cluster) event(site string, kind EventKind, detail, outcome string) Event {
	return c.eventBy(site, kind, detail, outcome, "")
}

// eventBy records an event attributed to actor. Must be called with c.mu
// held.
func (c *Cluster) eventBy(site string, kind EventKind, detail, outcome string, actor Actor) Event {
	e := Event{Poll: c.poll, Seq: c.seq, Site: site, Kind: kind, Detail: detail, Outcome: outcome, Actor: actor}
	if s := c.byName[site]; s != nil {
		e.Incarnation = s.incarnation
	}
	c.seq++
	c.nextSeq.Store(int64(c.seq))
	c.pollEvents = append(c.pollEvents, e)
	if c.capture {
		c.events = append(c.events, e)
	}
	if c.onEvent != nil {
		c.onEvent(e)
	}
	return e
}

// SeqNow is the sequence number the next event will get: an event with a
// lower Seq happened before the call, one with this Seq or higher after
// it. It takes no lock, so the operator's log handler can stamp a line
// with it whatever the caller holds.
func (c *Cluster) SeqNow() int { return int(c.nextSeq.Load()) }

// violate must be called with c.mu held.
func (c *Cluster) violate(invariant, detail string) {
	c.violations = append(c.violations, Violation{Invariant: invariant, Poll: c.poll, Detail: detail})
}

// ---------------------------------------------------------------------------
// Truth accessors (harness/invariant side)
// ---------------------------------------------------------------------------

// SiteTruth is a read-only snapshot of one site's model state.
type SiteTruth struct {
	Name          string
	Crashed       bool
	ReadOnly      bool
	SuperReadOnly bool
	OpLinkDown    bool
	ReplConfig    bool
	SourceHost    string
	IORunning     bool
	SQLRunning    bool
	LastError     string
	Executed      gtidVec
	Retrieved     gtidVec
	ServerUUID    string
	Incarnation   int
	// ClonedAt is the incarnation the site's last clone created (0: never
	// cloned). Streams the site issued before it are superseded
	// (supersededByClone).
	ClonedAt int
	// BinlogSeq and BinlogPrev are the binary log model (siteData).
	BinlogSeq  int
	BinlogPrev gtidVec
}

// Writable reports whether the site would accept an application write.
func (t SiteTruth) Writable() bool {
	return !t.Crashed && !t.ReadOnly && !t.SuperReadOnly
}

// Reachable reports whether the operator can reach the site.
func (t SiteTruth) Reachable() bool {
	return !t.Crashed && !t.OpLinkDown
}

// Truth returns a snapshot of every site's model state, in site order.
func (c *Cluster) Truth() []SiteTruth {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]SiteTruth, 0, len(c.sites))
	for _, s := range c.sites {
		io, sql := c.effectiveThreadsLocked(s)
		out = append(out, SiteTruth{
			Name:          s.name,
			Crashed:       s.crashed,
			ReadOnly:      s.readOnly,
			SuperReadOnly: s.superReadOnly,
			OpLinkDown:    c.opLinkDown[s.name],
			ReplConfig:    s.replConfigured,
			SourceHost:    s.sourceHost,
			IORunning:     io,
			SQLRunning:    sql,
			LastError:     firstNonEmpty(s.sqlErr, s.ioErr),
			Executed:      s.executed.clone(),
			Retrieved:     s.retrieved.clone(),
			ServerUUID:    s.serverUUID,
			Incarnation:   s.incarnation,
			ClonedAt:      s.clonedAt,
			BinlogSeq:     s.binlogSeq,
			BinlogPrev:    s.binlogPrev.clone(),
		})
	}
	return out
}

// truthLocked is one site's SiteTruth. Must be called with c.mu held.
func (c *Cluster) truthLocked(s *siteData) SiteTruth {
	io, sql := c.effectiveThreadsLocked(s)
	return SiteTruth{
		Name:          s.name,
		Crashed:       s.crashed,
		ReadOnly:      s.readOnly,
		SuperReadOnly: s.superReadOnly,
		OpLinkDown:    c.opLinkDown[s.name],
		ReplConfig:    s.replConfigured,
		SourceHost:    s.sourceHost,
		IORunning:     io,
		SQLRunning:    sql,
		LastError:     firstNonEmpty(s.sqlErr, s.ioErr),
		Executed:      s.executed.clone(),
		Retrieved:     s.retrieved.clone(),
		ServerUUID:    s.serverUUID,
		Incarnation:   s.incarnation,
		ClonedAt:      s.clonedAt,
		BinlogSeq:     s.binlogSeq,
		BinlogPrev:    s.binlogPrev.clone(),
	}
}

// writableSitesLocked lists the truth-writable sites in site order. Must
// be called with c.mu held.
func (c *Cluster) writableSitesLocked() []string {
	var out []string
	for _, s := range c.sites {
		if !s.crashed && !s.readOnly && !s.superReadOnly {
			out = append(out, s.name)
		}
	}
	return out
}

// PodDown reports whether the named site's pod is down: its MySQL is down
// for any reason other than its sidecar's kill of mysqld, which leaves the
// pod and the sidecar running.
func (c *Cluster) PodDown(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[name]
	return s.crashed && !s.killed
}

// SiteCrashed reports whether the named site's process is down.
func (c *Cluster) SiteCrashed(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byName[name].crashed
}

// Acked returns the ledger of all application-acknowledged transactions.
func (c *Cluster) Acked() gtidVec {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acked.clone()
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// effectiveThreadsLocked computes the observable replica thread states.
func (c *Cluster) effectiveThreadsLocked(s *siteData) (io, sql bool) {
	if !s.replConfigured || s.crashed {
		return false, false
	}
	io = s.ioWant && s.ioErr == ""
	if io {
		src := c.byHost[canonicalHost(s.sourceHost)]
		if src == nil || src.crashed || c.dirLinkDown[dirKey(s.name, src.name)] || src == s {
			io = false // "Connecting": link or source down
		}
	}
	sql = s.sqlWant && s.sqlErr == ""
	return io, sql
}

// ---------------------------------------------------------------------------
// Fault mutators (harness thread, between polls)
// ---------------------------------------------------------------------------

func (c *Cluster) Crash(site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if s.crashed {
		// A pod whose mysqld its sidecar killed goes down with it: it does
		// not restart on its own any more.
		s.killed = false
		return
	}
	s.crashed = true
	// A crash ends a rotation the server was running.
	s.keyRotating = false
	// The process is gone: every connection to it is broken, so a session
	// pinned before the crash can never reach the server that boots next.
	s.incarnation++
	c.event(site, EvCrash, "", "")
}

// Recover restarts a crashed site. fenced=true models the sidecar winning the
// boot race (comes back super_read_only). Otherwise mysqld comes back with
// the read_only=ON it is started with and super_read_only OFF, or, with
// bootWritable, writable: a pod not yet rolled to that flag mid-upgrade,
// the "old primary respawned writable" case. Replica threads auto-start
// when channel metadata exists (MySQL default, no skip_replica_start).
func (c *Cluster) Recover(site string, fenced, bootWritable bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if !s.crashed {
		return
	}
	s.crashed = false
	s.killed = false
	switch {
	case fenced:
		s.readOnly = true
		s.superReadOnly = true
	case bootWritable:
		s.readOnly = false
		s.superReadOnly = false
	default:
		s.readOnly = true
		s.superReadOnly = false
	}
	if s.replConfigured {
		s.ioWant = true
		s.sqlWant = true
		s.ioErr = ""
		s.sqlErr = ""
	}
	e := c.event(site, EvRecoverSite, fmt.Sprintf("fenced=%v bootWritable=%v", fenced, bootWritable), "")
	if bootWritable && !fenced {
		c.noteWritableStartLocked(site, e, true)
	}
}

// opLinkCause is one independent fault that cuts a site off from the
// operator. A site's link is down while any cause holds, and each fault's
// heal releases only its own cause: a rotation's partition that ends does
// not heal an ordinary partition that still stands, nor the reverse.
type opLinkCause uint8

const (
	// opLinkPartition: OpPartOpSite (healed by OpHealOpSite), and the
	// tests' SetOperatorLink.
	opLinkPartition opLinkCause = 1 << iota
	// opLinkSilentWitness: OpSilentWitness (OpSilentWitnessHeal).
	opLinkSilentWitness
	// opLinkRotation: a K=1 OpSidecarRotation (OpSidecarRotationHeal).
	opLinkRotation
	// opLinkIsolation: a held clear's whole-site cut (OpHoldClear with
	// Down, driveIsolations), released when the isolation ends.
	opLinkIsolation
)

// SetOperatorLink cuts or heals a site's ordinary partition from the
// operator (opLinkPartition). Another cause that holds keeps the link down.
func (c *Cluster) SetOperatorLink(site string, down bool) {
	c.SetOperatorLinkCause(site, opLinkPartition, down)
}

// SetOperatorLinkCause sets or releases one cause of site's cut from the
// operator. The link is down while any cause holds; the partition and heal
// events record the link's own transitions.
func (c *Cluster) SetOperatorLinkCause(site string, cause opLinkCause, down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if down {
		c.opLinkCauses[site] |= cause
	} else {
		c.opLinkCauses[site] &^= cause
	}
	c.setOperatorLinkLocked(site)
}

// HealOperatorLink releases every cause of site's cut from the operator
// (the trial's final heal).
func (c *Cluster) HealOperatorLink(site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opLinkCauses[site] = 0
	c.setOperatorLinkLocked(site)
}

// OperatorLinkCauseHeld reports whether cause holds for site.
func (c *Cluster) OperatorLinkCauseHeld(site string, cause opLinkCause) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opLinkCauses[site]&cause != 0
}

// setOperatorLinkLocked derives site's link from its causes. The caller
// holds c.mu.
func (c *Cluster) setOperatorLinkLocked(site string) {
	down := c.opLinkCauses[site] != 0
	if c.opLinkDown[site] == down {
		return
	}
	c.opLinkDown[site] = down
	if down {
		c.event(site, EvPartOpSite, "", "")
	} else {
		c.event(site, EvHealOpSite, "", "")
	}
}

// dirLinkCause is one independent fault that cuts a directed site-to-site
// link, as opLinkCause is for the operator link: the link is down while any
// cause holds, and each fault's end releases only its own cause, so an
// ordinary partition's heal does not end a held clear's isolation, nor the
// reverse (review 4, codex verify F9).
type dirLinkCause uint8

const (
	// dirLinkPartition: OpPartPair/OpHealPair and OpPartOneWay/
	// OpHealOneWay (one cause: a pair heal also heals a one-way cut of the
	// pair, as it always did), and the tests' SetDirLink and SetPairLink.
	dirLinkPartition dirLinkCause = 1 << iota
	// dirLinkIsolation: a held clear's whole-site cut (OpHoldClear with
	// Down, driveIsolations).
	dirLinkIsolation
)

// SetDirLink cuts or heals the directed link from → to. "down" means
// requests initiated at from cannot reach to (replica IO, sidecar peer
// HTTP). The reverse direction is unchanged. Another cause that holds
// keeps the link down.
func (c *Cluster) SetDirLink(from, to string, down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setDirLinkLocked(from, to, down)
}

// SetPairLink is shape C: both directed cuts. One schedule op, one repro
// event, two map keys. Implemented as sugar over the directional primitive
// so there is one mechanism rather than two.
func (c *Cluster) SetPairLink(a, b string, down bool) {
	c.SetPairLinkCause(a, b, dirLinkPartition, down)
}

// SetPairLinkCause sets or releases one cause of both directed cuts
// between a and b. The pair events record the links' own transitions.
func (c *Cluster) SetPairLinkCause(a, b string, cause dirLinkCause, down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	changed := c.setDirLinkCauseLocked(a, b, cause, down)
	changed = c.setDirLinkCauseLocked(b, a, cause, down) || changed
	c.pairEventLocked(a, b, changed, down)
}

// HealPairLink releases every cause of both directed cuts between a and b
// (the trial's final heal).
func (c *Cluster) HealPairLink(a, b string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dirLinkCauses[dirKey(a, b)] = 0
	c.dirLinkCauses[dirKey(b, a)] = 0
	changed := c.deriveDirLinkLocked(a, b)
	changed = c.deriveDirLinkLocked(b, a) || changed
	c.pairEventLocked(a, b, changed, false)
}

// DirLinkCauseHeld reports whether cause holds for the link from → to.
func (c *Cluster) DirLinkCauseHeld(from, to string, cause dirLinkCause) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dirLinkCauses[dirKey(from, to)]&cause != 0
}

// pairEventLocked records a pair transition when either link changed.
// Caller holds c.mu.
func (c *Cluster) pairEventLocked(a, b string, changed, down bool) {
	if !changed {
		return
	}
	if down {
		c.event(a, EvPartPair, "peer="+b, "")
	} else {
		c.event(a, EvHealPair, "peer="+b, "")
	}
}

// setDirLinkLocked updates one directed link's partition cause and emits
// the one-way event. Caller holds c.mu.
func (c *Cluster) setDirLinkLocked(from, to string, down bool) {
	if !c.setDirLinkCauseLocked(from, to, dirLinkPartition, down) {
		return
	}
	if down {
		c.event(from, EvPartOneWay, "to="+to, "")
	} else {
		c.event(from, EvHealOneWay, "to="+to, "")
	}
}

// setDirLinkCauseLocked sets or releases cause on from → to and reports
// whether the link itself changed. Caller holds c.mu.
func (c *Cluster) setDirLinkCauseLocked(from, to string, cause dirLinkCause, down bool) bool {
	k := dirKey(from, to)
	if down {
		c.dirLinkCauses[k] |= cause
	} else {
		c.dirLinkCauses[k] &^= cause
	}
	return c.deriveDirLinkLocked(from, to)
}

// deriveDirLinkLocked derives from → to from its causes and reports
// whether it changed. Caller holds c.mu.
func (c *Cluster) deriveDirLinkLocked(from, to string) bool {
	k := dirKey(from, to)
	down := c.dirLinkCauses[k] != 0
	if c.dirLinkDown[k] == down {
		return false
	}
	c.dirLinkDown[k] = down
	return true
}

// linkDown reports whether from cannot reach to. Test helper; same package.
func (c *Cluster) linkDown(from, to string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dirLinkDown[dirKey(from, to)]
}

func (c *Cluster) AddAmbiguousMutations(site string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ambiguousMuts[site] += n
	c.event(site, EvAmbiguous, fmt.Sprintf("n=%d", n), "")
}

func (c *Cluster) AddFailMutations(site string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failMuts[site] += n
	c.event(site, EvFailMutations, fmt.Sprintf("n=%d", n), "")
}

// AddFlushFailures makes the next n FLUSH BINARY LOGS on site fail without
// rotating.
func (c *Cluster) AddFlushFailures(site string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushFail[site] += n
	c.event(site, EvFlushFail, fmt.Sprintf("n=%d", n), "")
}

// AddSlowFlushes makes the next n FLUSH BINARY LOGS on site block until the
// operator gives up. With late, the server completes each abandoned
// rotation at the next tick, after whatever the operator did meanwhile.
func (c *Cluster) AddSlowFlushes(site string, n int, late bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flushSlow[site] += n
	c.flushLate[site] = late
	c.event(site, EvFlushSlow, fmt.Sprintf("n=%d late=%v", n, late), "")
}

// SetClockAdvancer wires the trial's fake clock, so a slow flush takes
// simulated time (see simChecker.FlushBinaryLogs).
func (c *Cluster) SetClockAdvancer(advance func(time.Duration)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.advanceClock = advance
}

// rotateBinlogLocked opens the next binary log file on s. Must be called
// with c.mu held.
func (c *Cluster) rotateBinlogLocked(s *siteData) {
	s.binlogSeq++
	s.binlogPrev = s.executed.clone()
}

func (c *Cluster) SetApplyStalled(site string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.applyStalled[site] == on {
		return
	}
	c.applyStalled[site] = on
	if on {
		c.event(site, EvStallApply, "", "")
	} else {
		c.event(site, EvHealApply, "", "")
	}
}

func (c *Cluster) SetFetchStalled(site string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fetchStalled[site] == on {
		return
	}
	c.fetchStalled[site] = on
	if on {
		c.event(site, EvStallFetch, "", "")
	} else {
		c.event(site, EvHealFetch, "", "")
	}
}

func (c *Cluster) SetDrainStalled(site string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.drainStalled[site] == on {
		return
	}
	c.drainStalled[site] = on
	if on {
		c.event(site, EvDrainStall, "", "")
	} else {
		c.event(site, EvHealDrain, "", "")
	}
}

// RogueFence models a sidecar or human setting super_read_only=ON outside the
// operator (e.g. a stale fencing lease firing after promotion).
func (c *Cluster) RogueFence(site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if s.crashed {
		return
	}
	s.superReadOnly = true
	s.readOnly = true
	c.event(site, EvWedgeFence, "", "")
}

// RogueWritable models a human running SET GLOBAL read_only=OFF on a replica.
func (c *Cluster) RogueWritable(site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[site]
	if s.crashed {
		return
	}
	was := c.truthLocked(s).Writable()
	s.readOnly = false
	s.superReadOnly = false
	e := c.event(site, EvRogueWritable, "", "")
	if !was {
		c.noteWritableStartLocked(site, e, true)
	}
}

func (c *Cluster) SetDNSDenied(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dnsDenied == on {
		return
	}
	c.dnsDenied = on
	if on {
		c.event("", EvDNSOutage, "", "")
	} else {
		c.event("", EvDNSHeal, "", "")
	}
}

func (c *Cluster) SetStatusDenied(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.statusDenied == on {
		return
	}
	c.statusDenied = on
	if on {
		c.event("", EvStatusOutage, "", "")
	} else {
		c.event("", EvStatusHeal, "", "")
	}
}

// StatusDenied reports whether simulated CR status writes are being rejected.
func (c *Cluster) StatusDenied() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.statusDenied
}

// SetStateDenied toggles the out-of-band anti-flap store outage.
func (c *Cluster) SetStateDenied(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stateDenied == on {
		return
	}
	c.stateDenied = on
	if on {
		c.event("", EvStateOutage, "", "")
	} else {
		c.event("", EvStateHeal, "", "")
	}
}

// StateDenied reports whether out-of-band anti-flap writes are being
// rejected.
func (c *Cluster) StateDenied() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stateDenied
}

// NoteFailoverStateWrite records an out-of-band anti-flap write attempt.
func (c *Cluster) NoteFailoverStateWrite(target string, denied bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	outcome := ""
	if denied {
		outcome = "denied"
	}
	c.event("", EvStateWrite, "target="+target, outcome)
}

// ClearInjectedCallFaults drops un-consumed ambiguous/failing mutation
// counters. Used by heal-all so the settle window is fault-free.
func (c *Cluster) ClearInjectedCallFaults() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.ambiguousMuts)
	clear(c.failMuts)
	clear(c.flushFail)
	clear(c.flushSlow)
	clear(c.flushLate)
	clear(c.pinBreak)
}

// NoteOperatorRestart records the restart in the event stream.
func (c *Cluster) NoteOperatorRestart() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.event("", EvOperatorRestart, "", "")
}

// ForgetOperatorEvidence drops what the operator process learned about the
// sites (writableEvidence): the harness calls it once the old process has
// stopped, its cleanup included, and before the new one starts.
func (c *Cluster) ForgetOperatorEvidence() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.writableEvidence)
}

// ---------------------------------------------------------------------------
// Mid-Execute operator death
// ---------------------------------------------------------------------------
//
// A plain operator restart lands between polls, so every promotion sequence
// it interrupts is interrupted at a boundary the operator chose. Real
// processes die in the middle: after RESET REPLICA ALL and before the
// read_only grant, after fencing one peer and before fencing the next,
// after the promotion and before the durable write.
//
// Death is modeled as "the process stops interacting" rather than as a
// panic: the fatal statement lands (or does not, per PreApply), the flag
// goes up, and from then until the harness builds a replacement, every
// operator-side call — reads, mutations, DNS, status, the anti-flap store —
// fails or is dropped. Unwinding the real stack with a panic would be no
// more faithful (the manager is discarded either way) and would risk
// unwinding through one of Poll's per-site goroutines, where a recover on
// the harness goroutine cannot catch it.

// errOperatorDead is what a dead process's in-flight calls see. It never
// reaches production code paths that inspect error text; it exists so the
// remainder of the dying Poll cannot change the model.
var errOperatorDead = errors.New("dst: operator process died mid-execute")

// ArmOperatorCrash schedules the operator's death on the nth subsequent
// mutation (n == 0 kills on the very next one). preApply kills before the
// statement reaches the server rather than after it applied.
func (c *Cluster) ArmOperatorCrash(n int, preApply bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.operatorDead || c.crashCountdown >= 0 {
		return false
	}
	c.crashCountdown = n
	c.crashPreApply = preApply
	c.event("", EvOperatorArm, fmt.Sprintf("afterMutations=%d preApply=%v", n, preApply), "")
	return true
}

// ReviveOperator clears the death flag; the harness calls it when it builds
// the replacement process.
func (c *Cluster) ReviveOperator() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.operatorDead = false
	c.crashCountdown = -1
}

// DisarmOperatorCrash cancels a countdown that has not fired yet, without
// reviving an operator that already died. Used by heal-all so the settle
// window is fault-free.
func (c *Cluster) DisarmOperatorCrash() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.crashCountdown = -1
}

// OperatorDead reports whether the operator process is currently dead.
func (c *Cluster) OperatorDead() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.operatorDead
}

// crashNowLocked reports whether this mutation is the fatal one, consuming
// the countdown. Must be called with c.mu held.
func (c *Cluster) crashNowLocked() bool {
	if c.crashCountdown < 0 {
		return false
	}
	if c.crashCountdown > 0 {
		c.crashCountdown--
		return false
	}
	c.crashCountdown = -1
	return true
}

// killOperatorLocked marks the process dead. Must be called with c.mu held.
func (c *Cluster) killOperatorLocked(site string, kind EventKind, applied bool) {
	c.operatorDead = true
	c.event(site, EvOperatorDie, fmt.Sprintf("during=%s applied=%v", kind, applied), "")
}

// ---------------------------------------------------------------------------
// Workload + replication pump (harness thread, between polls)
// ---------------------------------------------------------------------------

// Tick advances the data plane by one step: the application writes one
// transaction to every currently-writable site (adversarial: some client
// somewhere still holds a connection to anything writable), then replication
// fetches and applies subject to links, stalls, and errant-GTID breakage.
func (c *Cluster) Tick() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// A master key rotation whose client gave up has finished by now.
	c.endRotationsLocked()

	// A mysqld its sidecar killed is started again by its container,
	// read_only=ON with super_read_only OFF (Recover's default boot).
	for _, s := range c.sites {
		if s.killed && c.poll >= s.restartAt {
			s.crashed, s.killed = false, false
			s.readOnly, s.superReadOnly = true, false
			if s.replConfigured {
				s.ioWant, s.sqlWant = true, true
				s.ioErr, s.sqlErr = "", ""
			}
			c.event(s.name, EvRecoverSite, "after a sidecar kill", "")
		}
	}

	// Rotations the operator abandoned at its bound complete now, on
	// whatever the site has become since (possibly a writable primary).
	for _, s := range c.sites {
		if n := c.lateFlushes[s.name]; n > 0 {
			delete(c.lateFlushes, s.name)
			if !s.crashed {
				c.rotateBinlogLocked(s)
				c.event(s.name, EvFlushBinlog, fmt.Sprintf("file=%d", s.binlogSeq), "late")
			}
		}
	}

	// Application writes. They land in the server's current GTID stream,
	// which is the site's original uuid unless a regressing pod replacement
	// booted a fresh data directory.
	for _, s := range c.sites {
		if s.crashed || s.readOnly || s.superReadOnly {
			continue
		}
		s.executed[s.serverUUID]++
		s.hasData = true
		if c.acked[s.serverUUID] < s.executed[s.serverUUID] {
			c.acked[s.serverUUID] = s.executed[s.serverUUID]
		}
	}

	// Replication pump.
	for _, s := range c.sites {
		if s.crashed || !s.replConfigured {
			continue
		}
		src := c.byHost[canonicalHost(s.sourceHost)]

		// IO thread: fetch from source into the relay log.
		if s.ioWant && s.ioErr == "" && src != nil && src != s && !src.crashed &&
			!c.dirLinkDown[dirKey(s.name, src.name)] {
			// Errant-transaction check (error 1236): with AUTO_POSITION the
			// source refuses a replica that has transactions it lacks.
			if !src.executed.contains(s.executed) {
				s.ioErr = "Got fatal error 1236 from source: replica has transactions the source is missing"
				s.ioWant = false
			} else if !c.fetchStalled[s.name] {
				for u, n := range src.executed {
					if ownsStream(s, u) {
						// The receiver drops events that carry the
						// replica's own server_id (ownloss.go): a site
						// never refetches what it issued itself.
						continue
					}
					from := s.retrieved[u]
					if s.executed[u] > from {
						from = s.executed[u]
					}
					if n > from {
						s.retrieved[u] = n
					} else if s.retrieved[u] < from {
						s.retrieved[u] = from
					}
				}
			}
		}

		// SQL thread: apply the relay backlog.
		if s.sqlWant && s.sqlErr == "" && !c.applyStalled[s.name] {
			for u, n := range s.retrieved {
				if n > s.executed[u] {
					s.executed[u] = n
				}
			}
		}
	}

	c.recordHistoryLocked()
}

// KillOperator marks the operator process dead now, as a mutation's armed
// countdown does (killOperatorLocked), for a death that lands outside
// MySQL: a rollout trial's process dies at an API write. Every later
// operator-side call on this cluster fails until ReviveOperator.
func (c *Cluster) KillOperator(during string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.operatorDead {
		return
	}
	c.operatorDead = true
	c.event("", EvOperatorDie, "during="+during, "")
}
