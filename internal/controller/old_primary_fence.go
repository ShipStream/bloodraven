package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The emergency failover gate (issues #316, #318, #389 and #394).
//
// Rule: before any write grant (an emergency promotion, a primary
// re-assert), the operator identifies every pod that may still accept
// writes and excludes each one with evidence it produces under the
// protocol it actually runs; otherwise it waits for the conservative
// bound. The only exception is the labelled legacy path (D5 below).
//
// Suspects and the demotion set (old_primary_set.go). An emergency failover
// demotes every site that may still be writable, in one publication: a set
// of members {site, token, added}, each with its own token and its own
// clock. Every /active-site answer carries the set (ActiveSiteAnswer.Demotes)
// and every sidecar relays it; a member's sidecar fences when it learns it,
// and renews its operator lease (directly or through a relay) only while it
// is not a member. Adding a member never resets another member's proofs.
// The grant needs every member proven, checked before the relay-log drain
// and again after it; a proven member reopens on any writable observation
// of its pods after its proof.
//
// Pod-bound evidence. The pods of a member's site that may run its mysqld
// are the pods heard in its window (fenceGateWindow before the member was
// added, up to now): named by their own /active-site report, by a peer's
// relay, by the operator's SQL identity probe (@@hostname, the "SQL-heard
// pods"), or by an answer that named them ActivePod. The pod proof holds
// when every one of them reported that its mysqld stopped during its
// termination, echoed the member's token with a fence it confirmed after
// learning it, or reports a proving state confirmed after the member was
// added by the request-timeout margin; and no pod of the site that this
// operator never heard can still hold a lease (ghostFreeLocked). A SQL
// super_read_only=1 read proves nothing about the pod (it is neutral); a
// SQL writable or read_only-without-super_read_only read supersedes the
// pod's earlier proofs.
//
// The lease rule. A member's pods are renewed by no answer served after it
// was added, so each pod's lease runs out by added + the request timeout +
// L*. A pod stays writable past its lease only while every peer attests
// that the operator is down for it too. The witness rule bounds those
// attestations from what a witness site reported later, never from an
// answer the operator served (which may have been lost): a witness pod
// whose requests have all been answered since aU cannot have attested
// since then, and attestations last AttestationTTL. With no witness, the
// gate waits.
//
// Failures. A pod whose sidecar reported that it could neither set
// super_read_only nor kill mysqld blocks every promotion past its site
// until a later proof of the same pod lifts it, or an administrator
// removes it from status.fenceGate.unresolvedFenceFailures. It is never
// aged out, and it survives operator restarts (old_primary_fence_status.go).
//
// Maximum timing (L*, I*, peers*, TTL*, B*, W*): the elementwise maximum of
// the spec, the durable ceiling (status.fenceGate.sidecarTiming) and every
// timing a sidecar reported, so a pod that still runs a longer lease than
// the spec is waited for.
//
// Legacy (D5). While a pod of the group may still run a sidecar without the
// operator lease (v1.10.0 or older; TopologyConfig.LegacyPossible), the
// lease rule and the unheard-pod bound prove nothing: a member is proven by
// its pods' evidence ("early") or promoted at added + rtt + L* + B* + s
// with no writable observation after it ("deadline"), and either grant is
// labelled: a Warning Event, a counter and a WARN line.
const (
	// fenceGateSlack covers scheduling delay and the clock rate difference
	// between the operator and a sidecar over a gate.
	fenceGateSlack = 3 * time.Second
	// demotionIntentMinTTL is the shortest time a published demotion stays
	// valid without the emergency path refreshing it. It exceeds the 30s
	// relay-log drain bound so a demotion does not lapse mid-drain.
	demotionIntentMinTTL = 45 * time.Second
	// maxPodsPerSite bounds the pods the gate tracks per site. A site with
	// more pods heard of in the window counts as one whose pods cannot all
	// be told apart: the pod proof is off for it until they age out.
	maxPodsPerSite = 32
	// sidecarWatchdogTick is the sidecar's watchdog interval: a sidecar
	// whose lease and attestations have run out fences within one tick
	// plus its FenceBudget.
	sidecarWatchdogTick = time.Second
	// maxPodHostnameLen: the kubelet truncates a pod's hostname to 63
	// characters, so a hostname that long may name another pod with the
	// same prefix.
	maxPodHostnameLen = 63
)

// Legacy grant paths (fenceProof.path), the label of a promotion past an
// old primary whose sidecar may predate the operator lease.
const (
	legacyPathEarly    = "early"
	legacyPathDeadline = "deadline"
)

// fenceObservation is a fence state and when it was last confirmed, on the
// operator's clock: at is a lower bound (a proof must be newer than the
// demotion by it), seen an upper bound (a reported failure blocks the gate
// if it may be newer than the demotion).
type fenceObservation struct {
	state sidecar.FenceState
	at    time.Time
	seen  time.Time
}

// sidecarContact is what the operator knows of one site's sidecars from
// the /active-site requests it served.
type sidecarContact struct {
	protocol int
	// heard is when the site's latest request arrived.
	heard time.Time
}

// ownReport is what a pod's own latest /active-site request said about its
// operator link: the witness rule's input.
type ownReport struct {
	protocol int
	heard    time.Time
	// attestableUntil (aU) is the latest time the sidecar may have answered
	// a peer's ping "operator unreachable": the start of its current run of
	// answered requests plus the request timeout.
	attestableUntil time.Time
	// reachableUntil (rU) is the latest time the sidecar was certainly in
	// that run; zero when the request said the previous one was not
	// answered (ReachableForMs 0).
	reachableUntil time.Time
	// timing is the fence timing the request said the sidecar runs with
	// (zero when it said none). The maximum timing counts it while the gate
	// tracks the pod, so it ages out with the pod (V5).
	timing sidecar.FenceTiming
}

// podContact is what the operator knows of one pod: its sidecar's reports
// (its own or relayed by a peer) and the operator's own SQL reads of it.
//
// Observations carry bounds on when they were confirmed (at, the earliest;
// seen, the latest). A proof is cleared only by a state that does not prove
// the fence and was confirmed after it for certain (its at after the
// proof's seen), so a request that was sent before the proof but arrived
// after it, or a peer's stale relay, leaves it standing. A failure is
// lifted the same way: only by a proof confirmed after it for certain.
type podContact struct {
	// heard is the latest time the pod was heard of.
	heard time.Time
	// fence is its sidecar's latest fence observation, own or relayed.
	fence fenceObservation
	// nonProvingAt is the latest lower bound of a confirmed state that does
	// not prove a fence (writable, read-only without super_read_only,
	// failed, or no state yet), from a report or a SQL read.
	nonProvingAt time.Time
	// writableSeen is the latest upper bound of a writable observation of
	// the pod (a report, a relay or a SQL read); notWritableSeen the same
	// for an observation that it is not writable (read-only, fenced,
	// killed or absent). The pod answers writable now while writableSeen
	// is the later.
	writableSeen    time.Time
	notWritableSeen time.Time
	// tokenProof is the demotion token the pod's own latest token-bound
	// report echoed with a proving state (tokenState), confirmed at the
	// latest at tokenSeen; empty when there is none. It proves the fence of
	// the member whose token it is.
	tokenProof string
	tokenState sidecar.FenceState
	tokenSeen  time.Time
	// tokenPromoEnded: that report also said the proof began after the
	// sidecar ended every emergency promotion session of its server
	// (SidecarReport.PromotionSessionsEnded), which a member that is an
	// unresolved attempt's candidate needs (podProofLocked).
	tokenPromoEnded bool
	// terminatedSeen is the latest confirmation of the pod's own report
	// that it received SIGTERM and its mysqld is gone (absent or killed);
	// terminatedAt its lower bound and terminatedToken the token the report
	// echoed. It counts for a member whose token it echoes, or that was
	// added no later than terminatedAt.
	terminatedSeen  time.Time
	terminatedAt    time.Time
	terminatedToken string
	// failedSeen and failedAt bound the confirmation of the pod's latest
	// FenceStateFailed; zero when none, or a proof confirmed after it for
	// certain lifted it.
	failedSeen time.Time
	failedAt   time.Time
	// failedPersisted: status.fenceGate.unresolvedFenceFailures held this
	// failure (old_primary_fence_status.go).
	failedPersisted bool
	// proofAt is the latest lower bound of a proving observation of the
	// pod: a failure confirmed no later than it is ignored.
	proofAt time.Time
	// runningAt is the latest lower bound of an observation that says
	// mysqld runs (anything but killed or absent, a SQL answer included).
	runningAt time.Time
	// Start of the last identified SQL read, only if it saw both
	// read_only and super_read_only on in that single statement.
	fencedProbeStart time.Time
	// readBackToken and readBackSeen are a legacy pinned SQL read-back of
	// the pod (super_read_only=1, after the member's added + margin) under
	// the member whose token it is: a proof only while LegacyPossible.
	readBackToken string
	readBackSeen  time.Time
	// own is the pod's own latest request (nil when only relayed or
	// SQL-heard).
	own *ownReport
	// goneAt is when the Kubernetes API answered that the pod no longer
	// exists (lookupGoneWitnessPods, V9). While it is later than heard, the
	// pod keeps no witness site from vouching; hearing the pod again ends
	// that.
	goneAt time.Time
	// liveAt is when the pod's own latest accepted request that did not say
	// it terminates arrived, grantedAt when the operator last granted the
	// pod writes: a termination confirmed before either ends no pod
	// (last_writer.go).
	liveAt    time.Time
	grantedAt time.Time
}

// sawLive reports whether anything said that the pod's mysqld runs, or gave it
// writes: more than a fence failure restored from status.
func (p *podContact) sawLive() bool {
	return p != nil && (!p.liveAt.IsZero() || !p.grantedAt.IsZero() || !p.runningAt.IsZero())
}

// observe records a fence observation of the pod.
func (p *podContact) observe(obs fenceObservation) {
	if obs.seen.After(p.heard) {
		p.heard = obs.seen
	}
	if !obs.seen.Before(p.fence.seen) {
		p.fence = obs
	}
	if !stopsMySQLD(obs.state) && obs.at.After(p.runningAt) {
		p.runningAt = obs.at
	}
	switch obs.state {
	case sidecar.FenceStateWritable:
		if obs.seen.After(p.writableSeen) {
			p.writableSeen = obs.seen
		}
	case sidecar.FenceStateUnknown, sidecar.FenceStateFailed:
	default:
		if obs.seen.After(p.notWritableSeen) {
			p.notWritableSeen = obs.seen
		}
	}
	if obs.state.Proves() {
		if obs.at.After(p.proofAt) {
			p.proofAt = obs.at
		}
		if !p.failedSeen.IsZero() && obs.at.After(p.failedSeen) {
			p.failedSeen, p.failedAt, p.failedPersisted = time.Time{}, time.Time{}, false
		}
		return
	}
	p.supersede(obs.at)
	// A failure confirmed no later than a proof of the pod was certainly
	// confirmed (a peer's stale relay, a late request) is history the
	// proof superseded, not a new failure.
	if obs.state == sidecar.FenceStateFailed && obs.seen.After(p.failedSeen) && obs.seen.After(p.proofAt) {
		p.failedSeen, p.failedAt = obs.seen, obs.at
	}
}

// supersede records a state that does not prove the fence, confirmed no
// earlier than at: proofs confirmed before it for certain no longer hold.
func (p *podContact) supersede(at time.Time) {
	if at.After(p.nonProvingAt) {
		p.nonProvingAt = at
	}
	if !p.tokenSeen.IsZero() && at.After(p.tokenSeen) {
		p.tokenProof, p.tokenState, p.tokenSeen, p.tokenPromoEnded = "", "", time.Time{}, false
	}
	if !p.terminatedSeen.IsZero() && at.After(p.terminatedSeen) {
		p.terminatedSeen, p.terminatedAt, p.terminatedToken = time.Time{}, time.Time{}, ""
	}
	if !p.readBackSeen.IsZero() && at.After(p.readBackSeen) {
		p.readBackToken, p.readBackSeen = "", time.Time{}
	}
}

// proofStands reports whether a proof confirmed at the latest at seen is
// not superseded for certain by a non-proving state of the pod.
func (p *podContact) proofStands(seen time.Time) bool {
	return !seen.IsZero() && !p.nonProvingAt.After(seen)
}

// terminatedFor reports whether the pod's standing termination report
// counts for member m.
func (p *podContact) terminatedFor(m *demotionMember) bool {
	if p.terminatedSeen.IsZero() || !p.proofStands(p.terminatedSeen) {
		return false
	}
	return (p.terminatedToken != "" && p.terminatedToken == m.token) || !p.terminatedAt.Before(m.added)
}

// demotionMember is one site of a published demotion set: its token on the
// wire (sidecar.Demotion.Token), when it joined the set, and its latched
// proof.
type demotionMember struct {
	site  string
	token string
	added time.Time
	// proof is the member's latched verdict once proven: a fence that has
	// happened is not undone when a witness's run later breaks. A writable
	// observation of a pod of the site at or after provenAt clears it.
	proof    *fenceProof
	provenAt time.Time
}

// demotionIntent is the published demotion set: an emergency failover from
// its members to candidate is under way. refreshed is the emergency path's
// latest confirmation; members are in publication order.
type demotionIntent struct {
	refreshed time.Time
	members   []*demotionMember
	candidate string
	// recovering: all sites returned read-only and the primary
	// re-assertion took over. The demotions still stand, but a previous
	// emergency candidate is no longer in flight.
	recovering bool
	// keptFor is the candidate of a failover that was recorded without
	// knowing its pod: the publication stands until a poll observes it as
	// the primary (keepDemotionFor).
	keptFor string
}

func (in *demotionIntent) member(site string) *demotionMember {
	for _, m := range in.members {
		if m.site == site {
			return m
		}
	}
	return nil
}

func (in *demotionIntent) sites() []string {
	out := make([]string, len(in.members))
	for i, m := range in.members {
		out[i] = m.site
	}
	return out
}

// demoteTokenNonce is this operator process's part of every demotion token,
// so a token is never reused by another process.
var demoteTokenNonce = sync.OnceValue(func() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
})

// demoteTokenSeq numbers the tokens of this process, so two members added
// at the same instant (a fake clock) still differ.
var demoteTokenSeq atomic.Uint64

// newDemoteToken returns a member's token: the process nonce, a sequence
// number and the time it was added.
func newDemoteToken(at time.Time) string {
	return fmt.Sprintf("%s.%d.%d", demoteTokenNonce(), demoteTokenSeq.Add(1), at.UnixNano())
}

// fenceGate is the operator's side of the protocol. Its own mutex keeps the
// /active-site handler off the topology manager's lock; it is taken after
// tm.mu, never before.
type fenceGate struct {
	mu sync.Mutex
	// createdAt is the coverage start C: when this process's gate was
	// created, inherited by a manager that replaces another in the same
	// process (inheritFenceGate).
	createdAt time.Time
	contacts  map[string]*sidecarContact
	// attemptCandidates are the candidates of the emergency promotion
	// attempts whose outcome is unproven, as the latest verdict read them
	// (tm.mu is never taken under mu): their pods prove a fence only with
	// evidence that no promotion session runs (attemptCandidatePodProofLocked).
	attemptCandidates map[string]bool
	// attemptClearsDead is, by candidate, the latest clearsDeadAt of
	// those attempts: a member that is one is proven by a time bound (its
	// lease, no pod heard, the legacy deadline) only once its sidecar has
	// had the time to end the attempt's sessions after the clears could
	// last apply (attemptSessionsEndedByLocked).
	attemptClearsDead map[string]time.Time
	// attemptSessionListed are those candidates whose attempt's session
	// the latest resolution that read the candidate found still listed
	// after its KILL, on the attempt's boot (attemptSessionsListed): no
	// time bound proves such a member, only a pod proof
	// (attemptSessionsEndedByLocked).
	attemptSessionListed map[string]bool
	// attemptCandidatePods are, by candidate site, the pods those attempts'
	// sessions ran in, and attemptEndedStored the ones whose end the
	// attempt's marker holds (last_writer.go).
	attemptCandidatePods map[string][]string
	// attemptPodsSeq is the refresh attemptCandidatePods is from.
	attemptPodsSeq     uint64
	attemptEndedStored map[podKey]bool
	// attemptsUnread: the attempts' markers could not be read yet.
	attemptsUnread bool
	// writer is the last primary's pods, ended the pods that have ended
	// (last_writer.go), and writerWake says a report changed either.
	writer     lastWriter
	ended      map[podKey]podEnded
	writerWake bool
	// unrecorded is, by site, the pod a planned failover or a maintenance
	// handoff sent its clears to, until its promotion is recorded there or
	// they are excluded (noteUnrecordedGrantLocked).
	unrecorded   map[string]unrecordedGrant
	grantRetry   map[string]time.Time
	grantWarning unprovenWait
	// podGone is the administrator's confirmation being served, unproven the
	// wait it would end (confirm_pod_gone.go).
	podGone  podGoneTrack
	unproven unprovenWait
	// podsGone are, by site, the accepted confirmations that spoke of every
	// pod of it but one, until a poll observes a primary.
	podsGone map[string]podsGone
	// sqlIdentified are the sites whose server said which pod it runs in.
	sqlIdentified map[string]bool
	// pods holds each site's pods by name. Pods not heard of within the
	// gate's window are pruned on access, unless their fence failure
	// stands.
	pods map[string]map[string]*podContact
	// noPod holds, per site, the evidence of reports that name no pod (a
	// sidecar before protocol 3, its own or relayed): its failures block
	// the site until a later no-pod proof lifts them.
	noPod map[string]*podContact
	// legacyHeard is, per site, the latest time an accepted report of that
	// site that names no pod was heard, or a pod beyond maxPodsPerSite.
	// identityUnavailable is, per site, the latest SQL read whose hostname
	// cannot name a pod (truncated to 63 characters). Either in the window
	// turns a member's pod proof off; the re-assert and the legacy early
	// exit weigh them separately (reassertPodCheckLocked,
	// memberVerdictLocked).
	legacyHeard         map[string]time.Time
	identityUnavailable map[string]time.Time
	// legacyCadence holds, per pod of the group, the recent times of
	// requests without a report that came from that pod's own IP address
	// (AuxRequest.RemotePod): a sidecar before protocol 2 asks every check
	// interval, and only these, at that cadence, are evidence of one
	// (legacyEvidence clause b). A request without a report from any other
	// address is recorded nowhere.
	legacyCadence map[string][]time.Time
	// modern is, per pod name (one pod incarnation: a Deployment never
	// reuses one), the latest time the pod's own accepted report said fence
	// protocol 3 or later. It outlives the window: a pod whose own reports
	// aged out while it is still heard over SQL or a relay is no evidence
	// of a legacy sidecar.
	modern map[string]time.Time
	// unverifiedModern is, per pod, the latest unaccepted protocol 3 report
	// that named the pod and came from one of its own IP addresses: a
	// capability signal only (the pod runs a current sidecar whose report
	// could not be authenticated), never a proof, a witness or a legacy
	// clear. Such a pod is no legacy sidecar, so during an authentication
	// fault the gate waits for accepted evidence instead of taking the
	// unproven legacy deadline.
	unverifiedModern map[string]time.Time
	// modernIncarnation is, per pod, the pod incarnation (UID) such an
	// unaccepted protocol 3 report from its own IP last established, and
	// when. Unlike unverifiedModern it outlives the window, as modern does:
	// a pod that went silent (its node lost) while the operator still hears
	// it over SQL is not taken for a legacy sidecar once its own reports
	// age out. Only a report whose pod UID the handler knew establishes
	// one, and only for that UID.
	modernIncarnation map[string]podIncarnation
	// rejected is, per pod, the latest reason a report that named the pod
	// from its own IP address was not accepted, and since when: for the
	// SidecarReportsUnauthenticated Event. Diagnostics only.
	rejected map[string]auxRejection
	// listed is, per pod, the site the Kubernetes API listed it under and
	// when, from the operator's informer (AuxRequest.Listed): a relayed
	// proof counts only for a pod listed for its site within the window (a
	// relay is not authenticated by its origin). listingSeen: a request
	// carried a listing; before one, relays count as they always did (an
	// in-process answer has none).
	listed      map[string]listedPod
	listingSeen bool
	// remoteMatch counts the accepted requests of the last
	// remoteMatchWindow whose client address was or was not an IP of the
	// token's pod: when nearly all were not (SNAT, a mesh, a proxy), the
	// pod-IP capability signal is unavailable for the group.
	remoteMatch remoteMatchWindow
	// legacyInMemory is the reconciler's latest legacy evidence
	// (NoteLegacyEvidence), latched until the group settles: the gate
	// counts it with the durable status.fenceGate.sidecarTiming.
	// legacyPossible, so evidence the reconciler could not persist (status
	// writes denied) still reaches the gate.
	legacyInMemory bool
	// unaddressedAt is, per site, the latest answer served that named the
	// site active without naming its pod (ActivePod ""): a relay of it may
	// renew any pod of the site, so the unheard-pod bound counts from it.
	unaddressedAt map[string]time.Time
	// sqlWritable is, per site, the pod of the latest SQL writable read and
	// when; two pods of a site answering writable within the window is
	// logged as an error.
	sqlWritable map[string]sqlWritablePod
	// identityWarned: the truncated-hostname warning was logged for the
	// site.
	identityWarned map[string]bool
	// wake is set when a report may have proven a member's fence;
	// SidecarActiveSite signals the topology manager's wake after it
	// releases mu.
	wake   bool
	intent demotionIntent
	// waitLogged and provenLogged are, per member site, the token and
	// reason of the last logged wait and the token of the last logged
	// proof, so each is logged once per change.
	waitLogged   map[string]string
	provenLogged map[string]string
	// armedLogged: the pod proof's readiness was logged for this gate.
	armedLogged bool
	// reassertLogged is, per site, the last deferred re-assert reason
	// logged at INFO.
	reassertLogged map[string]string
	// The UID binding and rate limit for authoritative pod lookups.
	podLookups   map[podKey]podLookupState
	gonePoll     time.Time
	gonePollSeq  uint64
	goneDeadline time.Time
	goneRequests int
	// holds are the sites whose fence a maintenance handoff or a planned
	// run holds (operator_fence_hold.go): members of the demotion set the
	// answers publish, apart from the emergency publication (intent).
	holds map[string]*fenceHold
	// safetyNetAnswered is, per site, when every safety-net clear an
	// answer let a sidecar of the site start has landed or been abandoned
	// (noteSafetyNetAnswerLocked).
	safetyNetAnswered map[string]time.Time
	// peerClearsUntil also covers unmarked and unaccepted answers naming
	// an active site. Only grants that rely on a peer staying fenced use it.
	peerClearsUntil map[string]time.Time
	// releaseProofs moves with the gate on a spec edit, including open
	// per-pod answers and direct reads of sites now unreachable.
	releaseProofs     map[string]releaseProof
	updateFloorLogged bool
	reassertBarrier   *reassertBarrier
	// flagsWritable is, per site, the latest read of a follower's flags
	// outside the poll's probe (the follower fence audit and the
	// key rotation's check) that answered
	// read_only=OFF: evidence for the write grants (writableElsewhere)
	// until a later probe of the site answers.
	flagsWritable map[string]time.Time
}

type sqlWritablePod struct {
	pod string
	at  time.Time
}

// fenceProof is the gate's verdict for one member, or for a whole
// publication (fenceGateVerdictLocked).
type fenceProof struct {
	proven bool
	// blocked: a sidecar reports its fence failed, or a pod still answers
	// writable past the deadline.
	blocked bool
	// retryAt is when the verdict may change without a new report.
	retryAt time.Time
	reason  string
	// mysqldGone: proven by evidence that no mysqld of the site runs (every
	// pod terminated, killed or absent), so the failover need not reach it.
	// For a publication: every member's.
	mysqldGone bool
	// path is the legacy grant label of a member proven while a legacy
	// sidecar is possible ("" otherwise).
	path string
	// sessionsEnded is the provenance of a member's proof: a pod proof that
	// also says no promotion session of the site runs any more (every pod
	// heard proved it under attemptCandidatePodProofLocked: its sidecar
	// ended the promotion sessions, or mysqld stopped; or every pod
	// reported mysqld stopped). Only such a proof stays latched while the
	// operator's resolution finds an attempt's session listed on the site
	// after its KILL (memberVerdictLocked); a proof by a time bound, or a
	// pod proof without that evidence, is dropped then and the member
	// decided again.
	sessionsEnded bool
	// members are the per-member verdicts of a publication, by site.
	members map[string]fenceProof
}

// gone reports whether member site was proven with mysqld stopped.
func (p fenceProof) gone(site string) bool {
	if m, ok := p.members[site]; ok {
		return m.proven && m.mysqldGone
	}
	return false
}

func (tm *TopologyManager) fenceGateEnabled() bool {
	return tm.cfg.SidecarFence.LeaseTimeout > 0
}

// maxTimingLocked is the maximum timing (L*, I*, peers*): the elementwise
// maximum of the spec, the durable ceiling and the timing every pod the
// gate tracks reported in its own latest request (reportedTimingLocked).
// Callers hold tm.fence.mu.
func (tm *TopologyManager) maxTimingLocked() sidecar.FenceTiming {
	return maxFenceTiming(maxFenceTiming(tm.cfg.SidecarFence, tm.cfg.SidecarFenceCeiling), tm.reportedTimingLocked())
}

// reportedTimingLocked is the elementwise maximum of the timing the pods
// the gate tracks reported in their own latest requests: a pod not heard of
// within the window is pruned (prunePodsLocked), and its timing with it, so
// a lowered lease stops counting once the pods that ran the longer one are
// gone (V5). A report naming no pod counts while it was heard within the
// window of the timing so far. Callers hold tm.fence.mu.
func (tm *TopologyManager) reportedTimingLocked() sidecar.FenceTiming {
	var out sidecar.FenceTiming
	for _, pods := range tm.fence.pods {
		for _, p := range pods {
			if p.own != nil {
				out = maxFenceTiming(out, p.own.timing)
			}
		}
	}
	if len(tm.fence.noPod) == 0 {
		return out
	}
	from := tm.clock.Now().Add(-windowFor(maxFenceTiming(maxFenceTiming(tm.cfg.SidecarFence, tm.cfg.SidecarFenceCeiling), out)))
	for _, p := range tm.fence.noPod {
		if p.own != nil && !p.own.heard.Before(from) {
			out = maxFenceTiming(out, p.own.timing)
		}
	}
	return out
}

// maxFenceTiming is the elementwise maximum of a and b.
func maxFenceTiming(a, b sidecar.FenceTiming) sidecar.FenceTiming {
	out := a
	if b.LeaseTimeout > out.LeaseTimeout {
		out.LeaseTimeout = b.LeaseTimeout
	}
	if b.CheckInterval > out.CheckInterval {
		out.CheckInterval = b.CheckInterval
	}
	if b.Peers > out.Peers {
		out.Peers = b.Peers
	}
	return out
}

// windowFor is W for timing t: a pod not heard of within it before a
// member was added has not renewed its lease within it, and no attestation
// it may have had outlasts it.
func windowFor(t sidecar.FenceTiming) time.Duration {
	return t.LeaseTimeout + t.AttestationTTL() + fenceGateSlack
}

// fenceGateWindow is W* under tm.fence.mu.
func (tm *TopologyManager) fenceGateWindow() time.Duration {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.fenceGateWindowLocked()
}

func (tm *TopologyManager) fenceGateWindowLocked() time.Duration {
	return windowFor(tm.maxTimingLocked())
}

func (tm *TopologyManager) demotionTTLLocked() time.Duration {
	ttl := 3 * tm.maxTimingLocked().CheckInterval
	if p := 3 * tm.cfg.PollIntervalDuration(); p > ttl {
		ttl = p
	}
	ttl += 10 * time.Second
	if ttl < demotionIntentMinTTL {
		ttl = demotionIntentMinTTL
	}
	return ttl
}

// demotionTTL is how long a publication stays without a refresh.
func (tm *TopologyManager) demotionTTL() time.Duration {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.demotionTTLLocked()
}

// currentDemotionLocked returns the published demotion's members, or nil
// when there is none: never published, withdrawn, not refreshed within its
// TTL, or overtaken by an active site that is neither a member nor the
// failover's candidate. A split-brain winner is the active site as soon as
// the losers it fenced read read-only, before its promotion is recorded
// (V7): its failover is still under way. A dropped publication is
// forgotten, so the next one starts new members. Callers hold tm.fence.mu.
func (tm *TopologyManager) currentDemotionLocked(now time.Time, active string) []*demotionMember {
	in := &tm.fence.intent
	if len(in.members) == 0 {
		return nil
	}
	if now.Sub(in.refreshed) > tm.demotionTTLLocked() || (active != "" && in.member(active) == nil && active != in.candidate) {
		for _, m := range in.members {
			tm.resetTokenProofsLocked(m.site)
		}
		tm.fence.intent = demotionIntent{}
		return nil
	}
	return in.members
}

// publishDemotion publishes the demotion of sites for an emergency failover
// to candidate, or refreshes it: a site not yet a member joins with a new
// token and its own clock; existing members keep theirs, with their proofs.
func (tm *TopologyManager) publishDemotion(sites []string, candidate string) {
	now := tm.clock.Now()
	tm.mu.Lock()
	active := tm.effectiveActiveSiteLocked()
	if n := tm.reassertNamed.site; n != "" && n != candidate && slices.Contains(sites, n) {
		// A site being demoted is not named active by a re-assert any more.
		tm.reassertNamed = reassertNaming{}
	}
	tm.mu.Unlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.currentDemotionLocked(now, active)
	in := &tm.fence.intent
	in.refreshed = now
	in.recovering = false
	in.candidate, in.keptFor = candidate, ""
	for _, site := range sites {
		if site == "" || site == candidate || in.member(site) != nil {
			continue
		}
		m := &demotionMember{site: site, token: newDemoteToken(now), added: now}
		if h := tm.fence.holds[site]; h != nil {
			// The operator already holds the site's fence (a handoff or a
			// planned run): its sidecars were told the hold's token from
			// h.added on, so the member takes both and a proof given for
			// the hold counts.
			m.token, m.added = h.token, h.added
		}
		in.members = append(in.members, m)
		tm.logger.Warn("emergency failover: demoting the old primary before promoting; its sidecar fences it",
			"oldPrimary", site, "candidate", candidate)
	}
}

// clearDemotion silently ends the publication after the failover has
// succeeded (unlike withdrawDemotion, which logs a withdrawal without
// promotion).
func (tm *TopologyManager) clearDemotion() {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for _, m := range tm.fence.intent.members {
		tm.resetTokenProofsLocked(m.site)
	}
	tm.fence.intent = demotionIntent{}
}

// keepDemotionFor leaves the publication standing after a failover to
// candidate was recorded, until a poll observes candidate as the primary.
func (tm *TopologyManager) keepDemotionFor(candidate string) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if len(tm.fence.intent.members) > 0 {
		tm.fence.intent.refreshed = tm.clock.Now()
		tm.fence.intent.keptFor = candidate
	}
}

// settleKeptDemotion ends a publication keepDemotionFor left once active,
// the unique writable primary a poll observed, is its candidate.
func (tm *TopologyManager) settleKeptDemotion(active string) {
	tm.fence.mu.Lock()
	kept := tm.fence.intent.keptFor
	tm.fence.mu.Unlock()
	if kept != "" && kept == active {
		tm.clearDemotion()
	}
}

// resetTokenProofsLocked forgets the token-bound proofs of site's pods when
// its membership ends. The token comparison already rejects a proof of
// another member; this keeps none around. Termination reports stay: they
// are about the pod. Callers hold tm.fence.mu.
func (tm *TopologyManager) resetTokenProofsLocked(site string) {
	for _, p := range tm.fence.pods[site] {
		p.tokenProof, p.tokenSeen = "", time.Time{}
		p.readBackToken, p.readBackSeen = "", time.Time{}
	}
}

// withdrawDemotion ends site's membership of the published demotion, before
// the operator gives that site its writes back or promotes it. The
// publication ends when no member is left. A hold of the site's fence
// (operator_fence_hold.go) ends with it: the site is about to be written.
func (tm *TopologyManager) withdrawDemotion(site, why string) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	// A retired operation may release its inherited hold, but cannot
	// cancel an emergency publication on its successor.
	if h == tm {
		h.withdrawDemotionLocked(site, why)
	}
	h.endHoldLocked(site, why)
}

func (tm *TopologyManager) withdrawDemotionLocked(site, why string) {
	in := &tm.fence.intent
	for i, m := range in.members {
		if m.site != site {
			continue
		}
		in.members = append(in.members[:i:i], in.members[i+1:]...)
		tm.resetTokenProofsLocked(site)
		tm.logger.Info("emergency failover: demotion withdrawn", "site", site, "reason", why)
		if len(in.members) == 0 {
			tm.fence.intent = demotionIntent{}
		}
		return
	}
}

// demotionPendingSites names the members of the published demotion.
func (tm *TopologyManager) demotionPendingSites() []string {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	members := tm.currentDemotionLocked(now, active)
	out := make([]string, len(members))
	for i, m := range members {
		out[i] = m.site
	}
	return out
}

// demotionCandidate names the candidate of the published demotion's
// failover, "" when none is published.
func (tm *TopologyManager) demotionCandidate() string {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if len(tm.currentDemotionLocked(now, active)) == 0 {
		return ""
	}
	return tm.fence.intent.candidate
}

// demotionPending names the first member of the published demotion, "" when
// none is published.
func (tm *TopologyManager) demotionPending() string {
	if sites := tm.demotionPendingSites(); len(sites) > 0 {
		return sites[0]
	}
	return ""
}

// withdrawDemotionOfServingPrimary ends the publication once the operator
// sees one of its members as the group's only writable site again: the
// failover is no longer wanted, and that site keeps its writes. Every
// member is withdrawn, each logged. A member its sidecar already fenced is
// not writable, and the failover goes on. A member of an emergency
// promotion attempt whose outcome is unproven stays demoted, writable or
// not: its candidate may hold writes it lacks (emergency_attempt.go), and
// nothing is withdrawn while the attempt markers could not be read.
func (tm *TopologyManager) withdrawDemotionOfServingPrimary() {
	members := tm.demotionPendingSites()
	if len(members) == 0 {
		return
	}
	tm.mu.RLock()
	var writable []string
	for i := range tm.sites {
		if tm.sites[i].state == state.StateWritable {
			writable = append(writable, tm.sites[i].name)
		}
	}
	held := tm.attempt.restoreErr != nil
	if len(writable) == 1 {
		for _, a := range tm.possibleWriterAttemptsLocked() {
			if slices.Contains(a.Members, writable[0]) {
				held = true
			}
		}
	}
	tm.mu.RUnlock()
	if len(writable) != 1 || held {
		return
	}
	isMember := false
	for _, m := range members {
		if m == writable[0] {
			isMember = true
		}
	}
	if !isMember {
		return
	}
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for _, m := range members {
		tm.withdrawDemotionLocked(m, "the site is the only writable site again")
	}
}

// SidecarActiveSite answers a sidecar's /active-site request and records the
// report it carries (nil from a sidecar that predates protocol 2). A
// stopped manager returns the zero answer and records nothing; a caller
// that must not answer then (the runner's handler) uses AnswerActiveSite.
func (tm *TopologyManager) SidecarActiveSite(report *sidecar.SidecarReport) sidecar.ActiveSiteAnswer {
	a, _ := tm.AnswerActiveSite(report)
	return a
}

// AnswerActiveSite is SidecarActiveSite that reports, as ok, whether this
// manager answered. A manager that was stopped, retired or replaced (its
// fence gate handed to a successor, inheritFenceGate) answers nothing and
// records nothing: it is checked under fence.mu, which the hand-over holds,
// so a handler that looked the manager up before the replacement cannot
// answer without the publication or record into a gate nobody reads (V11).
//
// The report counts as accepted, arriving now: an in-process caller (a
// test, a harness) stands for an authenticated sidecar. A nil report is a
// request without one from an unknown address, which records nothing.
func (tm *TopologyManager) AnswerActiveSite(report *sidecar.SidecarReport) (sidecar.ActiveSiteAnswer, bool) {
	req := AuxRequest{Accepted: report != nil}
	if report == nil {
		req.Reason = sidecar.RejectNoReport
	}
	return tm.AnswerActiveSiteFrom(report, req)
}

// AuxRequest is how an /active-site request reached the gate: what the
// operator's handler established about it before the gate saw it
// (cmd/bloodraven, internal/auxauth).
type AuxRequest struct {
	// Remote is the client's IP address ("" when unknown).
	Remote string
	// Arrival is when the request arrived (zero: now). Observations are
	// stamped from it, so a slow TokenReview never makes evidence look
	// fresher than it is.
	Arrival time.Time
	// Accepted: the report was authenticated and bound to the pod it
	// names. Only an accepted report is recorded as evidence.
	Accepted bool
	// Reason is why it was not accepted (sidecar.Reject*).
	Reason string
	// RemotePod is the pod of the group the Kubernetes API lists with
	// Remote among its IPs ("" when none, or unknown). It is a capability
	// signal only, never authentication: a request without a report from a
	// pod's own IP feeds the legacy cadence, and an unaccepted protocol 3
	// report from the pod it names marks it unverifiedModern.
	RemotePod string
	// RemotePodUID is RemotePod's UID ("" when unknown). An unaccepted
	// protocol 3 report from its pod's own IP establishes, for that pod
	// incarnation, that it runs a current sidecar (unverifiedModern), and
	// the establishment outlives the window.
	RemotePodUID types.UID
	// Listed are the group's pods the Kubernetes API lists, by name, with
	// their site (nil when the caller has no listing: an in-process
	// answer).
	Listed []ListedPod
}

// ListedPod is a pod of the group as the Kubernetes API lists it.
type ListedPod struct {
	Name string
	Site string
	UID  types.UID
	// Ending: the pod is being deleted. The kubelet starts no container of
	// it again.
	Ending bool
	// Terminal: its phase is Succeeded or Failed.
	Terminal bool
}

// listedPod is when a pod was last listed, under which site.
type listedPod struct {
	site string
	at   time.Time
}

// auxRejection is the latest reason a pod's report was not accepted.
type auxRejection struct {
	reason string
	since  time.Time
	last   time.Time
}

// AnswerActiveSiteFrom is AnswerActiveSite for a request as the operator's
// handler received it. Every caller gets the same answer; only an accepted
// report is recorded. Of an unaccepted request the gate keeps only
// capability signals that a request cannot fake from outside the group:
// the legacy cadence of report-less requests from a pod's own IP, and
// unverifiedModern for a protocol 3 report from the IP of the pod it names.
func (tm *TopologyManager) AnswerActiveSiteFrom(report *sidecar.SidecarReport, req AuxRequest) (sidecar.ActiveSiteAnswer, bool) {
	now := tm.clock.Now()
	at := req.Arrival
	if at.IsZero() || at.After(now) {
		at = now
	}
	// Whether the pod's end may be acknowledged rests on the attempts as
	// they are now (endAcknowledgedLocked).
	tm.refreshAttemptCandidatePods()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	// The holds end only on a site the polls observe active, not on one a
	// pending promotion names (holdsLocked).
	observed := tm.activeSiteLocked()
	answerActive := active
	activePod := ""
	if s := tm.getSite(answerActive); s != nil {
		activePod = s.writablePod
	}
	if site, pod := tm.reassertNamedLocked(active, now); site != "" {
		// The final proof authorized the re-assertion. Its sidecar
		// can now recognize the lift.
		answerActive, activePod = site, pod
	}
	if answerActive != "" && slices.ContainsFunc(tm.possibleWriterAttemptsLocked(), func(a EmergencyAttempt) bool {
		return a.Candidate.Site == answerActive
	}) {
		// The candidate of an emergency promotion attempt whose outcome is
		// unproven is no authority until the resolution records it
		// (emergency_attempt.go): no answer names it or its pod, so no
		// peer relays it as active, no safety net clears a fence on it, and
		// no other pod of its site is renewed. Its own sidecar still
		// renews its lease on the direct answer, as every sidecar does on
		// an answer that names no active site (sidecar.renewsLease): a
		// candidate that did land keeps the writes it serves while the
		// resolution cannot read it, and is fenced the moment anything
		// else is granted writes, because a failover to another site
		// demotes it first (old_primary_set.go: the candidate of every
		// unresolved attempt is an old primary) and proves its fence with
		// the promotion sessions ended (attemptCandidatePodProofLocked).
		answerActive, activePod = "", ""
	}
	// By index: the poll writes other fields of a tracker without tm.mu, so a
	// copy of one would race with it.
	unclassified := false
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.isPromotable() && s.state == state.StateUnknown && !tm.classificationOverdueLocked(s) {
			unclassified = true
			break
		}
	}
	// A primary whose pod no read named yet (a promotion no poll read, or a
	// hostname no listing has told apart yet): naming its site alone would
	// let every pod of it clear its fence and renew its lease (#415). The
	// answers name none until a poll reads which pod it is.
	unnamed := answerActive != "" && activePod == ""
	known := report != nil && tm.getSite(report.Site) != nil
	var knownPeers map[string]bool
	if known && len(report.Peers) > 0 {
		knownPeers = make(map[string]bool, len(report.Peers))
		for _, p := range report.Peers {
			if tm.getSite(p.Site) != nil {
				knownPeers[p.Site] = true
			}
		}
	}
	// A grant based on a newer tracker view must see this answer's
	// deadline. Keep the read lock until accounting owns the gate.
	tm.fence.mu.Lock()
	if tm.afterAnswerSelectionForTest != nil {
		tm.afterAnswerSelectionForTest()
	}
	tm.mu.RUnlock()
	now = tm.clock.Now() // grant time, distinct from the report's arrival
	if tm.stopped.Load() {
		tm.fence.mu.Unlock()
		return sidecar.ActiveSiteAnswer{}, false
	}
	members := tm.currentDemotionLocked(now, active)
	if req.Accepted && known {
		// Before the answer: a pod that has ended is named by none, and a
		// pod that was heard again has not ended.
		tm.settleEndedLocked(report, req.Listed, at)
	}
	tm.settleTerminalPodsLocked(req.Listed, at)
	if barrier := tm.fence.reassertBarrier; barrier != nil && (!barrier.approved || answerActive != barrier.target) {
		answerActive, activePod = "", ""
	}
	if (unnamed && tm.fence.sqlIdentified[answerActive]) || (activePod != "" && tm.endedLocked(answerActive, activePod)) {
		answerActive, activePod = "", ""
	}
	protected := answerActive
	if activePod != "" && tm.fence.writer.mayBeStoredWithout(answerActive, activePod) {
		// The poll can observe a new writer before its identity is
		// durable. Stop the evidence demotion of its unnamed grant,
		// but withhold both names and keep every grant exclusion.
		g, ok := tm.fence.unrecorded[answerActive]
		if answerActive != observed || !ok || !g.writeAhead || g.taken || !g.includes("") {
			protected = ""
		}
		answerActive, activePod = "", ""
	}
	answer := sidecar.ActiveSiteAnswer{
		Namespace:  tm.cfg.Namespace,
		Group:      tm.cfg.Name,
		ActiveSite: answerActive,
		ActivePod:  activePod,
		Protocol:   sidecar.FenceProtocol,
	}
	for _, m := range members {
		answer.Demotes = append(answer.Demotes, sidecar.Demotion{Site: m.site, Token: m.token})
	}
	// The sites whose fence the operator holds are members too, under the
	// hold's token (operator_fence_hold.go): their sidecars neither renew
	// a lease nor clear the fence through a safety net while it stands.
	for _, site := range tm.holdsLocked(observed, protected) {
		if !slices.ContainsFunc(members, func(m *demotionMember) bool { return m.site == site }) {
			answer.Demotes = append(answer.Demotes, sidecar.Demotion{Site: site, Token: tm.fence.holds[site].token})
		}
	}
	answer.Initializing = unclassified && answer.ActiveSite == "" && len(answer.Demotes) == 0
	accepted := req.Accepted && known
	if accepted {
		answer.Accepted = true
	} else {
		switch {
		case req.Accepted:
			// Authenticated, but for a site this manager does not run.
			answer.RejectReason = sidecar.RejectSiteMismatch
		case req.Reason != "":
			answer.RejectReason = req.Reason
		case report == nil:
			answer.RejectReason = sidecar.RejectNoReport
		default:
			answer.RejectReason = sidecar.RejectInvalid
		}
	}
	tm.noteListedLocked(req.Listed, at)
	if accepted {
		tm.listReleasePodLocked(report.Site, report.Pod, at)
	}
	if accepted && safetyNetClears(answer, report.Site, report.Pod) {
		// A sidecar that has observed nothing of its MySQL yet (its
		// startup request), or whose monitor has its deferred safety net
		// armed, clears its fence on this answer through that safety net,
		// some time after it arrives: a grant resting on the operator's own
		// fence of the site waits that clear out (sourceClearsSettledAt).
		var bound time.Duration
		if report.Fence.State == sidecar.FenceStateUnknown {
			bound = tm.safetyNetClearBound()
		}
		if report.SafetyNetPending {
			bound = max(bound, tm.deferredSafetyNetClearBound())
		}
		if bound > 0 {
			tm.noteSafetyNetAnswerLocked(report.Site, now.Add(bound))
		}
	}
	if answerActive != "" {
		// An older sidecar may clear even on an unaccepted answer or
		// arm after sending its report. Count every naming, whoever asked.
		if _, demoted := answer.DemotionOf(answerActive); !demoted {
			if tm.fence.peerClearsUntil == nil {
				tm.fence.peerClearsUntil = make(map[string]time.Time)
			}
			until := now.Add(tm.maxSafetyNetClearBound())
			tm.noteClearPodLocked(answerActive, activePod, until)
			if until.After(tm.fence.peerClearsUntil[answerActive]) {
				tm.fence.peerClearsUntil[answerActive] = until
			}
		}
		if activePod != "" {
			// The pod the answer names: it may renew its lease from it
			// directly or through a relay, so it is heard.
			if p := tm.podLocked(answerActive, activePod, now); p != nil && now.After(p.heard) {
				p.heard = now
			}
		} else if accepted {
			// A relay of this answer may renew any pod of the site. A
			// sidecar relays an unaccepted answer that names no pod as
			// renewing nothing (TopologySnapshot.Unaccounted), so only an
			// accepted one moves the unheard-pod bound.
			if tm.fence.unaddressedAt == nil {
				tm.fence.unaddressedAt = make(map[string]time.Time)
			}
			tm.fence.unaddressedAt[answerActive] = now
		}
	}
	switch {
	case accepted:
		answer.AckTerminated = tm.recordSidecarReportLocked(at, report, knownPeers)
		if req.Remote != "" {
			// In-process answers have no address and say nothing about the
			// pod-IP signal.
			tm.fence.remoteMatch.note(at, req.RemotePod != "" && req.RemotePod == report.Pod)
		}
		delete(tm.fence.rejected, report.Pod)
	case report == nil:
		if req.RemotePod != "" {
			tm.noteLegacyCadenceLocked(req.RemotePod, at)
		}
	default:
		tm.noteUnacceptedLocked(report, req, at)
	}
	wake := tm.fence.wake
	tm.fence.wake = false
	tm.fence.mu.Unlock()
	// Signalled after fence.mu is released: the woken decision takes tm.mu
	// and then fence.mu, never the reverse.
	if wake {
		tm.signalFenceWake()
	}
	return answer, true
}

// recordSidecarReportLocked records one sidecar's report. It returns the
// report's pod when the report is a termination the gate recorded for a
// current member (ActiveSiteAnswer.AckTerminated), and sets tm.fence.wake
// when the report may prove a member's fence.
func (tm *TopologyManager) recordSidecarReportLocked(now time.Time, r *sidecar.SidecarReport, knownPeers map[string]bool) (ackTerminated string) {
	rtt := tm.cfg.SidecarFence.RequestTimeout()
	if tm.fence.contacts == nil {
		tm.fence.contacts = make(map[string]*sidecarContact)
	}
	tm.prunePodsLocked(now)
	c := tm.fence.contacts[r.Site]
	if c == nil {
		c = &sidecarContact{}
		tm.fence.contacts[r.Site] = c
	}
	c.protocol = r.Protocol
	c.heard = now

	// The pod this request came from, when the sidecar names it; the
	// site's no-pod evidence otherwise.
	var pod *podContact
	named := r.Protocol >= sidecar.FenceProtocolPodEvidence && r.Pod != ""
	if named {
		pod = tm.podLocked(r.Site, r.Pod, now)
		tm.noteModernPodLocked(r.Pod, now)
	}
	if pod == nil {
		named = false
		tm.noteLegacyLocked(r.Site, now)
		pod = tm.noPodLocked(r.Site)
	}
	if now.After(pod.heard) {
		pod.heard = now
	}
	// The sidecar reported the operator down to its peers at most until
	// its current run of answered requests began: ReachableForMs before the
	// request was sent, which took at most the request timeout to arrive.
	// Before protocol 2 nothing is known.
	own := &ownReport{protocol: r.Protocol, heard: now, attestableUntil: now.Add(rtt), timing: sidecar.FenceTiming{
		LeaseTimeout:  time.Duration(r.LeaseTimeoutMs) * time.Millisecond,
		CheckInterval: time.Duration(r.CheckIntervalMs) * time.Millisecond,
		Peers:         r.PeerCount,
	}}
	if r.Protocol >= sidecar.FenceProtocolLease {
		reach := time.Duration(r.ReachableForMs) * time.Millisecond
		own.attestableUntil = now.Add(rtt - reach)
		if reach > 0 {
			own.reachableUntil = now.Add(-rtt)
		}
	}
	pod.own = own

	if r.Fence.State != sidecar.FenceStateUnknown {
		// The state was confirmed AgeMs before the request was sent, and
		// the request took at most the request timeout to arrive.
		age := time.Duration(r.Fence.AgeMs) * time.Millisecond
		if age < 0 {
			age = 0
		}
		seen := now.Add(-age)
		if seen.After(now) {
			seen = now
		}
		obs := fenceObservation{state: r.Fence.State, at: seen.Add(-rtt), seen: seen}
		pod.observe(obs)
		if named && r.Fence.State.Proves() && pod.proofStands(seen) {
			// A fence the sidecar confirmed after it learned the member
			// whose token it echoes: the token proves the order, with no
			// request-timeout margin.
			if r.DemoteToken != "" {
				pod.tokenProof, pod.tokenState, pod.tokenSeen, pod.tokenPromoEnded = r.DemoteToken, r.Fence.State, seen, r.PromotionSessionsEnded
			}
			// SIGTERM received and mysqld gone: the pod will not run
			// mysqld again. It counts for a member whose token it echoes,
			// or that was added no later than its lower bound (a report in
			// flight when the member was added says nothing the operator
			// could not have missed about other pods: review 4, item 4).
			if r.Terminating && stopsMySQLD(r.Fence.State) {
				if pod.terminatedSeen.IsZero() {
					tm.logger.Info("emergency failover: a sidecar reported its pod's mysqld stopped during termination",
						"site", r.Site, "pod", r.Pod, "fenceState", string(r.Fence.State))
				}
				pod.terminatedSeen, pod.terminatedAt, pod.terminatedToken = seen, obs.at, r.DemoteToken
				// The sidecar stops reporting once acknowledged, so only a
				// termination that counts for a current member and also
				// lifted the pod's failure is: otherwise it keeps
				// reporting, every second, until one does.
				//
				// A pod that has ended counts for every member, published
				// or not, so it is acknowledged at once; one a decision
				// after a restart needs, only once its end is durable.
				m := tm.fence.intent.member(r.Site)
				switch {
				case tm.stoppedLocked(r.Site, r.Pod):
					if tm.endAcknowledgedLocked(r.Site, r.Pod) {
						ackTerminated = r.Pod
					}
				case tm.endedNeededLocked(podKey{r.Site, r.Pod}) && tm.fence.listed[r.Pod].at.Equal(now):
					// Listed, and not as ending yet: the sidecar repeats its
					// report until it is. A pod that is not listed any more
					// (force-deleted) will not be: only the demotion can use
					// its report.
				case m != nil && pod.terminatedFor(m) && pod.failedSeen.IsZero() && tm.grantEndStoredLocked(r.Site, r.Pod):
					ackTerminated = r.Pod
				}
			}
		}
		tm.afterObservationLocked(r.Site, r.Fence.State, seen)
	} else {
		// A sidecar with no observation of its MySQL yet (a restarted
		// container) proves nothing, and says the pod runs.
		pod.observe(fenceObservation{state: sidecar.FenceStateUnknown, at: now.Add(-rtt), seen: now})
		tm.noteReleaseRunningLocked(r.Site, now, false)
	}

	for _, p := range r.Peers {
		if p.Site == r.Site || !knownPeers[p.Site] || p.Fence.State == sidecar.FenceStateUnknown {
			continue
		}
		// Relayed: the peer's own request to this sidecar took at most a
		// request timeout as well.
		age := time.Duration(p.Fence.AgeMs) * time.Millisecond
		if age < 0 {
			age = 0
		}
		seen := now.Add(-age)
		if seen.After(now) {
			seen = now
		}
		obs := fenceObservation{state: p.Fence.State, at: seen.Add(-2 * rtt), seen: seen}
		// A relayed observation names the pod. It carries no token and no
		// termination (only the pod's own request does), so it proves the
		// pod's fence by the timestamp rule alone. It counts the pod as
		// heard of; a state that does not prove the fence clears the pod's
		// proofs only when it was confirmed after them for certain, so a
		// peer's stale view of a pod that has since exited does not.
		var peer *podContact
		if r.Protocol >= sidecar.FenceProtocolPodEvidence && p.Pod != "" {
			peer = tm.podLocked(p.Site, p.Pod, now)
			if peer != nil && obs.state.Proves() && !tm.relayedPodListedLocked(p.Site, p.Pod, now) {
				// A relay is not authenticated by its origin: a proving
				// state counts only for a pod the API lists for that site,
				// or listed within the window. Of a name it does not, the
				// relay only adds a pod that must prove.
				obs.state = sidecar.FenceStateUnknown
			}
		}
		if peer == nil {
			tm.noteLegacyLocked(p.Site, seen)
			peer = tm.noPodLocked(p.Site)
		}
		peer.observe(obs)
		if e, ok := tm.fence.ended[podKey{p.Site, p.Pod}]; ok && p.Pod != "" && !obs.state.Proves() && obs.at.After(e.at) {
			tm.voidEndedLocked(p.Site, p.Pod, "a peer's sidecar relayed that it is "+stateName(obs.state))
		}
		tm.afterObservationLocked(p.Site, obs.state, seen)
	}
	return ackTerminated
}

// afterObservationLocked wakes the decision when an observation may prove a
// member's fence, and reopens a proven member when one of its pods was
// observed writable at or after its proof. Callers hold tm.fence.mu.
func (tm *TopologyManager) afterObservationLocked(site string, st sidecar.FenceState, seen time.Time) {
	if !stopsMySQLD(st) {
		tm.noteReleaseRunningLocked(site, seen, st == sidecar.FenceStateWritable)
	}
	m := tm.fence.intent.member(site)
	if m == nil {
		return
	}
	if st.Proves() {
		tm.fence.wake = true
	}
	if st == sidecar.FenceStateWritable {
		tm.reopenMemberLocked(m, seen)
	}
}

// reopenMemberLocked clears a proven member's latched proof when its site
// was observed writable at seen, at or after the proof.
func (tm *TopologyManager) reopenMemberLocked(m *demotionMember, seen time.Time) {
	if m.proof == nil || seen.Before(m.provenAt) {
		return
	}
	tm.logger.Warn("emergency failover: a pod of a proven old primary answers writable; its fence is not proven any more",
		"oldPrimary", m.site, "observedAt", seen)
	m.proof, m.provenAt = nil, time.Time{}
	tm.forgetReleaseProofLocked(m.site)
	delete(tm.fence.provenLogged, m.site)
}

// observeSQL records the operator's own identity read of site's MySQL,
// answered between start and end: the SQL census. A hostname that cannot
// name a pod turns the site's pod evidence off for the window. A read
// that names a pod marks it heard and running; a writable answer, or
// read_only without super_read_only, supersedes the pod's earlier proofs
// and a writable one reopens a proven member; super_read_only=1 proves
// nothing by itself (it is neutral). It returns the pod the read named
// ("" when none).
//
// The read goes to the gate of the manager that holds tm's gate now
// (fenceHolder): a manager a successor replaced (inheritFenceGate) still
// finishes a poll in flight, and an operation that outlived it (an
// ordered update's handoff) still reads the sites. What they read is the
// gate's evidence, which the successor's grants weigh (a site that
// answered writable, write_grant_evidence.go); recorded on the emptied
// gate of the replaced manager it would reach nobody.
func (tm *TopologyManager) observeSQL(site string, probe mysql.IdentityProbe, start, end time.Time) string {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	pod := h.observeSQLLocked(site, probe, start, end)
	h.noteReleaseProbeLocked(site, pod, start, !probe.ReadOnly, probe.Hostname)
	return pod
}

func (tm *TopologyManager) observeSQLLocked(site string, probe mysql.IdentityProbe, start, end time.Time) string {
	if !tm.fence.sqlIdentified[site] {
		if tm.fence.sqlIdentified == nil {
			tm.fence.sqlIdentified = make(map[string]bool)
		}
		tm.fence.sqlIdentified[site] = true
	}
	host := tm.sqlPodLocked(site, probe.Hostname)
	if host == "" {
		if tm.fence.identityUnavailable == nil {
			tm.fence.identityUnavailable = make(map[string]time.Time)
		}
		if end.After(tm.fence.identityUnavailable[site]) {
			tm.fence.identityUnavailable[site] = end
		}
		if tm.fence.identityWarned == nil {
			tm.fence.identityWarned = make(map[string]bool)
		}
		if !tm.fence.identityWarned[site] && (tm.fence.listingSeen || probe.Hostname == "" || len(probe.Hostname) > maxPodHostnameLen) {
			// Logged once the operator has the group's pod listing (the
			// first /active-site request brings it): a 63-character
			// hostname read before then may still name a listed pod.
			tm.fence.identityWarned[site] = true
			tm.logger.Warn("pod identity unavailable: MySQL @@hostname may be truncated; pod-bound fence evidence is off for this site",
				"site", site, "hostname", probe.Hostname)
		}
		return ""
	}
	p := tm.podLocked(site, host, end)
	if p == nil {
		return ""
	}
	if end.After(p.heard) {
		p.heard = end
	}
	if start.After(p.runningAt) {
		p.runningAt = start
	}
	p.fencedProbeStart = time.Time{}
	if probe.ReadOnly && probe.SuperReadOnly {
		p.fencedProbeStart = start
	}
	if e, ok := tm.fence.ended[podKey{site, host}]; ok && start.After(e.at) {
		tm.voidEndedLocked(site, host, "its MySQL answered the operator")
	}
	if probe.ReadOnly && end.After(p.notWritableSeen) {
		p.notWritableSeen = end
	}
	if probe.ReadOnly && tm.fence.sqlWritable[site].pod == host {
		// The site's last SQL-writable pod answers read-only now: a pod
		// that answers writable later is no second writer beside it (V20).
		delete(tm.fence.sqlWritable, site)
	}
	if probe.SuperReadOnly {
		return host
	}
	p.supersede(start)
	if probe.ReadOnly {
		return host
	}
	if end.After(p.writableSeen) {
		p.writableSeen = end
	}
	if m := tm.fence.intent.member(site); m != nil {
		tm.reopenMemberLocked(m, end)
	}
	if tm.fence.sqlWritable == nil {
		tm.fence.sqlWritable = make(map[string]sqlWritablePod)
	}
	// Two writers: the site's previous SQL-writable pod, within the window,
	// whose latest observation (a SQL read, a report or a relay) is still
	// writable and that has not reported its termination. A replacement
	// after the old pod was seen fenced or gone is not one (V20).
	prev := tm.fence.sqlWritable[site]
	if prev.pod != "" && prev.pod != host && end.Sub(prev.at) <= tm.fenceGateWindowLocked() {
		pp := tm.fence.pods[site][prev.pod]
		stillWritable := pp != nil && pp.writableSeen.After(pp.notWritableSeen) &&
			(pp.terminatedSeen.IsZero() || !pp.proofStands(pp.terminatedSeen))
		if stillWritable {
			tm.logger.Error("two pods of one site answered writable", "site", site, "pods", []string{prev.pod, host})
		}
	}
	tm.fence.sqlWritable[site] = sqlWritablePod{pod: host, at: end}
	return host
}

// podHostname is the hostname the kubelet gives a pod named name: the name
// itself up to maxPodHostnameLen characters, else its first
// maxPodHostnameLen characters without trailing '-' and '.'.
func podHostname(name string) string {
	if len(name) <= maxPodHostnameLen {
		return name
	}
	return strings.TrimRight(name[:maxPodHostnameLen], "-.")
}

// sqlPodLocked is the pod a SQL read's @@hostname names as fence evidence
// and as the site's writable pod (the answers' activePod), "" when it names
// none. A hostname shorter than maxPodHostnameLen is the pod's full name.
// One of exactly maxPodHostnameLen characters is the full name of a pod
// whose name is that long, or the truncation of a longer name: it names the
// pod of that very name when the gate tracks one for site or the Kubernetes
// API listed one for it within the window, and no other pod of the site the
// gate knows has a name the kubelet truncates to it. The API server
// truncates a generated name's base to 58 characters, so every pod a site's
// Deployment creates has a name of at most 63 characters and its hostname
// is its whole name: a group whose names are long keeps pod evidence, and
// its answers name the active pod, so an authentication fault fences no
// healthy primary for want of one
// (TestSQLPod_SixtyThreeCharacterHostnameNamesTheListedPod). Callers hold
// tm.fence.mu.
func (tm *TopologyManager) sqlPodLocked(site, host string) string {
	if host == "" || len(host) > maxPodHostnameLen {
		return ""
	}
	if len(host) < maxPodHostnameLen {
		return host
	}
	exact := false
	note := func(name string) bool {
		if name == host {
			exact = true
			return true
		}
		// Another known pod whose hostname is this one: the read cannot
		// say which of them answered.
		return podHostname(name) != host
	}
	for name := range tm.fence.pods[site] {
		if !note(name) {
			return ""
		}
	}
	for name, lp := range tm.fence.listed {
		if lp.site == site && !note(name) {
			return ""
		}
	}
	if !exact {
		return ""
	}
	return host
}

// namedPod is namedPodLocked under tm.fence.mu.
func (tm *TopologyManager) namedPod(site, host string) string {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.namedPodLocked(site, host)
}

// namedPodLocked is the pod of site a SQL read's @@hostname names, for
// naming an emergency promotion's own pod (candidatePodCheckLocked), never
// as fence evidence (observeSQLLocked names a pod only through
// sqlPodLocked, which keeps a truncated read off the pod evidence) and
// never as the site's writable pod: that one is persisted as
// status.fenceGate.lastPrimary, and the re-assert's truncated-hostname path
// for a site whose pod the operator never knew needs it empty. It is host
// itself when that is a full pod name; when the kubelet truncated it to 63
// characters, the one pod of the site the gate tracks (named by its own
// sidecar or a peer's relay) whose name it prefixes. None or several such
// pods name none, so two pods are never conflated (N2). Callers hold
// tm.fence.mu.
func (tm *TopologyManager) namedPodLocked(site, host string) string {
	if host == "" {
		return ""
	}
	if len(host) < maxPodHostnameLen {
		return host
	}
	match := ""
	for name := range tm.fence.pods[site] {
		if len(name) > len(host) && strings.HasPrefix(name, host) {
			if match != "" {
				return ""
			}
			match = name
		}
	}
	return match
}

// recordLegacyReadBack records a pinned SQL read-back of member site's pod
// that answered super_read_only=1 at start: while a legacy sidecar is
// possible it proves that pod's fence under the member, once it was taken
// at or after added + rtt + B* + s (past any clear an answer served before
// the publication may have triggered). It proves only the pod it names.
func (tm *TopologyManager) recordLegacyReadBack(site string, probe mysql.IdentityProbe, start, end time.Time) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	host := tm.observeSQLLocked(site, probe, start, end)
	tm.noteReleaseProbeLocked(site, host, start, !probe.ReadOnly, probe.Hostname)
	m := tm.fence.intent.member(site)
	if host == "" || m == nil || !probe.SuperReadOnly {
		return
	}
	timing := tm.maxTimingLocked()
	if start.Before(m.added.Add(timing.RequestTimeout() + timing.FenceBudget() + fenceGateSlack)) {
		return
	}
	if p := tm.fence.pods[site][host]; p != nil {
		p.readBackToken, p.readBackSeen = m.token, end
		tm.fence.wake = true
	}
}

// podLocked returns site's pod named pod, tracked from now on, or nil when
// the site already has maxPodsPerSite pods (the site then counts as having
// a pod that cannot be told apart). Callers hold tm.fence.mu.
func (tm *TopologyManager) podLocked(site, pod string, now time.Time) *podContact {
	if tm.fence.pods == nil {
		tm.fence.pods = make(map[string]map[string]*podContact)
	}
	pods := tm.fence.pods[site]
	if pods == nil {
		pods = make(map[string]*podContact)
		tm.fence.pods[site] = pods
	}
	p := pods[pod]
	if p == nil {
		if len(pods) >= maxPodsPerSite {
			tm.noteLegacyLocked(site, now)
			return nil
		}
		p = &podContact{}
		pods[pod] = p
	}
	return p
}

// noPodLocked is site's no-pod evidence. Callers hold tm.fence.mu.
func (tm *TopologyManager) noPodLocked(site string) *podContact {
	if tm.fence.noPod == nil {
		tm.fence.noPod = make(map[string]*podContact)
	}
	p := tm.fence.noPod[site]
	if p == nil {
		p = &podContact{}
		tm.fence.noPod[site] = p
	}
	return p
}

// noteLegacyLocked records that a report of site naming no pod was heard
// at t. Callers hold tm.fence.mu.
func (tm *TopologyManager) noteLegacyLocked(site string, t time.Time) {
	if tm.fence.legacyHeard == nil {
		tm.fence.legacyHeard = make(map[string]time.Time)
	}
	if t.After(tm.fence.legacyHeard[site]) {
		tm.fence.legacyHeard[site] = t
	}
}

// prunePodsLocked forgets the pods not heard of within the window: before
// the earliest member's window, or the window before now when none is
// published. A pod whose failure stands is kept, and so is one heard after an
// administrator said that it has stopped. Callers hold tm.fence.mu.
func (tm *TopologyManager) prunePodsLocked(now time.Time) {
	from := now
	for _, m := range tm.fence.intent.members {
		if m.added.Before(from) {
			from = m.added
		}
	}
	// The proof needs the census of every possible witness as well
	// as the source. Keep both back to the earliest live publication.
	for _, h := range tm.fence.holds {
		if h.added.Before(from) {
			from = h.added
		}
	}
	cutoff := from.Add(-tm.fenceGateWindowLocked())
	for site, pods := range tm.fence.pods {
		contradicted := tm.heardSinceGoneLocked(site, "")
		for name, p := range pods {
			if p.heard.Before(cutoff) && p.failedSeen.IsZero() && !slices.Contains(contradicted, name) {
				delete(pods, name)
			}
		}
		if len(pods) == 0 {
			delete(tm.fence.pods, site)
		}
	}
}

// stateName is a fence state for a gate reason.
func stateName(s sidecar.FenceState) string {
	if s == sidecar.FenceStateUnknown {
		return "no state"
	}
	return string(s)
}

// stopsMySQLD reports whether a proving fence state says mysqld is not
// running: the sidecar killed it, or found none.
func stopsMySQLD(s sidecar.FenceState) bool {
	return s == sidecar.FenceStateKilled || s == sidecar.FenceStateAbsent
}

// heardPodsLocked returns site's pods heard of since from, in name order.
func (tm *TopologyManager) heardPodsLocked(site string, from time.Time) []string {
	var names []string
	for name, p := range tm.fence.pods[site] {
		if !p.heard.Before(from) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// siteUntellableLocked reports evidence, scoped to site, of a pod of site
// heard since from that the gate cannot tell apart: an accepted report
// naming no pod, more than maxPodsPerSite pods, or a SQL hostname that
// names no pod. A request with no report at all is no such evidence: it
// names no site, and anyone can send one (it feeds the legacy cadence
// only from a pod's own IP, legacyEvidence clause b).
func (tm *TopologyManager) siteUntellableLocked(site string, from time.Time) bool {
	return !tm.fence.legacyHeard[site].Before(from) || !tm.fence.identityUnavailable[site].Before(from)
}

// podProofLocked says whether pod p proves its fence under member m, how,
// and whether the proof also says mysqld stopped.
func (tm *TopologyManager) podProofLocked(name string, p *podContact, m *demotionMember, legacy bool) (ok bool, reason string, gone bool) {
	if tm.stoppedLocked(m.site, name) {
		return true, fmt.Sprintf("its pod %s has ended (%s)", name, tm.fence.ended[podKey{m.site, name}].reason), true
	}
	if tm.fence.attemptCandidates[m.site] {
		return tm.attemptCandidatePodProofLocked(name, p, m)
	}
	switch {
	case p.terminatedFor(m):
		return true, fmt.Sprintf("its pod %s reported mysqld stopped during its termination", name), !p.runningAt.After(p.terminatedSeen)
	case p.tokenProof != "" && p.tokenProof == m.token && p.proofStands(p.tokenSeen):
		return true, fmt.Sprintf("its sidecar on %s fenced it after the demotion", name), stopsMySQLD(p.tokenState) && !p.runningAt.After(p.tokenSeen)
	case p.fence.state.Proves() && !p.fence.at.Before(m.added) && p.proofStands(p.fence.seen):
		// The earlier rule, bound to the pod: its latest state, own or
		// relayed, proves the fence and was confirmed after the member was
		// added even at the earliest the request timeouts allow.
		return true, fmt.Sprintf("its sidecar on %s reports it %s", name, p.fence.state), stopsMySQLD(p.fence.state) && !p.runningAt.After(p.fence.seen)
	case legacy && p.readBackToken != "" && p.readBackToken == m.token && p.proofStands(p.readBackSeen):
		return true, fmt.Sprintf("legacy sidecar: pod %s answered super_read_only=1 on a pinned read-back after the demotion", name), false
	}
	return false, "", false
}

// attemptCandidatePodProofLocked is podProofLocked for a member that is
// the candidate of an unresolved emergency promotion attempt: a clear of
// the attempt that the server evaluated before its deadline can still
// install its value after a fence, so only evidence that no session of the
// attempt runs any more proves the fence: mysqld stopped (a termination
// report, or a proving state that says it is gone), or a token proof whose
// sidecar ended every promotion session before the proof began
// (SidecarReport.PromotionSessionsEnded; internal/mysql/promotion_sessions.go).
// A sidecar from before that report, a relayed fence and a legacy
// read-back prove nothing here: the member waits for the lease bound.
func (tm *TopologyManager) attemptCandidatePodProofLocked(name string, p *podContact, m *demotionMember) (ok bool, reason string, gone bool) {
	switch {
	case p.terminatedFor(m):
		return true, fmt.Sprintf("its pod %s reported mysqld stopped during its termination", name), !p.runningAt.After(p.terminatedSeen)
	case p.tokenProof != "" && p.tokenProof == m.token && p.proofStands(p.tokenSeen) && (p.tokenPromoEnded || stopsMySQLD(p.tokenState)):
		return true, fmt.Sprintf("its sidecar on %s ended the promotion sessions and fenced it after the demotion", name), stopsMySQLD(p.tokenState) && !p.runningAt.After(p.tokenSeen)
	case stopsMySQLD(p.fence.state) && !p.fence.at.Before(m.added) && p.proofStands(p.fence.seen):
		return true, fmt.Sprintf("its sidecar on %s reports it %s", name, p.fence.state), !p.runningAt.After(p.fence.seen)
	}
	return false, "", false
}

// attemptCandidatePodsProvenLocked reports whether every pod an unresolved
// attempt's session ran in on m's site proves its fence, or has ended. The
// other pods' proofs say nothing of a session in a pod that was replaced.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) attemptCandidatePodsProvenLocked(m *demotionMember, legacy bool) bool {
	for _, name := range tm.fence.attemptCandidatePods[m.site] {
		if name == "" || tm.stoppedLocked(m.site, name) {
			continue
		}
		p := tm.fence.pods[m.site][name]
		if p == nil {
			return false
		}
		if ok, _, _ := tm.podProofLocked(name, p, m, legacy); !ok {
			return false
		}
	}
	return true
}

// attemptCandidatePods returns, by candidate site, the pods the sessions of
// the attempts whose outcome is unproven ran in, and which of them their
// markers hold as ended. "" is a pod its attempt could not name. unread says
// that the markers were not read, and seq orders the views: all of it is one
// view of the attempts, taken under tm.mu.
func (tm *TopologyManager) attemptCandidatePods() (pods map[string][]string, stored map[podKey]bool, unread bool, seq uint64) {
	tm.mu.RLock()
	seq, unread = tm.attemptPodsReads.Add(1), tm.attempt.restoreErr != nil
	ts := make([]*trackedAttempt, 0, len(tm.attempt.tracked))
	for _, t := range tm.attempt.tracked {
		ts = append(ts, t)
	}
	tm.mu.RUnlock()
	for _, t := range ts {
		if !t.possibleWriter() {
			continue
		}
		t.mu.Lock()
		c, endedStored := t.a.Candidate, t.candidateEndStoredLocked()
		t.mu.Unlock()
		if pods == nil {
			pods, stored = make(map[string][]string), make(map[podKey]bool)
		}
		if !slices.Contains(pods[c.Site], c.Hostname) {
			pods[c.Site] = append(pods[c.Site], c.Hostname)
		}
		k := podKey{c.Site, c.Hostname}
		if before, ok := stored[k]; ok {
			endedStored = endedStored && before
		}
		stored[k] = endedStored
	}
	return pods, stored, unread, seq
}

// refreshAttemptCandidatePods gives the gate the pods of the unresolved
// attempts (tm.mu is never taken under fence.mu). Requests and polls refresh
// them side by side: a view does not replace one that was read later.
func (tm *TopologyManager) refreshAttemptCandidatePods() {
	pods, stored, unread, seq := tm.attemptCandidatePods()
	tm.fence.mu.Lock()
	if seq > tm.fence.attemptPodsSeq {
		tm.fence.attemptsUnread = unread
		tm.fence.attemptCandidatePods, tm.fence.attemptEndedStored, tm.fence.attemptPodsSeq = pods, stored, seq
	}
	tm.fence.mu.Unlock()
}

// attemptCandidateClearsDead returns, by candidate site, the latest time
// at which a clear of an attempt whose outcome is unproven may still be
// evaluated (trackedAttempt.clearsDeadAt), nil when none is unresolved.
func (tm *TopologyManager) attemptCandidateClearsDead() map[string]time.Time {
	tm.mu.RLock()
	ts := make([]*trackedAttempt, 0, len(tm.attempt.tracked))
	for _, t := range tm.attempt.tracked {
		ts = append(ts, t)
	}
	tm.mu.RUnlock()
	var out map[string]time.Time
	for _, t := range ts {
		if !t.possibleWriter() {
			continue
		}
		t.mu.Lock()
		site, dead := t.a.Candidate.Site, t.clearsDeadAt
		t.mu.Unlock()
		if out == nil {
			out = make(map[string]time.Time)
		}
		if dead.After(out[site]) {
			out[site] = dead
		}
	}
	return out
}

// attemptSessionsEndedByLocked is, for a member site that is the candidate
// of an unresolved attempt, the time by which its running sidecar has ended
// every session of the attempt or fenced what one installed (zero for any
// other site): its clears are evaluated by clearsDeadAt at the latest, and
// a sidecar that must fence and cannot reach the operator (its lease ran
// out, which the lease rule's bound covers) ends the promotion sessions,
// and again every time it reads the fence down
// (internal/sidecar/promotion_sessions.go), so within two monitor ticks and
// two fence budgets of it a clear that stalled after its evaluation is gone
// or was installed and fenced
// (sidecar.FenceTiming.PromotionSessionEndBound). A clear that installs
// while the sidecar's lease still runs renews no lease (the sidecar's rearm
// runs it from the operator's latest answer, never from the lift), so the
// lease rule's bound, counted from the demotion, still holds for it. A
// proof by a time bound (the lease, no pod heard, the legacy deadline) of
// such a member waits for it; the lease rule's own bound counts from the
// demotion, which a same-process attempt may not precede.
//
// ok is false while the operator's own resolution found the attempt's
// session still listed after its KILL on the attempt's boot
// (attemptSessionListed): that is evidence against the bound's premise (a
// sidecar that ends the session), so no time bound proves the member then,
// only a pod proof (attemptCandidatePodProofLocked: the sessions ended
// under the demotion, or mysqld gone), or a resolution that reads the
// session gone. Callers hold tm.fence.mu.
func (tm *TopologyManager) attemptSessionsEndedByLocked(site string, timing sidecar.FenceTiming) (end time.Time, ok bool) {
	if !tm.fence.attemptCandidates[site] || tm.attemptPodsStoppedLocked(site) {
		return time.Time{}, true
	}
	if tm.fence.attemptSessionListed[site] {
		return time.Time{}, false
	}
	dead := tm.fence.attemptClearsDead[site]
	if dead.IsZero() {
		return time.Time{}, true
	}
	return dead.Add(timing.PromotionSessionEndBound() + fenceGateSlack), true
}

// attemptPodsStoppedLocked reports whether mysqld of every pod an unresolved
// attempt's session ran in on site has stopped for good, the session with it.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) attemptPodsStoppedLocked(site string) bool {
	pods := tm.fence.attemptCandidatePods[site]
	return len(pods) > 0 && !slices.ContainsFunc(pods, func(name string) bool { return name == "" || !tm.stoppedLocked(site, name) })
}

// attemptSessionListedWhy is the wait reason of a member whose attempt's
// session the operator found listed after its KILL.
func attemptSessionListedWhy(site string) string {
	return fmt.Sprintf("%s is the candidate of an unresolved emergency promotion attempt whose session the operator found still listed after its KILL: "+
		"only its sidecar's proof that it ended the promotion sessions, or mysqld stopped, proves it fenced", site)
}

// podUnprovenWhyLocked says why pod p's evidence does not prove its fence
// under member m. The text names no time that moves with every report: a
// wait is logged and evented once per reason.
func (tm *TopologyManager) podUnprovenWhyLocked(name string, p *podContact, m *demotionMember) string {
	why := tm.podUnprovenStateLocked(name, p, m)
	if rj, ok := tm.fence.rejected[name]; ok && !rj.last.Before(m.added) {
		// Its sidecar is asking, but its reports are not authenticated (a
		// TokenReview outage, a token bound to another pod).
		why += fmt.Sprintf("; no accepted report from its sidecar since the demotion (rejected: %s)", rj.reason)
	}
	return why
}

// podUnprovenStateLocked is podUnprovenWhyLocked's account of the pod's
// own evidence.
func (tm *TopologyManager) podUnprovenStateLocked(name string, p *podContact, m *demotionMember) string {
	if tm.fence.attemptCandidates[m.site] && p.fence.state == sidecar.FenceStateFenced {
		return fmt.Sprintf("pod %s is the candidate of an unresolved emergency promotion attempt, and its sidecar has not reported a fence confirmed after it ended the promotion sessions", name)
	}
	switch {
	case p.tokenProof != "" && p.tokenProof == m.token && !p.proofStands(p.tokenSeen):
		return fmt.Sprintf("pod %s's proof is superseded by a later state that does not prove the fence (latest: %s)", name, stateName(p.fence.state))
	case p.tokenProof != "" && p.tokenProof != m.token:
		return fmt.Sprintf("pod %s echoed the token of another demotion", name)
	case p.fence.state.Proves():
		return fmt.Sprintf("pod %s reports it %s, not confirmed after the demotion by the request timeouts yet", name, p.fence.state)
	case p.own == nil && p.fence.state == sidecar.FenceStateUnknown:
		return fmt.Sprintf("pod %s was heard over SQL or named by the operator, and no accepted report of its sidecar has proven its fence", name)
	default:
		return fmt.Sprintf("pod %s has not proven its fence (it reports %s)", name, stateName(p.fence.state))
	}
}

// failedLocked reports whether site is blocked by a fence failure: a pod of
// the site whose failure no later proof of the same pod lifted (whatever
// publication it was reported under, and whether or not the pod is still
// heard), or a no-pod failure of the site not lifted since.
func (tm *TopologyManager) failedLocked(site string) (bool, string) {
	var pods []string
	for name, p := range tm.fence.pods[site] {
		if !p.failedSeen.IsZero() && !tm.stoppedLocked(site, name) {
			pods = append(pods, name)
		}
	}
	if p := tm.fence.noPod[site]; len(pods) == 0 && p != nil && !p.failedSeen.IsZero() {
		return true, "its sidecar reports that it could neither set super_read_only nor kill mysqld"
	}
	if len(pods) == 0 {
		return false, ""
	}
	sort.Strings(pods)
	return true, fmt.Sprintf("its sidecar on %s reports that it could neither set super_read_only nor kill mysqld", strings.Join(pods, ", "))
}

// writableSinceLocked reports whether a pod of site answers writable now,
// in an observation (a report, a relay or a SQL read) made at or after t:
// its latest observation is writable. A pod that answered writable after t
// and was then seen fenced does not count.
func (tm *TopologyManager) writableSinceLocked(site string, t time.Time) bool {
	writable := func(p *podContact) bool {
		return !p.writableSeen.IsZero() && !p.writableSeen.Before(t) && p.writableSeen.After(p.notWritableSeen)
	}
	for name, p := range tm.fence.pods[site] {
		if writable(p) && !tm.stoppedLocked(site, name) {
			return true
		}
	}
	if p := tm.fence.noPod[site]; p != nil && writable(p) {
		return true
	}
	return false
}

// witnessSitesLocked are the sites whose sidecars may vouch for site x:
// TopologyConfig.WitnessSites (every site when nil), without x.
func (tm *TopologyManager) witnessSitesLocked(x string) []string {
	var out []string
	if tm.cfg.WitnessSites == nil {
		for _, s := range tm.cfg.Sites {
			if s.Name != x {
				out = append(out, s.Name)
			}
		}
		return out
	}
	for _, s := range tm.cfg.WitnessSites {
		if s != x {
			out = append(out, s)
		}
	}
	return out
}

// witnessBound is what the witness rule gives for one instant E.
type witnessBound struct {
	// ok: some witness vouches for E; at is then fencedBy(E) and witness
	// the site that gives it.
	ok      bool
	at      time.Time
	witness string
	// sites are the eligible witness sites; lastHeard the latest report of
	// any of their pods; nextReport the earliest a witness pod is next
	// expected to report.
	sites      []string
	lastHeard  time.Time
	nextReport time.Time
}

// fencedByLocked applies the witness rule (plans/final.md §1) for an old
// primary of site x whose pods have neither a lease nor a renewal past E:
//
//	aU_p = heard_p + rtt − ReachableForMs      (p's attestableUntil)
//	rU_p = heard_p − rtt  if ReachableForMs > 0
//	FP(E, p) = max(E, aU_p + TTL*)
//	p vouches for E  ⇔  rU_p ≥ FP(E, p) + 1s + s
//	fencedBy(E) = min over vouching sites w of (max over w's pods of FP) + B* + s
//
// A site vouches only when every pod of it heard since from vouches from
// its own reports (protocol 2 or later): x's sidecar may ping any of them,
// and a pod of the site that cannot reach the operator is exactly one the
// operator does not hear. A pod of the site heard only through a relay or
// SQL keeps the site from vouching; a pod that reported its termination
// does not. Callers hold tm.fence.mu.
func (tm *TopologyManager) fencedByLocked(x string, e, from time.Time) witnessBound {
	timing := tm.maxTimingLocked()
	rtt := timing.RequestTimeout()
	ttl := timing.AttestationTTL()
	interval := timing.CheckInterval
	var b witnessBound
	b.sites = tm.witnessSitesLocked(x)
	for _, w := range b.sites {
		var fp time.Time
		vouches, any := true, false
		consider := func(name string, p *podContact) {
			if p.own != nil {
				if p.own.heard.After(b.lastHeard) {
					b.lastHeard = p.own.heard
				}
				next := p.own.heard.Add(interval + rtt)
				if b.nextReport.IsZero() || next.Before(b.nextReport) {
					b.nextReport = next
				}
			}
			if !p.terminatedSeen.IsZero() && p.proofStands(p.terminatedSeen) {
				return
			}
			// A pod the API no longer has, not heard since: its containers
			// stopped before its object went (V9; a force deletion is the
			// exception, residual R4), so it answers no ping after goneAt.
			// It may have told the member's pods the operator was down
			// until then, though, and nothing it reported bounds that: its
			// attestations run out by goneAt + TTL*, and it vouches from
			// there (Sol-5).
			if p.goneAt.After(p.heard) && tm.witnessNameClearLocked(podKey{w, name}) {
				any = true
				f := e
				if a := p.goneAt.Add(ttl); a.After(f) {
					f = a
				}
				if f.After(fp) {
					fp = f
				}
				return
			}
			any = true
			if p.own == nil || p.own.protocol < sidecar.FenceProtocolLease || p.own.reachableUntil.IsZero() {
				vouches = false
				return
			}
			f := e
			if a := p.own.attestableUntil.Add(ttl); a.After(f) {
				f = a
			}
			if p.own.reachableUntil.Before(f.Add(sidecarWatchdogTick + fenceGateSlack)) {
				vouches = false
				return
			}
			if f.After(fp) {
				fp = f
			}
		}
		for name, p := range tm.fence.pods[w] {
			// A pod that has ended answers no ping, and one confirmed gone
			// was not heard for the window: its attestations ran out.
			if !p.heard.Before(from) && !tm.stoppedLocked(w, name) {
				consider(name, p)
			}
		}
		if p := tm.fence.noPod[w]; p != nil && p.own != nil && !p.heard.Before(from) {
			consider("", p)
		}
		if !any || !vouches {
			continue
		}
		at := fp.Add(timing.FenceBudget() + fenceGateSlack)
		if !b.ok || at.Before(b.at) {
			b.ok, b.at, b.witness = true, at, w
		}
	}
	return b
}

// ghostFreeLocked is GhostFree(x, since): no pod of x that this gate never
// heard can still be writable. Such a pod was renewed last before
// max(C, since − W*, the latest answer that named x active without its
// pod): a renewal after that would have made it heard. Its lease runs out
// by then + rtt + L*, and the witness rule bounds the attestations. It
// never holds while a legacy sidecar is possible. armedAt is when it
// holds, zero when no witness vouches. Callers hold tm.fence.mu.
func (tm *TopologyManager) ghostFreeLocked(x string, since, now time.Time) (ok bool, armedAt time.Time, b witnessBound) {
	timing := tm.maxTimingLocked()
	base := since.Add(-windowFor(timing))
	if tm.fence.createdAt.After(base) {
		base = tm.fence.createdAt
	}
	if u := tm.fence.unaddressedAt[x]; u.After(base) {
		base = u
	}
	e := base.Add(timing.RequestTimeout() + timing.LeaseTimeout)
	b = tm.fencedByLocked(x, e, since.Add(-windowFor(timing)))
	if !b.ok {
		return false, time.Time{}, b
	}
	return !tm.legacyPossibleLocked() && !now.Before(b.at), b.at, b
}

// memberVerdictLocked is the gate's verdict for member m (plans/final.md
// §4.2), latched once proven. Callers hold tm.fence.mu.
func (tm *TopologyManager) memberVerdictLocked(m *demotionMember, now time.Time) fenceProof {
	step := tm.cfg.PollIntervalDuration()
	if step <= 0 {
		step = tm.cfg.SidecarFence.CheckInterval
	}
	retry := now.Add(step)
	earliest := func(ts ...time.Time) time.Time {
		r := retry
		for _, t := range ts {
			if !t.IsZero() && t.After(now) && t.Before(r) {
				r = t
			}
		}
		return r
	}
	site := m.site
	// 0. A fence failure blocks, whatever publication it came under.
	if failed, why := tm.failedLocked(site); failed {
		return fenceProof{blocked: true, retryAt: retry, reason: why}
	}
	// 1. Latched. A proof that said mysqld is stopped says so only while
	// no pod of the site was observed running after it. A proof latched
	// before a resolution found the site's attempt session still listed
	// after its KILL stands then only if it proved the sessions ended
	// (sessionsEnded): a time bound assumed a sidecar that ends the
	// session, and the operator has since read it alive, so a clear the
	// server evaluated in time may still install.
	if m.proof != nil && tm.fence.attemptCandidates[site] && tm.fence.attemptSessionListed[site] && !m.proof.sessionsEnded &&
		!tm.attemptPodsStoppedLocked(site) {
		tm.logger.Warn("emergency failover: the attempt candidate's session is listed after KILL; its latched fence proof is dropped",
			"oldPrimary", site, "proof", m.proof.reason)
		m.proof, m.provenAt = nil, time.Time{}
		tm.forgetReleaseProofLocked(site)
		delete(tm.fence.provenLogged, site)
	}
	if m.proof != nil {
		p := *m.proof
		if p.mysqldGone {
			for _, pc := range tm.fence.pods[site] {
				if pc.runningAt.After(m.provenAt) {
					p.mysqldGone = false
					break
				}
			}
		}
		return p
	}
	timing := tm.maxTimingLocked()
	rtt := timing.RequestTimeout()
	from := m.added.Add(-windowFor(timing))
	tm.prunePodsLocked(now)
	legacy := tm.legacyPossibleLocked()
	// A pod of the site that answers writable after its lease must have run
	// out blocks: it is not fenced, whatever keeps it writable.
	leaseDeadline := fenceLeaseDeadline(m.added, timing)
	if !now.Before(leaseDeadline) && tm.writableSinceLocked(site, leaseDeadline) {
		return fenceProof{blocked: true, retryAt: retry, reason: "its sidecar still reports it writable past the fence deadline"}
	}

	// 2. The pod proof over every pod heard in the window. Only
	// site-scoped evidence of an untellable pod turns it off: a
	// request without a report names no site, and anyone can send one.
	names := tm.heardPodsLocked(site, from)
	podLegacy := tm.siteUntellableLocked(site, from)
	allProven := len(names) > 0 && !podLegacy
	gone := allProven
	var reasons, why []string
	if podLegacy {
		why = append(why, "a report of "+site+" naming no pod (a sidecar before fence protocol 3, or a hostname that names no pod) was heard in the window")
	}
	for _, name := range names {
		p := tm.fence.pods[site][name]
		ok, reason, g := tm.podProofLocked(name, p, m, legacy)
		if !ok {
			allProven = false
			why = append(why, tm.podUnprovenWhyLocked(name, p, m))
			continue
		}
		reasons = append(reasons, reason)
		gone = gone && g
	}
	gone = gone && allProven

	prove := func(p fenceProof) fenceProof {
		p.proven = true
		cp := p
		m.proof, m.provenAt = &cp, now
		// Legacy early proves only the heard pods. A site-wide end
		// also requires the non-legacy bound on unheard pods.
		if p.path == "" {
			tm.noteReleaseProofLocked(site, now, p.mysqldGone)
		}
		return p
	}

	// 3. A legacy sidecar is possible: the pods' evidence ("early") or the
	// deadline ("deadline"), both labelled.
	if legacy {
		if allProven && tm.attemptCandidatePodsProvenLocked(m, legacy) {
			return prove(fenceProof{reason: strings.Join(reasons, "; "), path: legacyPathEarly,
				sessionsEnded: tm.fence.attemptCandidates[site] || gone})
		}
		deadline := leaseDeadline
		end, timeBound := tm.attemptSessionsEndedByLocked(site, timing)
		if !timeBound {
			reason := attemptSessionListedWhy(site)
			if len(why) > 0 {
				reason += "; no pod proof: " + strings.Join(why, "; ")
			}
			return fenceProof{retryAt: retry, reason: reason}
		}
		if end.After(deadline) {
			deadline = end
		}
		if !now.Before(deadline) {
			return prove(fenceProof{reason: "legacy sidecar: no operator lease; promoted at the lease deadline (unproven)", path: legacyPathDeadline})
		}
		reason := fmt.Sprintf("legacy sidecar possible: waiting until %s", deadline.UTC().Format(time.RFC3339))
		if len(why) > 0 {
			reason += "; no pod proof: " + strings.Join(why, "; ")
		}
		return fenceProof{retryAt: earliest(deadline), reason: reason}
	}

	// 4. The pod proof needs the unheard pods bounded too.
	ghostFree, armedAt, gb := tm.ghostFreeLocked(site, m.added, now)
	candidateProven := tm.attemptCandidatePodsProvenLocked(m, legacy)
	if allProven && ghostFree && candidateProven {
		return prove(fenceProof{reason: strings.Join(reasons, "; "), mysqldGone: gone,
			sessionsEnded: tm.fence.attemptCandidates[site] || gone})
	}
	// The proofs below rest on a time bound, which assumes the site's
	// sidecar runs. For the candidate of an unresolved attempt it must also
	// have ended the attempt's sessions after their clears could last
	// apply: until then a clear the server evaluated in time can still
	// install (attemptSessionsEndedByLocked).
	sessionsEnd, timeBound := tm.attemptSessionsEndedByLocked(site, timing)
	sessionsWait := func(p fenceProof) fenceProof {
		if !timeBound {
			reason := attemptSessionListedWhy(site) + " (" + p.reason + ")"
			if len(why) > 0 {
				reason += "; no pod proof: " + strings.Join(why, "; ")
			}
			return fenceProof{retryAt: retry, reason: reason}
		}
		if now.Before(sessionsEnd) {
			return fenceProof{retryAt: earliest(sessionsEnd), reason: fmt.Sprintf("%s is the candidate of an unresolved emergency promotion attempt: waiting until %s for its sidecar to end the attempt's sessions (%s)",
				site, sessionsEnd.UTC().Format(time.RFC3339), p.reason)}
		}
		return prove(p)
	}
	if allProven && ghostFree {
		// Every pod heard is fenced and none unheard holds a lease, but the
		// pod an attempt's session ran in was not heard: only time ends
		// that session.
		return sessionsWait(fenceProof{reason: strings.Join(reasons, "; "), mysqldGone: gone})
	}
	if len(names) == 0 && !podLegacy && ghostFree && tm.attemptPodsStoppedLocked(site) {
		// The pods the attempts' sessions ran in have stopped.
		return prove(fenceProof{reason: fmt.Sprintf("no pod of %s heard since %s; the promotion attempt's pod has stopped", site, from.UTC().Format(time.RFC3339)),
			sessionsEnded: true})
	}
	if len(names) == 0 && !podLegacy && ghostFree {
		return sessionsWait(fenceProof{reason: fmt.Sprintf("no pod of %s heard since %s; its lease is bounded", site, from.UTC().Format(time.RFC3339))})
	}
	lb := tm.fencedByLocked(site, m.added.Add(rtt+timing.LeaseTimeout), from)
	if lb.ok && !now.Before(lb.at) {
		if tm.writableSinceLocked(site, lb.at) {
			return fenceProof{blocked: true, retryAt: retry, reason: "its sidecar still reports it writable past the fence deadline"}
		}
		return sessionsWait(fenceProof{reason: fmt.Sprintf("its lease (%s) has run out and %s's sidecar vouches that no peer kept it writable since %s",
			timing.LeaseTimeout, lb.witness, lb.at.Add(-timing.FenceBudget()-fenceGateSlack).UTC().Format(time.RFC3339))})
	}
	noWitness := ""
	if !lb.ok {
		last := "never"
		if !lb.lastHeard.IsZero() {
			last = lb.lastHeard.UTC().Format(time.RFC3339)
		}
		witnesses := strings.Join(lb.sites, ", ")
		if witnesses == "" {
			witnesses = "none"
		}
		noWitness = fmt.Sprintf("no peer sidecar vouches that the old primary's operator-outage attestations have ended (witnesses: %s, last heard %s)", witnesses, last)
	}
	if !lb.ok && !gb.ok {
		reason := noWitness
		if len(why) > 0 {
			reason += "; no pod proof: " + strings.Join(why, "; ")
		}
		return fenceProof{retryAt: earliest(lb.nextReport), reason: reason}
	}
	var reason string
	switch {
	case allProven || (len(names) == 0 && !podLegacy):
		armed := "an unknown time"
		if !armedAt.IsZero() {
			armed = armedAt.UTC().Format(time.RFC3339)
		}
		reason = fmt.Sprintf("pods of %s this operator has not heard may still hold a lease (pod proof armed at %s)", site, armed)
	case lb.ok:
		reason = fmt.Sprintf("waiting until %s for its sidecar to fence it", lb.at.UTC().Format(time.RFC3339))
		if len(why) > 0 {
			reason += "; no pod proof: " + strings.Join(why, "; ")
		}
	default:
		reason = "no pod proof: " + strings.Join(why, "; ")
		if noWitness != "" {
			reason = noWitness + "; " + reason
		}
	}
	return fenceProof{retryAt: earliest(lb.at, armedAt, lb.nextReport, gb.nextReport), reason: reason}
}

// fenceGateVerdictLocked is the verdict over every member of the current
// publication: proven when each member is, blocked when one is. Callers
// hold tm.fence.mu.
func (tm *TopologyManager) fenceGateVerdictLocked(members []*demotionMember, now time.Time) fenceProof {
	if len(members) == 0 {
		return fenceProof{retryAt: now.Add(tm.cfg.PollIntervalDuration()), reason: "the demotion is not published"}
	}
	agg := fenceProof{proven: true, mysqldGone: true, members: make(map[string]fenceProof, len(members))}
	var unproven []string
	for _, m := range members {
		p := tm.memberVerdictLocked(m, now)
		agg.members[m.site] = p
		if !p.proven {
			agg.proven = false
			unproven = append(unproven, m.site+": "+p.reason)
			if agg.retryAt.IsZero() || p.retryAt.Before(agg.retryAt) {
				agg.retryAt = p.retryAt
			}
		}
		agg.blocked = agg.blocked || p.blocked
		agg.mysqldGone = agg.mysqldGone && p.proven && p.mysqldGone
	}
	if len(members) == 1 {
		p := agg.members[members[0].site]
		agg.reason, agg.path = p.reason, p.path
		return agg
	}
	agg.reason = strings.Join(unproven, "; ")
	return agg
}

// oldPrimaryFenceProof is the gate's verdict for member site alone.
func (tm *TopologyManager) oldPrimaryFenceProof(site string) fenceProof {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	candidates, dead, listed := tm.unresolvedAttemptCandidates(), tm.attemptCandidateClearsDead(), tm.attemptSessionsListed()
	tm.refreshAttemptCandidatePods()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.attemptCandidates, tm.fence.attemptClearsDead, tm.fence.attemptSessionListed = candidates, dead, listed
	tm.currentDemotionLocked(now, active)
	m := tm.fence.intent.member(site)
	if m == nil {
		return fenceProof{retryAt: now.Add(tm.cfg.PollIntervalDuration()), reason: "the demotion is not published"}
	}
	return tm.memberVerdictLocked(m, now)
}

// fenceGateVerdict is the verdict over the current publication.
func (tm *TopologyManager) fenceGateVerdict() fenceProof {
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.effectiveActiveSiteLocked()
	tm.mu.RUnlock()
	candidates, dead, listed := tm.unresolvedAttemptCandidates(), tm.attemptCandidateClearsDead(), tm.attemptSessionsListed()
	tm.refreshAttemptCandidatePods()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.attemptCandidates, tm.fence.attemptClearsDead, tm.fence.attemptSessionListed = candidates, dead, listed
	return tm.fenceGateVerdictLocked(tm.currentDemotionLocked(now, active), now)
}

// waitTimes are the times in a wait's reason: they move with every poll
// (a witness last heard at …) while the reason stays the same.
var waitTimes = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z`)

// logFenceWait logs a wait once per member, token and reason. More would use
// up the Events the API client allows one object, and drop the ones that
// follow, which may name what an administrator has to do.
func (tm *TopologyManager) logFenceWait(candidate string, p fenceProof) {
	type wait struct {
		site  string
		p     fenceProof
		first bool
	}
	var waits []wait
	tm.fence.mu.Lock()
	if tm.fence.waitLogged == nil {
		tm.fence.waitLogged = make(map[string]string)
	}
	for _, m := range tm.fence.intent.members {
		mp, ok := p.members[m.site]
		if !ok || mp.proven {
			continue
		}
		key := m.token + "|" + waitTimes.ReplaceAllString(mp.reason, "")
		first := tm.fence.waitLogged[m.site] != key
		tm.fence.waitLogged[m.site] = key
		waits = append(waits, wait{m.site, mp, first})
	}
	tm.fence.mu.Unlock()
	var ev *wait
	for i := range waits {
		w := &waits[i]
		log := tm.logger.Debug
		if w.first {
			log = tm.logger.Warn
			if w.p.blocked {
				log = tm.logger.Error
			}
			// The Event names the first member whose wait changed; a
			// blocked one wins.
			if ev == nil || (w.p.blocked && !ev.p.blocked) {
				ev = w
			}
		}
		log("emergency failover waits for the old primary's fence",
			"oldPrimary", w.site, "candidate", candidate, "blocked", w.p.blocked, "reason", w.p.reason, "retryAt", w.p.retryAt)
	}
	if ev == nil {
		return
	}
	tm.mu.Lock()
	seq := uint64(1)
	if tm.fenceWait != nil {
		seq = tm.fenceWait.Seq + 1
	}
	tm.fenceWait = &OldPrimaryFenceWait{Seq: seq, Candidate: candidate, OldPrimary: ev.site, Reason: ev.p.reason, Blocked: ev.p.blocked}
	tm.mu.Unlock()
	tm.RequestStatusRefresh()
}

// logFenceProven logs each member's proof once per token, whichever check
// found it.
func (tm *TopologyManager) logFenceProven(candidate string, p fenceProof) {
	type proven struct{ site, proof string }
	var out []proven
	tm.fence.mu.Lock()
	if tm.fence.provenLogged == nil {
		tm.fence.provenLogged = make(map[string]string)
	}
	for _, m := range tm.fence.intent.members {
		mp, ok := p.members[m.site]
		if !ok || !mp.proven || tm.fence.provenLogged[m.site] == m.token {
			continue
		}
		tm.fence.provenLogged[m.site] = m.token
		out = append(out, proven{m.site, mp.reason})
	}
	tm.fence.mu.Unlock()
	for _, x := range out {
		tm.logger.Info("emergency failover: the old primary's fence is proven", "oldPrimary", x.site,
			"candidate", candidate, "proof", x.proof)
	}
}

// awaitOldPrimaryFence is the gate in the emergency path before anything is
// claimed, once a publication exists. It adds every suspect to the set and
// holds the failover while any member is unproven, reachable or not,
// without a fence write or a kill per poll: it arms the cross-site retry
// for when the verdict may change and returns wait. The first attempt goes
// on to the failover, which publishes the set before its own fence writes
// (FailoverOptions.PublishDemotion).
//
// gone names the members proven with mysqld stopped
// (fenceProof.mysqldGone): the failover sends them nothing, so a decision
// woken by that proof does not spend their probe and fence-write timeouts
// on a server that is gone or hung.
//
// While a legacy sidecar is possible, a reachable member that is held is
// read back on a pinned session each poll: super_read_only=1 well after it
// was added proves its pod (recordLegacyReadBack).
func (tm *TopologyManager) awaitOldPrimaryFence(ctx context.Context, members []string, candidate string) (wait bool, gone map[string]bool) {
	if len(members) == 0 || !tm.fenceGateEnabled() || len(tm.demotionPendingSites()) == 0 {
		return false, nil
	}
	tm.publishDemotion(members, candidate)
	if tm.legacyPossible() {
		tm.legacyReadBacks(ctx)
	}
	tm.lookupGoneWitnessPods(ctx)
	p := tm.fenceGateVerdict()
	if p.proven {
		tm.logFenceProven(candidate, p)
		gone = make(map[string]bool)
		for site := range p.members {
			gone[site] = p.gone(site)
		}
		return false, gone
	}
	tm.logFenceWait(candidate, p)
	tm.armCrossSiteRetryForAfter(CrossSiteRetryFenceGate, p.retryAt)
	return true, nil
}

// SetPodGoneLookup installs the uncached GET for a pod of the group.
// Return the API status so we can check the identity on NotFound, or
// (true, nil) for an authoritative absence in the simulation. Call before Run.
func (tm *TopologyManager) SetPodGoneLookup(lookup func(ctx context.Context, pod string) (gone bool, err error)) {
	if lookup == nil {
		tm.podGone = nil
		return
	}
	tm.podGone = func(ctx context.Context, pod string) (types.UID, bool, error) {
		gone, err := lookup(ctx, pod)
		return "", gone, err
	}
}

// podGoneLookupTimeout bounds the whole batch of pod lookups.
const podGoneLookupTimeout = 2 * time.Second

// legacyReadBacks reads back every reachable member on a pinned session
// (recordLegacyReadBack).
func (tm *TopologyManager) legacyReadBacks(ctx context.Context) {
	for _, site := range tm.demotionPendingSites() {
		tm.mu.RLock()
		s := tm.getSite(site)
		reachable := s != nil && s.state != state.StateUnreachable
		var checker mysql.Checker
		if s != nil {
			checker = s.mysql
		}
		tm.mu.RUnlock()
		if !reachable || checker == nil {
			continue
		}
		start := tm.clock.Now()
		var probe mysql.IdentityProbe
		err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
			sess, err := checker.PinSession(probeCtx)
			if err != nil {
				return err
			}
			defer func() { _ = sess.Close() }()
			probe, err = sess.ProbeIdentity(probeCtx)
			return err
		})
		if err != nil {
			continue
		}
		tm.recordLegacyReadBack(site, probe, start, tm.clock.Now())
	}
}

// fenceGateFor is FailoverOptions.OldPrimaryFenceGate for an emergency
// failover to candidate: the verdict over the whole publication, nil when
// the gate is disabled. It stores each verdict it gives in last, so a
// promotion it allowed can be labelled. A publication proven is still
// refused while another pod of the candidate's own site may be writable
// (candidatePodsWait), before the relay-log drain, after it and before the
// promotion's clears: selfPod is the candidate's own pod, which never
// counts (a split-brain winner's pod answers writable; the promotion names
// the pod it identified on its pinned connection), "" when it is not
// known.
func (tm *TopologyManager) fenceGateFor(candidate string, last *fenceProof, selfWritable bool) func(selfPod string) fenceProof {
	if !tm.fenceGateEnabled() {
		return nil
	}
	return func(selfPod string) fenceProof {
		p := tm.fenceGateVerdict()
		if until := tm.attemptClearsLiveUntil(candidate); p.proven && tm.clock.Now().Before(until) {
			// An unresolved attempt's clears may still apply to its
			// candidate, a member here: its fence proves nothing until
			// their deadline (emergency_attempt.go).
			p = fenceProof{retryAt: until, reason: "an unresolved emergency promotion attempt's clears may still apply to its candidate"}
		}
		if p.proven {
			if wait, retryAt, reason := tm.candidatePodsWait(candidate, selfPod, selfWritable, &p); wait {
				p = fenceProof{retryAt: retryAt, reason: reason}
				if last != nil {
					*last = p
				}
				return p
			}
		}
		if !p.proven {
			tm.logFenceWait(candidate, p)
		} else {
			tm.logFenceProven(candidate, p)
		}
		if last != nil {
			*last = p
		}
		return p
	}
}

// candidatePodGateFor is fenceGateFor for a failover without a member: only
// the candidate's own site is asked (candidatePodsWait).
func (tm *TopologyManager) candidatePodGateFor(candidate string, selfWritable bool, last *fenceProof) func(selfPod string) fenceProof {
	if !tm.fenceGateEnabled() {
		return nil
	}
	return func(selfPod string) fenceProof {
		p := fenceProof{proven: true}
		if wait, retryAt, reason := tm.candidatePodsWait(candidate, selfPod, selfWritable, &p); wait {
			return fenceProof{retryAt: retryAt, reason: reason}
		}
		*last = p
		return p
	}
}

// attemptCandidateExcluded reports whether the pod a's clears went to can
// hold no writes any more: it has ended, or it was not heard for the gate's
// window, no unheard pod of its site can hold a lease, and the bound by
// which its sidecar ended a's session has passed (attemptSessionsEndedBy).
func (tm *TopologyManager) attemptCandidateExcluded(a EmergencyAttempt) bool {
	tm.refreshAttemptCandidatePods()
	clearsDead, candidates := tm.attemptCandidateClearsDead(), tm.unresolvedAttemptCandidates()
	listed := tm.attemptSessionsListed()
	now := tm.clock.Now()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	site, pod := a.Candidate.Site, a.Candidate.Hostname
	if tm.stoppedLocked(site, pod) {
		return true
	}
	if !tm.fenceGateEnabled() {
		return false
	}
	tm.fence.attemptCandidates, tm.fence.attemptClearsDead, tm.fence.attemptSessionListed = candidates, clearsDead, listed
	end, bounded := tm.attemptSessionsEndedByLocked(site, tm.maxTimingLocked())
	if !bounded || now.Before(end) {
		return false
	}
	return tm.podOutLocked(site, pod, now)
}

// signalFenceWake wakes Run for decideOnFenceWake. It never blocks, and
// signals that arrive before Run takes the last one coalesce into it.
func (tm *TopologyManager) signalFenceWake() {
	select {
	case tm.fenceWake <- struct{}{}:
	default:
	}
}

// decideOnFenceWake runs the emergency decision the fence gate holds back,
// as soon as a sidecar's report proves the publication, instead of at the
// next poll. It acts only when the cross-site retry was last armed by the
// gate, a demotion is published and the gate now proves it. It then polls
// at once, without the retry's time bound, which the proof supersedes, and
// without probing an Unreachable member: probing it again can cost a full
// probe timeout on a hung server. Every other site is probed as in any
// poll, so the decision rests on a fresh observation, and every guard of
// the retry still applies. It reports whether it polled.
func (tm *TopologyManager) decideOnFenceWake(ctx context.Context) bool {
	tm.serveWriterWake(ctx)
	sites := tm.demotionPendingSites()
	if len(sites) == 0 {
		return false
	}
	tm.mu.RLock()
	armed := tm.crossSiteRetry && tm.crossSiteRetryReason == CrossSiteRetryFenceGate
	skip := ""
	for _, site := range sites {
		if s := tm.getSite(site); s != nil && s.state == state.StateUnreachable {
			skip = site
			break
		}
	}
	tm.mu.RUnlock()
	if !armed {
		return false
	}
	if p := tm.fenceGateVerdict(); !p.proven {
		return false
	}
	tm.logger.Info("emergency failover: a sidecar report proved the old primary's fence; deciding now",
		"oldPrimary", sites[0])
	tm.pollWith(ctx, pollOptions{backoff: true, skipProbe: skip, retryNow: true})
	return true
}

// UnaddressedAtForSim is when this gate last gave an accepted answer that
// named site active without its pod (zero when never): a relay of it may
// renew any pod of site, an unheard one too, so GhostFree counts its
// bound from there (ghostFreeLocked).
func (tm *TopologyManager) UnaddressedAtForSim(site string) time.Time {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.fence.unaddressedAt[site]
}

// PendingPromotionForSim returns the promotion this manager names from its
// record until a poll observes it: the target and the record's instant
// (zero when none is pending), with how long after that instant the
// answers may name it (pendingPromotionTTL).
func (tm *TopologyManager) PendingPromotionForSim() (site string, at time.Time, ttl time.Duration) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.promotedSite, tm.promotedAt, tm.pendingPromotionTTL()
}

// ServeFenceWakeForSim takes a pending fence-gate wake, if any, and runs
// what Run runs for it (decideOnFenceWake). The deterministic simulation
// drives Poll itself instead of Run and calls this at a fixed point of
// each step. It reports whether the woken decision ran.
func (tm *TopologyManager) ServeFenceWakeForSim(ctx context.Context) bool {
	select {
	case <-tm.fenceWake:
		return tm.decideOnFenceWake(ctx)
	default:
		return false
	}
}

// updatePodProofArmed sets bloodraven_fence_gate_pod_proof_armed: 1 when
// GhostFree(activeSite, now) holds and no legacy sidecar is possible, the
// readiness of a failover at detection time; and
// bloodraven_fence_gate_legacy_primary. It logs once per gate when the
// pod proof first holds. Called every poll.
func (tm *TopologyManager) updatePodProofArmed() {
	if !tm.fenceGateEnabled() {
		return
	}
	now := tm.clock.Now()
	tm.mu.RLock()
	active := tm.activeSiteLocked()
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	armed := false
	var b witnessBound
	if active != "" {
		armed, _, b = tm.ghostFreeLocked(active, now, now)
	}
	logArmed := armed && !tm.fence.armedLogged
	if logArmed {
		tm.fence.armedLogged = true
	}
	coverage := tm.fence.createdAt
	legacyNow := tm.legacyPossibleLocked()
	tm.fence.mu.Unlock()
	v := 0.0
	if armed {
		v = 1
	}
	metrics.FenceGatePodProofArmed.WithLabelValues(tm.metricsGroup()).Set(v)
	legacy := 0.0
	if legacyNow {
		legacy = 1
	}
	metrics.FenceGateLegacyPrimary.WithLabelValues(tm.metricsGroup()).Set(legacy)
	if logArmed {
		tm.logger.Info("fence gate pod proof armed", "witness", b.witness, "coverageSince", coverage)
	}
}

// SetFenceGateCoverageForTest sets the gate's coverage start C, as if this
// process had run since t. Warm fixtures model the initial census as
// already proven at the old restart floor, before the trial's first
// observation or answer. Tests only, before Run.
func (tm *TopologyManager) SetFenceGateCoverageForTest(t time.Time) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.fence.createdAt = t
	if floor := tm.clearFloorLocked(); floor.Before(tm.clock.Now()) {
		for i := range tm.sites {
			site := tm.sites[i].name
			if _, known := tm.fence.releaseProofs[site]; !known {
				tm.noteReleaseProofLocked(site, floor, false)
			}
		}
	}
}

// metricsGroup is the fg label of the fence gate metrics.
func (tm *TopologyManager) metricsGroup() string {
	return tm.cfg.Namespace + "/" + tm.cfg.Name
}

// FenceGatePod is what the fence gate knows of one pod of the group, for
// the reconciler's timing ceiling (sidecar_timing_ceiling.go).
type FenceGatePod struct {
	// Protocol and Timing are what the pod's own latest request within the
	// window said: its fence protocol and the timing it runs with (0 and
	// zero when it sent none in the window, being only relayed or
	// SQL-heard).
	Protocol int
	Timing   sidecar.FenceTiming
	// Authenticated: the pod's own accepted report said fence protocol 3 or
	// later at some point, within the window or before it: its sidecar is
	// no legacy one. In-memory only (no CRD field).
	Authenticated bool
	// UnverifiedModern: within the window, an unaccepted protocol 3 report
	// named the pod from one of its own IPs: its sidecar is a current one
	// whose report could not be authenticated, so it is no legacy sidecar
	// either. A capability signal only.
	UnverifiedModern bool
	// ModernUID is the pod incarnation (UID) an unaccepted protocol 3
	// report from the pod's own IP established as running a current
	// sidecar, within the window or before it, up to a day ("" when none
	// did). The reconciler counts it for the listed pod of that UID only:
	// the establishment outlives the pod's silence, never the pod.
	ModernUID types.UID
}

// FenceGateRejection is the latest reason a pod's reports, sent from its
// own IP, were not accepted, and how long that has been the reason.
type FenceGateRejection struct {
	Reason string
	For    time.Duration
}

// FenceGateView is the fence gate's evidence for the reconciler's timing
// ceiling. Every field is relative to the gate's own clock.
type FenceGateView struct {
	// Pods are the group's pods heard within the window, by any means.
	Pods map[string]FenceGatePod
	// CoveredFor is how long the gate has listened (since its coverage
	// start).
	CoveredFor time.Duration
	// LegacyCadencePods are the pods of the group whose own IP sent
	// requests without a report at a sidecar's cadence within the window:
	// two or more, at least a check interval apart (legacyEvidence clause
	// b). A legacy sidecar asks every check interval; a request by hand
	// once, and from no pod's IP.
	LegacyCadencePods []string
	// PodIPSignalAvailable is false while nearly every accepted request of
	// the last remoteMatchWindow came from another address than an IP of
	// the token's pod (SNAT, a mesh, a proxy): unverifiedModern cannot mark
	// a pod then.
	PodIPSignalAvailable bool
	// AcceptedAgo is, per pod, how long ago its latest accepted protocol 3
	// report arrived (kept up to a day, whatever the window).
	AcceptedAgo map[string]time.Duration
	// Rejected are the pods whose latest reports from their own IP within
	// the window were not accepted, since their last accepted one.
	Rejected map[string]FenceGateRejection
	// Reported is the elementwise maximum of the timing the tracked pods
	// reported (reportedTimingLocked).
	Reported sidecar.FenceTiming
}

// FenceGateView returns the gate's evidence for the timing ceiling: the
// reconciler lowers the ceiling, and clears legacyPossible, only once every
// live pod reported protocol 3 itself with a timing no longer than the
// spec, and sets legacyPossible again only on positive evidence of a legacy
// sidecar.
func (tm *TopologyManager) FenceGateView() FenceGateView {
	now := tm.clock.Now()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.prunePodsLocked(now)
	from := now.Add(-tm.fenceGateWindowLocked())
	v := FenceGateView{
		Pods:                 map[string]FenceGatePod{},
		CoveredFor:           now.Sub(tm.fence.createdAt),
		Reported:             tm.reportedTimingLocked(),
		PodIPSignalAvailable: tm.fence.remoteMatch.available(now),
	}
	v.LegacyCadencePods = tm.legacyCadenceLocked(from, tm.maxTimingLocked().CheckInterval)
	for _, pods := range tm.fence.pods {
		for name, p := range pods {
			if p.heard.Before(from) {
				continue
			}
			var gp FenceGatePod
			if p.own != nil && !p.own.heard.Before(from) {
				gp.Protocol, gp.Timing = p.own.protocol, p.own.timing
			}
			_, gp.Authenticated = tm.fence.modern[name]
			v.Pods[name] = gp
		}
	}
	// A pod heard only through its unaccepted reports is in the view too,
	// so the reconciler sees its capability signal and its rejection.
	for name, t := range tm.fence.unverifiedModern {
		if t.Before(from) {
			continue
		}
		gp := v.Pods[name]
		gp.UnverifiedModern = true
		v.Pods[name] = gp
	}
	for name, e := range tm.fence.modernIncarnation {
		gp, heard := v.Pods[name]
		if !heard || now.Sub(e.at) > modernPodRetention {
			continue
		}
		gp.ModernUID = e.uid
		v.Pods[name] = gp
	}
	v.AcceptedAgo = make(map[string]time.Duration, len(tm.fence.modern))
	for name, t := range tm.fence.modern {
		v.AcceptedAgo[name] = now.Sub(t)
	}
	for name, rj := range tm.fence.rejected {
		if rj.last.Before(from) {
			continue
		}
		if v.Rejected == nil {
			v.Rejected = map[string]FenceGateRejection{}
		}
		v.Rejected[name] = FenceGateRejection{Reason: rj.reason, For: now.Sub(rj.since)}
	}
	return v
}

// inheritFenceGate takes over prev's gate when this manager replaces prev
// in the same process (a spec edit): the coverage start C, every contact,
// pod and failure, and the publication. prev is stopped. Called before Run.
func (tm *TopologyManager) inheritFenceGate(prev *TopologyManager) {
	tm.inheritFenceGateFrom(prev, true)
}

func (tm *TopologyManager) inheritFenceGateFrom(prev *TopologyManager, foreignRead bool) bool {
	if prev == nil || prev == tm {
		return true
	}
	// The split-brain winner whose promotion the gate held back goes with
	// the publication that names it the candidate (Sol-7): the successor
	// resumes it only while the fresh topology still shows it the group's
	// only writable site, with the policy still set (heldSplitBrainWinner).
	prev.mu.RLock()
	held := prev.splitBrainHeld
	prev.mu.RUnlock()
	if held != "" {
		tm.mu.Lock()
		resume := tm.splitBrainHeld == "" && tm.getSite(held) != nil
		if resume {
			tm.splitBrainHeld = held
		}
		tm.mu.Unlock()
		if resume {
			// The predecessor's gate retry goes with it: arm this manager's,
			// so its polls decide again without waiting for a transition.
			tm.armCrossSiteRetryFor(CrossSiteRetryFenceGate)
		}
	}
	if !tm.takeFenceGateFrom(prev, foreignRead) {
		return false
	}
	// A promotion prev recorded that no poll of prev has observed yet is
	// pending here too (adoptRecordedPromotion): its hold came with the
	// gate. Read after prev.heir is set, so a promotion prev records
	// concurrently is either seen here or forwards itself to this manager
	// (recordPromotion), whichever way the two interleave.
	prev.mu.RLock()
	recorded := prev.lastRecordedPromotion
	pending := recorded.target != "" && prev.promotedSite == recorded.target &&
		prev.promotedAt.Equal(recorded.at) && prev.pendingPromotionFreshLocked()
	prev.mu.RUnlock()
	if pending {
		tm.adoptRecordedPromotion(recorded)
	}
	// The emergency promotion attempts prev knows, as the same tracked
	// objects: a marker write or promotion of prev that ends later updates
	// them here (emergency_attempt.go).
	tm.inheritAttempts(prev)
	return true
}

// takeFenceGate is inheritFenceGate's hand-over of prev's gate under both
// managers' fence.mu.
func (tm *TopologyManager) takeFenceGate(prev *TopologyManager) {
	tm.takeFenceGateFrom(prev, true)
}

func (tm *TopologyManager) takeFenceGateFrom(prev *TopologyManager, foreignRead bool) bool {
	prev.fence.mu.Lock()
	defer prev.fence.mu.Unlock()
	// A refusal racing the GET can invalidate even a direct read that
	// started before it. Leave the predecessor intact for a fresh start.
	if prev.fence.writer.foreign && !foreignRead {
		return false
	}
	// From here prev answers no /active-site request (AnswerActiveSite
	// checks this under prev.fence.mu): its gate is this manager's now. An
	// operation still running on prev (an ordered update's handoff) reaches
	// the gate's holds here (fenceHolder).
	// Whoever finds this manager through heir waits until the gate is here.
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	prev.stopped.Store(true)
	prev.heir.Store(tm)
	g, p := &tm.fence, &prev.fence
	g.createdAt = p.createdAt
	g.contacts, p.contacts = p.contacts, nil
	g.noPod, p.noPod = p.noPod, nil
	g.legacyHeard, p.legacyHeard = p.legacyHeard, nil
	g.identityUnavailable, p.identityUnavailable = p.identityUnavailable, nil
	g.legacyCadence, p.legacyCadence = p.legacyCadence, nil
	g.modern, p.modern = p.modern, nil
	g.unverifiedModern, p.unverifiedModern = p.unverifiedModern, nil
	g.modernIncarnation, p.modernIncarnation = p.modernIncarnation, nil
	g.rejected, p.rejected = p.rejected, nil
	g.listed, p.listed = p.listed, nil
	g.listingSeen = p.listingSeen
	g.remoteMatch, p.remoteMatch = p.remoteMatch, remoteMatchWindow{}
	g.legacyInMemory = g.legacyInMemory || p.legacyInMemory
	foreign := p.writer.foreign
	if foreign {
		// Only the fresh record can have seen this grant. A warm
		// predecessor's coverage cannot predate it on the new gate.
		for site, at := range g.unaddressedAt {
			if at.After(p.unaddressedAt[site]) {
				if p.unaddressedAt == nil {
					p.unaddressedAt = make(map[string]time.Time)
				}
				p.unaddressedAt[site] = at
			}
		}
	}
	g.unaddressedAt, p.unaddressedAt = p.unaddressedAt, nil
	g.sqlWritable, p.sqlWritable = p.sqlWritable, nil
	g.identityWarned, p.identityWarned = p.identityWarned, nil
	g.intent, p.intent = p.intent, demotionIntent{}
	g.holds, p.holds = p.holds, nil
	g.podLookups, p.podLookups = p.podLookups, nil
	g.safetyNetAnswered, p.safetyNetAnswered = p.safetyNetAnswered, nil
	g.peerClearsUntil, p.peerClearsUntil = p.peerClearsUntil, nil
	g.releaseProofs, p.releaseProofs = p.releaseProofs, nil
	g.updateFloorLogged = p.updateFloorLogged
	g.reassertBarrier, p.reassertBarrier = p.reassertBarrier, nil
	g.flagsWritable, p.flagsWritable = p.flagsWritable, nil
	g.waitLogged, p.waitLogged = p.waitLogged, nil
	g.provenLogged, p.provenLogged = p.provenLogged, nil
	g.armedLogged = p.armedLogged
	g.podGone, g.unproven = p.podGone, p.unproven
	g.podsGone, p.podsGone = p.podsGone, nil
	g.grantRetry, p.grantRetry = p.grantRetry, nil
	g.grantWarning = p.grantWarning
	tm.takeWriterLocked(prev)
	// Pods: the predecessor's, and what was restored from status for a pod
	// the predecessor does not track. A pod it tracks keeps its precise
	// state: the restored entry is the predecessor's own failure, stored
	// rounded up, or one a later proof of the pod already lifted (V10).
	restored := g.pods
	g.pods, p.pods = p.pods, nil
	for site, pods := range restored {
		for name, rc := range pods {
			if g.pods == nil {
				g.pods = make(map[string]map[string]*podContact)
			}
			if g.pods[site] == nil {
				g.pods[site] = make(map[string]*podContact)
			}
			if c := g.pods[site][name]; c == nil {
				g.pods[site][name] = rc
			} else if grant, ok := g.unrecorded[site]; foreign && ok && grant.includes(name) {
				// A foreign record can supply a grant even for a pod
				// that the predecessor had heard before the grant.
				c.goneAt = time.Time{}
				if rc.grantedAt.After(c.grantedAt) {
					c.grantedAt = rc.grantedAt
				}
				if rc.heard.After(c.heard) {
					c.heard = rc.heard
				}
			}
		}
	}
	return true
}

// Re-assert pod-check results (reassertPodVerdict.podCheck).
const (
	podCheckSamePod   = "samePod"
	podCheckGhostFree = "ghostFree"
	// podCheckEnded: every pod that may have held the site's writes has
	// ended (last_writer.go).
	podCheckEnded = "ended"
)

// reassertPodVerdict is the pod condition of a primary re-assert
// (plans/final.md §4.5): whether the pod a lift would make writable is the
// site's only possible writer.
type reassertPodVerdict struct {
	ok bool
	// The emergency marker and Event must include the candidate's
	// own site when it crossed a retained grant at the deadline.
	legacyGrant bool
	// podCheck says how the other pods were excluded: samePod (the pod is
	// the last primary's) or ghostFree (no unheard pod can hold a lease).
	podCheck string
	// otherPods are the site's other pods heard in the window that have no
	// standing proof of their fence (or a fence failure); armedAt, when
	// the unheard pods are not bounded yet, is when they may be.
	otherPods []string
	armedAt   time.Time
	// waitPods are the entries of the writer set (last_writer.go) that are
	// not excluded.
	waitPods []string
}

// reassertPodCheckLocked is the pod condition for lifting pod of site at
// now (plans/final.md §4.5, V1). Callers hold tm.fence.mu; lastSite and
// lastPod are the last primary.
//
// With the target's pod identified (pod != ""):
//
//   - every other pod of site heard in the window has a standing proving
//     observation (fenced, killed, absent or terminated) and no unresolved
//     failure, and no evidence scoped to site says a pod of it cannot be
//     told apart (a report naming no pod, more than maxPodsPerSite pods, a
//     hostname that names no pod);
//   - and pod is the last primary's pod (samePod), or no pod the operator
//     never heard can still hold a lease (ghostFree, never while a legacy
//     sidecar is possible).
//
// With the target's pod unknown (pod "", its hostname truncated: R8), no
// heard pod can be told to be the target:
//
//   - any unresolved failure defers, and so does more than one heard pod
//     without a standing proof (one may be the target, through a report
//     older than its fence), or one whose latest observation is writable;
//   - then it is lifted with ghostFree when no legacy sidecar is possible,
//     and no untellable report of the site is in the window. On the last
//     primary's site it is so only when no pod of the site that may still run
//     was heard in the window either: the one that was may have the writes,
//     beside a replacement that answers. It waits for a listing that tells
//     its pod: every pod a site's Deployment creates can be told by one
//     (sqlPodLocked).
//
// A pod that has ended is no other pod. When site is the last primary's,
// samePod, ended and ghostFree follow the writer set (last_writer.go), so
// a pod heard read-only is not excluded by that alone.
func (tm *TopologyManager) reassertPodCheckLocked(site, pod, lastSite, lastPod string, now time.Time) reassertPodVerdict {
	timing := tm.maxTimingLocked()
	from := now.Add(-windowFor(timing))
	tm.prunePodsLocked(now)
	var v reassertPodVerdict
	var unproven []string
	writableUnproven := false
	for name, p := range tm.fence.pods[site] {
		if (pod != "" && name == pod) || tm.stoppedLocked(site, name) {
			continue
		}
		if !p.failedSeen.IsZero() {
			v.otherPods = append(v.otherPods, name)
			continue
		}
		if p.heard.Before(from) {
			continue
		}
		standing := (!p.terminatedSeen.IsZero() && p.proofStands(p.terminatedSeen)) ||
			(p.fence.state.Proves() && p.proofStands(p.fence.seen))
		if !standing {
			unproven = append(unproven, name)
			if !p.writableSeen.IsZero() && p.writableSeen.After(p.notWritableSeen) {
				writableUnproven = true
			}
		}
	}
	if p := tm.fence.noPod[site]; p != nil && !p.failedSeen.IsZero() {
		v.otherPods = append(v.otherPods, "(a pod its report does not name)")
	}
	siteLegacy := !tm.fence.legacyHeard[site].Before(from)
	legacy := tm.legacyPossibleLocked()
	ghostAllowed := !legacy && !siteLegacy
	if pod == "" {
		if len(unproven) > 1 || writableUnproven {
			v.otherPods = append(v.otherPods, unproven...)
		}
		if siteLegacy {
			v.otherPods = append(v.otherPods, "(a pod that cannot be told apart)")
		}
		sort.Strings(v.otherPods)
		if len(v.otherPods) > 0 {
			return v
		}
		if ghostAllowed {
			w := tm.writersExcludedLocked(site, "", lastSite, lastPod, now)
			ok, armedAt, _ := tm.ghostFreeLocked(site, now, now)
			v.armedAt, v.waitPods = armedAt, w.open
			if ok && w.ok {
				v.ok, v.podCheck = true, podCheckGhostFree
			}
			return v
		}
		return v
	}
	v.otherPods = append(v.otherPods, unproven...)
	if tm.siteUntellableLocked(site, from) {
		v.otherPods = append(v.otherPods, "(a pod that cannot be told apart)")
	}
	sort.Strings(v.otherPods)
	if len(v.otherPods) > 0 {
		return v
	}
	if wsite, _ := tm.writerViewLocked(lastSite, lastPod); site == wsite {
		w := tm.writersExcludedLocked(site, pod, lastSite, lastPod, now)
		v.ok, v.podCheck, v.armedAt, v.waitPods = w.ok, w.podCheck, w.armedAt, w.open
		return v
	}
	if !ghostAllowed {
		return v
	}
	// A promotion to site that was never recorded may have made another pod
	// of it writable.
	w := tm.writersExcludedLocked(site, pod, lastSite, lastPod, now)
	ok, armedAt, _ := tm.ghostFreeLocked(site, now, now)
	v.armedAt, v.waitPods = armedAt, w.open
	if ok && w.ok {
		v.ok, v.podCheck = true, podCheckGhostFree
	}
	return v
}

// candidatePodsWait is the pod condition for granting writes to an
// emergency failover's candidate (a DST finding of the #394 work,
// TestDSTRegression_CandidateSiteOtherPodWritableBlocksTheGrant). The
// candidate is no suspect of its own failover, so the gate never asks for
// its own site's pods; but the candidate can be the old primary's own
// site, back on a replacement pod while the old pod, cut off, still runs.
// So, as for a re-assert of a fenced primary:
//
//   - no other pod of the candidate's site heard in the window may have a
//     latest observation that is writable, or an unresolved fence failure.
//     selfPod, the candidate's own pod when known, never counts: a
//     split-brain winner's own pod answers writable (V7), and a pinned
//     promotion names the pod it is about to make writable;
//   - when the candidate is the site of the last primary, every other pod
//     that may hold its writes is excluded (writersExcludedLocked,
//     last_writer.go). A legacy sidecar does not relax this part.
//
// It reports whether the promotion must wait, until when at the latest
// before it is asked again, and why, and logs the deferral.
func (tm *TopologyManager) candidatePodsWait(candidate, selfPod string, selfWritable bool, grant *fenceProof) (wait bool, retryAt time.Time, reason string) {
	now := tm.clock.Now()
	tm.mu.RLock()
	lastSite, lastPod := tm.lastPrimarySite, tm.lastPrimaryPod
	tm.fence.mu.Lock()
	v := tm.candidatePodCheckLocked(candidate, selfPod, lastSite, lastPod, now, selfWritable)
	tm.fence.mu.Unlock()
	tm.mu.RUnlock()
	if v.ok {
		if v.legacyGrant {
			if grant.members == nil {
				grant.members = make(map[string]fenceProof)
			}
			grant.members[candidate] = fenceProof{proven: true, path: legacyPathDeadline}
		}
		return false, time.Time{}, ""
	}
	tm.logCandidateDeferred(candidate, v)
	retryAt = now.Add(tm.cfg.PollIntervalDuration())
	if !v.armedAt.IsZero() && v.armedAt.After(now) && v.armedAt.Before(retryAt) {
		retryAt = v.armedAt
	}
	if len(v.otherPods) > 0 {
		return true, retryAt, "another pod of the candidate's site may still be writable: " + strings.Join(v.otherPods, ", ")
	}
	if len(v.waitPods) > 0 {
		return true, retryAt, "the last primary's pod is not proven stopped or out of its lease: " + strings.Join(writerOpenText(v.waitPods), ", ")
	}
	return true, retryAt, "pods of the candidate's site this operator has not heard may still hold a lease"
}

// candidatePodCheckLocked is candidatePodsWait's verdict. Callers hold
// tm.mu for reading and tm.fence.mu.
func (tm *TopologyManager) candidatePodCheckLocked(site, selfPod, lastSite, lastPod string, now time.Time, selfWritable bool) reassertPodVerdict {
	from := now.Add(-tm.fenceGateWindowLocked())
	tm.prunePodsLocked(now)
	// A truncated @@hostname (residual R8) names the candidate's pod when
	// exactly one pod of the site the gate tracks carries that prefix
	// (namedPodLocked): the split-brain winner's own pod reports under its
	// full name (N2).
	if named := tm.namedPodLocked(site, selfPod); named != "" {
		selfPod = named
	}
	var v reassertPodVerdict
	var writable []string
	failed := false
	for name, p := range tm.fence.pods[site] {
		if (selfPod != "" && name == selfPod) || tm.stoppedLocked(site, name) {
			continue
		}
		if !p.failedSeen.IsZero() {
			v.otherPods = append(v.otherPods, name)
			failed = true
			continue
		}
		if p.heard.Before(from) {
			continue
		}
		if !p.writableSeen.IsZero() && !p.writableSeen.Before(from) && p.writableSeen.After(p.notWritableSeen) {
			v.otherPods = append(v.otherPods, name)
			writable = append(writable, name)
		}
	}
	if p := tm.fence.noPod[site]; p != nil && !p.failedSeen.IsZero() {
		v.otherPods = append(v.otherPods, "(a pod its report does not name)")
		failed = true
	}
	if selfWritable && !failed && len(writable) == 1 &&
		(selfPod == "" || (len(selfPod) >= maxPodHostnameLen && tm.fence.pods[site][selfPod] == nil &&
			strings.HasPrefix(writable[0], selfPod))) {
		// A split-brain winner whose own pod cannot be named (an
		// unidentified read, or a truncated hostname that several tracked
		// pods carry as their prefix): the one pod of its site that answers
		// writable is taken as its own; a second one still holds it. A
		// full hostname names its pod for certain, tracked or not (its
		// sidecar may not have reported yet), so a writable pod of
		// another name is another writer. So does a truncated one for a
		// pod that does not start with it: the kubelet keeps the first 63
		// characters of the name, so that pod is certainly another one
		// (fixed review 3, finding 3).
		v.otherPods = nil
	}
	sort.Strings(v.otherPods)
	if len(v.otherPods) > 0 {
		return v
	}
	if selfWritable {
		// It serves already: nothing is granted.
		v.ok = true
		return v
	}
	w := tm.writersExcludedLocked(site, selfPod, lastSite, lastPod, now)
	if !w.ok && tm.legacyReplacementLocked(site, selfPod) {
		w = tm.checkWritersLocked(site, selfPod, lastSite, lastPod, now, true)
		v.legacyGrant = w.ok
	}
	v.ok, v.podCheck, v.armedAt, v.waitPods = w.ok, w.podCheck, w.armedAt, w.open
	return v
}

// logCandidateDeferred logs an emergency promotion candidatePodsWait holds
// back: at INFO once per candidate and reason, at DEBUG after.
func (tm *TopologyManager) logCandidateDeferred(candidate string, v reassertPodVerdict) {
	msg := "emergency failover deferred: pods of the candidate's site the operator has not heard may still hold a lease"
	fields := []any{"candidate", candidate}
	key := "ghost"
	if len(v.otherPods) > 0 {
		msg = "emergency failover deferred: another pod of the candidate's site may still be writable"
		fields = append(fields, "otherPods", v.otherPods)
		key = strings.Join(v.otherPods, ",")
	} else {
		fields = append(fields, "armedAt", v.armedAt)
		if len(v.waitPods) > 0 {
			fields = append(fields, "lastPrimaryPods", writerOpenText(v.waitPods))
			key += "|" + strings.Join(v.waitPods, ",")
		}
	}
	tm.fence.mu.Lock()
	if tm.fence.reassertLogged == nil {
		tm.fence.reassertLogged = make(map[string]string)
	}
	slot := "candidate|" + candidate
	first := tm.fence.reassertLogged[slot] != key
	tm.fence.reassertLogged[slot] = key
	tm.fence.mu.Unlock()
	if first {
		tm.logger.Info(msg, fields...)
	} else {
		tm.logger.Debug(msg, fields...)
	}
}

// peerPodsNotWritableLocked reports whether every pod of peer site heard in
// the window, other than the pod the operator just read read-only, has a
// latest observation that is not writable. Callers hold tm.fence.mu.
func (tm *TopologyManager) peerPodsNotWritableLocked(site, readPod string, now time.Time) (bool, []string) {
	from := now.Add(-tm.fenceGateWindowLocked())
	var writable []string
	for name, p := range tm.fence.pods[site] {
		if name == readPod || p.heard.Before(from) {
			continue
		}
		if !p.writableSeen.IsZero() && !p.writableSeen.Before(from) && p.writableSeen.After(p.notWritableSeen) {
			writable = append(writable, name)
		}
	}
	sort.Strings(writable)
	return len(writable) == 0, writable
}

// otherGrantOutstanding reports that another pod of site than pod, which
// reads read-only now, may hold writes: one of the writer set, or one a
// planned failover or a handoff sent its clears to (fenceGate.unrecorded). No
// other site is granted any then.
func (tm *TopologyManager) otherGrantOutstanding(site, pod string) error {
	return tm.checkPeerGrant(site, pod, false)
}

func (tm *TopologyManager) checkPeerGrant(site, pod string, reassert bool) error {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	b := h.fence.reassertBarrier
	if v := h.checkWritersLocked(site, pod, "", "", h.clock.Now(), reassert && b != nil && b.target != site); !v.ok {
		return fmt.Errorf("site %s reads read-only on pod %q, and another pod of it, which may be writable, is not proven stopped or out of its lease (%s)",
			site, pod, strings.Join(writerOpenText(v.open), ", "))
	}
	return nil
}

// readSessionGTIDSnapshot is readSiteGTIDSnapshot on a pinned session.
func readSessionGTIDSnapshot(ctx context.Context, sess mysql.Session) (mysql.GTIDSnapshot, bool, error) {
	snap, err := sess.ReadGTIDSnapshot(ctx)
	if err == nil {
		return snap, snap.ServerUUID != "", nil
	}
	if !errors.Is(err, mysql.ErrSessionUnsupported) {
		return mysql.GTIDSnapshot{}, false, err
	}
	raw, err := sess.GetGtidExecuted(ctx)
	return mysql.GTIDSnapshot{GtidExecuted: raw}, false, err
}

// A peer stays pinned until the lift. An identity, a fence and an executed
// set read through a pool could describe three different servers.
type reassertPeer struct {
	site    string
	session mysql.Session
	id      sessionIdentity
	readAt  time.Time
	gtid    string
	fresh   bool
	// Only history the first comparison explicitly accepted (recorded
	// divergence or a fresh server's setup) may remain outside the target.
	exempt mysql.GTIDSet
}

func (p *reassertPeer) snapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	var snap mysql.GTIDSnapshot
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var err error
		snap, _, err = readSessionGTIDSnapshot(c, p.session)
		return err
	})
	return snap, err
}

// The caller closes peer.session even when a later read fails. Keep the
// fence and GTID errors separate for the existing log contract.
func (tm *TopologyManager) readReassertPeer(ctx context.Context, s *siteTracker) (peer reassertPeer, rerr, gerr error) {
	peer.site = s.name
	rerr = withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		var err error
		peer.session, err = s.mysql.PinSession(probeCtx)
		return err
	})
	if rerr != nil {
		return peer, rerr, nil
	}
	start := tm.clock.Now()
	id, rerr := probeSessionIdentity(ctx, peer.session)
	if rerr != nil {
		return peer, rerr, nil
	}
	pod := tm.publishReleaseProbe(s.name, id.probe, id.identified, start)
	if !id.probe.ReadOnly {
		return peer, fmt.Errorf("peer %s reads read_only=0", s.name), nil
	}
	// For the re-assert a peer is proven read-only only with
	// super_read_only=1 too: read_only=1 alone is a partially cleared
	// candidate (a lost emergency promotion whose marker is gone) as much
	// as mysqld's boot state. The lift waits a poll, and the peer is fenced
	// here, in the safe direction, by the operator's one fence write
	// (raiseSuperReadOnlyOn: bounded by lock_wait_timeout, and not sent to
	// a peer that runs a master key rotation, which would queue it behind
	// the rotation; the lift then waits for the rotation's end): the
	// follower fence audit does not run while no site is writable, which is
	// when the re-assert runs.
	if id.sroKnown && !id.probe.SuperReadOnly {
		tm.raiseReassertPeerFence(ctx, s.name, peer.session)
		return peer, fmt.Errorf("peer %s reads super_read_only=0: not proven read-only", s.name), nil
	}
	if id.identified {
		h := tm.lockFenceHolder()
		ok, writable := h.peerPodsNotWritableLocked(s.name, pod, h.clock.Now())
		h.fence.mu.Unlock()
		if !ok {
			return peer, fmt.Errorf("pods %s of the site answer writable", strings.Join(writable, ", ")), nil
		}
		if err := tm.checkPeerGrant(s.name, pod, true); err != nil {
			return peer, err, nil
		}
	} else if err := tm.checkPeerGrant(s.name, "", true); err != nil {
		return peer, err, nil
	}
	snap, gerr := peer.snapshot(ctx)
	id.serverUUID = snap.ServerUUID
	peer.id = id
	peer.readAt, peer.gtid = start, snap.GtidExecuted
	peer.fresh = gerr == nil && sessionServerFresh(ctx, peer.session)
	return peer, nil, gerr
}

func (tm *TopologyManager) reproveReassertPeer(ctx context.Context, peer reassertPeer, target mysql.GTIDSet) error {
	if until := tm.peerClearsSettledAt(peer.site); until.After(peer.readAt) {
		return fmt.Errorf("a safety-net clear could land until %s after the peer read", until.UTC().Format(time.RFC3339Nano))
	}
	start := tm.clock.Now()
	id, err := probeSessionIdentity(ctx, peer.session)
	if err != nil {
		return err
	}
	tm.publishReleaseProbe(peer.site, id.probe, id.identified, start)
	if id.sroKnown && !id.probe.SuperReadOnly {
		tm.raiseReassertPeerFence(ctx, peer.site, peer.session)
		return errors.New("peer reads super_read_only=0")
	}
	if !id.probe.ReadOnly || id.sroKnown != peer.id.sroKnown {
		return errors.New("peer no longer confirms its fence")
	}
	if id.identified != peer.id.identified || id.probe.Hostname != peer.id.probe.Hostname {
		return fmt.Errorf("peer hostname changed from %q to %q", peer.id.probe.Hostname, id.probe.Hostname)
	}
	// A previously excluded sibling may have been heard during the lift.
	h := tm.lockFenceHolder()
	pod := ""
	if id.identified {
		pod = h.sqlPodLocked(peer.site, id.probe.Hostname)
	}
	h.fence.mu.Unlock()
	if err := tm.checkPeerGrant(peer.site, pod, true); err != nil {
		return err
	}
	snap, err := peer.snapshot(ctx)
	if err != nil {
		return err
	}
	if snap.ServerUUID != peer.id.serverUUID {
		return fmt.Errorf("peer server_uuid changed from %q to %q", peer.id.serverUUID, snap.ServerUUID)
	}
	live, err := mysql.ParseGTIDSet(snap.GtidExecuted)
	if err != nil {
		return err
	}
	if !target.Contains(live.Subtract(peer.exempt)) {
		return errors.New("peer holds transactions the target lacks")
	}
	return nil
}

// sessionServerFresh reports whether the server of sess has no replication
// channel and holds no user schemas: the state every site of a new group
// boots in, and that a site with a new data directory is in until it is
// cloned. It fails safe (false) when a read fails.
func sessionServerFresh(ctx context.Context, sess mysql.Session) bool {
	err := withMySQLSafetyTimeout(ctx, func(probeCtx context.Context) error {
		if rs, err := sess.ShowReplicaStatus(probeCtx); err != nil || rs != nil {
			return errors.Join(err, errServerNotFresh)
		}
		if has, err := sess.HasUserSchemas(probeCtx); err != nil || has {
			return errors.Join(err, errServerNotFresh)
		}
		return nil
	})
	return err == nil
}

var errServerNotFresh = errors.New("the server has replication history or user schemas")

// logReassertDeferred logs a deferred re-assert once per site, pod and
// reason.
func (tm *TopologyManager) logReassertDeferred(site, pod string, v reassertPodVerdict) {
	msg := "primary re-assert deferred: pods of the site the operator has not heard may still hold a lease"
	fields := []any{"site", site, "pod", pod}
	key := site + "|" + pod + "|ghost"
	if len(v.otherPods) > 0 {
		msg = "primary re-assert deferred: another pod of the site may still be writable"
		fields = append(fields, "otherPods", v.otherPods)
		key = site + "|" + pod + "|" + strings.Join(v.otherPods, ",")
	} else {
		fields = append(fields, "armedAt", v.armedAt)
		if len(v.waitPods) > 0 {
			fields = append(fields, "lastPrimaryPods", writerOpenText(v.waitPods))
			key += "|" + strings.Join(v.waitPods, ",")
		}
	}
	tm.fence.mu.Lock()
	if tm.fence.reassertLogged == nil {
		tm.fence.reassertLogged = make(map[string]string)
	}
	first := tm.fence.reassertLogged[site] != key
	tm.fence.reassertLogged[site] = key
	tm.fence.mu.Unlock()
	if first {
		tm.logger.Info(msg, fields...)
	} else {
		tm.logger.Debug(msg, fields...)
	}
}

// Bounds of the legacy cadence record (fenceGate.legacyCadence): one entry
// per pod of the group that sent requests without a report from its own
// IP.
const (
	maxLegacyCadencePods   = 64
	maxLegacyCadencePerPod = 8
)

// noteLegacyCadenceLocked records a request without a report from pod's own
// IP at now. Callers hold tm.fence.mu.
func (tm *TopologyManager) noteLegacyCadenceLocked(pod string, now time.Time) {
	if tm.fence.legacyCadence == nil {
		tm.fence.legacyCadence = make(map[string][]time.Time)
	}
	from := now.Add(-tm.fenceGateWindowLocked())
	for p, times := range tm.fence.legacyCadence {
		if len(times) == 0 || times[len(times)-1].Before(from) {
			delete(tm.fence.legacyCadence, p)
		}
	}
	times := tm.fence.legacyCadence[pod]
	if times == nil && len(tm.fence.legacyCadence) >= maxLegacyCadencePods {
		// Make room by dropping the pod heard longest ago.
		oldest, at := "", now
		for p, ts := range tm.fence.legacyCadence {
			if last := ts[len(ts)-1]; last.Before(at) {
				oldest, at = p, last
			}
		}
		delete(tm.fence.legacyCadence, oldest)
	}
	times = append(times, now)
	if len(times) > maxLegacyCadencePerPod {
		times = times[len(times)-maxLegacyCadencePerPod:]
	}
	tm.fence.legacyCadence[pod] = times
}

// legacyCadenceLocked returns the pods whose requests without a report
// since from include two at least interval apart, sorted. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) legacyCadenceLocked(from time.Time, interval time.Duration) []string {
	var out []string
	for pod, times := range tm.fence.legacyCadence {
		first := time.Time{}
		for _, t := range times {
			if t.Before(from) {
				continue
			}
			if first.IsZero() {
				first = t
				continue
			}
			if t.Sub(first) >= interval {
				out = append(out, pod)
				break
			}
		}
	}
	sort.Strings(out)
	return out
}

// noteUnacceptedLocked keeps the capability signals of an unaccepted
// report: when it came from an IP of the pod it names, that the pod runs a
// sidecar of protocol 3 or later (unverifiedModern) and why its report was
// not accepted. A report from any other address is recorded nowhere: a
// forged report naming a v1.10.0 pod must not hide a legacy sidecar.
// Callers hold tm.fence.mu.
func (tm *TopologyManager) noteUnacceptedLocked(r *sidecar.SidecarReport, req AuxRequest, now time.Time) {
	if r == nil || r.Pod == "" || req.RemotePod != r.Pod {
		return
	}
	if r.Protocol >= sidecar.FenceProtocolPodEvidence {
		tm.fence.unverifiedModern = notePodTimeLocked(tm.fence.unverifiedModern, r.Pod, now)
		if req.RemotePodUID != "" {
			tm.fence.modernIncarnation = notePodIncarnationLocked(tm.fence.modernIncarnation, r.Pod, req.RemotePodUID, now)
		}
	}
	if tm.fence.rejected == nil {
		tm.fence.rejected = make(map[string]auxRejection)
	}
	rj, ok := tm.fence.rejected[r.Pod]
	if !ok && len(tm.fence.rejected) >= maxModernPods {
		oldest, at := "", now
		for name, e := range tm.fence.rejected {
			if e.last.Before(at) {
				oldest, at = name, e.last
			}
		}
		delete(tm.fence.rejected, oldest)
	}
	if !ok || rj.reason != req.Reason {
		rj = auxRejection{reason: req.Reason, since: now}
	}
	rj.last = now
	tm.fence.rejected[r.Pod] = rj
}

// noteListedLocked records the operator's listing of the group's pods
// (AuxRequest.Listed): the pods a relayed proof may name. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) noteListedLocked(listed []ListedPod, now time.Time) {
	if listed == nil {
		return
	}
	tm.noteLookupListingLocked(listed, now)
	tm.fence.listingSeen = true
	if tm.fence.listed == nil {
		tm.fence.listed = make(map[string]listedPod)
	}
	from := now.Add(-tm.fenceGateWindowLocked())
	for name, lp := range tm.fence.listed {
		if lp.at.Before(from) {
			delete(tm.fence.listed, name)
		}
	}
	for _, lp := range listed {
		if lp.Name == "" {
			continue
		}
		tm.listReleasePodLocked(lp.Site, lp.Name, now)
		if _, ok := tm.fence.listed[lp.Name]; !ok && len(tm.fence.listed) >= maxModernPods {
			continue
		}
		tm.fence.listed[lp.Name] = listedPod{site: lp.Site, at: now}
	}
}

// relayedPodListedLocked reports whether a relayed proof of pod of site
// counts: the API listed the pod for that site within the window, or the
// gate has had no listing at all (an in-process answer). Callers hold
// tm.fence.mu.
func (tm *TopologyManager) relayedPodListedLocked(site, pod string, now time.Time) bool {
	if !tm.fence.listingSeen {
		return true
	}
	lp, ok := tm.fence.listed[pod]
	return ok && lp.site == site && !lp.at.Before(now.Add(-tm.fenceGateWindowLocked()))
}

// notePodTimeLocked sets m[pod] = now in a record bounded like modern.
// podIncarnation is a pod incarnation (UID) and when it was last seen.
type podIncarnation struct {
	uid types.UID
	at  time.Time
}

// notePodIncarnationLocked is notePodTimeLocked for a pod incarnation:
// it records pod as uid, at now, bounded alike.
func notePodIncarnationLocked(m map[string]podIncarnation, pod string, uid types.UID, now time.Time) map[string]podIncarnation {
	if m == nil {
		m = make(map[string]podIncarnation)
	}
	if _, ok := m[pod]; !ok && len(m) >= maxModernPods {
		oldest, at := "", now
		for name, e := range m {
			if now.Sub(e.at) > modernPodRetention {
				delete(m, name)
				continue
			}
			if e.at.Before(at) {
				oldest, at = name, e.at
			}
		}
		if len(m) >= maxModernPods {
			delete(m, oldest)
		}
	}
	m[pod] = podIncarnation{uid: uid, at: now}
	return m
}

func notePodTimeLocked(m map[string]time.Time, pod string, now time.Time) map[string]time.Time {
	if m == nil {
		m = make(map[string]time.Time)
	}
	if _, ok := m[pod]; !ok && len(m) >= maxModernPods {
		oldest, at := "", now
		for name, t := range m {
			if now.Sub(t) > modernPodRetention {
				delete(m, name)
				continue
			}
			if t.Before(at) {
				oldest, at = name, t
			}
		}
		if len(m) >= maxModernPods {
			delete(m, oldest)
		}
	}
	m[pod] = now
	return m
}

// remoteMatchWindow and its threshold: when at least remoteMismatchShare of
// at least remoteMatchMinSamples accepted requests of the last five minutes
// came from an address that is not an IP of the token's pod, the pod-IP
// capability signal is unavailable for the group.
const (
	remoteMatchBuckets    = 5
	remoteMatchBucket     = time.Minute
	remoteMatchMinSamples = 10
	remoteMismatchShare   = 0.9
)

// remoteMatchWindow counts accepted requests by whether their client
// address matched the token's pod, in one-minute buckets, and keeps the
// posture the last window with enough of them established.
type remoteMatchWindow struct {
	start   [remoteMatchBuckets]time.Time
	matched [remoteMatchBuckets]int
	missed  [remoteMatchBuckets]int
	// unavailable: the latest window with remoteMatchMinSamples accepted
	// requests or more had remoteMismatchShare of them unmatched. It stands
	// while later windows hold fewer samples (an authentication fault stops
	// accepted requests; the network path has not changed), and only a
	// window with enough samples clears it.
	unavailable bool
}

func (w *remoteMatchWindow) note(now time.Time, matched bool) {
	b := now.Truncate(remoteMatchBucket)
	i := int(b.Unix()/int64(remoteMatchBucket/time.Second)) % remoteMatchBuckets
	if !w.start[i].Equal(b) {
		w.start[i], w.matched[i], w.missed[i] = b, 0, 0
	}
	if matched {
		w.matched[i]++
	} else {
		w.missed[i]++
	}
}

// available reports whether the pod-IP signal is available at now: fewer
// than remoteMismatchShare of the window's requests unmatched, when it
// holds remoteMatchMinSamples or more; otherwise the posture the last
// such window established (available before any did).
func (w *remoteMatchWindow) available(now time.Time) bool {
	from := now.Truncate(remoteMatchBucket).Add(-(remoteMatchBuckets - 1) * remoteMatchBucket)
	matched, missed := 0, 0
	for i := range w.start {
		if w.start[i].IsZero() || w.start[i].Before(from) || w.start[i].After(now) {
			continue
		}
		matched += w.matched[i]
		missed += w.missed[i]
	}
	total := matched + missed
	if total >= remoteMatchMinSamples {
		w.unavailable = float64(missed) >= remoteMismatchShare*float64(total)
	}
	return !w.unavailable
}

// legacyPossibleLocked is whether a pod of the group may still run a sidecar
// without the operator lease: the durable status.fenceGate.sidecarTiming.
// legacyPossible, or the reconciler's in-memory evidence. Callers hold
// tm.fence.mu.
func (tm *TopologyManager) legacyPossibleLocked() bool {
	return tm.cfg.LegacyPossible || tm.fence.legacyInMemory
}

// legacyPossible is legacyPossibleLocked under the gate's lock.
func (tm *TopologyManager) legacyPossible() bool {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	return tm.legacyPossibleLocked()
}

// LegacyEvidence is what the reconciler's pass hands the gate
// (NoteLegacyEvidence): positive evidence of a legacy sidecar now, and
// whether the group has settled (every live pod sent an accepted protocol 3
// report and the window aged out, settleOf).
type LegacyEvidence struct {
	Evidence bool
	Settled  bool
	// The same observation lists the pods, including those that
	// have never reported. This list supplies no fence evidence.
	GroupUID types.UID
	Listed   []ListedPod
}

// NoteLegacyEvidence latches the reconciler's legacy evidence in memory
// until the group settles: the gate needs it even while the record in
// status cannot be written.
func (tm *TopologyManager) NoteLegacyEvidence(ev LegacyEvidence) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	now := h.clock.Now()
	h.noteLookupListingLocked(ev.Listed, now)
	for _, pod := range ev.Listed {
		h.listReleasePodLocked(pod.Site, pod.Name, now)
	}
	switch {
	case ev.Evidence:
		if !h.fence.legacyInMemory {
			h.logger.Warn("fence gate: legacy sidecar evidence; emergency failovers take the labelled legacy path until the group settles", "fg", h.cfg.Name)
		}
		h.fence.legacyInMemory = true
	case ev.Settled:
		h.fence.legacyInMemory = false
	}
}

// modernPodRetention and maxModernPods bound the record of pods that
// reported fence protocol 3 (fenceGate.modern).
const (
	modernPodRetention = 24 * time.Hour
	maxModernPods      = 256
)

// noteModernPodLocked records that pod's own accepted report said fence
// protocol 3 or later at now. Callers hold tm.fence.mu.
func (tm *TopologyManager) noteModernPodLocked(pod string, now time.Time) {
	tm.fence.modern = notePodTimeLocked(tm.fence.modern, pod, now)
}
