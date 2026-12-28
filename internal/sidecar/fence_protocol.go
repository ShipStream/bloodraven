package sidecar

import (
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/auxreason"
)

// FenceProtocol is the version of the fencing protocol between sidecars and
// the operator that this package speaks. Version 2 adds:
//
//   - the demotion intent: the operator's /active-site answer names the site
//     an emergency failover is moving away from (ActiveSiteAnswer.Demotes),
//     and the sidecars relay it to each other, before anything is promoted;
//   - the operator lease: a writable site stays writable only while it hears
//     the operator say it is the active site (directly or through a peer),
//     or while every peer reports that it cannot reach the operator either;
//   - reports from the sidecars: each one tells the operator, on its
//     /active-site request, what it knows of its own MySQL's fence and of its
//     peers' (SidecarReport), so the operator can promote as soon as the old
//     primary is proven fenced;
//   - the watchdog, which fences or kills mysqld within FenceTiming.FenceBudget
//     of the moment the monitor must fence, whatever its main loop is doing.
//
// A version 0 peer or operator (one that sends no version) is treated as
// knowing none of this: its views are never a lease renewal, and its peer
// answers never count as the operator being down.
//
// Version 3 binds fence evidence to a pod (issue #389):
//
//   - every report names the sidecar's pod (SidecarReport.Pod,
//     PeerFenceReport.Pod), so the operator can tell an old primary's pod
//     from its replacement. Peer pods travel in their own parameter
//     (peerPod=<site>:<pod>), not in the peer value, whose three-part shape
//     a version 2 operator requires of every report it records;
//   - a demotion carries a token (Demotion.Token, one per demoted site) that
//     the sidecar echoes with a fence it confirmed after learning that
//     demotion (SidecarReport.DemoteToken), which proves the order without
//     the request-timeout margin a bare report age needs;
//   - a sidecar that received SIGTERM reports it (SidecarReport.Terminating)
//     and, once its pod's mysqld is gone, that it stopped for good; the
//     operator acknowledges that report (ActiveSiteAnswer.AckTerminated);
//   - the demotion is a set (ActiveSiteAnswer.Demotes): every member site
//     fences, renews no lease and gives no attestation, and the other sites
//     relay it (issue #394);
//   - the answer names the pod of the active site the operator last
//     observed writable (ActiveSiteAnswer.ActivePod). Only that pod is
//     renewed and has its safety net cleared; another pod of the site fences
//     (issue #394);
//   - every report carries the fence timing the sidecar runs with
//     (SidecarReport.LeaseTimeoutMs, CheckIntervalMs and PeerCount), so the
//     operator's gate uses the timing a pod actually runs, not the spec's;
//   - a report of a confirmed fence says whether the sidecar ended every
//     emergency promotion session of its server before it
//     (SidecarReport.PromotionSessionsEnded, query key promoEnded): a
//     guarded clear the server evaluated in time installs after its
//     deadline unless its session ended first, so the operator counts the
//     fence of an unresolved promotion attempt's candidate only with it.
//
// Versions 2 and 3 were never released before these additions, so they
// change the version 3 wire without a new version.
const FenceProtocol = 3

const (
	// FenceProtocolLease is the first version with the demotion intent,
	// the operator lease and fence reports (version 2 above). Checks for
	// those features compare against it, not FenceProtocol, so a version 2
	// peer or operator keeps them during a rolling upgrade.
	FenceProtocolLease = 2
	// FenceProtocolPodEvidence is the first version whose reports carry the
	// pod, the demotion token and termination (version 3 above).
	FenceProtocolPodEvidence = 3
)

const (
	// watchdogInterval is how often the watchdog evaluates whether mysqld
	// must be fenced.
	watchdogInterval = time.Second
	// watchdogFenceTimeout bounds the watchdog's super_read_only write.
	// When it does not land in time, the watchdog kills mysqld.
	watchdogFenceTimeout = 3 * time.Second
)

// FenceTiming is the timing contract between a sidecar's fence and the
// operator's emergency failover gate. The sidecar computes its own deadlines
// from it, and the operator computes, from the same values, the moment by
// which an old primary it cannot reach has fenced itself or been killed.
type FenceTiming struct {
	// LeaseTimeout and CheckInterval are the effective (clamped) values the
	// sidecar runs with; see ClampFenceDurations.
	LeaseTimeout  time.Duration
	CheckInterval time.Duration
	// Peers is how many peer sidecars each sidecar checks (sites - 1).
	Peers int
}

// NewFenceTiming clamps the configured durations as the sidecar does.
func NewFenceTiming(leaseTimeout, checkInterval time.Duration, peers int) FenceTiming {
	lease, interval := ClampFenceDurations(leaseTimeout, checkInterval)
	return FenceTiming{LeaseTimeout: lease, CheckInterval: interval, Peers: peers}
}

// reportInto fills the fence timing of a report (SidecarReport.LeaseTimeoutMs,
// CheckIntervalMs and PeerCount), so the operator's gate can use the
// timing this sidecar actually runs with rather than the spec's.
func (t FenceTiming) reportInto(r *SidecarReport) {
	r.LeaseTimeoutMs = t.LeaseTimeout.Milliseconds()
	r.CheckIntervalMs = t.CheckInterval.Milliseconds()
	r.PeerCount = t.Peers
}

// RequestTimeout bounds every request the sidecar sends. A response that
// arrives later is discarded, so a sidecar's observation of an answer is at
// most this long after the operator served it.
func (t FenceTiming) RequestTimeout() time.Duration { return httpRequestTimeout }

// maxRequestPhase bounds the requests of one monitor tick: the operator's
// /active-site (and /healthz in lease-only mode), and per peer /peer/ping and
// the /peer/active-site fallback for a peer that predates protocol 2.
func (t FenceTiming) maxRequestPhase() time.Duration {
	return time.Duration(2+2*t.Peers) * httpRequestTimeout
}

// AttestationTTL is how long a peer's report that it cannot reach the
// operator keeps this site writable past its own lease. It covers two
// monitor ticks, so one missed peer answer during an operator outage does
// not fence the site; a tick that fences is not counted, because a fencing
// site no longer needs the attestation.
func (t FenceTiming) AttestationTTL() time.Duration {
	return 2*t.CheckInterval + t.maxRequestPhase() + evaluateNoFenceMax
}

// FenceBudget is how long after the moment a sidecar must fence (its lease
// expired with no attestation, or it learned that it is being demoted) its
// MySQL is fenced or mysqld is killed: one watchdog tick, the watchdog's
// super_read_only write and the kill.
func (t FenceTiming) FenceBudget() time.Duration {
	return watchdogInterval + watchdogFenceTimeout + time.Second
}

// PromotionSessionEndBound is how long after the last moment an emergency
// promotion's clear can be evaluated (its deadline) a running sidecar that
// must fence and cannot reach the operator has ended that promotion's
// sessions, or fenced what one of them installed: within one monitor tick
// it reads the fence down (the super_read_only clear installed) and ends
// the sessions within a fence budget, and a read_only clear that installed
// before that is read writable within one more tick and fenced within one
// more budget (promotion_sessions.go). Two ticks are AttestationTTL.
func (t FenceTiming) PromotionSessionEndBound() time.Duration {
	return t.AttestationTTL() + 2*t.FenceBudget()
}

// FenceState is what a sidecar knows of its own MySQL's fence.
type FenceState string

const (
	// FenceStateUnknown: no observation yet.
	FenceStateUnknown FenceState = ""
	// FenceStateWritable: the latest probe answered read_only=OFF.
	FenceStateWritable FenceState = "writable"
	// FenceStateReadOnly: read_only=ON, super_read_only not confirmed.
	FenceStateReadOnly FenceState = "readOnly"
	// FenceStateFenced: super_read_only=ON confirmed.
	FenceStateFenced FenceState = "fenced"
	// FenceStateKilled: the sidecar killed mysqld, and it has not answered
	// since. A restarted mysqld boots read-only.
	FenceStateKilled FenceState = "killed"
	// FenceStateAbsent: the sidecar had to fence and found no mysqld
	// process to kill.
	FenceStateAbsent FenceState = "absent"
	// FenceStateFailed: the sidecar had to fence, its super_read_only write
	// did not land and it could not kill mysqld.
	FenceStateFailed FenceState = "failed"
)

// Proves reports whether the state proves that the site's MySQL cannot take
// writes from application sessions: super_read_only is ON, or mysqld is not
// running (a mysqld that starts boots read_only=ON, and the sidecar's safety
// net adds super_read_only).
func (s FenceState) Proves() bool {
	return s == FenceStateFenced || s == FenceStateKilled || s == FenceStateAbsent
}

func validFenceState(s FenceState) bool {
	switch s {
	case FenceStateUnknown, FenceStateWritable, FenceStateReadOnly, FenceStateFenced,
		FenceStateKilled, FenceStateAbsent, FenceStateFailed:
		return true
	}
	return false
}

// FenceReport is a fence state and how long ago it was last confirmed.
type FenceReport struct {
	State FenceState `json:"state"`
	AgeMs int64      `json:"ageMs"`
}

// PeerPing is the /peer/ping body from protocol 2 on. A peer that predates
// it answers the text "pong".
type PeerPing struct {
	Protocol int    `json:"protocol"`
	Site     string `json:"site,omitempty"`
	// Pod is the peer's pod name (protocol 3); empty before.
	Pod string `json:"pod,omitempty"`
	// OperatorReachable is whether this sidecar's latest /active-site
	// request was answered; true before its first. After an unanswered one
	// it stays false until an answer ends the outage
	// (ActiveSiteAnswer.endsOutage).
	OperatorReachable bool `json:"operatorReachable"`
	// View is this sidecar's cached operator view, as /peer/active-site
	// serves it; nil when it has none.
	View *TopologySnapshot `json:"view,omitempty"`
	// Fence is what this sidecar knows of its own MySQL's fence.
	Fence FenceReport `json:"fence"`
	// MySQLDown says that this sidecar's latest probe of its MySQL failed,
	// or that it terminates: its site may be about to go away. Sidecars
	// that predate it leave it out.
	MySQLDown bool `json:"mysqlDown,omitempty"`
}

// Demotion is one member of a published demotion set (protocol 3): a site
// an emergency failover is moving away from, and the token of that site's
// membership.
type Demotion struct {
	Site string `json:"site"`
	// Token identifies this site's membership in the publication: set when
	// the site joins the set, and never reused for another membership. A
	// sidecar of the site echoes it (SidecarReport.DemoteToken) with a fence
	// it confirmed after learning it. Empty only in a view that carries a
	// demotion learned without one.
	Token string `json:"token"`
}

// demotionOf returns the token of site's membership in demotes, and whether
// site is a member. An empty site is never a member.
func demotionOf(demotes []Demotion, site string) (token string, member bool) {
	if site == "" {
		return "", false
	}
	for _, d := range demotes {
		if d.Site == site {
			return d.Token, true
		}
	}
	return "", false
}

// ActiveSiteAnswer is the operator's /active-site response body.
type ActiveSiteAnswer struct {
	Namespace  string `json:"namespace"`
	Group      string `json:"group"`
	ActiveSite string `json:"activeSite"`
	// ActivePod is the pod of ActiveSite the operator last observed writable
	// (its @@hostname); "" when unknown or ambiguous, and then the answer is
	// addressed to the whole site, as before.
	ActivePod string `json:"activePod,omitempty"`
	// Demotes is the published demotion set: every member site must fence
	// now; the other sites relay it.
	Demotes []Demotion `json:"demotes,omitempty"`
	// Protocol is the operator's FenceProtocol; 0 from an operator that
	// predates it.
	Protocol int `json:"protocol,omitempty"`
	// AckTerminated names the pod whose termination report the operator
	// recorded while serving this request (protocol 3). The sidecar of that
	// pod may stop lingering.
	AckTerminated string `json:"ackTerminated,omitempty"`
	// Accepted: the request's report was authenticated (a projected
	// ServiceAccount token of audience AuxAudience, reviewed by the API
	// server), bound to the pod it names, and recorded as fence evidence.
	// An answer without it is still the operator's view, and the fence
	// rules apply to it as to any other, but the operator recorded nothing
	// from the request: the sidecar clears no fence through a safety net on
	// it, and renews its lease from it only when it names this pod.
	Accepted bool `json:"accepted,omitempty"`
	// RejectReason says why the report was not accepted (one of the
	// Reject* values); empty when it was.
	RejectReason string `json:"rejectReason,omitempty"`
	// Initializing: the operator has not classified the group's sites since
	// it started, so an answer without an active site says nothing about
	// them yet. A sidecar that reports an operator outage to its peers goes
	// on reporting it (endsOutage). Never set on an answer that names an
	// active site or carries a demotion; an operator before v1.13.0 never
	// sets it, and a sidecar before it ignores it.
	Initializing bool `json:"initializing,omitempty"`
}

// endsOutage reports whether the answer ends an operator outage this
// sidecar reports to its peers. An initializing operator may be gone again
// before the primary's own sidecar has asked it, and nothing would then
// vouch for a primary whose lease ran out in the outage (#419).
func (a ActiveSiteAnswer) endsOutage() bool {
	return !a.Initializing || a.ActiveSite != "" || len(a.Demotes) > 0
}

// ReportAccepted reports whether the operator recorded the report this
// answer replies to. An operator before fence protocol 3 (a v1.10.0
// release after a rollback) authenticates nothing and accounts for no
// report, so its answers keep the rules they always had.
func (a ActiveSiteAnswer) ReportAccepted() bool {
	return a.Accepted || a.Protocol < FenceProtocolPodEvidence
}

// Authentication of sidecar reports on /active-site. Each sidecar container
// mounts a projected ServiceAccount token of audience AuxAudience and sends
// it as a bearer token on every request to the operator, never to a peer.
// The operator reviews it (TokenReview), binds it to the pod the report
// names, and records only an accepted report as fence evidence.
const (
	// AuxAudience is the audience of the projected token.
	AuxAudience = "bloodraven-aux"
	// AuxTokenVolumeName is the projected volume of the token in a MySQL
	// pod; the operator's legacy evidence looks for it on the sidecar
	// container.
	AuxTokenVolumeName = "bloodraven-aux-token"
	// AuxTokenMountPath is where the sidecar container mounts it.
	AuxTokenMountPath = "/var/run/secrets/bloodraven/aux"
	// AuxTokenFileEnv names the token file; DefaultAuxTokenFile when unset.
	AuxTokenFileEnv     = "BLOODRAVEN_AUX_TOKEN_FILE"
	DefaultAuxTokenFile = AuxTokenMountPath + "/token"
	// AuxTokenExpirationSeconds is the token's requested lifetime: the
	// kubelet refreshes it at 80%.
	AuxTokenExpirationSeconds = 3600
	// MaxAuxTokenBytes bounds a token the sidecar sends and the operator
	// reads.
	MaxAuxTokenBytes = 16 << 10
)

// Why the operator did not accept a report (ActiveSiteAnswer.RejectReason):
// a bounded set, the values of internal/auxreason's catalog. Metric labels
// are spelled with auxreason.Label, never with these.
const (
	// RejectNoReport: the request carried no report (a sidecar before
	// protocol 2, or a request by hand).
	RejectNoReport = string(auxreason.NoReport)
	// RejectNoToken: no bearer token.
	RejectNoToken = string(auxreason.NoToken)
	// RejectMalformed: the token is not a JWT of the aux audience that has
	// not expired, or the Authorization header is malformed.
	RejectMalformed = string(auxreason.Malformed)
	// RejectInvalid: the API server did not authenticate the token, or its
	// identity is not a pod's ServiceAccount.
	RejectInvalid = string(auxreason.Invalid)
	// RejectWrongAudience: the API server authenticated the token for
	// another audience.
	RejectWrongAudience = string(auxreason.WrongAudience)
	// RejectPodMismatch: the token belongs to another pod than the report
	// names, or to a pod that is not the group's (UID, labels, owner,
	// ServiceAccount, projection).
	RejectPodMismatch = string(auxreason.PodMismatch)
	// RejectSiteMismatch: the token's pod belongs to another site than the
	// report names.
	RejectSiteMismatch = string(auxreason.SiteMismatch)
	// RejectUnverifiable: the review failed (API error, timeout, the 1s
	// bound): nothing is known about the token, and nothing is cached.
	RejectUnverifiable = string(auxreason.Unverifiable)
	// RejectRateLimited: the review was not attempted, its rate lane was
	// exhausted.
	RejectRateLimited = string(auxreason.RateLimited)
)

// RejectReasons lists every RejectReason value.
var RejectReasons = []string{
	RejectNoReport, RejectNoToken, RejectMalformed, RejectInvalid, RejectWrongAudience,
	RejectPodMismatch, RejectSiteMismatch, RejectUnverifiable, RejectRateLimited,
}

// DemotionOf returns the token of site's membership in the answer's
// demotion set, and whether site is a member.
func (a ActiveSiteAnswer) DemotionOf(site string) (token string, member bool) {
	return demotionOf(a.Demotes, site)
}

// PodMatches reports whether an answer naming activePod authorizes myPod:
// an answer that names no pod is addressed to every pod of its site.
func PodMatches(activePod, myPod string) bool { return activePod == "" || activePod == myPod }

// PeerFenceReport is one peer's fence state as a sidecar relays it.
type PeerFenceReport struct {
	Site string
	// Pod is the peer's pod name when the peer speaks protocol 3.
	Pod   string
	Fence FenceReport
}

// SidecarReport is what a sidecar tells the operator with each /active-site
// request.
type SidecarReport struct {
	Site     string
	Protocol int
	// ReachableForMs is how long every /active-site request of the sidecar
	// has been answered: since it started, or since its first answered
	// request after its latest unanswered one; 0 when the previous request
	// was not answered, or was answered by an operator that is still
	// initializing after one that was not (ActiveSiteAnswer.endsOutage). The sidecar reports the operator down to its peers only
	// outside such a run, so the operator knows the latest time it may have.
	ReachableForMs int64
	Fence          FenceReport
	Peers          []PeerFenceReport
	// Pod is the sidecar's pod name (protocol 3; MY_POD_NAME).
	Pod string
	// DemoteToken is the Demotion.Token of this site's membership in a
	// demotion set that the sidecar learned before it last confirmed Fence;
	// set only when Fence.State.Proves() (protocol 3).
	DemoteToken string
	// Terminating is true once the sidecar received SIGTERM (protocol 3).
	// With Fence.State absent or killed it reports that the pod's mysqld
	// stopped and the pod will not start it again.
	Terminating bool
	// LeaseTimeoutMs, CheckIntervalMs and PeerCount are the fence timing the
	// sidecar runs with (FenceTiming: the effective, clamped lease and peer
	// check interval, and how many peers it pings); 0 when not reported.
	// The parser caps them (maxReportedLease, maxReportedCheckInterval,
	// maxReportedPeers), so one report cannot hold the operator's gate
	// beyond what any valid configuration needs.
	LeaseTimeoutMs  int64
	CheckIntervalMs int64
	PeerCount       int
	// SafetyNetPending is true while the monitor's deferred safety net is
	// armed (protocol 3; query key "safetyNet"): the answer to this request
	// may let it clear the fence, as an answer to a startup request may
	// (FenceStateUnknown), at most DeferredSafetyNetClearBound after the
	// operator served it. The operator waits such a clear out before a
	// grant that rests on its own fence of the site. Absent means false:
	// an older parser ignores the key.
	SafetyNetPending bool
	// PromotionSessionsEnded is set with DemoteToken when the echoed proof
	// was confirmed by an operation that began after the sidecar ended
	// every operator promotion session of its server (program_name
	// bloodraven-operator-promotion) under the same demotion, or when
	// mysqld is gone (killed or absent): no guarded clear of an earlier
	// emergency promotion can land after it (promotion_sessions.go). Query
	// key "promoEnded"; absent means false, and an older parser ignores
	// it. The operator's gate needs it for a member that is the candidate
	// of an unresolved emergency promotion attempt.
	PromotionSessionsEnded bool
}

// Caps on the fence timing a report carries: the CRD's bounds on
// spec.sidecar.leaseTimeout and spec.sidecar.peerCheckInterval, and its
// limit of 16 sites (so at most 15 peers).
const (
	maxReportedLease         = 10 * time.Minute
	maxReportedCheckInterval = time.Minute
	maxReportedPeers         = 15
)

// Query parameters of the /active-site request.
const (
	queryNamespace  = "namespace"
	queryGroup      = "group"
	querySite       = "site"
	queryProtocol   = "protocol"
	queryReachable  = "reachableForMs"
	queryFence      = "fence"
	queryFenceAgeMs = "fenceAgeMs"
	queryPeer       = "peer"
	queryPod        = "pod"
	queryPeerPod    = "peerPod"
	queryToken      = "demoteToken"
	queryTerminate  = "terminating"
	queryLeaseMs    = "leaseMs"
	queryCheckMs    = "checkMs"
	queryPeers      = "peers"
	querySafetyNet  = "safetyNet"
	queryPromoEnded = "promoEnded"
)

// ActiveSiteQuery encodes the /active-site request parameters.
func ActiveSiteQuery(namespace, group string, r *SidecarReport) url.Values {
	q := url.Values{}
	q.Set(queryNamespace, namespace)
	q.Set(queryGroup, group)
	if r == nil || r.Site == "" {
		return q
	}
	q.Set(querySite, r.Site)
	q.Set(queryProtocol, strconv.Itoa(r.Protocol))
	q.Set(queryReachable, strconv.FormatInt(r.ReachableForMs, 10))
	q.Set(queryFence, string(r.Fence.State))
	q.Set(queryFenceAgeMs, strconv.FormatInt(r.Fence.AgeMs, 10))
	// The peer value keeps the three parts a version 2 operator parses (it
	// rejects the whole report otherwise); each peer's pod is a separate
	// peerPod value, in the same order, which it ignores.
	for _, p := range r.Peers {
		q.Add(queryPeer, fmt.Sprintf("%s:%s:%d", p.Site, p.Fence.State, p.Fence.AgeMs))
		if p.Pod != "" {
			q.Add(queryPeerPod, p.Site+":"+p.Pod)
		}
	}
	if r.Pod != "" {
		q.Set(queryPod, r.Pod)
	}
	if r.DemoteToken != "" {
		q.Set(queryToken, r.DemoteToken)
	}
	if r.Terminating {
		q.Set(queryTerminate, "1")
	}
	if r.LeaseTimeoutMs > 0 {
		q.Set(queryLeaseMs, strconv.FormatInt(r.LeaseTimeoutMs, 10))
	}
	if r.CheckIntervalMs > 0 {
		q.Set(queryCheckMs, strconv.FormatInt(r.CheckIntervalMs, 10))
	}
	if r.PeerCount > 0 {
		q.Set(queryPeers, strconv.Itoa(r.PeerCount))
	}
	if r.SafetyNetPending {
		q.Set(querySafetyNet, "1")
	}
	if r.PromotionSessionsEnded {
		q.Set(queryPromoEnded, "1")
	}
	return q
}

// ParseSidecarReport reads a SidecarReport from /active-site request
// parameters. It returns false when the request carries no site (a sidecar
// that predates protocol 2) or a malformed report; the request is still
// answered, only not recorded.
func ParseSidecarReport(q url.Values) (SidecarReport, bool) {
	site := q.Get(querySite)
	if site == "" {
		return SidecarReport{}, false
	}
	r := SidecarReport{Site: site}
	var err error
	if r.Protocol, err = strconv.Atoi(q.Get(queryProtocol)); err != nil || r.Protocol < 0 {
		return SidecarReport{}, false
	}
	const maxReportMs = math.MaxInt64 / int64(time.Millisecond)
	if r.ReachableForMs, err = strconv.ParseInt(q.Get(queryReachable), 10, 64); err != nil || r.ReachableForMs < 0 {
		return SidecarReport{}, false
	}
	if r.ReachableForMs > maxReportMs {
		r.ReachableForMs = maxReportMs
	}
	r.Fence.State = FenceState(q.Get(queryFence))
	if !validFenceState(r.Fence.State) {
		return SidecarReport{}, false
	}
	if r.Fence.AgeMs, err = strconv.ParseInt(q.Get(queryFenceAgeMs), 10, 64); err != nil || r.Fence.AgeMs < 0 {
		return SidecarReport{}, false
	}
	if r.Fence.AgeMs > maxReportMs {
		r.Fence.AgeMs = maxReportMs
	}
	for _, raw := range q[queryPeer] {
		parts := strings.Split(raw, ":")
		if (len(parts) != 3 && len(parts) != 4) || parts[0] == "" {
			return SidecarReport{}, false
		}
		p := PeerFenceReport{Site: parts[0], Fence: FenceReport{State: FenceState(parts[1])}}
		if len(parts) == 4 {
			// The first protocol 3 encoding; accepted for robustness.
			p.Pod = parts[3]
		}
		if !validFenceState(p.Fence.State) {
			return SidecarReport{}, false
		}
		if p.Fence.AgeMs, err = strconv.ParseInt(parts[2], 10, 64); err != nil || p.Fence.AgeMs < 0 {
			return SidecarReport{}, false
		}
		if p.Fence.AgeMs > maxReportMs {
			p.Fence.AgeMs = maxReportMs
		}
		r.Peers = append(r.Peers, p)
	}
	// Each peerPod names the pod of the first peer of its site that has
	// none yet (peerPod values follow the peer values' order).
	for _, raw := range q[queryPeerPod] {
		site, pod, ok := strings.Cut(raw, ":")
		if !ok || site == "" || pod == "" {
			return SidecarReport{}, false
		}
		for i := range r.Peers {
			if r.Peers[i].Site == site && r.Peers[i].Pod == "" {
				r.Peers[i].Pod = pod
				break
			}
		}
	}
	r.Pod = q.Get(queryPod)
	r.DemoteToken = q.Get(queryToken)
	var ok bool
	if r.Terminating, ok = parseFlag(q.Get(queryTerminate)); !ok {
		return SidecarReport{}, false
	}
	if r.SafetyNetPending, ok = parseFlag(q.Get(querySafetyNet)); !ok {
		return SidecarReport{}, false
	}
	if r.PromotionSessionsEnded, ok = parseFlag(q.Get(queryPromoEnded)); !ok {
		return SidecarReport{}, false
	}
	if r.LeaseTimeoutMs, ok = parseCappedCount(q.Get(queryLeaseMs), maxReportedLease.Milliseconds()); !ok {
		return SidecarReport{}, false
	}
	if r.CheckIntervalMs, ok = parseCappedCount(q.Get(queryCheckMs), maxReportedCheckInterval.Milliseconds()); !ok {
		return SidecarReport{}, false
	}
	peers, ok := parseCappedCount(q.Get(queryPeers), maxReportedPeers)
	if !ok {
		return SidecarReport{}, false
	}
	r.PeerCount = int(peers)
	return r, true
}

// parseCappedCount reads an optional non-negative decimal query value:
// absent is 0 (not reported), a value above limit is limit, and anything
// that is not a non-negative int64 is malformed.
func parseCappedCount(v string, limit int64) (int64, bool) {
	if v == "" {
		return 0, true
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return min(n, limit), true
}

// parseFlag reads a boolean query value: absent, or "1".
func parseFlag(v string) (set, ok bool) {
	switch v {
	case "":
		return false, true
	case "1":
		return true, true
	}
	return false, false
}
