package sidecar

import (
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// FenceProtocol is the version of the fencing protocol between sidecars and
// the operator that this package speaks. Version 2 adds:
//
//   - the demotion intent: the operator's /active-site answer names the site
//     an emergency failover is moving away from (ActiveSiteAnswer.Demote),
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
//   - a demotion carries a token (ActiveSiteAnswer.DemoteToken) that the
//     sidecar echoes with a fence it confirmed after learning that demotion
//     (SidecarReport.DemoteToken), which proves the order without the
//     request-timeout margin a bare report age needs;
//   - a sidecar that received SIGTERM reports it (SidecarReport.Terminating)
//     and, once its pod's mysqld is gone, that it stopped for good; the
//     operator acknowledges that report (ActiveSiteAnswer.AckTerminated).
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
	// request was answered; true before its first.
	OperatorReachable bool `json:"operatorReachable"`
	// View is this sidecar's cached operator view, as /peer/active-site
	// serves it; nil when it has none.
	View *TopologySnapshot `json:"view,omitempty"`
	// Fence is what this sidecar knows of its own MySQL's fence.
	Fence FenceReport `json:"fence"`
}

// ActiveSiteAnswer is the operator's /active-site response body.
type ActiveSiteAnswer struct {
	Namespace  string `json:"namespace"`
	Group      string `json:"group"`
	ActiveSite string `json:"activeSite"`
	// Demote names the site an emergency failover is moving away from. That
	// site must fence now; the other sites relay it.
	Demote string `json:"demote,omitempty"`
	// Protocol is the operator's FenceProtocol; 0 from an operator that
	// predates it.
	Protocol int `json:"protocol,omitempty"`
	// DemoteToken identifies this publication of the demotion (protocol 3):
	// set exactly when Demote is, and never reused for another publication.
	// A sidecar echoes it with a fence it confirmed after learning it.
	DemoteToken string `json:"demoteToken,omitempty"`
	// AckTerminated names the pod whose termination report the operator
	// recorded while serving this request (protocol 3). The sidecar of that
	// pod may stop lingering.
	AckTerminated string `json:"ackTerminated,omitempty"`
}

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
	// was not answered. The sidecar reports the operator down to its peers only
	// outside such a run, so the operator knows the latest time it may have.
	ReachableForMs int64
	Fence          FenceReport
	Peers          []PeerFenceReport
	// Pod is the sidecar's pod name (protocol 3; MY_POD_NAME).
	Pod string
	// DemoteToken is the ActiveSiteAnswer.DemoteToken of a demotion of this
	// site that the sidecar learned before it last confirmed Fence; set only
	// when Fence.State.Proves() (protocol 3).
	DemoteToken string
	// ReachableSinceStart is true while no /active-site request of this
	// sidecar process has failed (protocol 3): its run of answered requests
	// (ReachableForMs) began when the process started, so this process has
	// never reported the operator unreachable to a peer, and has never
	// attested an operator outage.
	ReachableSinceStart bool
	// Terminating is true once the sidecar received SIGTERM (protocol 3).
	// With Fence.State absent or killed it reports that the pod's mysqld
	// stopped and the pod will not start it again.
	Terminating bool
}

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
	querySinceStart = "reachableSinceStart"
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
	if r.ReachableSinceStart {
		q.Set(querySinceStart, "1")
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
	if r.ReachableSinceStart, ok = parseFlag(q.Get(querySinceStart)); !ok {
		return SidecarReport{}, false
	}
	return r, true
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
