package sidecar

import (
	"slices"
	"sync"
	"time"
)

// TopologyCache is the sidecar's cached view of the
// operator-authoritative active site for this failover group.
//
// The FencingMonitor writes the cache from two sources:
//  1. Direct polls of the operator's /active-site endpoint.
//  2. Peer-relayed reads (/peer/ping from protocol 2 on, /peer/active-site
//     before it), used when this sidecar is partitioned from the operator
//     but can still reach a peer that is not.
//
// The Server reads the cache to serve /peer/active-site and /peer/ping. The
// zero value is "no cached view yet" — ActiveSite == "" and ObservedAt is
// zero. That state is deliberately indistinguishable from a sidecar that has
// never been told anything, so callers treat it as "unknown, make no fencing
// decision".
type TopologyCache struct {
	mu   sync.RWMutex
	view TopologySnapshot
}

// TopologySnapshot is the on-the-wire shape of /peer/active-site
// responses and the return type of Snapshot(). ObservedAt is the
// sender's clock reading at the moment the value was last updated
// from an authoritative source.
type TopologySnapshot struct {
	ActiveSite string `json:"activeSite"`
	// ActivePod is the operator's ActiveSiteAnswer.ActivePod: the pod of
	// ActiveSite it last observed writable; "" when the view names none.
	ActivePod  string    `json:"activePod,omitempty"`
	ObservedAt time.Time `json:"observedAt"`
	// Demotes is the demotion set of the operator's view
	// (ActiveSiteAnswer.Demotes).
	Demotes []Demotion `json:"demotes,omitempty"`
	// Protocol is the FenceProtocol of the operator answer the view came
	// from; 0 when it predates protocol 2, or was relayed by a peer that
	// does. Only a protocol 2 view says anything by not demoting a site.
	Protocol int `json:"protocol,omitempty"`
	// Unaccounted: the view came from an operator answer to a report the
	// operator did not accept (ActiveSiteAnswer.ReportAccepted false). The
	// operator counts an answer that names no pod (ActivePod "") as a
	// renewal of every pod of the site a relay may reach only when it
	// accepted the request, so such a view renews no lease through a relay
	// unless it names the receiving pod. Peers keep the flag when they
	// adopt and relay the view.
	Unaccounted bool `json:"unaccounted,omitempty"`
	// AgeMs is set on the wire only: how long before the response the view
	// was observed, on the sender's clock. Receivers prefer it to
	// ObservedAt, which another node's clock skews.
	AgeMs *int64 `json:"ageMs,omitempty"`
}

// DemotionOf returns the token of site's membership in the view's demotion
// set, and whether site is a member.
func (s TopologySnapshot) DemotionOf(site string) (token string, member bool) {
	return demotionOf(s.Demotes, site)
}

// Set unconditionally overwrites the cached view with one that carries no
// demotion and no protocol. Use for values read directly from the operator —
// the operator is always authoritative, so we never compare timestamps.
func (c *TopologyCache) Set(activeSite string, observedAt time.Time) {
	c.SetView(TopologySnapshot{ActiveSite: activeSite, ObservedAt: observedAt})
}

// SetView unconditionally overwrites the cached view.
func (c *TopologyCache) SetView(v TopologySnapshot) {
	v.AgeMs = nil
	v.Demotes = slices.Clone(v.Demotes)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.view = v
}

// Adopt updates the cache only if observedAt is strictly newer
// than the current value. Used when merging a peer's view: this
// prevents a stale peer from dragging our cache backwards and
// avoids flapping when peers disagree briefly.
func (c *TopologyCache) Adopt(activeSite string, observedAt time.Time) bool {
	return c.AdoptView(TopologySnapshot{ActiveSite: activeSite, ObservedAt: observedAt})
}

// AdoptView is Adopt for a whole view.
func (c *TopologyCache) AdoptView(v TopologySnapshot) bool {
	v.AgeMs = nil
	v.Demotes = slices.Clone(v.Demotes)
	c.mu.Lock()
	defer c.mu.Unlock()
	if !v.ObservedAt.After(c.view.ObservedAt) {
		return false
	}
	c.view = v
	return true
}

// Snapshot returns the current cached view. ActiveSite == ""
// means "no cached view yet".
func (c *TopologyCache) Snapshot() TopologySnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.view
}
