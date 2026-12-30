package controller

import (
	"context"
	"errors"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
)

// The informer supplies identity and can veto a lookup. Only a direct
// API NotFound supplies absence. A changed UID is never the same proof.
type podLookupState struct {
	uid                 types.UID
	listed, conflict    bool
	seen, checked, gone time.Time
	token               string
}

func (tm *TopologyManager) noteLookupListingLocked(listed []ListedPod, now time.Time) {
	if listed == nil {
		return
	}
	g := &tm.fence
	if g.podLookups == nil {
		g.podLookups = make(map[podKey]podLookupState)
	}
	from := now.Add(-tm.fenceGateWindowLocked())
	for k, v := range g.podLookups {
		_, needed := g.releaseProofs[k.site].pods[k.pod]
		if !needed && g.pods[k.site][k.pod] == nil && v.seen.Before(from) {
			delete(g.podLookups, k)
			continue
		}
		if !now.Before(v.seen) && v.listed {
			v.listed = false
			g.podLookups[k] = v
		}
	}
	for _, pod := range listed {
		if pod.Site == "" || pod.Name == "" {
			continue
		}
		k := podKey{pod.Site, pod.Name}
		v, known := g.podLookups[k]
		if !known && (pod.UID == "" || len(g.podLookups) >= maxModernPods) {
			continue
		}
		if v.uid != "" && pod.UID != "" && v.uid != pod.UID {
			v.conflict = true
		}
		if v.uid == "" {
			v.uid = pod.UID
		}
		v.listed = true
		v.seen = laterClearTime(v.seen, now)
		v.gone, v.token = time.Time{}, ""
		g.podLookups[k] = v
		if p := g.pods[k.site][k.pod]; p != nil {
			p.goneAt = time.Time{}
		}
	}
}

// The production lookup returns the API error so that any identity in
// StatusDetails can be checked. A successful boolean is the equivalent
// authoritative result supplied by an in-process lookup.
func podNotFound(name string, uid types.UID, gone bool, err error) bool {
	if uid == "" {
		return false
	}
	if err == nil {
		return gone
	}
	var status apierrors.APIStatus
	if !apierrors.IsNotFound(err) || !errors.As(err, &status) {
		return false
	}
	d := status.Status().Details
	// A normal API GET returns the name only. No object with that
	// name in the group's namespace means the listed UID is absent.
	return d != nil && d.Name == name && d.Group == "" && d.Kind == "pods" && (d.UID == "" || d.UID == uid)
}

const maxGoneLookupsPerPoll = 8

type goneQuery struct {
	key     podKey
	state   podLookupState
	contact *podContact
	heard   time.Time
	witness bool
	token   string
}

// Collect both the witness census of every publication and the exact
// legacy peers whose deadlines are due. Scan the oldest checked first so
// an unavailable API or one site with many replacements cannot starve
// the other sites. Callers hold mu for reading and fence.mu.
func (tm *TopologyManager) goneQueriesLocked(now time.Time) []goneQuery {
	g := &tm.fence
	poll := tm.cfg.PollIntervalDuration()
	if g.gonePoll.IsZero() || now.Sub(g.gonePoll) >= poll {
		g.gonePoll, g.goneRequests = now, 0
	}
	if g.goneRequests >= maxGoneLookupsPerPoll {
		return nil
	}
	timing := tm.maxTimingLocked()
	stale := timing.CheckInterval + timing.RequestTimeout()
	queries := make(map[podKey]goneQuery)
	add := func(k podKey, witness bool, token string) {
		l := g.podLookups[k]
		if l.uid == "" || l.listed || l.conflict || now.Sub(l.checked) < poll || tm.stoppedLocked(k.site, k.pod) {
			return
		}
		p := g.pods[k.site][k.pod]
		if witness && (p == nil || p.goneAt.After(p.heard) || !p.terminatedSeen.IsZero() && p.proofStands(p.terminatedSeen) || p.own != nil && now.Sub(p.own.heard) <= stale) {
			return
		}
		q := queries[k]
		q.key, q.state, q.contact = k, l, p
		if p != nil {
			q.heard = p.heard
		}
		q.witness = q.witness || witness
		if token != "" {
			q.token = token
		}
		queries[k] = q
	}
	witnesses := func(site string, added time.Time) {
		from := added.Add(-windowFor(timing))
		for _, w := range tm.witnessSitesLocked(site) {
			for name, p := range g.pods[w] {
				if !p.heard.Before(from) {
					add(podKey{w, name}, true, "")
				}
			}
		}
	}
	for _, m := range g.intent.members {
		witnesses(m.site, m.added)
	}
	for site, h := range g.holds {
		if !h.evidence {
			continue
		}
		if !tm.legacyPossibleLocked() {
			witnesses(site, h.added)
		}
	}
	if tm.legacyPossibleLocked() && tm.effectiveActiveSiteLocked() == "" && !tm.legacyAttemptOpenLocked() {
		for _, e := range tm.possibleWritersLocked(now) {
			h := g.holds[e.site]
			if h == nil || !h.evidence || e.pod == "" || e.pod == "*" {
				continue
			}
			k := podKey{e.site, e.pod}
			if now.Before(tm.legacyPodDeadlineLocked(k, h, e.after)) {
				continue
			}
			add(k, false, h.token)
		}
	}
	out := make([]goneQuery, 0, len(queries))
	for _, q := range queries {
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if !a.state.checked.Equal(b.state.checked) {
			return a.state.checked.Before(b.state.checked)
		}
		if a.key.site != b.key.site {
			return a.key.site < b.key.site
		}
		return a.key.pod < b.key.pod
	})
	return out[:min(len(out), maxGoneLookupsPerPoll-g.goneRequests)]
}

// One timeout for the entire batch. Revalidate the UID, contact and
// publication after I/O. A witness vouches only after its last possible
// attestations have expired (fencedByLocked).
func (tm *TopologyManager) lookupGoneWitnessPods(ctx context.Context) {
	if tm.podGone == nil {
		return
	}
	tm.mu.RLock()
	tm.fence.mu.Lock()
	now := tm.clock.Now()
	queries := tm.goneQueriesLocked(now)
	tm.fence.mu.Unlock()
	tm.mu.RUnlock()
	if len(queries) == 0 {
		return
	}
	c, cancel := context.WithTimeout(ctx, podGoneLookupTimeout)
	defer cancel()
	for _, q := range queries {
		if c.Err() != nil || tm.stopped.Load() {
			return
		}
		k := q.key
		tm.fence.mu.Lock()
		v := tm.fence.podLookups[k]
		if v != q.state || tm.fence.goneRequests >= maxGoneLookupsPerPoll {
			tm.fence.mu.Unlock()
			continue
		}
		tm.fence.goneRequests++
		v.checked = now
		v.gone, v.token = time.Time{}, ""
		tm.fence.podLookups[k] = v
		tm.fence.mu.Unlock()
		uid, gone, err := tm.podGone(c, k.pod)
		if c.Err() != nil {
			continue
		}
		absent := podNotFound(k.pod, v.uid, gone, err)
		tm.fence.mu.Lock()
		if uid != "" && uid != v.uid && tm.fence.podLookups[k] == v {
			// A replacement can appear and disappear between informer
			// snapshots. A later NotFound cannot distinguish the two.
			v.conflict = true
			tm.fence.podLookups[k] = v
		}
		p := tm.fence.pods[k.site][k.pod]
		if !absent || v.conflict || tm.stopped.Load() || tm.fence.podLookups[k] != v || p != q.contact || p != nil && !p.heard.Equal(q.heard) {
			tm.fence.mu.Unlock()
			continue
		}
		at := tm.clock.Now()
		if q.witness && p != nil {
			p.goneAt = at
		}
		if h := tm.fence.holds[k.site]; h != nil && h.token == q.token && h.evidence {
			v.gone, v.token = at, h.token
			tm.fence.podLookups[k] = v
		}
		tm.fence.mu.Unlock()
		if q.witness {
			tm.logger.Info("fence gate: a silent witness pod no longer exists; it no longer keeps its site from vouching", "site", k.site, "pod", k.pod)
		}
	}
}
