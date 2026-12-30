package controller

import (
	"context"
	"errors"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

// The informer supplies identity and can veto a lookup. Only a direct
// API NotFound supplies absence. A changed UID is never the same proof.
type podLookupState struct {
	uid                 types.UID // from the group listing, required for a legacy grant
	getUID              types.UID // a live GET can reveal a conflict, never authorize a grant
	listings            uint64    // detect a re-list during a GET even at the same timestamp
	listed, conflict    bool
	seen, checked, gone time.Time
	token               string
}

func (v podLookupState) disagrees(uid types.UID) bool {
	return uid != "" && (v.uid != "" && uid != v.uid || v.getUID != "" && uid != v.getUID)
}

// Restore only identity. A post-restart NotFound must still be obtained
// under the new publication, and a conflicting listing always vetoes it.
func (tm *TopologyManager) restoreGrantLookupLocked(site string, g unrecordedGrant) {
	if !g.clearsAcknowledged() {
		return
	}
	if tm.fence.podLookups == nil {
		tm.fence.podLookups = make(map[podKey]podLookupState)
	}
	k := podKey{site, g.pod}
	v := tm.fence.podLookups[k]
	if v.disagrees(g.sender.uid) {
		v.conflict = true
	} else if v.uid == "" {
		v.uid = g.sender.uid
	}
	v.gone, v.token = time.Time{}, ""
	tm.fence.podLookups[k] = v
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
		if !needed && !g.unrecorded[k.site].includes(k.pod) && g.pods[k.site][k.pod] == nil && v.seen.Before(from) {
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
		if !known && len(g.podLookups) >= maxModernPods {
			continue
		}
		if v.disagrees(pod.UID) {
			v.conflict = true
		}
		if v.uid == "" {
			v.uid = pod.UID
		}
		v.listed = true
		v.listings++
		v.seen = laterClearTime(v.seen, now)
		v.gone, v.token = time.Time{}, ""
		g.podLookups[k] = v
		if p := g.pods[k.site][k.pod]; p != nil {
			p.goneAt = time.Time{}
		}
	}
	// The timing reconciler can know the UID before the first sidecar
	// listing resolves @@hostname. Require the same UID on both sides
	// of the read. A later name alone cannot identify an old server.
	for site, p := range g.releaseProofs {
		if p.anonymousUID == "" || !now.After(p.anonymousWritable) {
			continue
		}
		k := podKey{site, p.anonymousHost}
		v := g.podLookups[k]
		if len(listed) > maxModernPods || !v.listed || v.conflict || v.uid != p.anonymousUID || tm.stoppedLocked(site, k.pod) || !tm.uniquePodNameLocked(k) {
			p.anonymousUID = ""
			tm.putReleaseProofLocked(site, p)
			continue
		}
		for _, lp := range listed {
			if lp.Site == site && lp.Name == k.pod && lp.UID == p.anonymousUID {
				at := p.anonymousWritable
				p.clearAnonymous()
				tm.putReleaseProofLocked(site, p)
				tm.noteReleaseProbeLocked(site, k.pod, at, true)
				break
			}
		}
	}
}

// A namespaced GET answers whether any pod of that name exists.
// Only the witness census may use that answer without a prior UID.
// The in-process lookup supplies an equivalent authoritative boolean.
func podNotFound(name string, uid types.UID, gone bool, err error) bool {
	if err == nil {
		return gone
	}
	var status apierrors.APIStatus
	if !apierrors.IsNotFound(err) || !errors.As(err, &status) {
		return false
	}
	d := status.Status().Details
	// A normal API GET returns the name only. A UID in the response
	// must agree with the one we already know.
	return d != nil && d.Name == name && d.Group == "" && d.Kind == "pods" && (d.UID == "" || d.UID == uid)
}

// Census keys are full pod names. sqlPodLocked rejects an unmatched
// 63-character SQL prefix before it can create a contact.
func (tm *TopologyManager) witnessNameClearLocked(k podKey) bool {
	if v := tm.fence.podLookups[k]; v.listed || v.conflict {
		return false
	}
	if len(validation.IsDNS1123Subdomain(k.pod)) != 0 {
		return false
	}
	return tm.uniquePodNameLocked(k)
}

func (tm *TopologyManager) uniquePodNameLocked(k podKey) bool {
	for other := range tm.fence.podLookups {
		if other != k && (other.pod == k.pod || podHostname(other.pod) == k.pod) {
			return false
		}
	}
	for site, pods := range tm.fence.pods {
		for name := range pods {
			if (site != k.site || name != k.pod) && (name == k.pod || podHostname(name) == k.pod) {
				return false
			}
		}
	}
	return true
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
	// A slow GET can itself outlast the poll interval. The emergency
	// path in the same poll still spends the driver's original budget.
	// Standalone calls before the first poll use the interval.
	if g.gonePoll.IsZero() || g.gonePollSeq != tm.pollSeq || tm.pollSeq == 0 && now.Sub(g.gonePoll) >= poll {
		g.gonePoll, g.goneRequests = now, 0
		g.gonePollSeq, g.goneDeadline = tm.pollSeq, time.Time{}
	}
	if g.goneRequests >= maxGoneLookupsPerPoll {
		return nil
	}
	timing := tm.maxTimingLocked()
	stale := timing.CheckInterval + timing.RequestTimeout()
	queries := make(map[podKey]goneQuery)
	add := func(k podKey, witness bool, token string) {
		l, known := g.podLookups[k]
		if l.listed || l.conflict || now.Sub(l.checked) < poll || tm.stoppedLocked(k.site, k.pod) {
			return
		}
		if !witness && l.uid == "" {
			// Even a successful witness lookup cannot start a legacy grant.
			return
		}
		if !known && len(g.podLookups) >= maxModernPods {
			return
		}
		p := g.pods[k.site][k.pod]
		if witness {
			if p == nil || p.goneAt.After(p.heard) || !p.terminatedSeen.IsZero() && p.proofStands(p.terminatedSeen) {
				return
			}
			if p.own != nil && now.Sub(p.own.heard) <= stale || !tm.witnessNameClearLocked(k) {
				return
			}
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
	if tm.legacyPossibleLocked() && !tm.legacyAttemptOpenLocked() {
		active := tm.effectiveActiveSiteLocked()
		for _, e := range tm.possibleWritersLocked(now) {
			// With a serving writer only maintenance on a follower
			// needs a fresh lookup for its outstanding grant.
			if active != "" && (e.kind != grantWait || active == e.site || !g.unrecorded[e.site].clearsAcknowledged()) {
				continue
			}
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
	if len(queries) > 0 && tm.fence.goneDeadline.IsZero() {
		// Wall time bounds API I/O only. The gate's own clock still
		// timestamps contact, absence and attestation expiry.
		tm.fence.goneDeadline = time.Now().Add(podGoneLookupTimeout)
	}
	deadline := tm.fence.goneDeadline
	tm.fence.mu.Unlock()
	tm.mu.RUnlock()
	if len(queries) == 0 {
		return
	}
	c, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for _, q := range queries {
		if c.Err() != nil || tm.stopped.Load() {
			return
		}
		k := q.key
		tm.fence.mu.Lock()
		v, known := tm.fence.podLookups[k]
		if v != q.state || tm.fence.goneRequests >= maxGoneLookupsPerPoll || !known && len(tm.fence.podLookups) >= maxModernPods {
			tm.fence.mu.Unlock()
			continue
		}
		if tm.fence.podLookups == nil {
			tm.fence.podLookups = make(map[podKey]podLookupState)
		}
		tm.fence.goneRequests++
		v.checked = now
		v.gone, v.token = time.Time{}, ""
		tm.fence.podLookups[k] = v
		tm.fence.mu.Unlock()
		uid, gone, err := tm.podGone(c, k.pod)
		absent := c.Err() == nil && uid == "" && podNotFound(k.pod, v.uid, gone, err)
		tm.fence.mu.Lock()
		p := tm.fence.pods[k.site][k.pod]
		if current, ok := tm.fence.podLookups[k]; uid != "" && ok {
			// Even a stale GET can disprove the current UID binding.
			// Preserve any concurrent listing and invalidate both uses.
			current.conflict = current.conflict || current.disagrees(uid)
			current.getUID = uid
			current.gone, current.token = time.Time{}, ""
			tm.fence.podLookups[k] = current
			if p != nil {
				p.goneAt = time.Time{}
			}
		}
		if !absent || v.conflict || tm.stopped.Load() || tm.fence.podLookups[k] != v || p != q.contact || p != nil && !p.heard.Equal(q.heard) {
			tm.fence.mu.Unlock()
			continue
		}
		at := tm.clock.Now()
		marked := q.witness && p != nil && tm.witnessNameClearLocked(k)
		if marked {
			p.goneAt = at
		}
		if h := tm.fence.holds[k.site]; v.uid != "" && q.token != "" && h != nil && h.token == q.token && h.evidence {
			v.gone, v.token = at, h.token
			tm.fence.podLookups[k] = v
		}
		tm.fence.mu.Unlock()
		if marked {
			tm.logger.Info("fence gate: a silent witness pod no longer exists; it no longer keeps its site from vouching", "site", k.site, "pod", k.pod)
		}
	}
}
