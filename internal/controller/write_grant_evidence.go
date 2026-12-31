package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// A write grant (plans/final.md §1) runs past no site the operator last
// saw writable. The emergency promotion's fence gate proves every suspect,
// and F3 holds it while a site answered writable and is not classified
// yet (unconfirmedWritableSite). The grants that release a fence the
// operator itself set, or lift one, decide with what they read
// themselves: the maintenance handoff's abort, the emergency failover's
// abort, the planned failover's rollback and the primary re-assert. A
// site can turn writable after those reads, an external read_only=0 while
// it is cut off from the operator, and the operator can still hear of it
// before its grant: its own SQL poll, the site's sidecar or a peer's
// sidecar relaying it. Granting then makes two writers the operator knew
// of. writableElsewhere is the check each of those grants makes right
// before its statements; it holds the grant, and the source stays fenced
// (the conservative bound): the topology paths then resolve the group (the
// split-brain policy, or the emergency failover whose gate proves the
// other writer's fence).
//
// SQL evidence of a writable pod stands until that pod reads read-only,
// permanently ends, or the gate proves the site fenced. A rotation's
// fence restore reads no pod name and needs the covering site proof.
// The fence gate's window W* also covers these observations:
//
//   - its tracker is Writable, or its latest successful probe answered
//     writable;
//   - a pod of it heard in the window has a latest observation that is
//     writable: a SQL read, its own sidecar's report or a peer's relay
//     (podContact.writableSeen no earlier than notWritableSeen);
//   - the same holds for its no-pod evidence (fenceGate.noPod: reports
//     and relays that name no pod, and pods past maxPodsPerSite);
//   - a read of its flags outside the poll's probe (the follower fence
//     audit or the key rotation's check)
//     answered read_only=OFF, and no probe of the site answered since
//     (fenceGate.flagsWritable).
//
// What no observation shows (an external write on a site cut off from the
// operator and from every peer, or one that lands after the check) is the
// residual of application and administrator writes (R1): application
// users hold no SUPER, so only a human makes a fenced or read-only site
// writable, and nothing bounds a human.

// writableElsewhere returns the sites other than grant, and other than
// those in except, whose latest observation is writable, sorted; nil when
// there are none. It reads the manager that holds tm's fence gate now
// (fenceHolder): an operation that outlives its manager (an ordered
// update's handoff running on while a spec edit replaced it) asks the
// successor, which polls the sites and hears the sidecars. Callers hold
// neither tm.mu nor tm.fence.mu.
func (tm *TopologyManager) writableElsewhere(grant string, except ...string) []string {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	return writableSites(h.possibleWritersLocked(h.clock.Now()), grant, except...)
}

// lockGrantHolder takes both locks on the manager that publishes the
// observations. A handover moves the gate under fence.mu, so check the
// link again once we own it. Unlock fence.mu before mu.
func (tm *TopologyManager) lockGrantHolder() *TopologyManager {
	for {
		h := tm.fenceHolder()
		h.mu.RLock()
		h.fence.mu.Lock()
		if next := h.heir.Load(); next == nil || next == h {
			return h
		}
		h.fence.mu.Unlock()
		h.mu.RUnlock()
	}
}

// noteFlagsWritable records that a read of site's flags outside the poll's
// probe answered read_only=OFF at at (writableElsewhere). It records on the
// manager that holds the gate (fenceHolder).
func (tm *TopologyManager) noteFlagsWritable(site string, at time.Time) {
	h := tm.lockFenceHolder()
	defer h.fence.mu.Unlock()
	h.noteReleaseRunningLocked(site, at, true)
	if h.fence.flagsWritable == nil {
		h.fence.flagsWritable = make(map[string]time.Time)
	}
	if at.After(h.fence.flagsWritable[site]) {
		h.fence.flagsWritable[site] = at
	}
}

// releaseProof belongs to the gate. The floor accounts for a preceding
// leader's unknown answers once. Our own answers and SQL observations
// are addressed by pod for the entire lifetime of the gate.
type releaseProof struct {
	reached, everWriter bool
	listed, floorDone   bool
	pods                map[string]releasePod
	provenAt            time.Time // non-legacy site-wide proof
	mysqldGone          bool
	// Overflow cannot be proved by a read of any one pod.
	compactedUntil    time.Time
	compactedWritable bool
	// Unknown hosts need not be the same server across two SQL reads.
	// Only a covering site verdict can retire this observation.
	anonymousWritable time.Time
	// Even a cached list adds possible writers until the site grant is
	// settled. Only the current grantCheck can attest to a fresh list.
	keepGrantPods bool
	// A possibly truncated SQL hostname can be assigned retrospectively
	// only if a single listed incarnation brackets every such read.
	anonymousHost string
	anonymousUID  types.UID
}

func (p releaseProof) unknownRelease() bool {
	return !p.anonymousWritable.IsZero() || p.compactedWritable
}

func (p *releaseProof) clearAnonymous() {
	p.anonymousWritable, p.anonymousHost, p.anonymousUID = time.Time{}, "", ""
}

type releasePod struct {
	until, probeStart time.Time
	writable, listed  bool
	updated           time.Time
	grantReadAt       time.Time // verified pinned read for a grant
	firstListed       time.Time // start of silence for a pod known only from a list
}

func (r releasePod) needsFloor(floor time.Time) bool {
	return (r.listed || !r.probeStart.IsZero()) && (r.writable || r.probeStart.Before(floor))
}

// Limit the history even when pods disappear without a final report.
// Retire settled reads first. If all entries are still needed, replace
// the oldest with a requirement for a covering site-wide proof.
func (p *releaseProof) setPod(name string, pod releasePod, now time.Time) {
	if p.pods == nil {
		p.pods = make(map[string]releasePod)
	}
	pod.updated = now
	p.pods[name] = pod
	if len(p.pods) <= maxEndedPods {
		return
	}
	var oldest string
	var at time.Time
	for n, r := range p.pods {
		if r.until.IsZero() && !r.writable && p.floorDone && (!r.listed || !p.keepGrantPods) {
			delete(p.pods, n)
			return
		}
		if at.IsZero() || r.updated.Before(at) || (r.updated.Equal(at) && n < oldest) {
			oldest, at = n, r.updated
		}
	}
	r := p.pods[oldest]
	p.compactedUntil = laterClearTime(p.compactedUntil, laterClearTime(r.until, r.updated))
	p.compactedWritable = p.compactedWritable || r.writable
	delete(p.pods, oldest)
}

// Remember the floor's pod set independently of the short-lived relay
// census. API absence is not an end. An accepted pod report also lists
// its own pod, but never vouches for other pods on the same site.
func (tm *TopologyManager) listReleasePodLocked(site, pod string, at time.Time) {
	p := tm.fence.releaseProofs[site]
	g, granted := tm.fence.unrecorded[site]
	if site == "" || pod == "" || (p.floorDone && !(granted && !g.taken && g.siteWide())) {
		return
	}
	p.listed = true
	p.keepGrantPods = granted && !g.taken && g.siteWide()
	if !tm.stoppedLocked(site, pod) {
		r := p.pods[pod]
		if !r.listed {
			r.listed = true
			r.firstListed = at
			// A lease expiry can move the original listing into the end
			// record. When that expiry predates the grant's deadline,
			// recheck the witness without restarting the silence window.
			if end := tm.fence.ended[podKey{site, pod}]; end.reason == endedLeaseExpired &&
				!end.clear.firstListed.IsZero() && end.clear.firstListed.Before(at) {
				r.firstListed = end.clear.firstListed
			}
			p.setPod(pod, r, at)
		}
	}
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) putReleaseProofLocked(site string, proof releaseProof) {
	if tm.fence.releaseProofs == nil {
		tm.fence.releaseProofs = make(map[string]releaseProof)
	}
	if !proof.compactedUntil.IsZero() && !proof.floorDone {
		proof.compactedUntil = laterClearTime(proof.compactedUntil, tm.clearFloorLocked())
	}
	tm.fence.releaseProofs[site] = proof
}

// probeReleasePeer uses one SQL observation for both identity and flags.
// Publish a successful read even if the operation itself must retry.
func (tm *TopologyManager) probeReleasePeer(ctx context.Context, site string, c mysql.Checker) (bool, error) {
	start := tm.clock.Now()
	var id mysql.IdentityProbe
	var err error
	prober, identified := c.(mysql.IdentityProber)
	if identified {
		id, err = prober.ProbeIdentity(ctx)
		identified = !errors.Is(err, mysql.ErrSessionUnsupported)
	}
	if !identified {
		id.ReadOnly, err = c.CheckReadOnly(ctx)
	}
	if err != nil {
		return false, err
	}
	tm.publishReleaseProbe(site, id, identified, start)
	return id.ReadOnly, nil
}

// Resolve the hostname and record the result together on the current
// holder. A flags-only read supplies no identity for a named pod.
func (tm *TopologyManager) publishReleaseProbe(site string, id mysql.IdentityProbe, identified bool, start time.Time) string {
	end := tm.clock.Now()
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	var pod string
	if identified {
		pod = h.observeSQLLocked(site, id, start, end)
	}
	h.noteReleaseProbeLocked(site, pod, start, !id.ReadOnly, id.Hostname)
	return pod
}

// All evidence below is protected by fence.mu. Use the start of each
// read, even if a slow sibling delayed publication of the whole poll.
func (tm *TopologyManager) noteReleaseProbeLocked(site, pod string, start time.Time, writable bool, raw ...string) {
	p := tm.fence.releaseProofs[site]
	p.reached = true
	p.everWriter = p.everWriter || writable
	if !start.Before(p.provenAt) {
		p.mysqldGone = false
	}
	if pod == "" {
		if writable && !start.Before(p.provenAt) {
			host := ""
			if len(raw) > 0 && len(raw[0]) == maxPodHostnameLen {
				host = raw[0]
			}
			k := podKey{site, host}
			var uid types.UID
			if v := tm.fence.podLookups[k]; host != "" && v.listed && !v.conflict && v.seen.Before(start) && tm.uniquePodNameLocked(k) {
				uid = v.uid
			}
			if p.anonymousWritable.IsZero() {
				p.anonymousHost, p.anonymousUID = host, uid
			} else if host != p.anonymousHost {
				p.anonymousHost, p.anonymousUID = "", ""
			} else if uid != p.anonymousUID {
				p.anonymousUID = ""
			}
			p.anonymousWritable = laterClearTime(p.anonymousWritable, start)
			// Include flags-only pins in the untellable population too.
			if tm.fence.identityUnavailable == nil {
				tm.fence.identityUnavailable = make(map[string]time.Time)
			}
			tm.fence.identityUnavailable[site] = laterClearTime(tm.fence.identityUnavailable[site], start)
		}
		tm.putReleaseProofLocked(site, p)
		return
	}
	r := p.pods[pod]
	if !start.Before(r.probeStart) && !start.Before(p.provenAt) {
		r.probeStart, r.writable = start, writable
		if writable {
			r.grantReadAt = time.Time{}
		}
		if !writable && !start.Before(r.until) {
			r.until = time.Time{}
		}
		p.setPod(pod, r, start)
	}
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) noteReleaseRunningLocked(site string, seen time.Time, writable bool) {
	p := tm.fence.releaseProofs[site]
	if !p.mysqldGone && (!writable || p.everWriter) {
		return
	}
	p.mysqldGone = p.mysqldGone && seen.Before(p.provenAt)
	p.everWriter = p.everWriter || writable
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) noteClearPodLocked(site, pod string, until time.Time) {
	p := tm.fence.releaseProofs[site]
	p.everWriter, p.mysqldGone = true, false
	record := p.pods[pod]
	record.until = laterClearTime(record.until, until)
	// A later ordinary probe may discharge the answer, but cannot
	// refresh a grant's pinned read from before the answer.
	record.grantReadAt = time.Time{}
	if pod == "" && p.keepGrantPods {
		for name, r := range p.pods {
			r.grantReadAt = time.Time{}
			p.pods[name] = r
		}
	}
	p.setPod(pod, record, tm.clock.Now())
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) noteReleaseProofLocked(site string, at time.Time, gone bool) {
	p := tm.fence.releaseProofs[site]
	p.provenAt, p.mysqldGone = at, gone
	if !at.IsZero() {
		if !at.Before(p.anonymousWritable) {
			p.clearAnonymous()
		}
		if !at.Before(p.compactedUntil) {
			p.compactedUntil, p.compactedWritable = time.Time{}, false
		}
		for name, r := range p.pods {
			if !at.Before(r.until) {
				r.until = time.Time{}
			}
			if !at.Before(r.probeStart) {
				r.writable = false
			}
			if !r.writable && r.until.IsZero() && (p.floorDone || !at.Before(tm.clearFloorLocked())) && (!r.listed || !p.keepGrantPods) {
				delete(p.pods, name)
			} else {
				p.pods[name] = r
			}
		}
	}
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) forgetReleaseProofLocked(site string) {
	tm.noteReleaseProofLocked(site, time.Time{}, false)
}

// ReleaseBlockers keeps positive observations distinct from a missing
// post-deadline proof. The latter allows a planned rollback to retry.
type ReleaseBlockers struct {
	Writable      []string
	PendingClears []string
	PendingProofs []string
	legacyPeers   []string
}

func (b ReleaseBlockers) blocked() bool {
	return len(b.Writable) > 0 || len(b.PendingClears) > 0
}

// releaseCheck decides once, including a poll's answer and its start in
// the same snapshot. started is the beginning of this operation's proof
// (zero for an abort of a handoff admitted after the restart floor).
func (tm *TopologyManager) releaseCheck(grant string, started time.Time, fenced ...string) ReleaseBlockers {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	return h.checkReleaseLocked(grant, started, "", true, nil, fenced...)
}

// A re-assert samples twice before it grants. Only its final check can
// close a floor first proved during the lift. A newly discovered pod
// must participate in that check. A previously settled floor stays shut.
func (tm *TopologyManager) checkReassertRelease(barrier *reassertBarrier, skip string) ReleaseBlockers {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	return h.checkReleaseLocked(barrier.target, time.Time{}, skip, false, barrier)
}

func (h *TopologyManager) checkReleaseLocked(grant string, started time.Time, skip string, settle bool, barrier *reassertBarrier, fenced ...string) ReleaseBlockers {
	now := h.clock.Now()
	var except []string
	// The cloning reader skips only pending waits in checkClearsLocked.
	// A positive observation still blocks both snapshots of the lift.
	for _, member := range fenced {
		site, host, identified := strings.Cut(member, "/")
		if !identified {
			continue // no pod's observation is superseded
		}
		if pod := h.sqlPodLocked(site, host); pod != "" {
			except = append(except, site+"/"+pod)
		}
	}
	entries := h.possibleWritersLocked(now)
	var b ReleaseBlockers
	if barrier != nil && h.fence.reassertBarrier == barrier {
		entries, b.legacyPeers = h.legacyReleaseLocked(entries, grant, skip)
		if barrier.replaced != nil {
			site := h.lastFailoverTarget
			g := h.fence.unrecorded[site]
			if !h.legacyGrantReplacedLocked() || grant != h.lastPrimarySite || g.sender != barrier.replaced ||
				!slices.Contains(b.legacyPeers, site+"/"+g.pod) {
				b.PendingClears = append(b.PendingClears, site)
			}
		}
		settle = settle && len(b.legacyPeers) == 0
	}
	b.Writable = writableSites(entries, grant, except...)
	if h.afterReleaseReadForTest != nil {
		h.afterReleaseReadForTest()
	}
	h.checkClearsLocked(&b, entries, grant, skip, now, started, settle)
	return b
}

// An actionable name is itself a grant to a startup or armed monitor.
// Commit it in the final proof snapshot, with no answer between the two.
func (tm *TopologyManager) finishReassertProof(barrier *reassertBarrier, pod, skip string) (ReleaseBlockers, bool) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	if tm.stopped.Load() || tm.fence.reassertBarrier != barrier {
		return ReleaseBlockers{}, false
	}
	b := tm.checkReleaseLocked(barrier.target, time.Time{}, skip, true, barrier)
	if b.blocked() {
		return b, false
	}
	tm.reassertNamed = reassertNaming{site: barrier.target, pod: pod, until: tm.clock.Now().Add(tm.reassertNameTTL())}
	barrier.approved = true
	return b, true
}

func (tm *TopologyManager) safetyNetClearsPending(grant string) []string {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	return h.pendingClearsLocked(grant, h.clock.Now(), time.Time{})
}

func (tm *TopologyManager) pendingClearsLocked(grant string, now, started time.Time) []string {
	var b ReleaseBlockers
	tm.checkClearsLocked(&b, tm.possibleWritersLocked(now), grant, "", now, started, true)
	return b.PendingClears
}

// The restart floor covers sites a predecessor could have named. As in
// possibleOldPrimariesLocked, changing a writer's role cannot retire it.
// Callers hold mu and fence.mu.
func (tm *TopologyManager) floorAppliesLocked(s *siteTracker, p releaseProof) bool {
	site := s.name
	_, grant := tm.fence.unrecorded[site]
	return s.isPromotable() || p.everWriter || s.state == state.StateWritable ||
		site == tm.lastFailoverTarget || site == tm.lastPrimarySite || site == tm.lastActiveSite ||
		site == tm.promotedSite || site == tm.fence.writer.site || grant ||
		tm.fence.intent.member(site) != nil || slices.ContainsFunc(tm.possibleWriterAttemptsLocked(), func(a EmergencyAttempt) bool {
		return a.Candidate.Site == site
	})
}

// A recorded lease bound is usable only while the site has no
// unresolved fence failure. Silence cannot repair a failed fence.
func (tm *TopologyManager) leaseCoversLocked(site, pod string, deadline time.Time) bool {
	end, ok := tm.fence.ended[podKey{site, pod}]
	return ok && end.reason == endedLeaseExpired && !end.at.Before(deadline) && tm.endedLocked(site, pod)
}

func (tm *TopologyManager) missingFloorReadLocked(site, pod string, r releasePod, floor time.Time) bool {
	return pod != "" && r.needsFloor(floor) && !tm.stoppedLocked(site, pod) && !tm.leaseCoversLocked(site, pod, floor)
}

// Remember the floor during normal service too. Otherwise a site with
// hours of complete coverage could be blocked on its first release by
// a pod just added to the listing. During a lift only the final grant
// snapshot can settle new evidence. Callers hold mu and fence.mu.
func (tm *TopologyManager) settlePeerFloorsLocked(active string, now time.Time) {
	floor := tm.clearFloorLocked()
	if now.Before(floor) || tm.fence.reassertBarrier != nil {
		return
	}
sites:
	for i := range tm.sites {
		s := &tm.sites[i]
		p := tm.fence.releaseProofs[s.name]
		if s.name == active || p.floorDone || !p.reached || !p.listed || !p.compactedUntil.IsZero() || !tm.floorAppliesLocked(s, p) {
			continue
		}
		for name, r := range p.pods {
			if tm.missingFloorReadLocked(s.name, name, r, floor) {
				continue sites
			}
		}
		p.floorDone = true
		tm.putReleaseProofLocked(s.name, p)
	}
}

// checkClearsLocked takes all the reasons for a grant from one snapshot.
// The clock and the operation's proof must both be past the deadlines,
// even when a permanent end has already settled the addressed pod.
func (tm *TopologyManager) checkClearsLocked(b *ReleaseBlockers, entries []writerObligation, grant, skip string, now, started time.Time, settle bool) {
	floor := tm.clearFloorLocked()
	pending := make(map[string]bool)
	floorOpen := make(map[string]bool)
	for _, e := range entries {
		if e.site == grant && e.kind != grantWait && e.kind != grantStorageWait {
			continue
		}
		switch e.kind {
		case grantWait, grantStorageWait:
			// A cloning exception or a fence of a different pod cannot
			// cover a write-ahead record. Only settlement can remove it.
			b.PendingClears = append(b.PendingClears, e.site)
		case sqlWriter:
			// Positive evidence counts even for a cloning reader.
		case clearWait, floorWait:
			if e.site == skip {
				continue
			}
			pending[e.site] = true
			if e.kind == floorWait {
				floorOpen[e.site] = true
			}
		default:
			continue
		}
		name := e.pod
		if name == "" {
			name = "?"
		}
		b.PendingProofs = append(b.PendingProofs, e.site+"/"+name+": "+e.reason)
	}
	for i := range tm.sites {
		s := &tm.sites[i]
		site := s.name
		if site == grant || site == skip {
			continue
		}
		p := tm.fence.releaseProofs[site]
		answer := tm.peerAnswerDeadlineLocked(site)
		carriesFloor := tm.floorAppliesLocked(s, p)
		until := answer
		if carriesFloor {
			until = laterClearTime(until, floor)
		}
		if now.Before(until) && answer.IsZero() {
			b.PendingProofs = append(b.PendingProofs, site+"/?: restart deadline pending")
		}
		if settle && carriesFloor && !now.Before(floor) && !p.floorDone && !floorOpen[site] && (p.reached || !answer.IsZero()) {
			p.floorDone = true
			tm.putReleaseProofLocked(site, p)
		}
		if pending[site] || now.Before(until) || !started.IsZero() && started.Before(until) {
			b.PendingClears = append(b.PendingClears, site)
		}
	}
	slices.Sort(b.PendingClears)
	b.PendingClears = slices.Compact(b.PendingClears)
	slices.Sort(b.PendingProofs)
	b.PendingProofs = slices.Compact(b.PendingProofs)
}

func (tm *TopologyManager) clearReassertDeferrals(target string) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	tm.clearReassertDeferralsLocked("clear|" + target + "|")
}

func (tm *TopologyManager) clearReassertDeferralsLocked(prefix string) {
	for key := range tm.fence.reassertLogged {
		if strings.HasPrefix(key, prefix) {
			delete(tm.fence.reassertLogged, key)
		}
	}
}

func (tm *TopologyManager) logReassertClearDeferred(target, peer string, until time.Time, proofs ...string) {
	tm.fence.mu.Lock()
	if tm.fence.reassertLogged == nil {
		tm.fence.reassertLogged = make(map[string]string)
	}
	key := "clear|" + target + "|" + peer
	_, logged := tm.fence.reassertLogged[key]
	tm.fence.reassertLogged[key] = peer
	tm.fence.mu.Unlock()
	const msg = "primary re-assert deferred: a safety-net clear of a peer's fence may still land"
	fields := []any{"site", target, "peer", peer, "until", until.UTC().Format(time.RFC3339Nano), "pendingProofs", strings.Join(proofs, ", ")}
	if logged {
		tm.logger.Debug(msg, fields...)
	} else {
		tm.logger.Info(msg, fields...)
	}
}

// logReassertWritableDeferred logs a primary re-assert of target that
// writableElsewhere deferred: at INFO once per target and set of sites, at
// DEBUG after.
func (tm *TopologyManager) logReassertWritableDeferred(target string, sites []string, proofs ...string) {
	key := strings.Join(sites, ",")
	tm.fence.mu.Lock()
	if tm.fence.reassertLogged == nil {
		tm.fence.reassertLogged = make(map[string]string)
	}
	slot := "writableElsewhere|" + target
	first := tm.fence.reassertLogged[slot] != key
	tm.fence.reassertLogged[slot] = key
	tm.fence.mu.Unlock()
	msg := "primary re-assert deferred: another site answers writable"
	if first {
		tm.logger.Info(msg, "site", target, "sites", key, "pendingProofs", strings.Join(proofs, ", "))
	} else {
		tm.logger.Debug(msg, "site", target, "sites", key, "pendingProofs", strings.Join(proofs, ", "))
	}
}

// deferReassertLift backs out a primary re-assert of target whose check
// right before read_only=OFF found other sites writable (others) or a
// peer proof failed (logged by the caller, others nil). The lift had
// cleared super_read_only on tsess (read_only stayed ON, so no application
// wrote). No answer during the proof named the target, but an earlier
// answer may have let a sidecar of target start a
// safety-net clear of its fence (a restarted sidecar's startup request, or
// a monitor with its deferred safety net armed), which can land after
// super_read_only is put back. So, in order:
//
//   - target is held (holdOwnerReassert) before the naming is withdrawn:
//     every answer from then on demotes it, so none lets another clear
//     start, and its sidecars fence it as for any demotion. The hold
//     stands until the topology settles: a poll that observes another
//     site active, the next re-assert (its withdrawal before the lift), a
//     recorded promotion of target, or an emergency failover that takes
//     target as its candidate;
//   - super_read_only is put back on the pinned session;
//   - the clears an answer let start are waited out
//     (sourceClearsSettledAt, bounded by the safety nets' clear bounds),
//     and super_read_only=1 is proven again on the pinned session, set
//     again when a clear landed;
//   - the attempt is retried like a lift that was undone
//     (reassertDeferred): after failoverRetryBackoff, within the same
//     budget of maxReassertUndoRetries per cooldown, not after the whole
//     cooldown. Nothing was lifted.
func (tm *TopologyManager) deferReassertLift(ctx context.Context, tsess mysql.Session, target string, targetID sessionIdentity, others []string, proofs ...string) {
	tm.beginOperatorFenceHoldFor(target, holdOwnerReassert)
	tm.leaveOperatorFenceHold(target, holdOwnerReassert)
	if err := tsess.SetSuperReadOnly(ctx, true); err != nil {
		tm.logger.Error("primary re-assert: failed to restore super_read_only after deferring the lift", "site", target, "error", err)
	}
	tm.unnameReassertTarget(target)
	if len(others) > 0 {
		tm.logReassertWritableDeferred(target, others, proofs...)
	}
	tm.mu.Lock()
	tm.reassertDeferred = target
	tm.mu.Unlock()

	if settled := tm.sourceClearsSettledAt(target); tm.clock.Now().Before(settled) {
		wait := settled.Sub(tm.clock.Now())
		if bound := tm.maxSafetyNetClearBound(); wait > bound {
			wait = bound
		}
		tm.logger.Info("primary re-assert: waiting for a safety-net clear of the target's fence that may still land",
			"site", target, "until", settled.UTC().Format(time.RFC3339Nano))
		tm.sleep(wait)
	}
	if err := tm.reproveReassertFence(ctx, tsess, target, targetID); err != nil {
		tm.logger.Error("primary re-assert: failed to prove super_read_only after deferring the lift", "site", target, "error", err)
	}
}

// reproveReassertFence proves super_read_only=1 on the re-assert's pinned
// session, on the server it identified, and sets it again once when the
// session reads it off (a safety-net clear landed after the deferral put it
// back).
func (tm *TopologyManager) reproveReassertFence(ctx context.Context, tsess mysql.Session, target string, targetID sessionIdentity) error {
	read := func() (bool, error) {
		id, err := probeSessionIdentity(ctx, tsess)
		if err != nil {
			return false, err
		}
		if targetID.identified && id.identified && id.probe.Hostname != targetID.probe.Hostname {
			return false, fmt.Errorf("the pinned session reaches pod %q, not %q", id.probe.Hostname, targetID.probe.Hostname)
		}
		if !id.sroKnown {
			// A session that cannot read super_read_only (a test fake):
			// its read_only.
			return id.probe.ReadOnly, nil
		}
		return id.probe.SuperReadOnly, nil
	}
	fenced, err := read()
	if err != nil || fenced {
		return err
	}
	tm.logger.Warn("primary re-assert: the target's super_read_only was cleared after the deferral; setting it again", "site", target)
	if err := tsess.SetSuperReadOnly(ctx, true); err != nil {
		return err
	}
	if fenced, err = read(); err == nil && !fenced {
		err = fmt.Errorf("site %q still reads super_read_only=0", target)
	}
	return err
}
