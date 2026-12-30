package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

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
// A site whose latest observation is writable is named when, within the
// fence gate's window W*:
//
//   - its tracker is Writable, or its latest successful probe answered
//     writable;
//   - a pod of it heard in the window has a latest observation that is
//     writable: a SQL read, its own sidecar's report or a peer's relay
//     (podContact.writableSeen no earlier than notWritableSeen);
//   - the same holds for its no-pod evidence (fenceGate.noPod: reports
//     and relays that name no pod, and pods past maxPodsPerSite);
//   - a read of its flags outside the poll's probe (the follower fence
//     audit, a rotation's fence restore, the key rotation's check)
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
	return h.writableElsewhereLocked(grant, h.clock.Now(), except...)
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

func (tm *TopologyManager) writableElsewhereLocked(grant string, now time.Time, except ...string) []string {
	from := now.Add(-tm.fenceGateWindowLocked())
	skip := func(site string) bool { return site == grant || slices.Contains(except, site) }
	var out []string
	add := func(site string) {
		if !slices.Contains(out, site) {
			out = append(out, site)
		}
	}
	for i := range tm.sites {
		s := &tm.sites[i]
		if skip(s.name) {
			continue
		}
		// A permanent end retires only the observations of that pod.
		// The direct probe record also survives a manager handover.
		p := tm.fence.releaseProofs[s.name]
		if (p.probeWritable && !p.probeStart.Before(from) && !tm.stoppedLocked(s.name, p.probePod)) ||
			(s.state == state.StateWritable && !tm.stoppedLocked(s.name, s.writablePod)) ||
			(s.lastAnswerWritable && !s.lastSeen.IsZero() && !s.lastSeen.Before(from) && !tm.stoppedLocked(s.name, s.polledPod)) {
			add(s.name)
		}
	}
	// A writable observation within the window no older than the latest
	// one that is not: a tie (two reads one clock reading apart) counts as
	// writable, as a grant must.
	writable := func(p *podContact) bool {
		return !p.writableSeen.IsZero() && !p.writableSeen.Before(from) && !p.writableSeen.Before(p.notWritableSeen)
	}
	for site, pods := range tm.fence.pods {
		if skip(site) {
			continue
		}
		for name, p := range pods {
			if writable(p) && !tm.stoppedLocked(site, name) {
				add(site)
				break
			}
		}
	}
	// The site's no-pod evidence: reports and relays that name no pod (a
	// sidecar before pod evidence) and pods past maxPodsPerSite. It cannot
	// tell its pods apart, so its latest observation stands for all of
	// them.
	for site, p := range tm.fence.noPod {
		if !skip(site) && writable(p) {
			add(site)
		}
	}
	// A follower's flags read outside the probe that answered
	// read_only=OFF, while no later probe of the site answered.
	for site, at := range tm.fence.flagsWritable {
		s := tm.getSite(site)
		if !skip(site) && !at.Before(from) && (s == nil || !at.Before(s.lastSeen)) {
			add(site)
		}
	}
	sort.Strings(out)
	return out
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

// releaseProof travels with the fence gate. The latest successful probe
// (including a release's own read) records reachability even when the next
// probe fails. Answers are addressed separately: reading one pod says
// nothing about a clear another pod can still take.
type releaseProof struct {
	probeStart    time.Time
	probePod      string
	probeWritable bool
	everWriter    bool
	pods          map[string]releasePod
	provenAt      time.Time // non-legacy site-wide proof
	mysqldGone    bool
}

// A read at or after until retires this pod's outstanding answers. Its
// start also proves the floor while the API still lists the pod, even
// after the ordinary fence-gate contact window expires.
type releasePod struct {
	until, probeStart time.Time
}

func (p *releaseProof) setPod(name string, pod releasePod) {
	if p.pods == nil {
		p.pods = make(map[string]releasePod)
	}
	p.pods[name] = pod
}

func (tm *TopologyManager) putReleaseProofLocked(site string, proof releaseProof) {
	if tm.fence.releaseProofs == nil {
		tm.fence.releaseProofs = make(map[string]releaseProof)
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
	end := tm.clock.Now()
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	var pod string
	if identified {
		pod = h.observeSQLLocked(site, id, start, end)
	}
	h.noteReleaseProbeLocked(site, pod, start, !id.ReadOnly)
	return id.ReadOnly, nil
}

// All evidence below is protected by fence.mu. Use the start of each
// read, even if a slow sibling delayed publication of the whole poll.
func (tm *TopologyManager) noteReleaseProbeLocked(site, pod string, start time.Time, writable bool) {
	p := tm.fence.releaseProofs[site]
	if !start.Before(p.probeStart) {
		p.probeStart, p.probePod, p.probeWritable = start, pod, writable
	}
	p.everWriter = p.everWriter || writable
	if !start.Before(p.provenAt) {
		p.mysqldGone = false
	}
	record, known := p.pods[pod]
	if !known && pod != "" {
		// On replacement discard only old reads with no outstanding
		// answers and no listing or contact left to prove.
		for name, prev := range p.pods {
			if prev.until.IsZero() && tm.fence.listed[name].site != site && tm.fence.pods[site][name] == nil {
				delete(p.pods, name)
			}
		}
	}
	if !start.Before(record.until) {
		record.until = time.Time{}
	}
	record.probeStart = laterClearTime(record.probeStart, start)
	p.setPod(pod, record)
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
	p.setPod(pod, record)
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) noteReleaseProofLocked(site string, at time.Time, gone bool) {
	p := tm.fence.releaseProofs[site]
	p.provenAt, p.mysqldGone = at, gone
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
}

func (b ReleaseBlockers) blocked() bool {
	return len(b.Writable) > 0 || len(b.PendingClears) > 0
}

// releaseCheck decides once, including a poll's answer and its start in
// the same snapshot. started is the beginning of this operation's proof
// (zero for an abort of a handoff admitted after the restart floor).
func (tm *TopologyManager) releaseCheck(grant string, started time.Time, fenced ...string) ReleaseBlockers {
	h := tm.lockGrantHolder()
	now := h.clock.Now()
	b := ReleaseBlockers{Writable: h.writableElsewhereLocked(grant, now, fenced...)}
	if tm.afterReleaseReadForTest != nil {
		tm.afterReleaseReadForTest()
	}
	b.PendingClears = h.pendingClearsLocked(grant, now, started)
	// Fencing excuses a stale observation, never a writable probe
	// taken during this attempt, even while its clear is pending.
	for _, site := range fenced {
		p := h.fence.releaseProofs[site]
		since := started
		if since.IsZero() {
			since = laterClearTime(h.peerAnswerDeadlineLocked(site), h.clearFloorLocked())
		}
		if site != grant && p.probeWritable && !p.probeStart.Before(since) {
			b.Writable = append(b.Writable, site)
		}
	}
	h.fence.mu.Unlock()
	h.mu.RUnlock()
	slices.Sort(b.Writable)
	b.Writable = slices.Compact(b.Writable)
	return b
}

func (tm *TopologyManager) safetyNetClearsPending(grant string) []string {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	return h.pendingClearsLocked(grant, h.clock.Now(), time.Time{})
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

// A predecessor's answer could address any listed pod. One read through
// the Service cannot prove a second live pod during a replacement.
func (tm *TopologyManager) floorProvenLocked(site string, p releaseProof, floor time.Time) bool {
	if p.mysqldGone || !p.provenAt.Before(floor) {
		return true
	}
	if p.probeStart.IsZero() && tm.peerAnswerDeadlineLocked(site).IsZero() {
		return true // never named and unreachable since start
	}
	for pod, lp := range tm.fence.listed {
		if lp.site != site || tm.stoppedLocked(site, pod) {
			continue
		}
		if p.pods[pod].probeStart.Before(floor) {
			return false
		}
	}
	// An empty listing cannot retire the evidence of a successful
	// pre-floor read. The addressed pods are checked independently.
	return p.probeStart.IsZero() || !p.probeStart.Before(floor) || tm.stoppedLocked(site, p.probePod)
}

func (tm *TopologyManager) answersProvenLocked(site string, p releaseProof) bool {
	if p.mysqldGone {
		return true
	}
	for pod, record := range p.pods {
		until := record.until
		// Test standing ends each time: hearing the pod again voids
		// the end and reopens its obligation. Lease expiry is timed.
		if until.IsZero() || !p.provenAt.Before(until) || tm.stoppedLocked(site, pod) {
			continue
		}
		if end, ok := tm.fence.ended[podKey{site, pod}]; ok && !end.at.Before(until) {
			continue
		}
		return false
	}
	return true
}

func (tm *TopologyManager) pendingClearsLocked(grant string, now, started time.Time) []string {
	floor := tm.clearFloorLocked()
	var pending []string
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name == grant {
			continue
		}
		p := tm.fence.releaseProofs[s.name]
		until := tm.peerAnswerDeadlineLocked(s.name)
		checkFloor := tm.floorAppliesLocked(s, p)
		if checkFloor {
			until = laterClearTime(floor, until)
		}
		if now.Before(until) || (!started.IsZero() && started.Before(until)) ||
			!tm.answersProvenLocked(s.name, p) || (checkFloor && !tm.floorProvenLocked(s.name, p, floor)) {
			pending = append(pending, s.name)
		}
	}
	slices.Sort(pending)
	return pending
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

func (tm *TopologyManager) logReassertClearDeferred(target, peer string, until time.Time) {
	tm.fence.mu.Lock()
	if tm.fence.reassertLogged == nil {
		tm.fence.reassertLogged = make(map[string]string)
	}
	key := "clear|" + target + "|" + peer
	_, logged := tm.fence.reassertLogged[key]
	tm.fence.reassertLogged[key] = peer
	tm.fence.mu.Unlock()
	const msg = "primary re-assert deferred: a safety-net clear of a peer's fence may still land"
	fields := []any{"site", target, "peer", peer, "until", until.UTC().Format(time.RFC3339Nano)}
	if logged {
		tm.logger.Debug(msg, fields...)
	} else {
		tm.logger.Info(msg, fields...)
	}
}

// logReassertWritableDeferred logs a primary re-assert of target that
// writableElsewhere deferred: at INFO once per target and set of sites, at
// DEBUG after.
func (tm *TopologyManager) logReassertWritableDeferred(target string, sites []string) {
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
		tm.logger.Info(msg, "site", target, "sites", key)
	} else {
		tm.logger.Debug(msg, "site", target, "sites", key)
	}
}

// deferReassertLift backs out a primary re-assert of target whose check
// right before read_only=OFF found other sites writable (others) or a
// peer proof failed (logged by the caller, others nil). The lift had
// cleared super_read_only on tsess (read_only stayed ON, so no application
// wrote) and named target active in the /active-site answers. An answer
// in that naming window may have let a sidecar of target start a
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
func (tm *TopologyManager) deferReassertLift(ctx context.Context, tsess mysql.Session, target string, targetID sessionIdentity, others []string) {
	tm.beginOperatorFenceHoldFor(target, holdOwnerReassert)
	tm.leaveOperatorFenceHold(target, holdOwnerReassert)
	if err := tsess.SetSuperReadOnly(ctx, true); err != nil {
		tm.logger.Error("primary re-assert: failed to restore super_read_only after deferring the lift", "site", target, "error", err)
	}
	tm.unnameReassertTarget(target)
	if len(others) > 0 {
		tm.logReassertWritableDeferred(target, others)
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
