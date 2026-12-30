package controller

import (
	"context"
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
		// Until a successor polls the site, preserve the matching answer
		// with its inherited probe time, even on a flags-only checker.
		p := tm.fence.releaseProofs[s.name]
		inheritedWritable := s.lastSeen.IsZero() && p.probeWritable && !p.probeStart.Before(from)
		if inheritedWritable || s.state == state.StateWritable || (s.lastAnswerWritable && !s.lastSeen.IsZero() && !s.lastSeen.Before(from)) {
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
		for _, p := range pods {
			if writable(p) {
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
	if h.fence.flagsWritable == nil {
		h.fence.flagsWritable = make(map[string]time.Time)
	}
	if at.After(h.fence.flagsWritable[site]) {
		h.fence.flagsWritable[site] = at
	}
}

// releaseProof is per site, under fence.mu. A successful probe covers a
// deadline only from the start of its read, even when another probe held
// up publication. A failed or skipped probe changes nothing.
type releaseProof struct {
	probeStart    time.Time
	probeWritable bool
	provenAt      time.Time
	// The pod named by all outstanding answers. Empty if untellable or
	// several, in which case one pod's end cannot prove the whole site.
	namedPod string
}

func (tm *TopologyManager) putReleaseProofLocked(site string, proof releaseProof) {
	if tm.fence.releaseProofs == nil {
		tm.fence.releaseProofs = make(map[string]releaseProof)
	}
	tm.fence.releaseProofs[site] = proof
}

func (tm *TopologyManager) noteReleaseProbeLocked(site string, start time.Time, writable bool) {
	p := tm.fence.releaseProofs[site]
	p.probeStart, p.probeWritable = start, writable
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) noteClearPodLocked(site, pod string) {
	p := tm.fence.releaseProofs[site]
	previous := tm.fence.peerClearsUntil[site]
	if previous.IsZero() || !p.probeStart.Before(previous) || !p.provenAt.Before(previous) {
		p.namedPod = pod
	} else if p.namedPod != pod {
		p.namedPod = ""
	}
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) noteReleaseProofLocked(site string, at time.Time) {
	p := tm.fence.releaseProofs[site]
	p.provenAt = at
	tm.putReleaseProofLocked(site, p)
}

func (tm *TopologyManager) forgetReleaseProofLocked(site string) {
	tm.noteReleaseProofLocked(site, time.Time{})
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
	// Fencing excuses a stale observation, never a new writable probe
	// after the clear deadline and the start of this attempt.
	for _, site := range fenced {
		p := h.fence.releaseProofs[site]
		if site != grant && p.probeWritable && !p.probeStart.Before(started) &&
			!p.probeStart.Before(h.peerAnswerDeadlineLocked(site)) && !p.probeStart.Before(h.clearFloorLocked()) {
			b.Writable = append(b.Writable, site)
		}
	}
	h.fence.mu.Unlock()
	h.mu.RUnlock()
	slices.Sort(b.Writable)
	return b
}

func (tm *TopologyManager) safetyNetClearsPending(grant string) []string {
	h := tm.lockGrantHolder()
	defer h.mu.RUnlock()
	defer h.fence.mu.Unlock()
	return h.pendingClearsLocked(grant, h.clock.Now(), time.Time{})
}

func (tm *TopologyManager) pendingClearsLocked(grant string, now, started time.Time) []string {
	floor := tm.clearFloorLocked()
	var pending []string
	for i := range tm.sites {
		site := tm.sites[i].name
		if site == grant {
			continue
		}
		answer := tm.peerAnswerDeadlineLocked(site)
		until := laterClearTime(floor, answer)
		p := tm.fence.releaseProofs[site]
		// A never-named reader that has been unreachable since start
		// needs no extra poll. A site we have reached or named needs a
		// fresh poll, a site-wide fence proof or the addressed pod's end.
		needProof := !answer.IsZero() || !p.probeStart.IsZero()
		proved := laterClearTime(p.probeStart, p.provenAt)
		if p.namedPod != "" {
			if end, ok := tm.fence.ended[podKey{site, p.namedPod}]; ok {
				proved = laterClearTime(proved, end.at)
			}
		}
		if now.Before(until) || (!started.IsZero() && started.Before(until)) || (needProof && proved.Before(until)) {
			pending = append(pending, site)
		}
	}
	slices.Sort(pending)
	return pending
}

func (tm *TopologyManager) clearReassertDeferrals(target string) {
	tm.fence.mu.Lock()
	defer tm.fence.mu.Unlock()
	for key := range tm.fence.reassertLogged {
		if strings.HasPrefix(key, "clear|"+target+"|") {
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
