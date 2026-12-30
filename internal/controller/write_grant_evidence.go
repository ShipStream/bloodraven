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
	tm = tm.fenceHolder()
	now := tm.clock.Now()
	tm.fence.mu.Lock()
	window := tm.fenceGateWindowLocked()
	tm.fence.mu.Unlock()
	from := now.Add(-window)
	skip := func(site string) bool { return site == grant || slices.Contains(except, site) }
	var out []string
	add := func(site string) {
		if !slices.Contains(out, site) {
			out = append(out, site)
		}
	}
	lastProbe := make(map[string]time.Time, len(tm.sites))
	tm.mu.RLock()
	for i := range tm.sites {
		s := &tm.sites[i]
		lastProbe[s.name] = s.lastSeen
		if skip(s.name) {
			continue
		}
		if s.state == state.StateWritable || (s.lastAnswerWritable && !s.lastSeen.IsZero() && !s.lastSeen.Before(from)) {
			add(s.name)
		}
	}
	tm.mu.RUnlock()
	// A writable observation within the window no older than the latest
	// one that is not: a tie (two reads one clock reading apart) counts as
	// writable, as a grant must.
	writable := func(p *podContact) bool {
		return !p.writableSeen.IsZero() && !p.writableSeen.Before(from) && !p.writableSeen.Before(p.notWritableSeen)
	}
	tm.fence.mu.Lock()
	if next := tm.heir.Load(); next != nil && next != tm {
		// The gate moved on meanwhile, and its evidence with it.
		tm.fence.mu.Unlock()
		return tm.writableElsewhere(grant, except...)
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
		if !skip(site) && !at.Before(from) && !at.Before(lastProbe[site]) {
			add(site)
		}
	}
	tm.fence.mu.Unlock()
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

// safetyNetClearsPending checks the current holder's answer deadlines and
// successful probes together. Only an actual naming requires a subsequent
// probe. A reader unreachable since startup must not block release forever.
func (tm *TopologyManager) safetyNetClearsPending(grant string) []string {
	for {
		h := tm.fenceHolder()
		h.mu.RLock()
		h.fence.mu.Lock()
		if next := h.heir.Load(); next != nil && next != h {
			h.fence.mu.Unlock()
			h.mu.RUnlock()
			continue
		}
		now, floor := h.clock.Now(), h.clearFloorLocked()
		var pending []string
		for i := range h.sites {
			s := &h.sites[i]
			if s.name == grant {
				continue
			}
			until := h.peerAnswerDeadlineLocked(s.name)
			if now.Before(floor) || now.Before(until) || (!until.IsZero() && s.lastSeen.Before(until)) {
				pending = append(pending, s.name)
			}
		}
		h.fence.mu.Unlock()
		h.mu.RUnlock()
		return pending
	}
}

// writableElsewhereText is the handoff and emergency release check.
// Already fenced members are exempt only from stale writable evidence.
// A pending clear can undo the very fence the release relies on.
func (tm *TopologyManager) writableElsewhereText(grant string, except ...string) string {
	sites := append(tm.writableElsewhere(grant, except...), tm.safetyNetClearsPending(grant)...)
	slices.Sort(sites)
	return strings.Join(slices.Compact(sites), ",")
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
		if bound := max(tm.safetyNetClearBound(), tm.deferredSafetyNetClearBound()); wait > bound {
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
