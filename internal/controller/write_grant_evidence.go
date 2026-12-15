package controller

import (
	"slices"
	"sort"
	"strings"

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
//     (podContact.writableSeen no earlier than notWritableSeen).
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
	tm.mu.RLock()
	for i := range tm.sites {
		s := &tm.sites[i]
		if skip(s.name) {
			continue
		}
		if s.state == state.StateWritable || (s.lastAnswerWritable && !s.lastSeen.IsZero() && !s.lastSeen.Before(from)) {
			add(s.name)
		}
	}
	tm.mu.RUnlock()
	tm.fence.mu.Lock()
	for site, pods := range tm.fence.pods {
		if skip(site) {
			continue
		}
		for _, p := range pods {
			// A writable observation no older than the latest one that is
			// not: a tie (two reads one clock reading apart) counts as
			// writable, as a grant must.
			if !p.writableSeen.IsZero() && !p.writableSeen.Before(from) && !p.writableSeen.Before(p.notWritableSeen) {
				add(site)
				break
			}
		}
	}
	tm.fence.mu.Unlock()
	sort.Strings(out)
	return out
}

// writableElsewhereText is writableElsewhere joined for a hook's answer:
// "" when no other site's latest observation is writable.
func (tm *TopologyManager) writableElsewhereText(grant string, except ...string) string {
	return strings.Join(tm.writableElsewhere(grant, except...), ",")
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
