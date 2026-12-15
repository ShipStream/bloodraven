package dst

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// Write grants, judged on model truth.
//
// A write grant is a statement that makes a site writable that was not: a
// promotion's read_only=0, a re-assert of a fenced primary, the clear of a
// fence. The model records each grant that lands together with the truth of
// every other site at that instant (GrantRecord), so the invariants that
// care what else could take writes when the grant landed judge what was
// true then, not what the poll's events suggest:
//
//   - TwoWritersAtGrant: at every grant that lands, no other site and no
//     other pod (a ghost of a replaced pod) is writable on model truth. The
//     only exemption is a grant whose path is labelled legacy
//     (grantPathLegacy): the operator's documented promotion past an old
//     primary whose sidecar may predate the operator lease (plans §4.4,
//     decision D5). Nothing labels a grant yet: the trialRunner's grantPath
//     hook is nil until the operator exposes the path it took.
//   - FenceAfterPromote (invariants.go): a fence of another site after the
//     grant is owed before it only when that site was possibly writable at
//     the grant (possiblyWritableAtGrant).
//
// The sidecar's safety-net clear is a grant too in production; the
// simulated sidecar (simFencer) never clears a fence, so the model's
// grants are the operator's (and its actors') read_only=0 and Promote.

// grantPathLegacy labels a grant made on the operator's legacy path (D5).
const grantPathLegacy = "legacy"

// GrantRecord is one write grant that landed.
type GrantRecord struct {
	Poll int
	// Seq is the sequence number of the grant's event.
	Seq   int
	Site  string
	Kind  EventKind
	Actor Actor
	// At is the trial clock when the grant landed (zero without a clock).
	At time.Time
	// Others is the truth of every other site at the instant of the grant,
	// before it applied.
	Others []SiteTruth
	// Ghosts are the sites whose old pod (OpGhostPod) may still run
	// writable at the grant: its lease and fence budget had not run out.
	// Filled by the trial runner's grant hook.
	Ghosts []string
	// Path is the grant's path label: grantPathLegacy, or "" when the
	// operator gave none.
	Path string
	// Shape names a known shape of the trial at the grant, for the sweep's
	// classes (fingerprint): grantShapeNoGate, grantShapeRestartNoHistory,
	// or "". It never exempts a grant.
	Shape string
}

// The known shapes a TwoWritersAtGrant is classed by (fingerprint). Each
// is a class of its own so a sweep names the shape a trial hit; none is
// exempt.
const (
	// grantShapeNoGate: the operator runs without the fence gate (a trial
	// whose sidecars are lease-only, topologyAware=false, configures no
	// SidecarFence). Its lease-only sidecars stand for the sidecar without
	// the operator lease (<= v1.10.0) that decision D5 promotes past on
	// the labelled legacy path; the harness does not model that path yet.
	grantShapeNoGate = "noGate"
	// grantShapeRestartNoHistory: the granting manager was started by an
	// operator restart or a manager replacement, restored no failover
	// history, and has not promoted since (issue #394 item 1).
	grantShapeRestartNoHistory = "restartNoHistory"
)

// grantShapeMarker is the detail marker of a TwoWritersAtGrant of shape.
func grantShapeMarker(shape string) string { return "(shape " + shape + ")" }

// possiblyWritableAtGrant reports whether site could accept a write when g
// landed: it was up and not fenced (read_only=1 without super_read_only
// still takes a SUPER user's write), or an old pod of it still ran writable.
// A site down at the grant takes no write; one that boots writable later
// is a new writer, not one the grant ran past. A site the record does not
// name counts as possibly writable.
func (g GrantRecord) possiblyWritableAtGrant(site string) bool {
	if slices.Contains(g.Ghosts, site) {
		return true
	}
	for _, t := range g.Others {
		if t.Name == site {
			return !t.Crashed && !t.SuperReadOnly
		}
	}
	return true
}

// writersAtGrant lists the other sites writable on model truth when g
// landed, and the ghost pods that still ran writable.
func (g GrantRecord) writersAtGrant() []string {
	var out []string
	for _, t := range g.Others {
		if t.Writable() {
			out = append(out, t.Name)
		}
	}
	for _, site := range g.Ghosts {
		out = append(out, site+"(old pod)")
	}
	return out
}

// noteGrantLocked records a write grant on s that is about to land. Must
// be called with c.mu held, from inside the statement's apply, before the
// statement's event is recorded (so c.seq is the event's sequence number)
// and before it changes s. wasWritable skips a statement on a site that
// was writable already: nothing is granted by that.
func (c *Cluster) noteGrantLocked(s *siteData, kind EventKind, actor Actor, wasWritable bool) {
	if wasWritable {
		return
	}
	g := GrantRecord{Poll: c.poll, Seq: c.seq, Site: s.name, Kind: kind, Actor: actor}
	for _, o := range c.sites {
		if o != s {
			g.Others = append(g.Others, c.truthLocked(o))
		}
	}
	if c.onGrant != nil {
		c.onGrant(&g)
	}
	c.pollGrants = append(c.pollGrants, g)
	if c.capture {
		c.grants = append(c.grants, g)
	}
}

// Grants returns every grant of the trial (capture mode only).
func (c *Cluster) Grants() []GrantRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.grants)
}

// PollGrants returns a copy of the grants that landed since BeginPoll.
func (c *Cluster) PollGrants() []GrantRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.pollGrants)
}

// grantAt returns the grant of site whose event has sequence number seq.
func grantAt(grants []GrantRecord, site string, seq int) (GrantRecord, bool) {
	for _, g := range grants {
		if g.Site == site && g.Seq == seq {
			return g, true
		}
	}
	return GrantRecord{}, false
}

// noteGrant is the trial runner's grant hook (Cluster.onGrant, called with
// the cluster's lock held): it stamps the trial clock, the ghost pods that
// may still be writable, and the grant's path label.
func (r *trialRunner) noteGrant(g *GrantRecord) {
	g.At = r.clk.Now()
	for _, site := range r.trial.SiteNames {
		// The grant's own site counts too: a replacement pod granted
		// writes while the pod it replaced still runs is two writers.
		if gp := r.ghosts[site]; gp != nil && g.At.Before(gp.leaseEnd) {
			g.Ghosts = append(g.Ghosts, site)
		}
	}
	if r.grantPath != nil {
		g.Path = r.grantPath(*g)
	}
	switch {
	case r.cfg.SidecarFence.LeaseTimeout == 0:
		g.Shape = grantShapeNoGate
	case r.managerStarts > 1 && r.rehydrated.LastFailoverTarget == "" && r.promotionArms == r.armsAtManagerStart:
		g.Shape = grantShapeRestartNoHistory
	}
}

// checkGrants is invariant TwoWritersAtGrant for poll p: no grant that
// landed this poll ran past another writer on model truth, unless it is
// labelled legacy.
func (r *trialRunner) checkGrants(p int, grants []GrantRecord) {
	for _, g := range grants {
		writers := g.writersAtGrant()
		if len(writers) == 0 || g.Path == grantPathLegacy {
			continue
		}
		by := ""
		if g.Actor != "" && g.Actor != ActorTM {
			by = " by " + string(g.Actor)
		}
		shape := ""
		if g.Shape != "" {
			shape = " " + grantShapeMarker(g.Shape)
		}
		r.violations = append(r.violations, Violation{
			Invariant: "TwoWritersAtGrant",
			Poll:      p,
			Detail: fmt.Sprintf("%s granted writes (%s, seq %d%s) while %s writable%s",
				g.Site, g.Kind, g.Seq, by, strings.Join(writers, ", "), shape),
		})
	}
}
