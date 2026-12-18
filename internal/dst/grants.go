package dst

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipstream/bloodraven/internal/state"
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
//     only exemption is the operator's labelled legacy path (plans §4.4,
//     decision D5): an emergency promotion past an old primary whose
//     sidecar may predate the operator lease. A grant the operator
//     labelled so (labelLegacyGrants, from its documented WARN line
//     `emergency failover: promoting past an old primary whose sidecar may
//     predate the operator lease`) exempts only the old primaries it names;
//     another writer at the same grant is still two writers.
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
	Seq int
	// IssuedSeq is the cluster sequence when the grant's statement was
	// issued: a slow statement yields between its issue and its apply,
	// and what happens in between the sender could not know.
	IssuedSeq int
	Site      string
	Kind      EventKind
	Actor     Actor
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
	// operator gave none (labelLegacyGrants).
	Path string
	// Legacy are the old primaries the operator promoted past on the
	// legacy path with this grant, with the path it named for each
	// ("early" or "deadline"); only these sites (and their old pods) are
	// exempt from TwoWritersAtGrant.
	Legacy map[string]string
	// Late: an evaluated clear the server installed after the promotion
	// that sent it stopped waiting for its answer (OpHoldClear with
	// Fenced). The operator labels such a grant when a resolution commits
	// it, in a later poll (settleLateLegacyNotes), so TwoWritersAtGrant
	// judges it once its attempt is resolved, or at the trial's end
	// (judgeDeferredGrants).
	Late bool
	// suspects, for a grant set aside (Late), are the writers at the grant
	// that no exemption but the legacy label excused when it landed
	// (checkGrants): the other exemptions read what the trial did up to
	// then (external writes, demotions, the operator's grants), and an
	// event after the grant must not excuse it. Only the label the
	// resolution's commit gives it later applies (exemptWriter). deferred
	// says suspects were taken.
	suspects []string
	deferred bool
	// Shape names a known shape of the trial at the grant, for the sweep's
	// classes (fingerprint): grantShapeLegacyPossible,
	// grantShapeRestartNoHistory, or "". It never exempts a grant.
	Shape string
	// Evidence is, per other site, the cluster sequence when the granting
	// operator process last learned, before it issued the grant's
	// statement, that the site answers writable
	// (noteWritableEvidenceLocked); a site it never learned so since it
	// started is absent.
	Evidence map[string]int
	// External is, per other site writable at the grant whose writable
	// period began with an external write (a human's read_only=0, a pod
	// that booted writable), that write (noteWritableStartLocked).
	External map[string]WritableStart
	// NonPromotable are the sites of a role the operator never promotes
	// (read-only, dr-only); filled by the trial runner's grant hook.
	NonPromotable []string
}

// The known shapes a TwoWritersAtGrant is classed by (fingerprint). Each
// is a class of its own so a sweep names the shape a trial hit; none is
// exempt.
const (
	// grantShapeLegacyPossible: the trial's sidecars hold no operator
	// lease (topologyAware=false, the rule-4 sidecar of v1.10.0 and
	// older), so the operator runs its gate with LegacyPossible. Its
	// labelled legacy grants are exempt (D5); a grant on any other path
	// that runs past a writer is a finding of this class.
	grantShapeLegacyPossible = "legacyPossible"
	// grantShapeRestartNoHistory: the granting manager was started by an
	// operator restart or a manager replacement, restored no failover
	// history, and has not promoted since (issue #394 item 1, fixed: the
	// suspect set and status.fenceGate.lastPrimary).
	grantShapeRestartNoHistory = "restartNoHistory"
)

// grantShapeMarker is the detail marker of a TwoWritersAtGrant of shape.
func grantShapeMarker(shape string) string { return "(shape " + shape + ")" }

// possiblyWritableAtGrant reports whether site could accept an application
// write when g landed: it was up with read_only=OFF, or an old pod of it
// still ran writable. A site with read_only=ON takes no application write:
// application users hold neither SUPER nor CONNECTION_ADMIN, which is the
// documented residual R1 of the fence gate (plans/final.md §8: mysqld boots
// read_only=ON, not super_read_only=ON), and the same rule
// TwoWritersAtGrant judges writers by. So a boot-read-only site owes no
// fence before the grant; old-primary recovery's super_read_only after it
// is in order. A site down at the grant takes no write; one that boots
// writable later is a new writer, not one the grant ran past. A site the
// record does not name counts as possibly writable.
func (g GrantRecord) possiblyWritableAtGrant(site string) bool {
	if slices.Contains(g.Ghosts, site) {
		return true
	}
	for _, t := range g.Others {
		if t.Name == site {
			return t.Writable()
		}
	}
	return true
}

// writersAtGrant lists the other sites writable on model truth when g
// landed, and the ghost pods that still ran writable.
//
// A site of a role the operator never promotes (a reader, a
// disaster-recovery site) is not judged: the operator never grants it
// writes, so it is writable only by an external write (rogueWritable, a
// writable boot), which the fence gate does not bound by design: such a
// site is never a suspect (plans §4.1, scenario 58: a hung reader must not
// slow a failover). The operator fences it as soon as it reads it
// writable, which PromoteWhileObservedWritable and DualWritableUnresolved
// judge.
func (g GrantRecord) writersAtGrant() []string {
	var out []string
	for _, t := range g.Others {
		if t.Writable() && !slices.Contains(g.NonPromotable, t.Name) {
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
// was writable already: nothing is granted by that. The site's writable
// period is the operator's from the statement on either way: an external
// write may have opened it, but the operator chose to make it writable,
// so a later grant beside it is judged as beside the operator's own
// writer, not exempted as an unseen external one (unseenExternalWriter).
func (c *Cluster) noteGrantLocked(s *siteData, kind EventKind, actor Actor, wasWritable bool) {
	if wasWritable {
		c.writableStartLocked(s.name, WritableStart{Seq: c.seq, Poll: c.poll})
		return
	}
	g := GrantRecord{Poll: c.poll, Seq: c.seq, IssuedSeq: c.stmtIssuedSeq, Site: s.name, Kind: kind, Actor: actor, Late: c.stmtLate}
	for _, o := range c.sites {
		if o == s {
			continue
		}
		t := c.truthLocked(o)
		g.Others = append(g.Others, t)
		if seq, ok := c.stmtIssuedEvidence[o.name]; ok {
			if g.Evidence == nil {
				g.Evidence = make(map[string]int)
			}
			g.Evidence[o.name] = seq
		}
		if start, ok := c.writableStart[o.name]; ok && start.External && t.Writable() {
			if g.External == nil {
				g.External = make(map[string]WritableStart)
			}
			g.External[o.name] = start
		}
	}
	// The grant begins s's writable period, the operator's own.
	c.writableStartLocked(s.name, WritableStart{Seq: c.seq, Poll: c.poll})
	if c.onGrant != nil {
		c.onGrant(&g)
	}
	c.pollGrants = append(c.pollGrants, g)
	if c.capture {
		c.grants = append(c.grants, g)
	}
}

// WritableStart is the event that began a site's current writable period:
// its sequence number and poll, and whether it was an external write (a
// human's read_only=0, rogueWritable, or a pod that booted writable)
// rather than an operator grant.
type WritableStart struct {
	Seq, Poll int
	External  bool
	// Kind is the event that began it (EvRogueWritable, EvRecoverSite)
	// when External.
	Kind EventKind
}

// noteWritableEvidenceLocked records that the operator process learned
// now that site answers writable: an operator actor's SQL read of it
// answered read_only=0 (the poll's probe, a pinned identity read, the
// follower fence audit's flags read and fence, the follower key
// rotation's check), or the operator received a sidecar report, the
// site's own or a peer's relay, naming it writable. Callers hold c.mu.
func (c *Cluster) noteWritableEvidenceLocked(site string) {
	if c.writableEvidence == nil {
		c.writableEvidence = make(map[string]int)
	}
	c.writableEvidence[site] = c.seq
}

// noteWritableStartLocked records that e made site writable; external: an
// external write did. Callers hold c.mu.
func (c *Cluster) noteWritableStartLocked(site string, e Event, external bool) {
	c.writableStartLocked(site, WritableStart{Seq: e.Seq, Poll: e.Poll, External: external, Kind: e.Kind})
}

func (c *Cluster) writableStartLocked(site string, start WritableStart) {
	if c.writableStart == nil {
		c.writableStart = make(map[string]WritableStart)
	}
	c.writableStart[site] = start
}

// NoteWritableEvidence is noteWritableEvidenceLocked for callers that do
// not hold c.mu.
func (c *Cluster) NoteWritableEvidence(site string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.noteWritableEvidenceLocked(site)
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
// the cluster's lock held): it stamps the trial clock and the ghost pods
// that may still be writable. The path label comes later, from what the
// operator logs once the promotion returned (labelLegacyGrants).
func (r *trialRunner) noteGrant(g *GrantRecord) {
	g.At = r.clk.Now()
	for i, site := range r.trial.SiteNames {
		if i < len(r.trial.Roles) && r.trial.Roles[i] != state.SiteRolePrimaryCandidate {
			g.NonPromotable = append(g.NonPromotable, site)
		}
	}
	for _, site := range r.trial.SiteNames {
		// The grant's own site counts too: a replacement pod granted
		// writes while the pod it replaced still runs is two writers.
		if gp := r.ghosts[site]; gp != nil && gp.writableAtLocked(r, g.At) {
			g.Ghosts = append(g.Ghosts, site)
		}
	}
	switch {
	case r.cfg.LegacyPossible:
		g.Shape = grantShapeLegacyPossible
	case r.managerStarts > 1 && r.rehydrated.LastFailoverTarget == "" && r.promotionArms == r.armsAtManagerStart:
		g.Shape = grantShapeRestartNoHistory
	}
}

// legacyGrantMsg is the operator's documented WARN line for an emergency
// promotion past an old primary whose sidecar may predate the operator
// lease (plans §4.4, log-schema.md), logged once per such old primary
// right after the promotion, with oldPrimary, candidate and path.
const legacyGrantMsg = "emergency failover: promoting past an old primary whose sidecar may predate the operator lease"

// legacyGrantNote is one legacyGrantMsg line, or (initiating) one
// `initiating failover` line with its oldPrimaries.
type legacyGrantNote struct {
	candidate, oldPrimary, path string
	initiating                  bool
	oldPrimaries                []string
	// demoting: a demotingMsg line (oldPrimary is the member added).
	demoting bool
	// seq is the cluster's SeqNow when the line was logged (0 without a
	// cluster): the events before it have a lower Seq.
	seq int
}

// demotingMsg is the operator's WARN line when it adds a member to its
// published demotion set, with oldPrimary.
const demotingMsg = "emergency failover: demoting the old primary before promoting; its sidecar fences it"

// initiatingFailoverMsg is the operator's INFO line before an emergency
// promotion's statements, with candidate and oldPrimaries (the members of
// its demotion).
const initiatingFailoverMsg = "initiating failover"

// pathDiedUnlogged labels a legacy grant whose process died between the
// grant and its legacy line (labelLegacyGrants).
const pathDiedUnlogged = "unlogged: the process died after the grant"

// legacyGrantTap is the trial logger's handler: it hands every record to
// the trial's handler and keeps the legacy grant lines, which label the
// grants they name (labelLegacyGrants).
type legacyGrantTap struct {
	inner slog.Handler
	notes *legacyGrantNotes
}

// legacyGrantNotes are the legacy grant lines logged since the last take.
// The `initiating failover` lines (INFO) are kept only with wantInitiating,
// which the trial sets when it runs with LegacyPossible, so other trials
// do not build every INFO record.
type legacyGrantNotes struct {
	mu             sync.Mutex
	notes          []legacyGrantNote
	wantInitiating bool
	// wrap-up P2: the attempt resolutions (INFO), kept once the trial has
	// an unread grant (armUnreadAttempts, emergency_attempt.go).
	wantResolutions atomic.Bool
	resolutions     []attemptResolution
	// seqNow stamps a demotingMsg line with the cluster's event sequence
	// (Cluster.SeqNow), so a demotion is ordered against the events of
	// its own poll (overriddenDemotion); nil leaves it 0.
	seqNow func() int
}

func (n *legacyGrantNotes) add(note legacyGrantNote) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.notes = append(n.notes, note)
}

func (n *legacyGrantNotes) take() []legacyGrantNote {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.notes
	n.notes = nil
	return out
}

var _ slog.Handler = (*legacyGrantTap)(nil)

func (h *legacyGrantTap) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn || (level >= slog.LevelInfo && (h.notes.wantInitiating || h.notes.wantResolutions.Load())) || h.inner.Enabled(ctx, level)
}

func (h *legacyGrantTap) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Message == attemptResolvedMsg && h.notes.wantResolutions.Load() { // wrap-up P2
		var res attemptResolution
		rec.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "attempt":
				res.id = a.Value.String()
			case "outcome":
				res.outcome = a.Value.String()
			}
			return true
		})
		h.notes.addResolution(res)
	}
	if rec.Message == initiatingFailoverMsg {
		note := legacyGrantNote{initiating: true}
		rec.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "candidate":
				note.candidate = a.Value.String()
			case "oldPrimaries":
				if v, ok := a.Value.Any().([]string); ok {
					note.oldPrimaries = append([]string(nil), v...)
				}
			}
			return true
		})
		h.notes.add(note)
	}
	if rec.Message == demotingMsg {
		note := legacyGrantNote{demoting: true}
		if h.notes.seqNow != nil {
			note.seq = h.notes.seqNow()
		}
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key == "oldPrimary" {
				note.oldPrimary = a.Value.String()
			}
			return true
		})
		h.notes.add(note)
	}
	if rec.Message == legacyGrantMsg {
		var note legacyGrantNote
		rec.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "candidate":
				note.candidate = a.Value.String()
			case "oldPrimary":
				note.oldPrimary = a.Value.String()
			case "path":
				note.path = a.Value.String()
			}
			return true
		})
		h.notes.add(note)
	}
	if !h.inner.Enabled(ctx, rec.Level) {
		return nil
	}
	return h.inner.Handle(ctx, rec)
}

func (h *legacyGrantTap) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &legacyGrantTap{inner: h.inner.WithAttrs(attrs), notes: h.notes}
}

func (h *legacyGrantTap) WithGroup(name string) slog.Handler {
	return &legacyGrantTap{inner: h.inner.WithGroup(name), notes: h.notes}
}

// labelLegacyGrants labels this poll's grants with the legacy lines the
// operator logged since the last poll: a grant of the operator's own on
// the candidate a line names is on the legacy path past the line's old
// primary. A line with no such grant is a label without a grant, which the
// operator must never log (LegacyLabelWithoutGrant).
//
// A process that dies between its grant and the line never logs it
// (crashOperatorMid). While a legacy sidecar is possible every member the
// gate proves is proven on the legacy path, so the grant of a process that
// died this poll is labelled from its `initiating failover` line: legacy
// past its oldPrimaries (pathDiedUnlogged). A live process must log the
// line itself: its grant is judged without one.
func (r *trialRunner) labelLegacyGrants(p int, grants []GrantRecord) []GrantRecord {
	if r.legacyNotes == nil {
		return grants
	}
	notes := r.legacyNotes.take()
	if len(notes) == 0 {
		return grants
	}
	logged := map[string]bool{}
	for _, n := range notes {
		if n.demoting {
			r.noteDemoted(n.oldPrimary, p, n.seq)
			continue
		}
		if !n.initiating {
			logged[n.candidate] = true
		}
	}
	var expanded []legacyGrantNote
	for _, n := range notes {
		if n.demoting {
			continue
		}
		if !n.initiating {
			expanded = append(expanded, n)
			continue
		}
		// wrap-up P2: a live process that never read its clear's answer
		// logs its line only when a later resolution commits
		// (answerUnread, emergency_attempt.go).
		unread := r.answerUnread(n.candidate, p)
		if !r.cfg.LegacyPossible || logged[n.candidate] || !(r.cluster.OperatorDead() || unread) {
			continue
		}
		path := pathDiedUnlogged
		if !r.cluster.OperatorDead() {
			path = pathAnswerUnread
		}
		for _, old := range n.oldPrimaries {
			expanded = append(expanded, legacyGrantNote{candidate: n.candidate, oldPrimary: old, path: path, initiating: true})
		}
	}
	for _, n := range expanded {
		labelled := false
		for i := range grants {
			g := &grants[i]
			if g.Site != n.candidate || (g.Actor != "" && g.Actor != ActorTM) || (g.Kind != EvSetRO && g.Kind != EvPromote) {
				continue
			}
			if g.Legacy == nil {
				g.Legacy = make(map[string]string)
			}
			g.Path, g.Legacy[n.oldPrimary] = grantPathLegacy, n.path
			r.cluster.labelGrant(g.Site, g.Seq, g.Path, g.Legacy)
			labelled = true
		}
		if !labelled && !n.initiating {
			r.violations = append(r.violations, Violation{
				Invariant: "LegacyLabelWithoutGrant",
				Poll:      p,
				Detail: fmt.Sprintf("the operator logged a legacy promotion of %s past %s (path %s) and no write grant of %s landed this poll",
					n.candidate, n.oldPrimary, n.path, n.candidate),
			})
		}
	}
	return grants
}

// labelGrant stamps the path label on the captured copy of the grant of
// site with event sequence seq.
func (c *Cluster) labelGrant(site string, seq int, path string, legacy map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, gs := range [][]GrantRecord{c.pollGrants, c.grants} {
		for i := range gs {
			if gs[i].Site == site && gs[i].Seq == seq {
				gs[i].Path, gs[i].Legacy = path, legacy
			}
		}
	}
}

// exemptWriter reports whether writer w (a site, or "site(old pod)") at g
// is one the operator promoted past on its labelled legacy path.
func (g GrantRecord) exemptWriter(w string) bool {
	if g.Path != grantPathLegacy {
		return false
	}
	_, ok := g.Legacy[strings.TrimSuffix(w, "(old pod)")]
	return ok
}

// demotion is one publication of a site's demotion: the poll and the
// cluster's event sequence (SeqNow) when the operator logged it.
type demotion struct{ poll, seq int }

// noteDemoted records that the operator published a demotion of site at
// poll p, at event sequence seq (its demotingMsg line).
func (r *trialRunner) noteDemoted(site string, p, seq int) {
	if r.demotions == nil {
		r.demotions = make(map[string][]demotion)
	}
	r.demotions[site] = append(r.demotions[site], demotion{poll: p, seq: seq})
}

// lastDemotionBefore returns the latest demotion of site published before
// the event with sequence seq (a demotion logged at SeqNow d precedes the
// events whose Seq is d or higher).
func (r *trialRunner) lastDemotionBefore(site string, seq int) (demotion, bool) {
	ds := r.demotions[site]
	for i := len(ds) - 1; i >= 0; i-- {
		if ds[i].seq <= seq {
			return ds[i], true
		}
	}
	return demotion{}, false
}

// overriddenDemotion reports whether writer w (a site) at grant g is
// writable because something outside the operator lifted it after the
// operator published its demotion: w's writable period at the grant began
// with an external read_only=0 (rogueWritable, a human's SUPER write;
// g.External, so no grant of the operator's on w since), and the last
// demotion of w the operator published before the grant was published
// before that write. A human lift of a demoted old primary overrides the
// operator: the sidecar takes a SUPER write that made its MySQL writable
// for a lift, drops its view and any fence it owed (FencingMonitor.rearm,
// by design) and asks the operator again before it fences
// (recheckOperatorAfterLift). The re-arm renews no lease since fix round
// 5 (codex F1): the lease runs from the operator's latest answer, never
// from the lift. But the human can lift again after every fence, so
// neither the gate nor the sidecar bounds the writes, and the gate's
// tolerance for a pod still writable within its fence budget and slack
// can meet them. Application users hold no SUPER (residual R1); this is
// the boundary of that residual, and it is not judged. An external write before the
// demotion is still judged: the site is a suspect then, and its writable
// observation reopens its proof.
//
// Everything it reads is ordered by event sequence against the grant
// (review 4, codex verify F9): an external write later in the grant's own
// poll, or one on a site that was writable already (which begins no
// writable period, so g.External does not hold it), excuses nothing, and
// neither does a demotion published after the grant.
func (r *trialRunner) overriddenDemotion(g GrantRecord, w string) bool {
	start, ok := g.External[w]
	if !ok || start.Kind != EvRogueWritable || start.Seq >= g.Seq {
		return false
	}
	d, demoted := r.lastDemotionBefore(w, g.Seq)
	return demoted && d.seq <= start.Seq
}

// unseenExternalWriter reports whether writer w (a site) at grant g is
// writable by an external write the granting operator process never saw:
// the residual of application and administrator writes (R1, plans §8:
// application users hold no SUPER, so only a human makes a read-only or
// fenced site writable, or a pod that boots without read_only). Exactly:
//
//   - w's current writable period began with an external write
//     (g.External: a rogueWritable or a writable boot, with no operator
//     grant on w since);
//   - no evidence that w answers writable reached the granting process
//     between that write and the issue of the grant's statement (an
//     operator actor's SQL read of w, or a sidecar report naming w or its
//     pod writable, the site's own or a peer's relay: g.Evidence). With
//     such evidence the operator granted beside a writer it knew of,
//     which is judged (a DST finding of the #394 work: the handoff's
//     abort, the planned rollback and the re-assert now check it right
//     before the grant, write_grant_evidence.go);
//   - the operator did not publish a demotion of w at or after that
//     write's poll and before the grant: a demoted site is a suspect
//     whose fence the gate must prove whatever made it writable, and an
//     external lift after its publication is overriddenDemotion's.
//
// What it covers is a site an external writer opened after the
// operator's last look at it: at a yield inside the grant's own sequence
// (the rogueAtYield actor), or while the site was cut off from the
// operator and from every peer whose sidecar could relay it. No check the
// operator makes before its grant can see such a writer. Old pods
// (ghostPod) are never exempt: the gate bounds them.
func (r *trialRunner) unseenExternalWriter(g GrantRecord, w string) bool {
	if strings.HasSuffix(w, "(old pod)") {
		return false
	}
	start, ok := g.External[w]
	if !ok {
		return false
	}
	if seq, seen := g.Evidence[w]; seen && seq > start.Seq {
		return false
	}
	if d, demoted := r.lastDemotionBefore(w, g.Seq); demoted && d.poll >= start.Poll {
		return false
	}
	return true
}

// checkGrants is invariant TwoWritersAtGrant for poll p: no grant that
// landed this poll ran past another writer on model truth, unless the
// operator labelled it legacy past that writer.
func (r *trialRunner) checkGrants(p int, grants []GrantRecord) {
	for _, g := range grants {
		if r.lastGrantPoll == nil {
			r.lastGrantPoll = make(map[string]int)
		}
		r.lastGrantPoll[g.Site] = p
		if g.Late && g.Path != grantPathLegacy && r.unreadAttemptOf(g.Site) {
			g.suspects, g.deferred = r.unexcusedWriters(g), true
			r.deferredGrants = append(r.deferredGrants, g)
			continue
		}
		r.judgeGrant(p, g)
	}
}

// unreadAttemptOf reports whether an unread grant of an emergency
// promotion attempt to site waits for its resolution (armUnreadAttempts).
func (r *trialRunner) unreadAttemptOf(site string) bool {
	s := r.attempts
	return s != nil && slices.ContainsFunc(s.unread, func(u *unreadArm) bool { return u.site == site })
}

// judgeDeferredGrants judges the Late grants checkGrants set aside whose
// attempt is resolved now, with the label the resolution's commit gave
// them (labelDeferredGrant), or every one of them when final (the trial's
// end): a grant still unlabelled then is judged without a label.
func (r *trialRunner) judgeDeferredGrants(final bool) {
	kept := r.deferredGrants[:0]
	for _, g := range r.deferredGrants {
		if !final && r.unreadAttemptOf(g.Site) {
			kept = append(kept, g)
			continue
		}
		r.judgeGrant(g.Poll, g)
	}
	r.deferredGrants = kept
}

// labelDeferredGrant stamps a late label (settleLateLegacyNotes) on the
// set-aside copy of the grant of site with event sequence seq.
func (r *trialRunner) labelDeferredGrant(site string, seq int, path string, legacy map[string]string) {
	for i := range r.deferredGrants {
		if g := &r.deferredGrants[i]; g.Site == site && g.Seq == seq {
			g.Path, g.Legacy = path, legacy
		}
	}
}

// unexcusedWriters returns the writers at grant g that neither an external
// lift of a demotion (overriddenDemotion) nor an external write the
// granting process never saw (unseenExternalWriter) excuses, read now.
func (r *trialRunner) unexcusedWriters(g GrantRecord) []string {
	var writers []string
	for _, w := range g.writersAtGrant() {
		if !r.overriddenDemotion(g, w) && !r.unseenExternalWriter(g, w) {
			writers = append(writers, w)
		}
	}
	return writers
}

// judgeGrant is TwoWritersAtGrant for grant g of poll p. A grant set aside
// (checkGrants) is judged on the writers its own poll left unexcused, with
// the legacy label it has now.
func (r *trialRunner) judgeGrant(p int, g GrantRecord) {
	suspects := g.suspects
	if !g.deferred {
		suspects = r.unexcusedWriters(g)
	}
	var writers []string
	for _, w := range suspects {
		if !g.exemptWriter(w) {
			writers = append(writers, w)
		}
	}
	if len(writers) == 0 {
		return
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
