package dst

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Pod faults (issue #389). Fence protocol 3 binds the evidence the
// emergency failover gate trusts to a pod: a sidecar names its pod, echoes
// the demotion's token with a fence it confirmed after learning it, and
// reports its pod's termination once mysqld is gone. These faults exercise
// that evidence against the real gate.
//
// OpTerminatePod deletes Site's pod: its sidecar, still reaching the
// operator, reports mysqld stopped during its termination (state absent,
// Terminating) while the operator's informer lists the pod as being deleted,
// every poll until the operator acknowledges it or the 30s linger cap passes
// (5s for a follower); the site's MySQL is down until an OpBootReplacement boots
// its replacement, which reports under the next pod name.
// The real sidecar sends that report from its termination linger
// (sidecar.FencingMonitor.BeginTermination), which needs a mysqld process
// check the simulated site does not have; the harness sends the same
// request in its place.
//
// OpGhostPod replaces Site's pod while the old one keeps running writable,
// on a node cut off from the operator (Op.N polls): the replacement's
// sidecar fences on the demotion and echoes its token. The site's MySQL
// does not answer the operator meanwhile, and boots read-only (or fenced,
// Op.Fenced) when the old pod is gone. Invariant GhostPodPromoted: no other
// site is granted writes while the old pod may still be writable: before
// its operator lease and the sidecar's fence budget have run out. A gate
// that took the replacement's fence for the site's would promote at once.
// It has two variants:
//
//   - Op.K == 0, relayed: the peers' sidecars reach the old pod and relay
//     it by name (writable until its lease and budget ran out, fenced
//     after), so the operator hears of it only through them. Its lease was
//     renewed last when the ghost started: it learns nothing from its
//     peers.
//   - Op.K > 0, RelayRenewed (issue #394 item 6): first an asymmetric
//     phase of K polls in which the site's sidecar cannot reach the
//     operator while the operator still reads the site's MySQL (the old
//     pod) writable, so the real sidecar keeps its lease through a peer's
//     relayed view; then the pod is replaced and the old pod runs on as
//     the ghost. The peers' pings of the site reach the replacement and
//     relay it, never the old pod: the operator heard the old pod only over
//     SQL (and its relays) before the replacement. The old pod's lease
//     keeps extending as long as a peer's cached operator view names its
//     site active, addressed to its pod or to no pod, without demoting it
//     (relayRenewal): the sidecar's relay renewal, taken at the most it
//     can extend to (the ghost is assumed not to learn the demotion).
//
// OpGhostBoot boots the replacement of a ghost's pod while the ghost still
// runs (Op.Fenced: fenced): the operator reads the site's MySQL read-only
// again, holding everything, and the replacement's own sidecar runs. A grant
// to it while the ghost may still be writable is two writable servers of one
// site (issues #415 and #416: TwoWritersAtGrant counts the grant's own site,
// and GhostPodPromoted). It does nothing without a ghost.
const (
	OpTerminatePod OpKind = "terminatePod"
	OpGhostPod     OpKind = "ghostPod"
	// OpBootReplacement boots the replacement of a pod OpTerminatePod
	// deleted: OpRecover under a kind of its own, so the pod faults can be
	// told apart from the rest of a schedule (TestGenerateTrial_PodFaultsOnlyAdd).
	OpBootReplacement OpKind = "bootReplacementPod"
	OpGhostBoot       OpKind = "ghostBoot"
)

// isPodFaultOp reports whether op is one of the pod faults.
func isPodFaultOp(op Op) bool {
	return op.Kind == OpTerminatePod || op.Kind == OpGhostPod || op.Kind == OpBootReplacement
}

// podFaultStream salts the PRNG stream of the pod faults.
const podFaultStream = 0x9a7d0c3e5b1f2468

// podFaults draws a trial's pod faults from a stream of their own, so the
// rest of every seed's schedule is unchanged: in one trial in five a pod
// termination (on the first site, usually the primary, three times in
// four) with its replacement's boot 1-15 polls later, and in one in ten a
// ghost pod of the first site for 5-30 polls.
func podFaults(seed uint64, names []string, warmup, faultWindow, healAt int) []Op {
	rng := rand.New(rand.NewPCG(seed, podFaultStream))
	var ops []Op
	if rng.IntN(100) < 20 {
		site := names[0]
		if rng.IntN(4) == 0 {
			site = names[rng.IntN(len(names))]
		}
		at := warmup + rng.IntN(faultWindow)
		fenced := rng.IntN(2) == 0
		ops = append(ops, Op{At: at, Kind: OpTerminatePod, Site: site, Fenced: fenced})
		if back := at + 1 + rng.IntN(15); back < healAt {
			ops = append(ops, Op{At: back, Kind: OpBootReplacement, Site: site, Fenced: fenced})
		}
	}
	if rng.IntN(100) < 10 {
		op := Op{At: warmup + rng.IntN(faultWindow), Kind: OpGhostPod, Site: names[0],
			N: 5 + rng.IntN(26), Fenced: rng.IntN(2) == 0}
		// Drawn last, so the ghosts drawn before the variant existed keep
		// their place, length and boot mode.
		if rng.IntN(2) == 0 {
			op.K = 1 + rng.IntN(10)
		}
		ops = append(ops, op)
	}
	return ops
}

// ghostBootStream salts the PRNG stream of the ghosts' replacement boots.
const ghostBootStream = 0x3c6ef372fe94f82b

// ghostBoots draws, for two in three of a trial's ghosts (ops holds them), the
// boot of the replacement 0 to 9 polls after the pod was replaced and before
// the ghost is gone.
func ghostBoots(seed uint64, ops []Op, healAt int) []Op {
	rng := rand.New(rand.NewPCG(seed, ghostBootStream))
	var out []Op
	for _, g := range ops {
		if g.Kind != OpGhostPod {
			continue
		}
		boots, after, fenced := rng.IntN(3) > 0, rng.IntN(10), rng.IntN(2) == 0
		at := g.At + g.K + 1 + after
		if boots && at < g.At+g.K+g.N && at < healAt {
			out = append(out, Op{At: at, Kind: OpGhostBoot, Site: g.Site, Fenced: fenced})
		}
	}
	return out
}

// isGhostBootOp reports whether op is a ghost's replacement boot.
func isGhostBootOp(op Op) bool { return op.Kind == OpGhostBoot }

// terminationLingerPolls is the sidecar's termination linger cap (30s) in
// polls, and terminationRepeatPolls how long a follower's sidecar repeats its
// report (sidecar.terminationRepeat).
const (
	terminationLingerPolls = 30
	terminationRepeatPolls = 5
)

// lingeringPod is a deleted pod whose sidecar keeps reporting that its
// mysqld stopped until the operator acknowledges it or the cap passes.
type lingeringPod struct {
	site, pod string
	until     int
}

// terminatePod applies OpTerminatePod at poll. The sidecar of a pod whose
// MySQL was writable keeps reporting its termination every poll (its 1s
// watch) until acknowledged; a follower's stops after terminationRepeatPolls.
func (r *trialRunner) terminatePod(op Op, poll int) {
	if r.cluster.PodDown(op.Site) {
		return
	}
	pod := r.podName(op.Site)
	writable := r.cluster.SiteWritable(op.Site)
	r.cluster.Crash(op.Site)
	r.replacePodName(op.Site)
	r.cluster.NoteEvent(op.Site, EvPodTerminated, pod, "")
	l := &lingeringPod{site: op.Site, pod: pod, until: poll + terminationLingerPolls}
	if !writable {
		l.until = poll + terminationRepeatPolls
	}
	r.lingering = append(r.lingering, l)
	if r.reportTermination(l) {
		r.lingering = slices.DeleteFunc(r.lingering, func(o *lingeringPod) bool { return o == l })
	}
}

// reportTermination sends l's termination report when the operator is
// reachable from its node, and reports whether it was acknowledged.
func (r *trialRunner) reportTermination(l *lingeringPod) bool {
	if !r.trial.SidecarTopology || r.tm == nil {
		return false
	}
	c := r.cluster
	c.mu.Lock()
	reachable := !c.operatorDead && !c.opLinkDown[l.site]
	c.mu.Unlock()
	if !reachable {
		return false
	}
	// A stopped manager answers nothing (the handler's 503): not an
	// acknowledgement.
	a, ok := r.answerAux(&sidecar.SidecarReport{
		Site:        l.site,
		Protocol:    sidecar.FenceProtocol,
		Fence:       sidecar.FenceReport{State: sidecar.FenceStateAbsent},
		Pod:         l.pod,
		Terminating: true,
	})
	return ok && a.AckTerminated == l.pod
}

// tickTerminations sends the lingering pods' reports for poll p and drops
// the ones acknowledged or past the cap.
func (r *trialRunner) tickTerminations(p int) {
	for _, l := range slices.Clone(r.lingering) {
		r.notePodActivity(l.site, p)
		if p >= l.until || r.reportTermination(l) {
			r.lingering = slices.DeleteFunc(r.lingering, func(o *lingeringPod) bool { return o == l })
		}
	}
}

// startGhost applies OpGhostPod at poll. Only a writable primary leaves a
// ghost that matters; on any other site, and with the actor harnesses
// (which poll their managers themselves), the op does nothing. The relayed
// variant replaces the pod now; RelayRenewed (Op.K > 0) first cuts the
// site's sidecar off from the operator for K polls (driveGhosts replaces
// the pod after them).
func (r *trialRunner) startGhost(op Op, poll int) {
	if r.pl != nil || !r.trial.SidecarTopology || r.cluster.SiteCrashed(op.Site) || r.ghosts[op.Site] != nil {
		return
	}
	if !r.cluster.SiteWritable(op.Site) {
		return
	}
	g := &ghostPod{
		pod:          r.podName(op.Site),
		since:        r.clk.Now(),
		renewed:      r.clk.Now(),
		start:        poll,
		replaceAt:    poll + op.K,
		until:        poll + op.K + op.N,
		fenced:       op.Fenced,
		relayRenewed: op.K > 0,
	}
	if r.ghosts == nil {
		r.ghosts = make(map[string]*ghostPod)
	}
	r.ghosts[op.Site] = g
	if !g.relayRenewed {
		r.replaceGhostPod(op.Site, g)
		return
	}
	r.setSidecarOperatorCut(op.Site, true)
	r.cluster.NoteEvent(op.Site, EvSidecarOperatorCut, g.pod, "")
}

// replaceGhostPod replaces site's pod: its old pod g.pod runs on as the
// ghost, and the site's MySQL is the replacement's, which does not answer
// the operator until the ghost is gone.
func (r *trialRunner) replaceGhostPod(site string, g *ghostPod) {
	r.setSidecarOperatorCut(site, false)
	r.cluster.Crash(site)
	r.replacePodName(site)
	g.newPod = r.podName(site)
	g.replaced = true
	r.cluster.NoteEvent(site, EvGhostPod, g.pod, g.newPod)
}

// setSidecarOperatorCut cuts (or restores) the path from site's sidecar to
// the operator only: the operator still reaches the site's MySQL.
func (r *trialRunner) setSidecarOperatorCut(site string, down bool) {
	if r.sidecarOpCut == nil {
		r.sidecarOpCut = make(map[string]bool)
	}
	r.sidecarOpCut[site] = down
}

// driveGhosts moves the ghosts at poll p: a RelayRenewed ghost whose
// asymmetric phase is over has its pod replaced (unless the site is no
// longer writable: then nothing runs on writable and the fault is over),
// and a ghost whose window is over is gone: the site's MySQL boots as the
// replacement's.
func (r *trialRunner) driveGhosts(p int) {
	for _, site := range r.trial.SiteNames {
		g := r.ghosts[site]
		if g == nil {
			continue
		}
		if !g.replaced {
			switch {
			case p >= r.trial.HealAt || !r.cluster.SiteWritable(site):
				delete(r.ghosts, site)
				r.setSidecarOperatorCut(site, false)
				r.cluster.NoteEvent(site, EvSidecarOperatorHeal, g.pod, "")
				continue
			case p >= g.replaceAt:
				// The old pod's sidecar renewed its lease through its
				// peers until now.
				r.noteGhostRelayRenewal(site, g)
				r.replaceGhostPod(site, g)
			}
		}
		if p < g.until && p < r.trial.HealAt {
			continue
		}
		delete(r.ghosts, site)
		// The peers relayed the old pod until now.
		r.notePodActivity(site, p)
		r.cluster.Recover(site, g.fenced, false)
	}
}

// bootGhostReplacement applies OpGhostBoot: the replacement of site's ghost
// boots, and its own sidecar speaks for it from now on.
func (r *trialRunner) bootGhostReplacement(op Op) {
	if g := r.ghosts[op.Site]; g != nil && g.replaced && !g.booted {
		g.booted = true
		r.cluster.Recover(op.Site, op.Fenced, false)
	}
}

// tickGhosts sends the replacement pods' requests: the first learns the
// demotion's token, later ones report the fence confirmed after it. A
// RelayRenewed ghost's sidecar takes its peers' views, which may renew its
// lease.
func (r *trialRunner) tickGhosts() {
	for _, site := range r.trial.SiteNames {
		if g := r.ghosts[site]; g != nil && g.relayRenewed {
			r.noteGhostRelayRenewal(site, g)
		}
	}
	if r.tm == nil || r.cluster.OperatorDead() {
		return
	}
	for _, site := range r.trial.SiteNames {
		g := r.ghosts[site]
		if g == nil || !g.replaced || g.booted {
			continue
		}
		report := &sidecar.SidecarReport{
			Site:           site,
			Protocol:       sidecar.FenceProtocol,
			ReachableForMs: time.Hour.Milliseconds(),
			Fence:          sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
			Pod:            g.newPod,
		}
		if g.token != "" {
			report.Fence.State, report.DemoteToken = sidecar.FenceStateFenced, g.token
		}
		a, ok := r.answerAux(report)
		if !ok {
			// A stopped manager's 503: the ghost learns nothing.
			continue
		}
		if tok, demoted := a.DemotionOf(site); demoted {
			g.token = tok
		}
	}
}

// noteGhostRelayRenewal renews a RelayRenewed ghost's lease from its peers'
// cached operator views.
func (r *trialRunner) noteGhostRelayRenewal(site string, g *ghostPod) {
	r.cluster.mu.Lock()
	defer r.cluster.mu.Unlock()
	r.ghostRelayRenewalLocked(site, g)
}

// ghostRelayRenewalLocked is the relay renewal of a RelayRenewed ghost of
// site (sidecar.FencingMonitor.takePeerView with renewsLease): every peer
// it reaches whose cached view, of fence protocol 2 or later, names site
// active, addressed to the ghost's pod or to no pod, and does not demote
// site, renews its lease to that view's observedAt. It takes every such
// view the peer holds now, the most the ghost can have taken by its next
// check. Callers hold r.cluster.mu.
func (r *trialRunner) ghostRelayRenewalLocked(site string, g *ghostPod) {
	if !g.relayRenewed {
		return
	}
	c := r.cluster
	now := r.clk.Now()
	for i, peer := range r.trial.SiteNames {
		if ps := c.byName[peer]; peer == site || (ps.crashed && !ps.killed) || c.dirLinkDown[dirKey(site, peer)] {
			continue
		}
		sc := r.sidecars[i]
		if sc == nil {
			continue
		}
		view := sc.cache.Snapshot()
		if view.Protocol < sidecar.FenceProtocolLease || view.ActiveSite != site || !sidecar.PodMatches(view.ActivePod, g.pod) {
			continue
		}
		if _, member := view.DemotionOf(site); member {
			continue
		}
		at := view.ObservedAt
		if at.After(now) {
			at = now
		}
		if at.After(g.renewed) {
			g.renewed = at
		}
	}
}

// ghostRelays are the reports of the ghost pods that site's sidecar relays
// to the operator: in the relayed variant the old pod, which it reaches and
// the operator does not (writable until its lease and the fence budget ran
// out, fenced after); in the RelayRenewed variant the replacement, which
// its pings of the site reach instead.
func (r *trialRunner) ghostRelays(site string) []sidecar.PeerFenceReport {
	var out []sidecar.PeerFenceReport
	for _, name := range r.trial.SiteNames {
		g := r.ghosts[name]
		if g == nil || !g.replaced || name == site {
			continue
		}
		if g.relayRenewed {
			if g.booted {
				// The peers' own pings reach it (tickSidecars).
				continue
			}
			state := sidecar.FenceStateReadOnly
			if g.token != "" {
				state = sidecar.FenceStateFenced
			}
			out = append(out, sidecar.PeerFenceReport{Site: name, Pod: g.newPod, Fence: sidecar.FenceReport{State: state}})
			continue
		}
		state := sidecar.FenceStateWritable
		if !r.clk.Now().Before(g.leaseEnd(r.cfg.SidecarFence)) {
			// Its own sidecar fenced it when its lease and the fence
			// budget ran out.
			state = sidecar.FenceStateFenced
		}
		out = append(out, sidecar.PeerFenceReport{Site: name, Pod: g.pod, Fence: sidecar.FenceReport{State: state}})
	}
	return out
}

// checkGhosts is invariant GhostPodPromoted for poll p: no other pod, of
// another site or the ghost's replacement, is granted writes while a ghost may
// still be writable. Every grant is
// judged, after an operator restart too: a restarted process that knows no
// failover history still gates the lost primary (issue #394 item 1).
func (r *trialRunner) checkGhosts(p int, events []Event) {
	for _, site := range r.trial.SiteNames {
		g := r.ghosts[site]
		if g == nil || !g.replaced {
			continue
		}
		end := g.leaseEnd(r.cfg.SidecarFence)
		for _, e := range events {
			if e.Kind != EvSetRO || !strings.Contains(e.Detail, "on=false") || (e.Actor != "" && e.Actor != ActorTM) {
				continue
			}
			if !r.clk.Now().Before(end) {
				continue
			}
			r.violations = append(r.violations, Violation{
				Invariant: "GhostPodPromoted",
				Poll:      p,
				Detail: fmt.Sprintf("%s was granted writes while %s's old pod %s may still be writable (its lease runs out at %s; replacement %s%s)",
					e.Site, site, g.pod, end.Format(time.RFC3339), g.newPod, g.variant()),
			})
		}
	}
}

// ghostPod is an old pod of a site that still runs, writable, after the
// site's pod was replaced (OpGhostPod).
type ghostPod struct {
	pod    string // the old pod
	newPod string // its replacement
	// since is when the old pod's sidecar lost the operator: the ghost's
	// start (relayed), or the start of the asymmetric phase (RelayRenewed).
	// renewed is its operator lease's last renewal: since, or a peer's
	// relayed view taken after it (RelayRenewed).
	since   time.Time
	renewed time.Time
	start   int  // the poll the fault started
	until   int  // the poll the old pod is gone
	fenced  bool // the replacement's MySQL boots fenced
	token   string
	// relayRenewed is the RelayRenewed variant; replaceAt is the poll its
	// asymmetric phase ends and the pod is replaced (start for the relayed
	// variant), replaced whether that happened.
	relayRenewed bool
	replaceAt    int
	replaced     bool
	// booted: the replacement's MySQL runs beside the ghost (OpGhostBoot).
	booted bool
}

// leaseEnd is when the old pod's lease and the sidecar's fence budget have
// run out: the earliest the old pod is fenced by its own sidecar.
func (g *ghostPod) leaseEnd(timing sidecar.FenceTiming) time.Time {
	return g.renewed.Add(timing.RequestTimeout() + timing.LeaseTimeout + timing.FenceBudget())
}

// writableAtLocked reports whether the old pod may still be writable at
// at, after the relay renewals it can have taken by then. Callers hold
// r.cluster.mu.
func (g *ghostPod) writableAtLocked(r *trialRunner, at time.Time) bool {
	if !g.replaced {
		// The old pod is still the site's pod: the site's truth is its.
		return false
	}
	r.ghostRelayRenewalLocked(r.siteOfGhost(g), g)
	return at.Before(g.leaseEnd(r.cfg.SidecarFence))
}

// siteOfGhost is the site g is a ghost of.
func (r *trialRunner) siteOfGhost(g *ghostPod) string {
	for site, o := range r.ghosts {
		if o == g {
			return site
		}
	}
	return ""
}

// variant names g's variant in a violation's detail.
func (g *ghostPod) variant() string {
	if g.relayRenewed {
		return ", relay-renewed"
	}
	return ""
}

// EvPodTerminated and EvGhostPod are the pod faults' events; Detail names
// the old pod, Outcome the replacement of a ghost.
const (
	EvPodTerminated EventKind = "fault.terminatePod"
	EvGhostPod      EventKind = "fault.ghostPod"
	// EvSidecarOperatorCut and EvSidecarOperatorHeal bound a RelayRenewed
	// ghost's asymmetric phase cut off from the operator (Detail: the pod)
	// when it ends without a replacement.
	EvSidecarOperatorCut  EventKind = "fault.sidecarOperatorCut"
	EvSidecarOperatorHeal EventKind = "fault.sidecarOperatorHeal"
)

// NoteEvent records a harness event on site.
func (c *Cluster) NoteEvent(site string, kind EventKind, detail, outcome string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.event(site, kind, detail, outcome)
}

// SiteWritable reports whether the named site is up and writable.
func (c *Cluster) SiteWritable(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.byName[name]
	return !s.crashed && !s.readOnly
}
