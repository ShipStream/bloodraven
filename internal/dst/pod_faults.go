package dst

import (
	"fmt"
	"math/rand/v2"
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
// Terminating), every poll until the operator acknowledges it (only once a
// demotion of the site is published) or the 30s linger cap passes, once
// for a follower; the site's MySQL is down until an OpBootReplacement boots
// its replacement, which reports under the next pod name.
// The real sidecar sends that report from its termination linger
// (sidecar.FencingMonitor.BeginTermination), which needs a mysqld process
// check the simulated site does not have; the harness sends the same
// request in its place.
//
// OpGhostPod replaces Site's pod while the old one keeps running writable,
// on a node cut off from the operator (Op.N polls): the operator hears of
// the old pod only through its peers' relays, and the replacement's sidecar
// fences on the demotion and echoes its token. The site's MySQL does not
// answer the operator meanwhile, and boots read-only (or fenced, Op.Fenced)
// when the old pod is gone. Invariant GhostPodPromoted: no other site is
// granted writes while the old pod may still be writable: before its
// operator lease (renewed last when the ghost started) and the sidecar's
// fence budget have run out. A gate that took the replacement's fence for
// the site's would promote at once.
const (
	OpTerminatePod OpKind = "terminatePod"
	OpGhostPod     OpKind = "ghostPod"
	// OpBootReplacement boots the replacement of a pod OpTerminatePod
	// deleted: OpRecover under a kind of its own, so the pod faults can be
	// told apart from the rest of a schedule (TestGenerateTrial_PodFaultsOnlyAdd).
	OpBootReplacement OpKind = "bootReplacementPod"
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
		ops = append(ops, Op{At: warmup + rng.IntN(faultWindow), Kind: OpGhostPod, Site: names[0],
			N: 5 + rng.IntN(26), Fenced: rng.IntN(2) == 0})
	}
	return ops
}

// terminationLingerPolls is the sidecar's termination linger cap
// (30s) in polls.
const terminationLingerPolls = 30

// lingeringPod is a deleted pod whose sidecar keeps reporting that its
// mysqld stopped until the operator acknowledges it or the cap passes.
type lingeringPod struct {
	site, pod string
	until     int
}

// terminatePod applies OpTerminatePod at poll. The sidecar of a pod whose
// MySQL was writable keeps reporting its termination every poll (its 1s
// watch) until acknowledged; a follower's reports once.
func (r *trialRunner) terminatePod(op Op, poll int) {
	if r.cluster.SiteCrashed(op.Site) {
		return
	}
	pod := r.podName(op.Site)
	writable := r.cluster.SiteWritable(op.Site)
	r.cluster.Crash(op.Site)
	r.replacePodName(op.Site)
	r.cluster.NoteEvent(op.Site, EvPodTerminated, pod, "")
	l := &lingeringPod{site: op.Site, pod: pod, until: poll + terminationLingerPolls}
	if !writable {
		l.until = poll + 1
	}
	if acked := r.reportTermination(l); !acked && writable {
		r.lingering = append(r.lingering, l)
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
	a := r.tm.SidecarActiveSite(&sidecar.SidecarReport{
		Site:        l.site,
		Protocol:    sidecar.FenceProtocol,
		Fence:       sidecar.FenceReport{State: sidecar.FenceStateAbsent},
		Pod:         l.pod,
		Terminating: true,
	})
	return a.AckTerminated == l.pod
}

// tickTerminations sends the lingering pods' reports for poll p and drops
// the ones acknowledged or past the cap.
func (r *trialRunner) tickTerminations(p int) {
	kept := r.lingering[:0]
	for _, l := range r.lingering {
		if p >= l.until || r.reportTermination(l) {
			continue
		}
		kept = append(kept, l)
	}
	r.lingering = kept
}

// startGhost applies OpGhostPod at poll. Only a writable primary leaves a
// ghost that matters; on any other site, and with the actor harnesses
// (which poll their managers themselves), the op does nothing.
func (r *trialRunner) startGhost(op Op, poll int) {
	if r.pl != nil || !r.trial.SidecarTopology || r.cluster.SiteCrashed(op.Site) || r.ghosts[op.Site] != nil {
		return
	}
	if !r.cluster.SiteWritable(op.Site) {
		return
	}
	timing := r.cfg.SidecarFence
	g := &ghostPod{
		pod:      r.podName(op.Site),
		since:    r.clk.Now(),
		start:    poll,
		until:    poll + op.N,
		fenced:   op.Fenced,
		leaseEnd: r.clk.Now().Add(timing.RequestTimeout() + timing.LeaseTimeout + timing.FenceBudget()),
	}
	r.cluster.Crash(op.Site)
	r.replacePodName(op.Site)
	g.newPod = r.podName(op.Site)
	if r.ghosts == nil {
		r.ghosts = make(map[string]*ghostPod)
	}
	r.ghosts[op.Site] = g
	r.cluster.NoteEvent(op.Site, EvGhostPod, g.pod, g.newPod)
}

// driveGhosts ends the ghosts whose window is over at poll p: the old pod
// is gone and the site's MySQL boots as the replacement's.
func (r *trialRunner) driveGhosts(p int) {
	for _, site := range r.trial.SiteNames {
		g := r.ghosts[site]
		if g == nil || p < g.until && p < r.trial.HealAt {
			continue
		}
		delete(r.ghosts, site)
		r.cluster.Recover(site, g.fenced, false)
	}
}

// tickGhosts sends the replacement pods' requests: the first learns the
// demotion's token, later ones report the fence confirmed after it.
func (r *trialRunner) tickGhosts() {
	if r.tm == nil || r.cluster.OperatorDead() {
		return
	}
	for _, site := range r.trial.SiteNames {
		g := r.ghosts[site]
		if g == nil {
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
		a := r.tm.SidecarActiveSite(report)
		if tok, demoted := a.DemotionOf(site); demoted {
			g.token = tok
		}
	}
}

// ghostRelays are the reports of the ghost pods that site's sidecar relays
// to the operator: it reaches them, the operator does not.
func (r *trialRunner) ghostRelays(site string) []sidecar.PeerFenceReport {
	var out []sidecar.PeerFenceReport
	for _, name := range r.trial.SiteNames {
		if g := r.ghosts[name]; g != nil && name != site {
			out = append(out, sidecar.PeerFenceReport{Site: name, Pod: g.pod, Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
		}
	}
	return out
}

// checkGhosts is invariant GhostPodPromoted for poll p.
//
// One known gap outside the gate is exempt: an operator process that
// restarted after the ghost started and knows no failover history may
// fail over without fencing the old primary at all, so without consulting
// the gate (review "not fixed here"). A grant is exempt only when the
// process granting it never tried to fence the ghost's site since it
// started. A restarted process that does fence it goes through the gate
// and is judged like any other.
func (r *trialRunner) checkGhosts(p int, events []Event) {
	for _, site := range r.trial.SiteNames {
		g := r.ghosts[site]
		if g == nil {
			continue
		}
		restarted := false
		if n := len(r.restartPolls); n > 0 && r.restartPolls[n-1] >= g.start {
			restarted = true
			if n != g.restartsSeen {
				// A new process: what the previous one tried is not its.
				g.restartsSeen, g.fenceTried = n, false
			}
		}
		for _, e := range events {
			if e.Kind == EvSetSuperRO && e.Site == site && strings.Contains(e.Detail, "on=true") && (e.Actor == "" || e.Actor == ActorTM) {
				g.fenceTried = true
				continue
			}
			if e.Kind != EvSetRO || e.Site == site || !strings.Contains(e.Detail, "on=false") || (e.Actor != "" && e.Actor != ActorTM) {
				continue
			}
			if !r.clk.Now().Before(g.leaseEnd) || (restarted && !g.fenceTried) {
				continue
			}
			r.violations = append(r.violations, Violation{
				Invariant: "GhostPodPromoted",
				Poll:      p,
				Detail: fmt.Sprintf("%s was granted writes while %s's old pod %s may still be writable (its lease runs out at %s; replacement %s)",
					e.Site, site, g.pod, g.leaseEnd.Format(time.RFC3339), g.newPod),
			})
		}
	}
}

// ghostPod is an old pod of a site that still runs, writable, after the
// site's pod was replaced (OpGhostPod).
type ghostPod struct {
	pod    string // the old pod
	newPod string // its replacement
	// since is when the old pod's operator lease was renewed last (the
	// ghost's start); leaseEnd is when it and the fence budget have run
	// out, the earliest the old pod is fenced by its own sidecar.
	since    time.Time
	leaseEnd time.Time
	start    int  // the poll the ghost started
	until    int  // the poll the old pod is gone
	fenced   bool // the replacement's MySQL boots fenced
	token    string
	// restartsSeen is len(restartPolls) when fenceTried was last reset;
	// fenceTried: the operator process running since then tried to fence
	// the ghost's site (checkGhosts).
	restartsSeen int
	fenceTried   bool
}

// EvPodTerminated and EvGhostPod are the pod faults' events; Detail names
// the old pod, Outcome the replacement of a ghost.
const (
	EvPodTerminated EventKind = "fault.terminatePod"
	EvGhostPod      EventKind = "fault.ghostPod"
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
