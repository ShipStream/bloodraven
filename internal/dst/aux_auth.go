package dst

import (
	"context"
	"fmt"
	"math/rand/v2"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Authenticated sidecar reports. The operator's handler authenticates each
// /active-site report (internal/auxauth) and passes the gate an AuxRequest;
// the simulation stands in for the verifier:
//
//   - A simulated sidecar's report is accepted: its pod's token is valid
//     and bound to it. The verifier caches the reviewed identity
//     (auxState.cached, by pod), so a report keeps being accepted during a
//     TokenReview outage once its pod's token was reviewed. The cache is
//     the process's: an operator restart or a leader change (a new
//     process here) starts it empty, a manager replaced in the process
//     keeps it.
//   - OpAuthOutage: TokenReviews fail (unverifiable) until OpAuthHeal or
//     heal-all. The cache stays as it is (K=0, warm), or is lost (K=1,
//     cold: an operator restart, or the tokens rotated). A report whose
//     pod is not cached is not accepted; it comes from its own pod's IP, so
//     the gate marks the pod unverifiedModern. Evidence-dependent
//     promotions wait; the operator's own SQL fence still promotes.
//   - OpForgeReports: for N polls an attacker on the pod network (out of
//     every group pod) sends forged reports before each simulated
//     sidecar's request: a termination echoing the demotion's token (read
//     off any answer), a fence with the token, a witness relay, and a
//     writable report, each naming the pod of a site. The verifier rejects
//     them (no token, or one bound to another pod). Invariant
//     ForgedReportCounted: no forged report is accepted or acknowledged as
//     a termination; the rest of the checker proves none of them moved a
//     verdict (TwoWritersAtGrant, GhostPodPromoted, ...).
const (
	OpAuthOutage   OpKind = "authOutage"
	OpAuthHeal     OpKind = "authHeal"
	OpForgeReports OpKind = "forgeReports"
)

// auxAuthFaultStream salts the PRNG stream of the authentication faults.
const auxAuthFaultStream = 0x5ec0a0a7e4b1d6c3

// attackerAddr is the forged reports' client address: no pod of the group.
const attackerAddr = "10.66.0.9"

// auxAuthFaults draws a trial's authentication faults from a stream of
// their own, so the rest of every seed's schedule is unchanged: in one
// trial in five a forging attacker for 5-30 polls, and in one in six a
// TokenReview outage (cold in half of them), healed 3-20 polls later
// three times in four (heal-all ends the rest).
func auxAuthFaults(seed uint64, names []string, warmup, faultWindow, healAt int) []Op {
	rng := rand.New(rand.NewPCG(seed, auxAuthFaultStream))
	var ops []Op
	if rng.IntN(100) < 20 {
		ops = append(ops, Op{At: warmup + rng.IntN(faultWindow), Kind: OpForgeReports, Site: names[rng.IntN(len(names))], N: 5 + rng.IntN(26)})
	}
	if rng.IntN(100) < 17 {
		at := warmup + rng.IntN(faultWindow)
		ops = append(ops, Op{At: at, Kind: OpAuthOutage, K: rng.IntN(2)})
		if rng.IntN(4) != 0 {
			if h := at + 3 + rng.IntN(18); h < healAt {
				ops = append(ops, Op{At: h, Kind: OpAuthHeal})
			}
		}
	}
	return ops
}

// isAuxAuthOp reports whether op is one of the authentication faults.
func isAuxAuthOp(op Op) bool {
	return op.Kind == OpAuthOutage || op.Kind == OpAuthHeal || op.Kind == OpForgeReports
}

// auxState is the trial runner's model of the operator's verifier.
type auxState struct {
	// outage: TokenReviews fail.
	outage bool
	// cached are the pods whose token the verifier has reviewed.
	cached map[string]bool
	// forgeUntil is the first poll after the attacker's window; forgeSite
	// is the site it starts with.
	forgeUntil int
	forgeSite  string
	// forged counts the forged reports sent (the test's evidence that the
	// attacker ran).
	forged int
}

// forgetProcess is an operator restart or leader change: the new
// process's verifier has reviewed no token. An outage in progress stays
// (it is the API's, not the process's), and so does the attacker.
func (a *auxState) forgetProcess() { a.cached = nil }

// applyAuxAuthOp applies an authentication fault at poll.
func (r *trialRunner) applyAuxAuthOp(op Op, poll int) {
	switch op.Kind {
	case OpAuthOutage:
		r.aux.outage = true
		if op.K == 1 {
			r.aux.cached = nil
		}
	case OpAuthHeal:
		r.aux.outage = false
	case OpForgeReports:
		r.aux.forgeUntil = poll + op.N
		r.aux.forgeSite = op.Site
	}
}

// healAuxAuth ends the outage and the attacker at heal-all.
func (r *trialRunner) healAuxAuth() {
	r.aux.outage = false
	r.aux.forgeUntil = 0
}

// auxRequestFor is how the operator's handler passes a simulated
// sidecar's request to the gate: accepted unless TokenReviews fail and its
// pod's token was never reviewed; a request without a report from its own
// pod's IP.
func (r *trialRunner) auxRequestFor(report *sidecar.SidecarReport) controller.AuxRequest {
	// The verifier lists the group before authenticating the report.
	// A legacy or rejected request still carries the API's pod names.
	listed := r.listedPods()
	if report == nil {
		return controller.AuxRequest{Reason: sidecar.RejectNoReport, Listed: listed}
	}
	req := controller.AuxRequest{Remote: "sim:" + report.Pod, RemotePod: report.Pod, Listed: listed}
	if report.Pod == "" {
		// A report that names no pod cannot be bound to one.
		req.Reason = sidecar.RejectPodMismatch
		return req
	}
	if r.aux.outage && !r.aux.cached[report.Pod] {
		req.Reason = sidecar.RejectUnverifiable
		return req
	}
	if r.aux.cached == nil {
		r.aux.cached = make(map[string]bool)
	}
	r.aux.cached[report.Pod] = true
	req.Accepted = true
	return req
}

// listedPods is the group's pods as the operator's informer lists them: every
// site's current pod, a deleted one until its sidecar stopped reporting, and a
// ghost, which its lost node keeps terminating.
func (r *trialRunner) listedPods() []controller.ListedPod {
	var out []controller.ListedPod
	for _, site := range r.trial.SiteNames {
		out = append(out, controller.ListedPod{Name: r.podName(site), Site: site})
		if g := r.ghosts[site]; g != nil && g.replaced {
			out = append(out, controller.ListedPod{Name: g.pod, Site: site, Ending: true})
		}
	}
	for _, l := range r.lingering {
		out = append(out, controller.ListedPod{Name: l.pod, Site: l.site, Ending: true})
	}
	for i := range out {
		// Pod names in the model include the incarnation.
		out[i].UID = types.UID("sim:" + out[i].Name)
	}
	return out
}

// Use the model's pod population, including live ghosts and terminating
// processes. A partition or an unavailable API never removes a pod.
func (r *trialRunner) podGone(ctx context.Context, pod string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if r.cluster.OperatorDead() || r.aux.outage {
		return false, errStoreReadDown
	}
	if r.pl != nil {
		s := r.pl.store
		s.mu.Lock()
		down := s.readOutage > 0
		s.mu.Unlock()
		if down {
			return false, errStoreReadDown
		}
	}
	for _, p := range r.listedPods() {
		if p.Name == pod {
			return false, nil
		}
	}
	return true, nil
}

// answerAux answers a simulated sidecar's report as the operator's handler
// would: authenticated (auxRequestFor), then answered.
func (r *trialRunner) answerAux(report *sidecar.SidecarReport) (sidecar.ActiveSiteAnswer, bool) {
	a, ok := r.tm.AnswerActiveSiteFrom(report, r.auxRequestFor(report))
	if a.ActiveSite != "" && a.ActivePod == "" {
		r.noteUnaddressedAnswer(a.ActiveSite)
	}
	return a, ok
}

// forgeReports sends the attacker's forged reports while its window lasts,
// at poll: before each simulated sidecar's request, so they interleave
// with the real ones.
func (r *trialRunner) forgeReports(poll int) {
	if r.tm == nil || poll >= r.aux.forgeUntil {
		return
	}
	// Any caller gets the answer, the demotion tokens included.
	peek, ok := r.tm.AnswerActiveSiteFrom(nil, controller.AuxRequest{Remote: attackerAddr, Reason: sidecar.RejectNoReport})
	if !ok {
		return
	}
	sites := append([]string{r.aux.forgeSite}, r.trial.SiteNames...)
	seen := map[string]bool{}
	for _, site := range sites {
		if seen[site] {
			continue
		}
		seen[site] = true
		pod := r.podName(site)
		token := ""
		for _, d := range peek.Demotes {
			if d.Site == site {
				token = d.Token
			}
		}
		other := r.trial.SiteNames[0]
		if other == site && len(r.trial.SiteNames) > 1 {
			other = r.trial.SiteNames[1]
		}
		forged := []*sidecar.SidecarReport{
			// Its termination, echoing the demotion's token.
			{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: 3_600_000,
				Fence: sidecar.FenceReport{State: sidecar.FenceStateKilled}, DemoteToken: token, Terminating: true},
			// Its fence, confirmed after it learned the demotion.
			{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: 3_600_000,
				Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}, DemoteToken: token},
			// A witness: another site's sidecar relaying it fenced.
			{Site: other, Pod: r.podName(other), Protocol: sidecar.FenceProtocol, ReachableForMs: 3_600_000,
				Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly},
				Peers: []sidecar.PeerFenceReport{{Site: site, Pod: pod, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}}}},
			// Writable, to block or reopen a verdict.
			{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, ReachableForMs: 3_600_000,
				Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}},
		}
		for i, rep := range forged {
			// Alternate the verifier's two verdicts on a forged report: no
			// token at all, and a valid token of another pod.
			reason := sidecar.RejectNoToken
			if i%2 == 1 {
				reason = sidecar.RejectPodMismatch
			}
			r.aux.forged++
			a, ok := r.tm.AnswerActiveSiteFrom(rep, controller.AuxRequest{Remote: attackerAddr, Reason: reason})
			if ok && (a.Accepted || a.AckTerminated != "") {
				r.violations = append(r.violations, Violation{Invariant: "ForgedReportCounted", Poll: poll,
					Detail: fmt.Sprintf("a forged report of %s/%s (%s) was answered accepted=%v ackTerminated=%q", site, pod, rep.Fence.State, a.Accepted, a.AckTerminated)})
			}
		}
	}
}
