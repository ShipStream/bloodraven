package dst

import (
	"strings"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// OpStaleAnswerAtLift models a sidecar's /active-site request that the
// operator answers just before it withdraws the site's demotion and lifts
// its fence, and whose answer the sidecar reads after the lift: at the
// operator's next promotion-claimed yield for Site (a re-assert or a
// promotion of it, before the withdrawal), the harness has the operator
// answer the site's sidecar as of its last request, and hands that answer
// to the sidecar's next request instead of a fresh one. The sidecar then
// holds its own membership and reads MySQL writable in the same tick: the
// sidecar's recheck after a lift (FencingMonitor.recheckOperatorAfterLift)
// must ask again and not fence on the stale membership (V6). Hand trials
// only; no schedule generator draws it.
const OpStaleAnswerAtLift OpKind = "staleAnswerAtLift"

// liftRecheck is the trial runner's state for OpStaleAnswerAtLift.
type liftRecheck struct {
	// armed are the sites whose next promotion-claimed yield captures an
	// answer.
	armed map[string]bool
	// lastReports are the reports each site's sidecar sent last.
	lastReports map[string]sidecar.SidecarReport
	// stale are the captured answers, by site, not yet delivered.
	stale map[string]sidecar.ActiveSiteAnswer
	// servedAt are the polls the captured answers were delivered at;
	// overLift counts those delivered while the site's MySQL was writable
	// (the lift came before the sidecar's read).
	servedAt []int
	overLift int
	// requests counts each site's /active-site requests by poll, in
	// capture mode only (TrialResult.ActiveSiteRequests).
	requests map[string]map[int]int
}

// usesStaleAnswerAtLift reports whether t schedules OpStaleAnswerAtLift.
func (t Trial) usesStaleAnswerAtLift() bool {
	for _, op := range t.ActiveOps() {
		if op.Kind == OpStaleAnswerAtLift {
			return true
		}
	}
	return false
}

// armStaleAnswer arms OpStaleAnswerAtLift for site.
func (r *trialRunner) armStaleAnswer(site string) {
	if r.lift.armed == nil {
		r.lift.armed = make(map[string]bool)
	}
	r.lift.armed[site] = true
}

// noteSidecarReport records the report site's sidecar sent.
func (r *trialRunner) noteSidecarReport(site string, report *sidecar.SidecarReport) {
	if report == nil {
		return
	}
	if r.lift.lastReports == nil {
		r.lift.lastReports = make(map[string]sidecar.SidecarReport)
	}
	rep := *report
	rep.Peers = append([]sidecar.PeerFenceReport(nil), report.Peers...)
	r.lift.lastReports[site] = rep
}

// onLiftYield captures the stale answer at the operator's
// promotion-claimed yield for an armed site. No lock is held at a yield.
func (r *trialRunner) onLiftYield(point string) {
	site, ok := strings.CutPrefix(point, controller.YieldPromotionClaimedForSim+":")
	if !ok || !r.lift.armed[site] || r.tm == nil {
		return
	}
	report, ok := r.lift.lastReports[site]
	if !ok {
		return
	}
	// The request was sent now: the operator records it and answers.
	answer, ok := r.tm.AnswerActiveSite(&report)
	if !ok {
		return
	}
	if _, member := answer.DemotionOf(site); !member {
		// Nothing stale to deliver: the operator does not demote the
		// site, so a withdrawal cannot race this answer.
		return
	}
	delete(r.lift.armed, site)
	if r.lift.stale == nil {
		r.lift.stale = make(map[string]sidecar.ActiveSiteAnswer)
	}
	r.lift.stale[site] = answer
}

// takeStaleAnswer returns the captured answer for site's sidecar, once.
func (r *trialRunner) takeStaleAnswer(site string) (sidecar.ActiveSiteAnswer, bool) {
	a, ok := r.lift.stale[site]
	if !ok {
		return sidecar.ActiveSiteAnswer{}, false
	}
	delete(r.lift.stale, site)
	r.lift.servedAt = append(r.lift.servedAt, r.cluster.Poll())
	for _, tr := range r.cluster.Truth() {
		if tr.Name == site && tr.Writable() {
			r.lift.overLift++
		}
	}
	return a, true
}

// countRequest counts one /active-site request of site's sidecar (capture
// mode only): a sidecar that rechecks after a lift asks twice in one tick.
func (r *trialRunner) countRequest(site string) {
	if r.lift.requests == nil {
		return
	}
	if r.lift.requests[site] == nil {
		r.lift.requests[site] = make(map[int]int)
	}
	r.lift.requests[site][r.cluster.Poll()]++
}
