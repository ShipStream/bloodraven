package controller

import (
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

// verify F1: a member of the demotion that is the candidate of an
// unresolved emergency promotion attempt is proven fenced only by evidence
// that no session of the attempt runs any more: its sidecar ended the
// promotion sessions before the proof it echoes the token with, or mysqld
// is gone. A plain token proof (a sidecar from before the report), a fence
// confirmed after the demotion without a token, and a relay prove nothing
// for it; for any other member they still do.
func TestFenceGate_AttemptCandidateNeedsThePromotionSessionsEnded(t *testing.T) {
	for _, tc := range []struct {
		name      string
		candidate bool
		r         podReport
		withToken bool
		proven    bool
	}{
		{name: "candidate, token proof without the report", candidate: true, r: podReport{state: sidecar.FenceStateFenced}, withToken: true},
		{name: "candidate, token proof with the sessions ended", candidate: true, r: podReport{state: sidecar.FenceStateFenced, promoEnded: true}, withToken: true, proven: true},
		{name: "candidate, killed with the token", candidate: true, r: podReport{state: sidecar.FenceStateKilled}, withToken: true, proven: true},
		{name: "candidate, fenced after the demotion without a token", candidate: true, r: podReport{state: sidecar.FenceStateFenced}},
		{name: "candidate, terminated", candidate: true, r: podReport{state: sidecar.FenceStateAbsent, terminating: true}, withToken: true, proven: true},
		{name: "not a candidate, token proof without the report", r: podReport{state: sidecar.FenceStateFenced}, withToken: true, proven: true},
		{name: "not a candidate, fenced after the demotion without a token", r: podReport{state: sidecar.FenceStateFenced}, proven: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			if tc.candidate {
				tm.mu.Lock()
				tm.attempt.tracked = map[string]*trackedAttempt{"a1": {a: EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared,
					Candidate: AttemptCandidate{Site: "dc1"}}}}
				tm.mu.Unlock()
			}
			tm.publishDemotion([]string{"dc1"}, "dc2")
			token := currentToken(t, tm)
			// Past the request-timeout margin, so a report without a token
			// is confirmed after the demotion.
			clk.Advance(30 * time.Second)
			r := tc.r
			r.site, r.pod = "dc1", oldPod
			if tc.withToken {
				r.token = token
			}
			r.ask(tm)
			if p := tm.oldPrimaryFenceProof("dc1"); p.proven != tc.proven {
				t.Fatalf("proof %+v, want proven=%v", p, tc.proven)
			}
		})
	}
}
