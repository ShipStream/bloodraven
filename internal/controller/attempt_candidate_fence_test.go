package controller

import (
	"strings"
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

// Fix round 3, verify F1: a member that is the candidate of an unresolved
// attempt and is proven by a time bound (here its lease, with the peer's
// sidecar as witness) waits until its running sidecar must have ended the
// attempt's sessions after their clears could last be evaluated: the
// attempt's clearsDeadAt plus sidecar.FenceTiming.PromotionSessionEndBound
// and the gate's slack. A clear the server evaluated in time and that
// stalled is gone by then, or was installed and fenced. Any other member
// is proven at its lease bound as before.
func TestFenceGate_AttemptCandidateLeaseBoundWaitsForTheSessionsEnd(t *testing.T) {
	for _, candidate := range []bool{false, true} {
		t.Run(map[bool]string{false: "not a candidate", true: "candidate"}[candidate], func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			dead := clk.Now().Add(40 * time.Second)
			if candidate {
				tm.mu.Lock()
				tm.attempt.tracked = map[string]*trackedAttempt{"a1": {a: EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared,
					Candidate: AttemptCandidate{Site: "dc1"}}, clearsDeadAt: dead}}
				tm.mu.Unlock()
			}
			tm.publishDemotion([]string{"dc1"}, "dc2")
			tm.fence.mu.Lock()
			since := memberAddedLocked(tm, "dc1")
			tm.fence.mu.Unlock()
			leaseAt := since.Add(gateTiming.RequestTimeout() + gateTiming.LeaseTimeout + gateTiming.FenceBudget() + fenceGateSlack)
			endAt := dead.Add(gateTiming.PromotionSessionEndBound() + fenceGateSlack)
			if !endAt.After(leaseAt) {
				t.Fatalf("fixture: the sessions' end %s does not follow the lease bound %s", endAt, leaseAt)
			}
			var provenAt time.Time
			for clk.Now().Before(endAt.Add(5 * time.Second)) {
				clk.Advance(time.Second)
				// The emergency path refreshes the publication while it waits.
				tm.publishDemotion([]string{"dc1"}, "dc2")
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
					provenAt = clk.Now()
					break
				}
			}
			switch {
			case provenAt.IsZero():
				t.Fatalf("dc1 never proven (until %s): %+v", clk.Now(), tm.oldPrimaryFenceProof("dc1"))
			case candidate && provenAt.Before(endAt):
				t.Fatalf("the attempt's candidate was proven at %s by its lease, before its sidecar must have ended the attempt's sessions (%s)", provenAt, endAt)
			case !candidate && provenAt.After(leaseAt.Add(2*time.Second)):
				t.Fatalf("dc1 proven at %s, long after its lease bound %s", provenAt, leaseAt)
			}
		})
	}
}

// Fix round 5, opus F1: while the operator's own resolution found the
// attempt's session still listed after its KILL on the attempt's boot, no
// time bound proves the candidate fenced: not its lease with a witness,
// not "no pod heard", not the legacy deadline. Every one of them assumes
// a sidecar that ends the session, and the operator has just read the
// session alive (its sidecar may be crash looping or cut off). Only a pod
// proof does: a token proof with the promotion sessions ended, or mysqld
// stopped. A resolution that reads the session gone restores the time
// bounds.
func TestFenceGate_AttemptCandidateWithAListedSessionNeedsAPodProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
		// heard: the candidate's pod was heard (else no pod of it is).
		heard bool
	}{
		{name: "lease with a witness", heard: true},
		{name: "no pod heard"},
		{name: "legacy deadline", legacy: true, heard: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			if tc.legacy {
				tm.NoteLegacyEvidence(LegacyEvidence{Evidence: true})
				if !tm.legacyPossible() {
					t.Fatal("setup: no legacy sidecar is possible")
				}
			}
			ta := &trackedAttempt{a: EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared,
				Candidate: AttemptCandidate{Site: "dc1"}}, clearsDeadAt: clk.Now().Add(-time.Minute)}
			tm.mu.Lock()
			tm.attempt.tracked = map[string]*trackedAttempt{"a1": ta}
			tm.mu.Unlock()
			if tc.heard {
				podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly}.ask(tm)
			}
			// The resolution KILLed the session and found it still listed.
			ta.mu.Lock()
			ta.sessionListedSince = clk.Now()
			ta.mu.Unlock()
			tm.publishDemotion([]string{"dc1"}, "dc2")
			token := currentToken(t, tm)
			if !tc.heard {
				// The pod heard before the window is pruned: past the
				// window no pod of dc1 is heard.
				clk.Advance(5 * time.Minute)
			}
			for i := 0; i < 300; i++ {
				clk.Advance(time.Second)
				tm.publishDemotion([]string{"dc1"}, "dc2")
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
					t.Fatalf("dc1 proven at +%ds by %q (path %q) while its attempt's session is listed after KILL", i+1, p.reason, p.path)
				}
			}
			p := tm.oldPrimaryFenceProof("dc1")
			if !strings.Contains(p.reason, "found still listed after its KILL") {
				t.Fatalf("wait reason %q does not name the listed session", p.reason)
			}

			// Control: the resolution reads the session gone, and the
			// time bound proves dc1 again.
			t.Run("session gone", func(t *testing.T) {
				ta.mu.Lock()
				ta.sessionListedSince = time.Time{}
				ta.mu.Unlock()
				clk.Advance(time.Second)
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
					t.Fatalf("dc1 not proven by its time bound once the session is gone: %+v", p)
				}
			})
			if !tc.heard {
				return
			}
			// A pod proof proves it while the session is listed: the
			// sidecar ended the promotion sessions under the demotion.
			t.Run("pod proof", func(t *testing.T) {
				tm.clearDemotion()
				ta.mu.Lock()
				ta.sessionListedSince = clk.Now()
				ta.mu.Unlock()
				tm.publishDemotion([]string{"dc1"}, "dc2")
				token = currentToken(t, tm)
				clk.Advance(30 * time.Second)
				podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: token, promoEnded: true}.ask(tm)
				if p := tm.oldPrimaryFenceProof("dc1"); !p.proven {
					t.Fatalf("dc1 not proven by its sidecar's proof with the promotion sessions ended: %+v", p)
				}
			})
		})
	}
}

// Fix round 6, codex F1: a proof latched before a resolution found the
// attempt's session still listed after its KILL is dropped then unless it
// proved the sessions ended. A time bound (the lease with a witness, no pod
// heard) latched while the session was not known listed proves nothing
// once the operator reads it alive: the next verdict decides again and
// waits for a pod proof. A pod proof with the promotion sessions ended
// stays latched.
func TestFenceGate_AttemptCandidateLatchedTimeBoundDroppedWhenTheSessionIsListed(t *testing.T) {
	for _, tc := range []struct {
		name string
		// podProof: the member is proven by its sidecar's token proof with
		// the promotion sessions ended (else by its lease with a witness).
		podProof bool
	}{
		{name: "lease with a witness"},
		{name: "pod proof with the sessions ended", podProof: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			pollN(tm, 2)
			// The clears are long dead for the lease case; for the pod
			// proof case the time bound waits far past the pod proof, so
			// only the pod proof latches.
			dead := clk.Now().Add(-time.Minute)
			if tc.podProof {
				dead = clk.Now().Add(time.Hour)
			}
			ta := &trackedAttempt{a: EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared,
				Candidate: AttemptCandidate{Site: "dc1"}}, clearsDeadAt: dead}
			tm.mu.Lock()
			tm.attempt.tracked = map[string]*trackedAttempt{"a1": ta}
			tm.mu.Unlock()
			podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateReadOnly}.ask(tm)
			tm.publishDemotion([]string{"dc1"}, "dc2")
			token := currentToken(t, tm)
			var latched fenceProof
			for i := 0; i < 300 && !latched.proven; i++ {
				clk.Advance(time.Second)
				tm.publishDemotion([]string{"dc1"}, "dc2")
				sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
				if tc.podProof && i >= 30 {
					podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: token, promoEnded: true}.ask(tm)
				}
				latched = tm.oldPrimaryFenceProof("dc1")
			}
			if !latched.proven {
				t.Fatalf("setup: dc1 never proven: %+v", tm.oldPrimaryFenceProof("dc1"))
			}
			if tc.podProof != strings.Contains(latched.reason, "ended the promotion sessions") {
				t.Fatalf("setup: dc1 proven by %q", latched.reason)
			}
			// The resolution now KILLs the session and finds it still
			// listed; dc1 answers read-only, so nothing else reopens it.
			ta.mu.Lock()
			ta.sessionListedSince = clk.Now()
			ta.mu.Unlock()
			clk.Advance(time.Second)
			tm.publishDemotion([]string{"dc1"}, "dc2")
			sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			p := tm.oldPrimaryFenceProof("dc1")
			if tc.podProof {
				if !p.proven {
					t.Fatalf("the latched pod proof with the sessions ended was dropped: %+v", p)
				}
				return
			}
			if p.proven {
				t.Fatalf("dc1's latched time-bound proof (%q) stands while its attempt's session is listed after KILL", p.reason)
			}
			if !strings.Contains(p.reason, "found still listed after its KILL") {
				t.Fatalf("wait reason %q does not name the listed session", p.reason)
			}
			for _, v := range []fenceProof{tm.fenceGateVerdict(), tm.oldPrimaryFenceProof("dc1")} {
				if v.proven {
					t.Fatalf("the verdict is proven again after the drop: %+v", v)
				}
			}
		})
	}
}

// Fix round 6, codex F1, provenance: a pod proof latched while the site was
// no attempt's candidate (a token proof without the promotion sessions
// ended) is no evidence that an attempt's session ended either. Once the
// site is the candidate of an unresolved attempt whose session the
// resolution found listed after its KILL, that proof is dropped too.
func TestFenceGate_LatchedPodProofWithoutTheSessionsEndedDroppedWhenAnAttemptSessionIsListed(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	pollN(tm, 2)
	tm.publishDemotion([]string{"dc1"}, "dc2")
	token := currentToken(t, tm)
	clk.Advance(30 * time.Second)
	podReport{site: "dc1", pod: oldPod, state: sidecar.FenceStateFenced, token: token}.ask(tm)
	if p := tm.oldPrimaryFenceProof("dc1"); !p.proven || p.sessionsEnded {
		t.Fatalf("setup: dc1 not proven by its plain token proof: %+v", p)
	}
	tm.mu.Lock()
	tm.attempt.tracked = map[string]*trackedAttempt{"a1": {a: EmergencyAttempt{ID: "a1", Phase: AttemptPhasePrepared,
		Candidate: AttemptCandidate{Site: "dc1"}}, sessionListedSince: clk.Now()}}
	tm.mu.Unlock()
	clk.Advance(time.Second)
	if p := tm.oldPrimaryFenceProof("dc1"); p.proven {
		t.Fatalf("dc1's latched pod proof without the sessions ended (%q) stands while its attempt's session is listed after KILL", p.reason)
	}
}
