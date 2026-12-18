package dst

import (
	"slices"
	"testing"
)

// Fix round 3, verify F1: an emergency promotion of beta has its read_only
// clear evaluated by the server, which then stalls for seventy polls, far
// past every lease bound. Right after the promotion beta is cut off whole:
// from the operator and from alpha. Its sidecar runs, learns no demotion
// and reads its server read-only, so before fix round 3 it ended no
// promotion session; alpha returned, the operator proved beta fenced by
// its lease with alpha's sidecar as witness and promoted alpha, and beta's
// clear then installed beside it. Now beta's sidecar ends the promotion
// sessions when it loses the operator (the evaluated session outlives the
// end, so it kills mysqld, and the restart drops the clear), and the gate
// proves the attempt's candidate by its lease only once its sidecar must
// have done so.
func TestAttemptFault_EvaluatedClearOutlivesTheLeaseOfAPartitionedCandidate(t *testing.T) {
	tr := attemptHandTrial(
		Op{At: 8, Kind: OpHoldClear, Site: "beta", K: 1, N: 70, Fenced: true},
		Op{At: 31, Kind: OpPartOpSite, Site: "beta"},
		Op{At: 31, Kind: OpPartPair, Site: "alpha", Peer: "beta"},
		Op{At: 34, Kind: OpRecover, Site: "alpha"},
	)
	tr.HealAt, tr.Polls = 115, 220
	slices.SortStableFunc(tr.Ops, func(a, b Op) int { return a.At - b.At })
	r, _ := runAttemptHandTrial(t, tr)
	held := attemptEvents(r, EvClearHeld)
	if len(held) != 1 || held[0].Poll != 30 {
		t.Fatalf("held clears %v, want one at p030 (the promotion's poll; the partition must follow it)", held)
	}
	// beta's sidecar ended the session (it outlived the end, so mysqld
	// was killed) before the operator granted alpha writes, and alpha was
	// granted them while the clear still stalled.
	killedAt, alphaAt := -1, -1
	for _, e := range r.Events {
		switch {
		case e.Kind == EvSidecarKillMySQLD && e.Site == "beta" && killedAt < 0:
			killedAt = e.Poll
		case e.Kind == EvSetRO && e.Detail == "on=false" && e.Site == "alpha" && alphaAt < 0:
			alphaAt = e.Poll
		}
	}
	if killedAt < 0 || alphaAt < 0 || killedAt >= alphaAt || alphaAt >= 101 {
		t.Errorf("beta's mysqld killed at p%03d, alpha granted writes at p%03d; want the kill first and the grant before the clear's release (p101)", killedAt, alphaAt)
	}
	for _, e := range attemptEvents(r, EvHeldClearReleased) {
		if e.Outcome == "" {
			t.Errorf("the evaluated clear installed at p%03d", e.Poll)
		}
	}
}
