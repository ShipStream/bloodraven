package dst

import (
	"testing"
)

// finalTruth returns site's truth at the end of r.
func finalTruth(r TrialResult, site string) SiteTruth {
	for _, tr := range r.FinalTruth {
		if tr.Name == site {
			return tr
		}
	}
	return SiteTruth{}
}

// The operator withdraws a site's demotion and lifts its fence between the
// site's sidecar's request and that sidecar's MySQL read (V6).
//
//   - p010: alpha, the primary, crashes. The operator publishes its
//     demotion and waits for its fence (the lease bound).
//   - p016: alpha comes back fenced. Its new sidecar learns the demotion
//     and proves its fence. No site is writable, and alpha is the recorded
//     target, GTID-complete: the operator re-asserts it in the same poll,
//     withdrawing the demotion first.
//   - OpStaleAnswerAtLift: the sidecar's next request is answered as the
//     operator answered just before the withdrawal, so it holds its own
//     membership and reads MySQL writable in the same tick.
//
// The sidecar asks the operator again before it treats the writable read
// as a lift it must undo, finds the demotion withdrawn, and does not fence.
// Before F2 it fenced on the stale membership at p017, and the group had
// no writable site until the re-assert's cooldown ran out (p026).
func TestLiftRecheck_OperatorLiftAfterWithdrawalNotRefenced(t *testing.T) {
	const recoverAt = 16
	trial := twoSiteHandTrial(8, true, 60,
		Op{At: 10, Kind: OpCrash, Site: "alpha", Fenced: true},
		Op{At: recoverAt, Kind: OpRecover, Site: "alpha", Fenced: true},
		Op{At: recoverAt, Kind: OpStaleAnswerAtLift, Site: "alpha"},
	)
	trial.SeedHistory = true
	r := RunTrial(trial, true, nil)

	grants := grantPolls(r.Events, "alpha")
	if len(grants) == 0 || grants[0] != recoverAt {
		t.Fatalf("alpha was re-asserted at %v, want at p%03d: the trial does not reach the lift\nevents:\n%s", grants, recoverAt, formatEvents(r.Events))
	}
	if len(r.StaleAnswerPolls) != 1 || r.StaleAnswersOverLift != 1 {
		t.Fatalf("stale answers delivered at %v (%d over the lift), want one over the lift: the sidecar never read the lift with its membership cached",
			r.StaleAnswerPolls, r.StaleAnswersOverLift)
	}
	at := r.StaleAnswerPolls[0]
	if n := r.ActiveSiteRequests["alpha"][at]; n < 2 {
		t.Errorf("alpha's sidecar asked the operator %d time(s) at p%03d, want a second request: it did not recheck after the lift", n, at)
	}
	for _, p := range fencePolls(r.Events, "alpha") {
		if p >= grants[0] {
			t.Errorf("alpha's sidecar fenced at p%03d, after the operator lifted it at p%03d", p, grants[0])
		}
	}
	if len(grants) != 1 {
		t.Errorf("alpha was re-asserted at %v: the first lift was undone", grants)
	}
	if tr := finalTruth(r, "alpha"); !tr.Writable() {
		t.Errorf("alpha ended read_only=%v super_read_only=%v, want writable", tr.ReadOnly, tr.SuperReadOnly)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	if t.Failed() {
		t.Logf("events:\n%s", formatEvents(r.Events))
	}
}

// The control: a human lifts the fence of a site the operator still
// demotes. The sidecar asks the operator again, finds the demotion, and
// fences at once.
//
//   - p010: alpha, the primary, restarts on a data directory two
//     transactions old; beta holds them. The operator publishes alpha's
//     demotion.
//   - p016: alpha boots fenced, and its sidecar proves its fence. The
//     operator refuses to re-assert it (beta holds transactions alpha
//     issued and lacks) and does not promote beta past them: the
//     demotion stands.
//   - p018: a human sets alpha writable.
func TestLiftRecheck_HumanLiftWhileDemotedStillFences(t *testing.T) {
	const liftAt = 18
	trial := twoSiteHandTrial(8, true, 60,
		Op{At: 10, Kind: OpRegressSite, Site: "alpha", K: 2},
		Op{At: 16, Kind: OpRegressBoot, Site: "alpha", Fenced: true},
		Op{At: liftAt, Kind: OpRogueWritable, Site: "alpha"},
	)
	trial.SeedHistory = true
	r := RunTrial(trial, true, nil)

	if g := grantPolls(r.Events, "alpha"); len(g) != 0 {
		t.Fatalf("the operator lifted alpha at %v: the trial is about a lift the operator did not make\nevents:\n%s", g, formatEvents(r.Events))
	}
	fenced := false
	for _, p := range fencePolls(r.Events, "alpha") {
		fenced = fenced || p == liftAt
	}
	if !fenced {
		t.Errorf("alpha's sidecar did not fence in p%03d, the poll a human lifted it while the operator demoted it", liftAt)
	}
	if n := r.ActiveSiteRequests["alpha"][liftAt]; n < 2 {
		t.Errorf("alpha's sidecar asked the operator %d time(s) at p%03d, want a second request: the recheck did not run", n, liftAt)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	if t.Failed() {
		t.Logf("events:\n%s", formatEvents(r.Events))
	}
}
