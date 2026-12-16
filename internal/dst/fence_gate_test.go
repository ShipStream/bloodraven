package dst

import (
	"strings"
	"testing"
)

// grantPolls returns the polls at which the operator cleared read_only on
// site: the promotion's write grant.
func grantPolls(events []Event, site string) []int {
	var out []int
	for _, e := range events {
		if e.Kind == EvSetRO && e.Site == site && strings.Contains(e.Detail, "on=false") && (e.Actor == "" || e.Actor == ActorTM) {
			out = append(out, e.Poll)
		}
	}
	return out
}

// Issue #316: the primary loses the operator (and the operator loses it)
// while it still reaches its peer. Before the fix the reachable peer kept
// the primary's lease alive, the operator promoted the peer, and the old
// primary fenced only once it learned the new active site from the peer:
// both sites were writable in between.
//
// Now the operator publishes the demotion before it promotes, the peer
// relays it, and the old primary fences itself first. The promotion waits
// for that (the fence gate).
func TestShapeA_OldPrimaryFencesBeforeThePeerIsPromoted(t *testing.T) {
	const (
		cutAt  = 10
		lease  = 8
		healAt = 70
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: cutAt, Kind: OpPartOpSite, Site: "alpha"},
	)
	r := RunTrial(trial, true, nil)

	grants := grantPolls(r.Events, "beta")
	if len(grants) == 0 {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	var fencedBefore []int
	for _, p := range fencePolls(r.Events, "alpha") {
		if p > cutAt && p <= grants[0] {
			fencedBefore = append(fencedBefore, p)
		}
	}
	if len(fencedBefore) == 0 {
		t.Fatalf("beta was promoted at poll %d while alpha, cut off from the operator but not from beta, had not fenced\nevents:\n%s",
			grants[0], formatEvents(r.Events))
	}
	// The fence must land in an earlier poll than the grant, or earlier in
	// the same one.
	if fencedBefore[0] == grants[0] {
		for _, e := range r.Events {
			if e.Poll != grants[0] {
				continue
			}
			if e.Kind == EvSetRO && e.Site == "beta" {
				t.Fatalf("beta's write grant preceded alpha's fence in poll %d", grants[0])
			}
			if e.Kind == EvSidecarFence && e.Site == "alpha" {
				break
			}
		}
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	t.Logf("shape A: alpha fenced at %v, beta granted at %v", fencedBefore, grants)
}

// The same cut, but the old primary is crashed rather than partitioned:
// nothing can report its fence, so the promotion waits out its operator
// lease and the fence budget, and then goes ahead.
func TestShapeA_CrashedOldPrimaryIsFailedOverFromAfterItsLease(t *testing.T) {
	const (
		crashAt = 10
		lease   = 8
		healAt  = 70
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: crashAt, Kind: OpCrash, Site: "alpha", Fenced: true},
	)
	r := RunTrial(trial, true, nil)
	grants := grantPolls(r.Events, "beta")
	if len(grants) == 0 {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	if grants[0] < crashAt+lease {
		t.Errorf("beta was promoted at poll %d, inside alpha's %d-poll operator lease from the crash at %d", grants[0], lease, crashAt)
	}
	if grants[0] >= healAt {
		t.Errorf("beta was promoted only at poll %d, after the heal", grants[0])
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
}

// Issue #389, the pod-gone failover: the old primary's pod is deleted, and
// its sidecar keeps reporting mysqld stopped during the pod's termination.
// The report before the demotion proves nothing and is not acknowledged;
// the next one after it is the fence: the promotion follows detection
// instead of waiting out the operator lease.
func TestPodTermination_FailsOverWithoutWaitingTheLease(t *testing.T) {
	const (
		termAt = 10
		lease  = 20
		healAt = 70
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: termAt, Kind: OpTerminatePod, Site: "alpha", Fenced: true},
		Op{At: termAt + 40, Kind: OpBootReplacement, Site: "alpha", Fenced: true},
	)
	r := RunTrial(trial, true, nil)
	grants := grantPolls(r.Events, "beta")
	if len(grants) == 0 {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	if grants[0] >= termAt+lease/2 {
		t.Errorf("beta was promoted at poll %d, %d polls after alpha's pod terminated: the gate waited for the lease", grants[0], grants[0]-termAt)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
}

// The pod-replacement hole the per-pod proof closes: alpha's old pod keeps
// running writable, heard only through beta's relays, while its replacement
// fences on the demotion and echoes the token. A gate keyed by site takes
// the replacement's fence for alpha's and promotes beta at once; the per-pod
// gate waits for the old pod's lease (GhostPodPromoted).
func TestGhostPod_ReplacementFenceDoesNotPromote(t *testing.T) {
	const (
		ghostAt = 10
		lease   = 8
		healAt  = 70
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: ghostAt, Kind: OpGhostPod, Site: "alpha", N: 40},
	)
	r := RunTrial(trial, true, nil)
	if len(eventsOfKind(r.Events, EvGhostPod)) == 0 {
		t.Fatal("the ghost pod never started")
	}
	grants := grantPolls(r.Events, "beta")
	if len(grants) == 0 {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	if grants[0] < ghostAt+lease {
		t.Errorf("beta was promoted at poll %d, inside the old pod's %d-poll lease from %d", grants[0], lease, ghostAt)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
}

// An operator restart during the ghost's window. beta's sidecar still
// relays the old pod, so the new process hears of it, and the
// replacement's fence does not prove the site: beta waits for the old pod's
// lease. GhostPodPromoted and TwoWritersAtGrant judge every grant, the
// restarted process's too.
func TestGhostPod_OperatorRestartDoesNotLoseTheOldPod(t *testing.T) {
	const (
		ghostAt = 70
		lease   = 8
		healAt  = 130
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: ghostAt, Kind: OpGhostPod, Site: "alpha", N: 40},
		Op{At: ghostAt + 3, Kind: OpRestartOperator},
	)
	trial.SeedHistory = true
	r := RunTrial(trial, true, nil)
	grants := grantPolls(r.Events, "beta")
	if len(grants) == 0 {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	if grants[0] < ghostAt+lease {
		t.Errorf("beta was promoted at poll %d, inside the old pod's %d-poll lease from %d", grants[0], lease, ghostAt)
	}
	if grants[0] <= ghostAt+3 {
		t.Errorf("beta was promoted at poll %d, before the restart at %d: the trial does not judge the restarted process", grants[0], ghostAt+3)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
}

// Issue #394 item 6, the RelayRenewed ghost: alpha's sidecar loses the
// operator while the operator still reads alpha's MySQL writable, and
// keeps its lease through beta's relayed view (the asymmetric phase); then
// alpha's pod is replaced and the old pod runs on, never relayed by name.
// The operator heard the old pod only over SQL and through relays before
// the replacement, so it must prove that pod, or wait for its lease, which
// the relays extended. The replacement's token proves only the
// replacement.
func TestGhostPod_RelayRenewedOldPodWaitsForItsLease(t *testing.T) {
	const (
		ghostAt = 10
		asym    = 6
		lease   = 8
		healAt  = 80
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: ghostAt, Kind: OpGhostPod, Site: "alpha", N: 40, K: asym},
	)
	r := RunTrial(trial, true, nil)
	ghost := eventsOfKind(r.Events, EvGhostPod)
	if len(ghost) == 0 || ghost[0].Poll != ghostAt+asym {
		t.Fatalf("the pod was not replaced after the asymmetric phase: %v\nevents:\n%s", ghost, formatEvents(r.Events))
	}
	for _, p := range fencePolls(r.Events, "alpha") {
		if p < ghostAt+asym {
			t.Errorf("alpha fenced itself at poll %d, inside the asymmetric phase: its peer's relayed view did not renew its lease", p)
		}
	}
	grants := grantPolls(r.Events, "beta")
	if len(grants) == 0 {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	if grants[0] < ghostAt+asym+lease {
		t.Errorf("beta was promoted at poll %d, inside the old pod's %d-poll lease from the replacement at %d", grants[0], lease, ghostAt+asym)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
}

// The ghosts, after an operator restart that restored no failover
// history: the new process never heard the old pod and must not take the
// replacement's token for the site's (issue #394 item 1 with item 6), in
// both variants.
func TestGhostPod_RestartWithoutHistoryWaitsForTheOldPod(t *testing.T) {
	for _, k := range []int{0, 4} {
		const (
			ghostAt = 20
			lease   = 8
			healAt  = 110
		)
		trial := twoSiteHandTrial(lease, true, healAt,
			Op{At: ghostAt, Kind: OpGhostPod, Site: "alpha", N: 50, K: k},
			Op{At: ghostAt + k + 2, Kind: OpRestartOperator},
		)
		r := RunTrial(trial, true, nil)
		grants := grantPolls(r.Events, "beta")
		if len(grants) == 0 {
			t.Fatalf("k=%d: beta was never promoted\nevents:\n%s", k, formatEvents(r.Events))
		}
		if grants[0] < ghostAt+k+lease {
			t.Errorf("k=%d: beta was promoted at poll %d, inside the old pod's %d-poll lease from %d", k, grants[0], lease, ghostAt+k)
		}
		for _, v := range r.Violations {
			t.Errorf("k=%d: violation: %s", k, v)
		}
		t.Logf("k=%d: beta granted at p%03d", k, grants[0])
	}
}

// Seed 619 (issue #394 item 5) without the operator restart: alpha is cut
// off from the operator at p13 and fences itself; beta is promoted; beta
// is cut off at p34 and fences itself in turn; the heal at p39 lets the
// operator promote gamma. Before the checker judged truth at the grant,
// the fences old-primary recovery sends alpha after gamma's grant were
// reported as FenceAfterPromote, although alpha had been super_read_only
// since p16 and nobody unfenced it: a checker artefact. The trial must be
// clean, and alpha must be fenced on model truth when gamma is granted.
func TestSeed619_SecondFailoverOverSelfFencedSite(t *testing.T) {
	trial := GenerateTrial(619)
	trial.Ops = []Op{
		{At: 13, Kind: OpPartOpSite, Site: "alpha"},
		{At: 34, Kind: OpPartOpSite, Site: "beta"},
	}
	trial.Skip = nil
	r := RunTrial(trial, true, nil)
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	var gamma *GrantRecord
	for i := range r.Grants {
		if g := &r.Grants[i]; g.Site == "gamma" && (g.Actor == "" || g.Actor == ActorTM) {
			gamma = g
			break
		}
	}
	if gamma == nil {
		t.Fatalf("gamma was never granted writes\nevents:\n%s", formatEvents(r.Events))
	}
	for _, o := range gamma.Others {
		if o.Name == "alpha" && (!o.SuperReadOnly || o.Crashed) {
			t.Errorf("alpha was not super_read_only when gamma was granted at p%03d: %+v", gamma.Poll, o)
		}
		if o.Writable() {
			t.Errorf("%s was writable when gamma was granted at p%03d", o.Name, gamma.Poll)
		}
	}
	t.Logf("gamma granted at p%03d (seq %d)", gamma.Poll, gamma.Seq)
}

// Issue #394 item 1: alpha, the primary, is cut off from the operator at
// p10 and the operator restarts at p13 with no failover history to
// restore. The new process used to know no old primary, skip the fence
// gate and promote beta while alpha was still writable on model truth
// (TwoWritersAtGrant, shape restartNoHistory). The operator's suspect set
// (plans §4.1), with the last primary restored from
// status.fenceGate.lastPrimary, gates alpha now.
func TestRestartWithNoHistory_NoGrantBeforeTheOldPrimaryIsFenced(t *testing.T) {
	const (
		cutAt     = 10
		restartAt = 13
		lease     = 8
		healAt    = 70
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: cutAt, Kind: OpPartOpSite, Site: "alpha"},
		Op{At: restartAt, Kind: OpRestartOperator},
	)
	r := RunTrial(trial, true, nil)
	var beta *GrantRecord
	for i := range r.Grants {
		if g := &r.Grants[i]; g.Site == "beta" {
			beta = g
			break
		}
	}
	if beta == nil {
		t.Fatalf("beta was never promoted\nevents:\n%s", formatEvents(r.Events))
	}
	for _, o := range beta.Others {
		if o.Name == "alpha" && o.Writable() {
			t.Errorf("beta was granted writes at p%03d while alpha was writable on model truth", beta.Poll)
		}
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
}

// Issue #391 in the model: alpha, the lone primary of a group with no
// failover history, loses the operator while its peer is down, so nothing
// attests for it and its sidecar fences it at the end of its lease. Its
// peer comes back fenced and behind, the operator restarts after the
// self-fence (once with the NoPrimary status written, once without a
// restart) and the cut heals: the operator re-asserts alpha from the last
// primary it recorded (status.fenceGate.lastPrimary). WedgedNoPrimary
// judges the end with no history now, so a wedge here is a violation.
func TestSelfFencedLonePrimary_NoHistoryReasserted(t *testing.T) {
	for _, restart := range []bool{false, true} {
		const (
			cutAt  = 10
			lease  = 8
			healAt = 40
		)
		ops := []Op{
			{At: cutAt, Kind: OpCrash, Site: "beta", Fenced: true},
			{At: cutAt, Kind: OpPartOpSite, Site: "alpha"},
		}
		if restart {
			ops = append(ops, Op{At: cutAt + lease + 8, Kind: OpRestartOperator})
		}
		trial := twoSiteHandTrial(lease, true, healAt, ops...)
		r := RunTrial(trial, true, nil)
		fenced := false
		for _, p := range fencePolls(r.Events, "alpha") {
			fenced = fenced || (p > cutAt && p < healAt)
		}
		if !fenced {
			t.Fatalf("restart=%v: alpha never fenced itself: the trial does not reach #391\nevents:\n%s", restart, formatEvents(r.Events))
		}
		if len(r.PromotionPolls) != 0 && grantPolls(r.Events, "beta") != nil {
			t.Fatalf("restart=%v: beta was promoted: the trial does not reach #391\nevents:\n%s", restart, formatEvents(r.Events))
		}
		var alpha SiteTruth
		for _, tr := range r.FinalTruth {
			if tr.Name == "alpha" {
				alpha = tr
			}
		}
		if !alpha.Writable() {
			t.Errorf("restart=%v: alpha ended read_only=%v super_read_only=%v; want it re-asserted", restart, alpha.ReadOnly, alpha.SuperReadOnly)
		}
		for _, v := range r.Violations {
			t.Errorf("restart=%v: violation: %s", restart, v)
		}
	}
}
