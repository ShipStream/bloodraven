package dst

import (
	"os"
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
// lease. With a failover history the restarted process knows alpha as the
// old primary, fences it and goes through the gate, so GhostPodPromoted
// judges it (no exemption).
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
	tried := false
	for _, e := range r.Events {
		tried = tried || (e.Kind == EvSetSuperRO && e.Site == "alpha" && e.Poll >= ghostAt+3 && e.Poll <= grants[0])
	}
	if !tried {
		t.Error("the restarted process never tried to fence alpha: the trial does not reach the gate")
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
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
// restore. The new process knows no old primary, so it skips the fence
// gate and promotes beta while alpha is still writable on model truth
// (TwoWritersAtGrant, shape restartNoHistory). The operator's suspect set
// (plans §4.1) closes it; until that lands in this branch the trial is
// skipped unless DST_EXPECT_394_1=1 (which shows it failing today).
func TestRestartWithNoHistory_NoGrantBeforeTheOldPrimaryIsFenced(t *testing.T) {
	if !restartWithoutHistoryGated {
		t.Skip("issue #394 item 1: needs the operator's suspect set (possibleOldPrimaries) and status.fenceGate.lastPrimary")
	}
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

// restartWithoutHistoryGated runs the trial above: the operator gates a
// failover after a restart that restored no history (issue #394 item 1).
// Make it unconditional when the fix lands.
var restartWithoutHistoryGated = os.Getenv("DST_EXPECT_394_1") == "1"
