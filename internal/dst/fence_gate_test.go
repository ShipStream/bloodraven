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
// its sidecar's last request reports mysqld stopped during the pod's
// termination. The gate takes that as the fence: the promotion follows
// detection instead of waiting out the operator lease.
func TestPodTermination_FailsOverWithoutWaitingTheLease(t *testing.T) {
	// The manager has tracked pods for longer than a publication's window
	// by then (review O1: a manager that started inside it applies no pod
	// proof).
	const (
		termAt = 75
		lease  = 20
		healAt = 140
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
	// After the manager has tracked pods for a whole window, so the pod
	// proof is on (review O1).
	const (
		ghostAt = 70
		lease   = 8
		healAt  = 130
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

// Shape A once the manager has tracked the pods for a whole window: the
// old primary's fence, relayed by its peer with its pod's name, proves it
// (the timestamp rule, per pod) and beta is promoted without waiting for
// the lease. In the first window after the manager starts, the pod census
// may be incomplete and the same failover waits for the lease
// (TestShapeA_OldPrimaryFencesBeforeThePeerIsPromoted, review O1).
func TestShapeA_RelayedPodFenceProvesOnceTheCensusIsComplete(t *testing.T) {
	const (
		cutAt  = 70
		lease  = 8
		healAt = 130
	)
	trial := twoSiteHandTrial(lease, true, healAt,
		Op{At: cutAt, Kind: OpPartOpSite, Site: "alpha"},
	)
	r := RunTrial(trial, true, nil)
	grants := grantPolls(r.Events, "beta")
	fences := fencePolls(r.Events, "alpha")
	if len(grants) == 0 || len(fences) == 0 {
		t.Fatalf("grants %v, alpha fences %v\nevents:\n%s", grants, fences, formatEvents(r.Events))
	}
	if fences[0] > grants[0] {
		t.Fatalf("beta granted at poll %d before alpha fenced at %d", grants[0], fences[0])
	}
	if grants[0] >= cutAt+lease+10 {
		t.Errorf("beta granted at poll %d, %d polls after the cut: the gate waited for the lease", grants[0], grants[0]-cutAt)
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	t.Logf("shape A after the census window: alpha fenced at %v, beta granted at %v", fences, grants)
}

// Review O1: an operator restart during the ghost's window. The new process
// starts its pod census with the restart, so the replacement's fence does
// not prove the site until it has tracked the pods for a whole window (here
// beta's sidecar also still relays the old pod, which keeps it in the
// census; TestFenceGate_PodCensus pins the census rule itself), and beta
// waits for the old pod's lease. With a failover history the restarted
// process knows alpha as the old primary, fences it and goes through the
// gate, so GhostPodPromoted judges it (no exemption).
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
