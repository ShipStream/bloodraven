package dst

import (
	"crypto/sha256"
	"fmt"
	"sort"
	"testing"
)

// scheduleGoldenBeforePodFaults is scheduleGolden at the commit before the
// pod faults (terminatePod, ghostPod) were added.
const scheduleGoldenBeforePodFaults = "cd763dc76dd09d9d8df67ae4017b32ea22cea3add4dfb446651da70d210dc85f"

// The pod faults come from a PRNG stream of their own: with them taken
// out, every seed's schedule is what it was before they existed.
func TestGenerateTrial_PodFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	terminated, boots, ghosts, relayRenewed := 0, 0, 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		termAt := -1
		for _, op := range tr.Ops {
			if isAuxAuthOp(op) || isAttemptFaultOp(op) || isGhostBootOp(op) {
				// Authentication faults: a stream of its own, drawn later
				// (TestGenerateTrial_AuxAuthFaultsOnlyAdd). Attempt marker
				// faults: a later stream of their own
				// (TestGenerateTrial_AttemptFaultsOnlyAdd).
				continue
			}
			switch op.Kind {
			case OpTerminatePod:
				terminated++
				termAt = op.At
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.Site == "" {
					t.Fatalf("seed %d: pod termination outside its shape: %s", seed, op)
				}
				continue
			case OpBootReplacement:
				boots++
				if termAt < 0 || op.At <= termAt || op.At > termAt+15 || op.At >= tr.HealAt {
					t.Fatalf("seed %d: replacement boot at p%d, termination at p%d", seed, op.At, termAt)
				}
				continue
			case OpRotateKeyring, OpUnfenceFollower:
				// Drawn from a stream of their own, after the pod faults
				// existed (TestGenerateTrial_FollowerKeyFaultsOnlyAdd).
				continue
			case OpGhostPod:
				ghosts++
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.Site != tr.SiteNames[0] || op.N < 5 || op.N > 30 || op.K < 0 || op.K > 10 {
					t.Fatalf("seed %d: ghost pod outside its shape: %s", seed, op)
				}
				if op.K > 0 {
					relayRenewed++
				}
				continue
			case OpBreakPinnedSession, OpSidecarRotation, OpSidecarRotationHeal:
				// Drawn from a stream of their own, after the pod faults
				// existed (TestGenerateTrial_SessionFaultsOnlyAdd,
				// TestGenerateTrial_SidecarRotationFaultsOnlyAdd).
				continue
			}
			kept = append(kept, op)
		}
		tr.Ops = kept
		fmt.Fprint(h, unextended(tr).String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforePodFaults {
		t.Fatalf("the pod faults changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforePodFaults)
	}
	if terminated < 300 || terminated > 500 || boots < terminated/2 || ghosts < 120 || ghosts > 280 || relayRenewed < ghosts/4 || relayRenewed > 3*ghosts/4 {
		t.Fatalf("pod faults over 2000 seeds: %d terminations (%d replacement boots), %d ghosts (%d relay-renewed); want about one trial in five and one in ten, half of the ghosts relay-renewed",
			terminated, boots, ghosts, relayRenewed)
	}
}

// The pod faults reach the gate: over a range of seeds, trials with a pod
// termination or a ghost pod run clean, and some failovers are decided on
// a sidecar's wake rather than at the next poll.
func TestPodFaults_SweepReachesTheGate(t *testing.T) {
	trials, wakes := 0, 0
	for seed := uint64(1); seed <= 400 && trials < 40; seed++ {
		tr := GenerateTrial(seed)
		pod := false
		for _, op := range tr.Ops {
			pod = pod || isPodFaultOp(op)
		}
		if !pod || !tr.SidecarTopology {
			continue
		}
		trials++
		r := RunTrial(tr, false, nil)
		wakes += r.FenceWakes
		for _, v := range r.Violations {
			t.Errorf("seed %d: %s", seed, v)
		}
	}
	if trials < 10 || wakes == 0 {
		t.Fatalf("%d trials with pod faults, %d wakes: the sweep does not reach the gate's wake", trials, wakes)
	}
	t.Logf("%d trials with pod faults, %d fence-gate wakes", trials, wakes)
}

// scheduleGoldenBeforeGhostBoots is the hash of the first 2000 schedules
// before the ghosts' replacements could boot beside them (OpGhostBoot).
const scheduleGoldenBeforeGhostBoots = "a3ec148d25cc669118a955f7ae1edf5bc6e7c08758c49fc9442c1c792f1ef420"

// The boots come from a PRNG stream of their own: with them taken out, every
// seed's schedule is what it was before they existed.
func TestGenerateTrial_GhostBootsOnlyAdd(t *testing.T) {
	h := sha256.New()
	ghosts, boots := 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		var ghost Op
		for _, op := range tr.Ops {
			if op.Kind == OpGhostPod {
				ghosts, ghost = ghosts+1, op
			}
			if !isGhostBootOp(op) {
				kept = append(kept, op)
				continue
			}
			boots++
			if at := ghost.At + ghost.K; ghost.Kind == "" || op.Site != ghost.Site || op.At <= at || op.At >= at+ghost.N || op.At >= tr.HealAt {
				t.Fatalf("seed %d: %s outside the window of %s", seed, op, ghost)
			}
		}
		tr.Ops = kept
		fmt.Fprint(h, tr.String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeGhostBoots {
		t.Fatalf("the ghost boots changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeGhostBoots)
	}
	if boots < ghosts/3 || boots > ghosts {
		t.Fatalf("%d of %d ghosts have their replacement booted, want about half", boots, ghosts)
	}
}

// loneGhostTrial turns seed's schedule into one whose primary's pod is
// replaced while it runs on, with every other site down for the time and a
// failover cooldown shorter than the lease (issues #415 and #416): the
// replacement, which holds everything, is all the operator could promote. ok
// is false for a seed that has no ghost whose replacement boots.
func loneGhostTrial(seed uint64) (tr Trial, ok bool) {
	tr = GenerateTrial(seed)
	if !tr.SidecarTopology {
		return tr, false
	}
	var ghost Op
	for _, op := range tr.Ops {
		if op.Kind == OpGhostPod {
			ghost = op
		}
		ok = ok || op.Kind == OpGhostBoot
	}
	if !ok {
		return tr, false
	}
	tr.CooldownSec = 5
	at := ghost.At + ghost.K
	kept := tr.Ops[:0:0]
	for _, op := range tr.Ops {
		// Nothing brings another site back in the window.
		if op.Kind == OpRecover && op.At > at-3 && op.At < at+ghost.N {
			continue
		}
		kept = append(kept, op)
	}
	for _, site := range tr.SiteNames[1:] {
		kept = append(kept, Op{At: max(tr.WarmupPolls, at-2), Kind: OpCrash, Site: site, Fenced: true})
	}
	sort.SliceStable(kept, func(i, j int) bool { return kept[i].At < kept[j].At })
	tr.Ops = kept
	return tr, true
}

// The replacement of a pod that may still be writable gets no writes, whatever
// else fails, although nothing but the old pod stands in its way
// (TwoWritersAtGrant counts the grant's own site).
func TestGhostBoot_LoneReplacementWaitsForTheOldPod(t *testing.T) {
	trials := 0
	for seed := uint64(1); seed <= 2000 && trials < 60; seed++ {
		tr, ok := loneGhostTrial(seed)
		if !ok {
			continue
		}
		trials++
		for _, v := range RunTrial(tr, false, nil).Violations {
			if v.Invariant == "TwoWritersAtGrant" || v.Invariant == "GhostPodPromoted" {
				t.Errorf("seed %d: %s", seed, v)
			}
		}
	}
	if trials < 60 {
		t.Fatalf("%d trials, want 60", trials)
	}
}

// Issue #415: beta is promoted and the operator never reads which pod took
// the writes: the confirmation read fails (K=2), or the answer of the clear is
// lost and the attempt is unresolved (K=1). The pod is cut off before the
// next poll, and its replacement answers read-only, holding everything, with alpha
// gone for good and a failover cooldown shorter than the lease. It gets no
// writes while the promoted pod may have them.
func TestGhostBoot_UnnamedPromotedPodKeepsItsReplacementOut(t *testing.T) {
	const (
		lease  = 20
		healAt = 110
	)
	for _, k := range []int{1, 2} {
		t.Run(fmt.Sprintf("k=%d", k), func(t *testing.T) {
			trial := twoSiteHandTrial(lease, true, healAt,
				Op{At: 9, Kind: OpLoseClearAnswer, Site: "beta", K: k},
				Op{At: 10, Kind: OpTerminatePod, Site: "alpha", Fenced: true},
			)
			trial.CooldownSec = 5
			// The sidecars ask after the poll, so the promotion is made on
			// their wake and the next poll finds the pod replaced.
			trial.SidecarAfterPoll = true
			promoted := grantPolls(RunTrial(trial, true, nil).Events, "beta")
			if len(promoted) == 0 {
				t.Fatal("setup: beta was never promoted")
			}
			at := promoted[0] + 1
			trial.Ops = append(trial.Ops,
				Op{At: at, Kind: OpGhostPod, Site: "beta", N: 40},
				Op{At: at, Kind: OpGhostBoot, Site: "beta", Fenced: true})
			r := RunTrial(trial, true, nil)
			if len(eventsOfKind(r.Events, EvGhostPod)) == 0 {
				t.Fatal("setup: the ghost pod never started")
			}
			for _, v := range r.Violations {
				t.Errorf("violation: %s", v)
			}
			if t.Failed() {
				t.Logf("beta granted at %v", grantPolls(r.Events, "beta"))
			}
		})
	}
}

// Issues #417 and #423: with alpha gone, beta's pod shuts down cleanly and the
// operator restarts before the replacement answers. The stored record says
// that the pod has ended: the replacement gets the writes without a witness,
// once the new operator can prove alpha's fence, long before alpha is back.
func TestPodTermination_LonePrimarysReplacementIsPromoted(t *testing.T) {
	const healAt = 200
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			ops := []Op{
				{At: 10, Kind: OpTerminatePod, Site: "alpha", Fenced: true},
				{At: 40, Kind: OpTerminatePod, Site: "beta", Fenced: true},
				{At: 50, Kind: OpBootReplacement, Site: "beta", Fenced: true},
			}
			// The replacement's sidecar is the only witness of alpha's fence, and
			// has to run for a while before its word covers alpha's lease.
			within := 45
			if restart {
				ops = append(ops[:2:2], Op{At: 45, Kind: OpRestartOperator}, ops[2])
				within = 100
			}
			trial := twoSiteHandTrial(20, true, healAt, ops...)
			trial.CooldownSec = 300
			r := RunTrial(trial, true, nil)
			grants := grantPolls(r.Events, "beta")
			if len(grants) != 2 || grants[1] < 50 || grants[1] > 50+within {
				t.Errorf("beta granted at %v, want once more within %d polls of its replacement's boot at 50", grants, within)
			}
			for _, v := range r.Violations {
				t.Errorf("violation: %s", v)
			}
		})
	}
}
