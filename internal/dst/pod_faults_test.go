package dst

import (
	"crypto/sha256"
	"fmt"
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
			if isAuxAuthOp(op) || isAttemptFaultOp(op) {
				// Authentication faults: a stream of its own, drawn later
				// (TestGenerateTrial_AuxAuthFaultsOnlyAdd).
				// Attempt marker faults: a later stream of their own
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
