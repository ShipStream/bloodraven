package dst

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

// scheduleGoldenBeforeFollowerKeyFaults is scheduleGolden before the
// follower key ops (rotateKeyring, unfenceFollower, issue #393) were added,
// with the ghost pod's RelayRenewed draw (issue #394 item 6) in place and
// the later session faults (breakPinnedSession) left out.
const scheduleGoldenBeforeFollowerKeyFaults = "7159bb03bc6705c89fd5c0aa48400acd27228349ca125a743ed16b275a5b73a3"

// The follower key ops come from a PRNG stream of their own: with them
// taken out, every seed's schedule is what it was before they existed.
func TestGenerateTrial_FollowerKeyFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	rotations, unfenced := 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		for _, op := range tr.Ops {
			if isAuxAuthOp(op) || isAttemptFaultOp(op) || isGhostBootOp(op) {
				// Authentication faults: a stream of its own, drawn later
				// (TestGenerateTrial_AuxAuthFaultsOnlyAdd). Attempt marker
				// faults: a later stream of their own
				// (TestGenerateTrial_AttemptFaultsOnlyAdd).
				continue
			}
			switch op.Kind {
			case OpRotateKeyring:
				rotations++
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.Site == "" || op.Site == tr.SiteNames[0] {
					t.Fatalf("seed %d: rotation outside its shape: %s", seed, op)
				}
				continue
			case OpUnfenceFollower:
				unfenced++
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.Site == "" {
					t.Fatalf("seed %d: unfence outside its shape: %s", seed, op)
				}
				continue
			case OpBreakPinnedSession, OpSidecarRotation, OpSidecarRotationHeal:
				// Drawn from a stream of their own, after the follower
				// key ops existed (TestGenerateTrial_SessionFaultsOnlyAdd,
				// TestGenerateTrial_SidecarRotationFaultsOnlyAdd).
				continue
			}
			kept = append(kept, op)
		}
		tr.Ops = kept
		fmt.Fprint(h, unextended(tr).String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeFollowerKeyFaults {
		t.Fatalf("the follower key ops changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeFollowerKeyFaults)
	}
	if rotations < 400 || rotations > 600 || unfenced < 300 || unfenced > 500 {
		t.Fatalf("follower key ops over 2000 seeds: %d rotations, %d unfences; want about one trial in four and one in five", rotations, unfenced)
	}
}

// The follower key ops reach what they exist for: over a range of seeds,
// trials with them run clean, rotations settle (one key each, the fence
// back ON), and the fence audit repairs a follower whose fence was lowered.
func TestFollowerKeyFaults_SweepReachesRotationAndAudit(t *testing.T) {
	trials, settled, audited := 0, 0, 0
	for seed := uint64(1); seed <= 600 && (settled < 10 || audited < 10); seed++ {
		tr := GenerateTrial(seed)
		has := false
		for _, op := range tr.Ops {
			has = has || isFollowerKeyOp(op)
		}
		if !has {
			continue
		}
		trials++
		res := RunTrial(tr, true, nil)
		if res.Failed() {
			t.Fatalf("seed %d failed: %v\n%s", seed, res.Violations, tr)
		}
		for _, e := range res.Events {
			switch {
			case e.Kind == EvRotateWithdraw && strings.Contains(e.Detail, "settled=true"):
				settled++
			case e.Kind == EvFenceFollower && e.Outcome == "" && e.Detail == "":
				audited++
			}
		}
	}
	if settled < 10 || audited < 10 {
		t.Fatalf("over %d trials with follower key ops: %d rotations settled, %d audit repairs; want at least 10 each", trials, settled, audited)
	}
}
