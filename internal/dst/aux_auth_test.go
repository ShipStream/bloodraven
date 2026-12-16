package dst

import (
	"crypto/sha256"
	"fmt"
	"testing"
)

// scheduleGoldenBeforeAuxAuthFaults is scheduleGolden without the
// authentication faults (authOutage, authHeal, forgeReports): every other
// stream of the wrap-up PR included, so removing this one stream must give
// it back.
const scheduleGoldenBeforeAuxAuthFaults = "8e428fb25132c54216b9130c9953c4408b70537ef7544bf2f6148a82a438b938"

// The authentication faults come from a PRNG stream of their own: with
// them taken out, every seed's schedule is what it was before they
// existed.
func TestGenerateTrial_AuxAuthFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	forges, outages, cold, heals := 0, 0, 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		outageAt := -1
		for _, op := range tr.Ops {
			switch op.Kind {
			case OpForgeReports:
				forges++
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.N < 5 || op.N > 30 || op.Site == "" {
					t.Fatalf("seed %d: forging outside its shape: %s", seed, op)
				}
				continue
			case OpAuthOutage:
				outages++
				cold += op.K
				outageAt = op.At
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.K < 0 || op.K > 1 {
					t.Fatalf("seed %d: outage outside its shape: %s", seed, op)
				}
				continue
			case OpAuthHeal:
				heals++
				if outageAt < 0 || op.At < outageAt+3 || op.At >= tr.HealAt {
					t.Fatalf("seed %d: heal at p%d, outage at p%d", seed, op.At, outageAt)
				}
				continue
			}
			kept = append(kept, op)
		}
		tr.Ops = kept
		fmt.Fprint(h, tr.String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeAuxAuthFaults {
		t.Fatalf("the authentication faults changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeAuxAuthFaults)
	}
	if forges < 300 || forges > 500 || outages < 250 || outages > 450 || cold < outages/4 || cold > 3*outages/4 || heals == 0 {
		t.Fatalf("authentication faults over 2000 seeds: %d forgings, %d outages (%d cold, %d healed early)", forges, outages, cold, heals)
	}
}

// A forging attacker runs alongside the sidecars, and the trials stay
// clean: no forged report is accepted or acknowledged, and none moves a
// verdict (the full checker).
func TestAuxAuth_ForgedReportsChangeNothing(t *testing.T) {
	trials, forged := 0, 0
	for seed := uint64(1); seed <= 600 && trials < 20; seed++ {
		tr := GenerateTrial(seed)
		has := false
		for _, op := range tr.Ops {
			has = has || op.Kind == OpForgeReports
		}
		if !has {
			continue
		}
		trials++
		res := RunTrial(tr, false, nil)
		for _, v := range res.Violations {
			t.Errorf("seed %d: %s", seed, v)
		}
		forged += res.ForgedReports
	}
	if trials == 0 || forged == 0 {
		t.Fatalf("%d trials with an attacker sent %d forged reports", trials, forged)
	}
}

// A cold TokenReview outage over the whole fault window: the gate does not
// count the unauthenticated sidecars' evidence, and the trials stay
// safe.
func TestAuxAuth_ColdOutageStaysSafe(t *testing.T) {
	ran := 0
	for seed := uint64(1); seed <= 600 && ran < 15; seed++ {
		tr := GenerateTrial(seed)
		if !tr.SidecarTopology {
			continue
		}
		pod := false
		for _, op := range tr.Ops {
			pod = pod || isPodFaultOp(op) || op.Kind == OpCrash
		}
		if !pod {
			continue
		}
		ran++
		tr.Ops = append([]Op{{At: tr.WarmupPolls, Kind: OpAuthOutage, K: 1}}, tr.Ops...)
		res := RunTrial(tr, false, nil)
		for _, v := range res.Violations {
			t.Errorf("seed %d: %s", seed, v)
		}
	}
	if ran == 0 {
		t.Fatal("no trial ran")
	}
}
