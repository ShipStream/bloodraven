package dst

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// scheduleGoldenBeforeAuxAuthFaults is scheduleGolden without the
// authentication faults (authOutage, authHeal, forgeReports): every other
// fault stream included, so removing this one stream must give it back.
const scheduleGoldenBeforeAuxAuthFaults = "f2de95fe777958974fff135f4b115ed88dfff629fdfea94e6dffeaf3791127c0"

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
			case OpGhostBoot:
				// Drawn from a later stream of its own
				// (TestGenerateTrial_GhostBootsOnlyAdd).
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
		fmt.Fprint(h, unextended(tr).String())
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

// The simulated verifier's token cache is the operator process's. A warm
// TokenReview outage (K=0) keeps the sidecars' reports accepted while the
// process lives and across a manager replaced inside it; an operator
// restart (a new process, or a leader change) starts with no reviewed
// token, so the same reports are unverifiable until the outage heals.
func TestAuxAuth_RestartDropsTheWarmCache(t *testing.T) {
	r := handRunner(t, true)
	site := r.trial.SiteNames[0]
	report := func() controller.AuxRequest {
		return r.auxRequestFor(&sidecar.SidecarReport{Site: site, Pod: r.podName(site), Protocol: sidecar.FenceProtocol})
	}
	if req := report(); !req.Accepted {
		t.Fatalf("setup: report not accepted (%s)", req.Reason)
	}
	r.applyOp(Op{At: 1, Kind: OpAuthOutage, K: 0}, 1)
	if req := report(); !req.Accepted {
		t.Fatalf("a warm outage rejected a cached pod's report (%s)", req.Reason)
	}
	before := r.tm
	r.pl.applyOp(Op{At: 2, Kind: OpReplaceManager}, 2)
	if r.tm == before {
		t.Fatal("setup: the manager was not replaced")
	}
	if req := report(); !req.Accepted {
		t.Fatalf("a manager replaced in the process lost the verifier's cache (%s)", req.Reason)
	}
	r.applyOp(Op{At: 3, Kind: OpRestartOperator}, 3)
	if req := report(); req.Accepted || req.Reason != sidecar.RejectUnverifiable {
		t.Fatalf("after a restart during the outage: accepted=%v reason=%q, want unverifiable", req.Accepted, req.Reason)
	}
	r.applyOp(Op{At: 4, Kind: OpAuthHeal}, 4)
	if req := report(); !req.Accepted {
		t.Fatalf("after the outage healed: not accepted (%s)", req.Reason)
	}
}

// Whole trials: a warm TokenReview outage, then an operator restart two
// polls later, ahead of each trial's pod faults. The new process has no
// cached token, so evidence-dependent promotions wait for the outage to
// heal (heal-all), and the trials stay safe.
func TestAuxAuth_WarmOutageThenRestartStaysSafe(t *testing.T) {
	ran := 0
	for seed := uint64(1); seed <= 600 && ran < 12; seed++ {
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
		ops := []Op{{At: tr.WarmupPolls, Kind: OpAuthOutage, K: 0}, {At: tr.WarmupPolls + 2, Kind: OpRestartOperator}}
		for _, op := range tr.Ops {
			if op.At < tr.WarmupPolls+2 {
				// Keep the schedule ordered: the restart comes first.
				op.At = tr.WarmupPolls + 2
			}
			ops = append(ops, op)
		}
		tr.Ops = ops
		res := RunTrial(tr, false, nil)
		for _, v := range res.Violations {
			t.Errorf("seed %d: %s", seed, v)
		}
	}
	if ran == 0 {
		t.Fatal("no trial ran")
	}
}
