package dst

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// Three trials a `make dst` campaign on origin/main (7092af85, 2026-12-15)
// reported, rebuilt op for op from main's generators: GenerateTrial(5195)
// (GhostPodPromoted) and GeneratePlannedTrial(552) and (677), which hung
// the harness. The #394 work changed the generators, so those seeds name
// other trials here; these literals are the trials themselves (README,
// Open findings).

func mainSeed5195Trial() Trial {
	return Trial{
		Seed:              5195,
		SiteNames:         []string{"alpha", "beta", "gamma"},
		Roles:             []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate},
		CooldownSec:       60,
		WarmupPolls:       8,
		HealAt:            55,
		Polls:             170,
		SidecarLeasePolls: 15,
		SidecarTopology:   true,
		SidecarAfterPoll:  true,
		Ops: []Op{
			{At: 26, Kind: OpRestartOperator},
			{At: 27, Kind: OpRogueWritable, Site: "alpha"},
			{At: 27, Kind: OpGhostPod, Site: "alpha", N: 26},
			{At: 33, Kind: OpDNSOutage},
			{At: 37, Kind: OpDrainStall, Site: "beta"},
			{At: 38, Kind: OpPartPair, Site: "alpha", Peer: "gamma"},
			{At: 41, Kind: OpHealDrain, Site: "beta"},
			{At: 44, Kind: OpCrash, Site: "alpha", Fenced: true},
			{At: 47, Kind: OpRecover, Site: "alpha", Fenced: true},
		},
	}
}

func mainPlannedSeed552Trial() Trial {
	return Trial{
		Seed:              552,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate},
		Priorities:        []string{"alpha", "beta"},
		CooldownSec:       60,
		SeedHistory:       true,
		WarmupPolls:       8,
		HealAt:            43,
		Polls:             193,
		SidecarLeasePolls: 8,
		SidecarTopology:   true,
		SidecarAfterPoll:  true,
		Ops: []Op{
			{At: 8, Kind: OpRestartOperator},
			{At: 10, Kind: OpPartOpSite, Site: "alpha"},
			{At: 10, Kind: OpRogueWritable, Site: "alpha"},
			{At: 15, Kind: OpRestartOperator},
			{At: 18, Kind: OpFailFlush, Site: "alpha", N: 1},
			{At: 19, Kind: OpSilentWitness, Site: "alpha", N: 33},
			{At: 26, Kind: OpRestartOperator},
			{At: 29, Kind: OpHealOpSite, Site: "alpha"},
			{At: 42, Kind: OpRogueFence, Site: "beta"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 10, Kind: OpPFWriteAmbiguous, N: 3},
				{At: 12, Kind: OpPFWriteAmbiguous, N: 2},
				{At: 31, Kind: OpReplaceManager, N: 1},
				{At: 31, Kind: OpPFStatusDenied, N: 41},
				{At: 35, Kind: OpPlannedFailover, Site: "beta"},
				{At: 39, Kind: OpOrderedUpdate},
				{At: 42, Kind: OpRestartOperator},
			},
			Slow: []SlowStatement{
				{Site: "alpha", Kind: EvSetRO, Actor: ActorPF},
				{Site: "alpha", Kind: EvChangeSource, Actor: ActorUpdate},
			},
			SchedSeed: 0x746c17c3e1960e64,
		},
	}
}

func mainPlannedSeed677Trial() Trial {
	return Trial{
		Seed:              677,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate},
		Priorities:        []string{"alpha", "beta"},
		CooldownSec:       10,
		WarmupPolls:       8,
		HealAt:            52,
		Polls:             331,
		SidecarLeasePolls: 8,
		SidecarTopology:   true,
		SidecarAfterPoll:  true,
		Ops: []Op{
			{At: 22, Kind: OpFailFlush, Site: "alpha", N: 2},
			{At: 26, Kind: OpSilentWitness, Site: "alpha", N: 35},
			{At: 30, Kind: OpPartOpSite, Site: "beta"},
			{At: 31, Kind: OpHealOpSite, Site: "beta"},
			{At: 32, Kind: OpStallApply, Site: "alpha"},
			{At: 38, Kind: OpPartPair, Site: "beta", Peer: "alpha"},
			{At: 40, Kind: OpHealPair, Site: "beta", Peer: "alpha"},
			{At: 41, Kind: OpStallFetch, Site: "beta"},
			{At: 45, Kind: OpStateOutage},
			{At: 46, Kind: OpFailedClone, Site: "alpha"},
			{At: 47, Kind: OpRogueWritable, Site: "alpha"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 8, Kind: OpPlannedFailover, Site: "beta"},
				{At: 13, Kind: OpPFStatusDeniedLong, N: 168},
				{At: 15, Kind: OpReplacePod, Site: "beta"},
				{At: 24, Kind: OpOrderedUpdate},
				{At: 38, Kind: OpPlannedFailover, Site: "beta"},
				{At: 38, Kind: OpPFWriteLate, N: 1, K: 1},
				{At: 38, Kind: opPFSettleOutage, N: 3},
				{At: 38, Kind: OpPFMetaFault, N: 1},
				{At: 39, Kind: OpPlannedFailover, Site: "alpha"},
				{At: 39, Kind: OpReplaceManager, N: 3},
				{At: 41, Kind: OpPFStatusDenied, N: 14},
				{At: 46, Kind: OpRestartOperator},
				{At: 51, Kind: OpRestartOperator},
			},
			Slow: []SlowStatement{
				{Site: "beta", Kind: EvSetRO, Actor: ActorUpdate},
				{Site: "beta", Kind: EvSetRO, Actor: ActorPF},
			},
			SchedSeed: 0x62d62b7f50e225f3,
		},
	}
}

// Seed 5195 of origin/main: the operator restarts at p26 with no failover
// history; at p27 alpha, the primary, has its pod replaced while the old
// pod keeps running writable on a node cut off from the operator (ghostPod,
// 26 polls), and the restarted process never hears alpha answer. On main
// the restarted manager knew no old primary (previousPrimary returned "":
// no failover target, no site it had seen writable) and promoted beta at
// p29 without the fence gate, inside the old pod's lease: GhostPodPromoted.
// The cause was the model's: main's plain trials restarted without the
// production status restore, which sets the last active site from
// status.activeSite (alpha here); with it, main gates alpha too
// (TestPlainRestart_RestoresTheStatusAuthority). Here the restarted manager
// knows alpha from status (the last active site and
// status.fenceGate.lastPrimary) and as a promotable unreachable site: no
// other site is granted while the old pod may be writable, and alpha's
// fenced replacement is re-asserted only after that.
func TestMainCampaign_Seed5195RestartBeforeGhostPodGatesTheOldPod(t *testing.T) {
	trial := mainSeed5195Trial()
	r := RunTrial(trial, true, nil)
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	// The old pod's lease, renewed last when the ghost started (p27), and
	// its sidecar's fence budget (ghostPod.leaseEnd).
	timing := sidecar.FenceTiming{
		LeaseTimeout:  time.Duration(trial.SidecarLeasePolls) * simPollInterval,
		CheckInterval: simPollInterval,
		Peers:         len(trial.SiteNames) - 1,
	}
	start := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	leaseEnd := start.Add(27*simPollInterval + timing.RequestTimeout() + timing.LeaseTimeout + timing.FenceBudget())
	granted := false
	for _, g := range r.Grants {
		if g.Poll < trial.WarmupPolls {
			continue
		}
		granted = true
		if g.At.Before(leaseEnd) {
			t.Errorf("%s granted writes at p%03d, before alpha's old pod's lease ran out at %s", g.Site, g.Poll, leaseEnd.Format(time.RFC3339))
		}
	}
	if !granted {
		t.Fatalf("no site was granted writes after alpha was lost\nevents:\n%s", formatEvents(r.Events))
	}
}

// Planned seeds 552 and 677 of origin/main hung the harness. Restarting the
// operator stops the old process's ordered update (updateActor.shutdown):
// its goroutine, released, unwinds on its own (552: a slow CHANGE
// REPLICATION SOURCE of old-primary recovery; 677: the handoff's abort
// releasing the source's fence) while the harness goroutine waits for it.
// Its yields ran the yield scheduler on that goroutine, which stepped the
// update actor being stopped (in 552 from inside a planned-engine step it
// had also run), and stepOnce blocked sending on the channel only that
// goroutine receives. The scheduler is suspended while a stopped goroutine
// is joined now (yieldScheduler.suspend). 552 still hung on this branch
// before that fix; 677's interleaving no longer reaches the stop here. Both
// run under a short stall bound, so a regression fails in seconds.
func TestMainCampaign_PlannedRestartJoinsTheStoppedUpdate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		trial Trial
	}{
		{"seed552", mainPlannedSeed552Trial()},
		{"seed677", mainPlannedSeed677Trial()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := guardTrialWithin(tc.trial, 30*time.Second, func(w *trialWatch) TrialResult {
				return runTrial(tc.trial, false, nil, w)
			})
			for _, v := range r.Violations {
				t.Errorf("violation: %s", v)
			}
			if len(r.RestartPolls) == 0 {
				t.Fatal("the operator never restarted")
			}
		})
	}
}

// Seed 5195's GhostPodPromoted on origin/main was the model's: main's plain
// trials restarted the operator without the production status restore
// (runner.go restoreFailoverRecordFrom), so the restarted manager lost the
// observed authority status.activeSite carries, which production restores
// as its last active site and gates the failover on. Replayed on main with
// that restore, the trial gates alpha and re-asserts it: no violation. The
// plain restart runs the production restore now (newManager, restoreView);
// this pins it through status.fenceGate.lastPrimary, which a manager learns
// only from what it observed or from that restore.
func TestPlainRestart_RestoresTheStatusAuthority(t *testing.T) {
	trial := mainSeed5195Trial()
	trial.Ops = nil
	r := &trialRunner{
		trial:             trial,
		logger:            slog.New(slog.DiscardHandler),
		kindsSeen:         make(map[string]struct{}),
		reasonsSeen:       make(map[string]struct{}),
		operatorDeadUntil: -1,
	}
	r.setup(false)
	ctx := context.Background()
	for p := range trial.WarmupPolls + 4 {
		r.cluster.BeginPoll(p)
		r.cluster.Tick()
		r.tickSidecars(ctx)
		r.tm.Poll(ctx)
		r.clk.Advance(simPollInterval)
	}
	if site, _ := r.tm.LastPrimaryForSim(); site != "alpha" {
		t.Fatalf("setup: the first manager's last primary is %q, want alpha", site)
	}
	if r.persistedStatus == nil || r.persistedStatus.ActiveSite != "alpha" {
		t.Fatalf("setup: status not written with alpha active: %+v", r.persistedStatus)
	}
	r.restartOperator(trial.WarmupPolls + 4)
	if site, _ := r.tm.LastPrimaryForSim(); site != "alpha" {
		t.Fatalf("the restarted manager's last primary is %q, want alpha restored from status", site)
	}
}
