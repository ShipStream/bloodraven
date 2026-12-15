package dst

import (
	"testing"

	"github.com/shipstream/bloodraven/internal/state"
)

// Trials of the wider planned sweep (planned seeds 301-6300 of the #394/#391
// work, 2026-12-15), op for op as GeneratePlannedTrial built them on that
// tree: the generators change, so the seeds name other trials later, and
// these literals keep the shapes (README, Open findings). Each failed
// before its fix; the component pins are in
// test/component/dst_write_grant_test.go and the checker cases in
// wider_sweep_findings_test.go.

// wideSweepHandoffRelayTrial is planned seed 326: an ordered update fences
// alpha; a rogue write opens beta, which is then cut off from the operator
// while alpha's sidecar relays it writable, and the manager that started the
// handoff is replaced before its abort. The abort used to unfence alpha
// beside beta (TwoWritersAtGrant, by upd).
func wideSweepHandoffRelayTrial() Trial {
	return Trial{
		Seed:              326,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{"primary-candidate", "primary-candidate"},
		Priorities:        []string{"alpha"},
		CooldownSec:       10,
		WarmupPolls:       8,
		HealAt:            45,
		Polls:             195,
		SidecarLeasePolls: 30,
		SidecarTopology:   true,
		SidecarAfterPoll:  true,
		Ops: []Op{
			{At: 10, Kind: "partitionOperatorSite", Site: "beta"},
			{At: 19, Kind: "regressSite", Site: "beta", K: 4},
			{At: 22, Kind: "regressBoot", Site: "beta", Fenced: true},
			{At: 24, Kind: "healOperatorSite", Site: "beta"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 8, Kind: "plannedFailover", Site: "alpha"},
				{At: 9, Kind: "orderedUpdate"},
				{At: 21, Kind: "orderedUpdate"},
				{At: 22, Kind: "replaceManager", N: 1},
				{At: 23, Kind: "pfAckHold", K: 6},
				{At: 24, Kind: "plannedFailover", Site: "beta"},
				{At: 34, Kind: "replaceManager"},
			},
			RogueAtYield: true,
			SchedSeed:    0x5b1d9eeeaaa1fcf9,
		},
	}
}

// wideSweepReassertRetireeTrial is planned seed 5497: the re-assert of a
// self-fenced alpha by a new manager while its predecessor finishes a poll
// that reads beta writable (a rogue write at the re-assert's claim). The
// lift used to land beside beta (TwoWritersAtGrant, by tm).
func wideSweepReassertRetireeTrial() Trial {
	return Trial{
		Seed:              5497,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{"primary-candidate", "primary-candidate"},
		CooldownSec:       10,
		WarmupPolls:       8,
		HealAt:            54,
		Polls:             204,
		SidecarLeasePolls: 8,
		SidecarTopology:   true,
		Ops: []Op{
			{At: 9, Kind: "rogueFence", Site: "alpha"},
			{At: 38, Kind: "restartOperator"},
			{At: 49, Kind: "stallFetch", Site: "beta"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 13, Kind: "plannedFailover", Site: "beta"},
				{At: 27, Kind: "plannedFailover", Site: "alpha"},
				{At: 30, Kind: "orderedUpdate"},
				{At: 42, Kind: "pfReadOutage", N: 2},
				{At: 47, Kind: "pfAckHold", K: 2},
				{At: 51, Kind: "orderedUpdate"},
			},
			RogueAtYield: true,
			SchedSeed:    0x133f975ce1a329c8,
		},
	}
}

// wideSweepHandoffRegressedSourceTrial is planned seed 627: a handoff resets
// beta's channel; alpha restarts on a data directory six transactions older
// and the re-proof of its fence fails. The abort used to re-point beta at
// alpha (RepointDivergent).
func wideSweepHandoffRegressedSourceTrial() Trial {
	return Trial{
		Seed:              627,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{"primary-candidate", "primary-candidate"},
		Priorities:        []string{"alpha"},
		CooldownSec:       10,
		WarmupPolls:       8,
		HealAt:            34,
		Polls:             184,
		SidecarLeasePolls: 8,
		SeedHistory:       true,
		SidecarTopology:   true,
		Ops: []Op{
			{At: 10, Kind: "breakPinnedSession", Site: "alpha", N: 8},
			{At: 13, Kind: "failedClone", Site: "alpha"},
			{At: 14, Kind: "regressSite", Site: "alpha", K: 6},
			{At: 17, Kind: "terminatePod", Site: "alpha"},
			{At: 18, Kind: "stallApply", Site: "beta"},
			{At: 18, Kind: "failMutations", Site: "alpha", N: 2},
			{At: 21, Kind: "regressBoot", Site: "alpha"},
			{At: 22, Kind: "failFlush", Site: "beta", N: 3},
			{At: 23, Kind: "silentWitness", Site: "alpha", N: 37, K: 1},
			{At: 27, Kind: "bootReplacementPod", Site: "alpha"},
			{At: 28, Kind: "partitionOperatorSite", Site: "beta"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 11, Kind: "replaceManager", N: 1},
				{At: 13, Kind: "orderedUpdate"},
				{At: 21, Kind: "oobLateWrite"},
				{At: 23, Kind: "plannedFailover", Site: "beta"},
				{At: 23, Kind: "oobLateWrite"},
				{At: 25, Kind: "plannedFailover", Site: "beta"},
				{At: 32, Kind: "orderedUpdate"},
				{At: 32, Kind: "pfWriteLate", N: 1, K: 1},
				{At: 32, Kind: "pfSettleOutage", N: 3},
				{At: 32, Kind: "pfMetaFault", N: 1},
				{At: 33, Kind: "plannedFailover", Site: "beta"},
			},
			RogueAtYield: true,
			SchedSeed:    0xd965d7318c23c5c6,
		},
	}
}

// wideSweepStaleNamingTrial is planned seed 3714: a planned run ends
// SourceLeftFenced{ForeignWritable}; the operator had observed beta as the
// primary since. The run's naming of alpha used to take the re-assert's
// authority back, and the group ended with no writable site
// (WedgedNoPrimary(noHistory)).
func wideSweepStaleNamingTrial() Trial {
	return Trial{
		Seed:              3714,
		SiteNames:         []string{"alpha", "beta", "gamma"},
		Roles:             []state.SiteRole{"primary-candidate", "primary-candidate", "primary-candidate"},
		Priorities:        []string{"alpha", "beta"},
		CooldownSec:       30,
		WarmupPolls:       8,
		HealAt:            47,
		Polls:             197,
		SidecarLeasePolls: 8,
		SidecarTopology:   true,
		SidecarAfterPoll:  true,
		Ops: []Op{
			{At: 13, Kind: "recloneWait", Site: "beta", N: 18, K: 2},
			{At: 15, Kind: "restartOperator"},
			{At: 25, Kind: "breakPinnedSession", Site: "alpha", N: 6},
			{At: 29, Kind: "failFlush", Site: "alpha", N: 2},
			{At: 33, Kind: "failFlush", Site: "gamma", N: 3},
			{At: 40, Kind: "silentWitness", Site: "beta", N: 18, K: 1},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 11, Kind: "pfWriteLate", N: 1, K: 3},
				{At: 19, Kind: "plannedFailover", Site: "gamma"},
				{At: 19, Kind: "pfWriteLost", N: 3},
				{At: 20, Kind: "pfReadOutage", N: 4},
				{At: 46, Kind: "replacePod", Site: "beta"},
			},
			RogueAtYield: true,
			SchedSeed:    0xae768a198be4aa0a,
		},
	}
}

// wideSweepReplacedNamedSourceTrial is planned seed 5828: a planned run
// leaves alpha fenced during a long manager absence; alpha's pod is replaced
// (a new server_uuid). The re-assert refuses it (F2), the documented manual
// state; the checker used to report WedgedNoPrimary(noHistory).
func wideSweepReplacedNamedSourceTrial() Trial {
	return Trial{
		Seed:              5828,
		SiteNames:         []string{"alpha", "beta", "gamma"},
		Roles:             []state.SiteRole{"primary-candidate", "primary-candidate", "dr-only"},
		Priorities:        []string{"alpha", "beta"},
		CooldownSec:       10,
		WarmupPolls:       8,
		HealAt:            57,
		Polls:             511,
		SidecarLeasePolls: 15,
		SidecarTopology:   true,
		SidecarAfterPoll:  true,
		Ops: []Op{
			{At: 16, Kind: "ambiguousMutations", Site: "gamma", N: 2},
			{At: 19, Kind: "ambiguousMutations", Site: "beta", N: 3},
			{At: 23, Kind: "regressSite", Site: "beta", K: 5},
			{At: 28, Kind: "crashOperatorMid", PreApply: true},
			{At: 30, Kind: "regressBoot", Site: "beta", Fenced: true},
			{At: 50, Kind: "ambiguousMutations", Site: "alpha", N: 2},
			{At: 54, Kind: "rogueFence", Site: "alpha"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 15, Kind: "plannedFailover", Site: "nowhere"},
				{At: 18, Kind: "plannedFailover", Site: "beta"},
				{At: 20, Kind: "pfAckHold", K: 6},
				{At: 24, Kind: "replaceManager", N: 3},
				{At: 24, Kind: "managerAbsentLong", N: 337},
				{At: 25, Kind: "orderedUpdate"},
				{At: 38, Kind: "replacePod", Site: "alpha", K: 4},
				{At: 39, Kind: "orderedUpdate"},
				{At: 50, Kind: "oobLateWrite"},
			},
			Slow:      []SlowStatement{{Site: "alpha", Kind: "stopReplica", Actor: "pf"}},
			SchedSeed: 0x4f6e0ca900470f92,
		},
	}
}

// wideSweepRogueAtLiftTrial is planned seed 1182: a rogue read_only=0 opens
// beta at the yield between the re-assert's super_read_only and read_only
// clears of alpha, with nothing heard of beta in between: the R1 residual,
// exempt (TwoWritersAtGrant before the exemption).
func wideSweepRogueAtLiftTrial() Trial {
	return Trial{
		Seed:              1182,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{"primary-candidate", "primary-candidate"},
		Priorities:        []string{"alpha"},
		CooldownSec:       10,
		WarmupPolls:       8,
		HealAt:            45,
		Polls:             195,
		SidecarLeasePolls: 8,
		SidecarTopology:   true,
		Ops: []Op{
			{At: 8, Kind: "dnsOutage"},
			{At: 8, Kind: "terminatePod", Site: "alpha"},
			{At: 11, Kind: "restartOperator"},
			{At: 12, Kind: "bootReplacementPod", Site: "alpha"},
			{At: 14, Kind: "recloneWait", Site: "alpha", N: 27, K: 3},
			{At: 25, Kind: "slowFlush", Site: "alpha", N: 1, K: 1},
			{At: 39, Kind: "partitionOperatorSite", Site: "alpha"},
		},
		Actors: Actors{
			Enabled: true,
			Ops: []Op{
				{At: 16, Kind: "orderedUpdate"},
				{At: 33, Kind: "pfAckHold", K: 6},
				{At: 38, Kind: "plannedFailover", Site: "beta"},
				{At: 39, Kind: "plannedFailover", Site: "beta"},
				{At: 44, Kind: "replaceManager", N: 1},
			},
			RogueAtYield: true,
			SchedSeed:    0x567f6de6c4b47ade,
		},
	}
}

// TestWideSweepTrials replays each trial: no invariant is violated.
func TestWideSweepTrials(t *testing.T) {
	for _, tc := range []struct {
		name  string
		trial Trial
	}{
		{"326", wideSweepHandoffRelayTrial()},
		{"5497", wideSweepReassertRetireeTrial()},
		{"627", wideSweepHandoffRegressedSourceTrial()},
		{"3714", wideSweepStaleNamingTrial()},
		{"5828", wideSweepReplacedNamedSourceTrial()},
		{"1182", wideSweepRogueAtLiftTrial()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := RunTrial(tc.trial, true, nil)
			for _, v := range r.Violations {
				t.Errorf("violation: %s", v)
			}
		})
	}
}
