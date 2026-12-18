package dst

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

// The checker cases of the wider planned sweep's triage (planned seeds
// 301-6300 on the #394/#391 branch, 2026-12-15; README "Open findings").

// TestAntiFlapStateLost_RecordPrecision: the durable failover record keeps
// whole seconds (its status and annotation times are RFC 3339), while the
// trial clock can stand at a fraction of a second when a promotion lands
// (a fence release's retry sleeps 200ms on it). A record that names the
// promotion's second is the promotion's; only an older second lost it
// (planned seed 482 of the sweep: rehydrated 00:00:36, promotion at
// 00:00:36.4).
func TestAntiFlapStateLost_RecordPrecision(t *testing.T) {
	promotion := mustFakeNow().Add(400 * time.Millisecond)
	for _, tc := range []struct {
		name       string
		rehydrated time.Time
		lost       bool
	}{
		{"the promotion's second", mustFakeNow(), false},
		{"a later second", mustFakeNow().Add(time.Second), false},
		{"the second before", mustFakeNow().Add(-time.Second), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &trialRunner{
				trial:           antiFlapTrial(),
				lastPromotionAt: promotion,
				rehydrated:      controller.FailoverRecord{LastFailover: tc.rehydrated, LastFailoverTarget: "beta"},
			}
			r.checkRehydratedAntiFlap(42)
			got := violationsNamed(r.violations, "AntiFlapStateLost")
			if lost := len(got) > 0; lost != tc.lost {
				t.Fatalf("rehydrated %v after a promotion at %v: AntiFlapStateLost %v, want %v (%v)",
					tc.rehydrated, promotion, lost, tc.lost, r.violations)
			}
			if (len(r.lostStatePolls) > 0) != tc.lost {
				t.Errorf("lostStatePolls = %v, want lost=%v", r.lostStatePolls, tc.lost)
			}
		})
	}
}

// TestRepointDivergent_CountsWhatTheSourceLacks: the detail counts the
// transactions of the repointed site that its new source lacks, not the
// other way round (the sweep's message read "lacks 0 of its transactions"
// for a source six behind).
func TestRepointDivergent_CountsWhatTheSourceLacks(t *testing.T) {
	c := NewCluster([]SiteSpec{
		{Name: "alpha", Host: "alpha.mysql.sim", UUID: "00000000-0000-0000-0000-000000000001"},
		{Name: "beta", Host: "beta.mysql.sim", UUID: "00000000-0000-0000-0000-000000000002"},
	}, 10)
	c.mu.Lock()
	c.byName["beta"].executed["00000000-0000-0000-0000-000000000001"] = 16
	c.byName["beta"].ioWant, c.byName["beta"].sqlWant = false, false
	c.mu.Unlock()
	if err := c.NewChecker("beta").ChangeReplicationSource(t.Context(), mysql.ReplicationSourceOpts{Host: "alpha.mysql.sim"}); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, v := range c.Violations() {
		if v.Invariant == "RepointDivergent" {
			got = append(got, v.Detail)
		}
	}
	if len(got) != 1 || !strings.Contains(got[0], "lacks 6 of its transactions") {
		t.Fatalf("RepointDivergent = %q, want one naming the 6 transactions alpha lacks", got)
	}
}

// TestPlannedInvariant_UnconfirmedBlocksEmergency_GateBound: the operator
// owes the source's promotion within the debounce and 10s, plus what the
// fence gate may take to prove the fence of an old primary it cannot hear
// (the unconfirmed target, cut off from the operator): its lease or a
// witness's coverage of its attestations, the fence budget, the slack
// (plans/final.md §1, §7). The sweep's planned seeds 1533 (the source,
// the only witness, cut off from the operator two polls before the
// window), 2200 (a legacy sidecar: the labelled deadline after a 30s
// lease) and 6262 (a 30s lease) were held by the gate past the fixed 15
// polls and promoted, or re-asserted, within the bound.
func TestPlannedInvariant_UnconfirmedBlocksEmergency_GateBound(t *testing.T) {
	timing := sidecar.FenceTiming{LeaseTimeout: 30 * time.Second, CheckInterval: time.Second, Peers: 1}
	gate := fenceGateGracePolls(timing)
	if gate < 30 {
		t.Fatalf("fenceGateGracePolls(%+v) = %d, want at least the 30s lease", timing, gate)
	}
	f := newMonFixture(t)
	f.mon.gateGrace = gate
	f.write(v1beta1.PlannedFailoverPhasePromoting, nil, nil)
	_ = f.pf("alpha").SetSuperReadOnly(pfCtx(), true)
	f.passGate()
	_ = f.pf("beta").SetReadOnly(pfCtx(), false)
	f.c.Crash("beta")
	f.terminal(v1beta1.PlannedFailoverOutcomePromotedUnconfirmed)
	for p := 1; p <= unconfirmedGrace+gate; p++ {
		f.mon.endPoll(p, true)
	}
	f.want()
	f.mon.endPoll(unconfirmedGrace+gate+1, true)
	f.want("UnconfirmedBlocksEmergency")
}

// TestCheckWedge_PlannedBindingToAReplacedServer: with no failover
// history, a planned run's named source is the re-assert's authority; one
// that answers as another server than the run's fence names (its pod was
// replaced) is never lifted (F2), the documented manual state. The sweep's
// planned seed 5828: the run left alpha fenced during a long manager
// absence, alpha's pod was replaced, and the group ended with no writable
// site. The same server is still owed its re-assert.
func TestCheckWedge_PlannedBindingToAReplacedServer(t *testing.T) {
	const bound, replaced = "00000000-0000-0000-0000-000000000001", "00000001-0000-0000-0000-000000000001"
	whole := gtidVec{bound: 122}
	for _, tc := range []struct {
		name, serverUUID string
		wedge            bool
	}{
		{"the bound server", bound, true},
		{"a replaced server", replaced, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &trialRunner{
				trial: Trial{SiteNames: []string{"alpha", "beta"},
					Roles: []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate}, Polls: 300},
				clk: clock.NewFakeClock(mustFakeNow()),
				wedgeAuthorityForTest: func() (string, string, string, string) {
					return "alpha", "mysql-alpha-0", "alpha", bound
				},
			}
			byName := map[string]SiteTruth{
				"alpha": {Name: "alpha", ReadOnly: true, SuperReadOnly: true, Executed: whole, ServerUUID: tc.serverUUID},
				"beta":  {Name: "beta", ReadOnly: true, SuperReadOnly: true, Executed: whole, ServerUUID: "00000000-0000-0000-0000-000000000002"},
			}
			if got := r.checkWedge(byName); (len(got) > 0) != tc.wedge {
				t.Fatalf("checkWedge = %v, want a wedge: %v", got, tc.wedge)
			}
		})
	}
}

// TestCheckGrant_UnseenExternalWriter: TwoWritersAtGrant exempts exactly a
// writer that an external write opened (a human's read_only=0, a writable
// boot) and that the granting operator process never heard answer
// writable before it issued the grant, and that it never demoted since:
// the residual of application and administrator writes (R1). The sweep's
// 17 grants of that shape (a rogue write at a yield inside the grant's own
// sequence, or on a site cut off from the operator and every peer) are
// exempt; evidence of the writer, a demotion of it, an operator grant
// that made it writable, or an old pod still count.
func TestCheckGrant_UnseenExternalWriter(t *testing.T) {
	writable := SiteTruth{Name: "beta"}
	external := map[string]WritableStart{"beta": {Seq: 10, Poll: 5, External: true, Kind: EvRecoverSite}}
	grant := func(g GrantRecord) GrantRecord {
		g.Poll, g.Seq, g.Site = 9, 20, "alpha"
		return g
	}
	cases := []struct {
		name      string
		grant     GrantRecord
		demotions []demotion
		want      int
	}{
		{"external, never heard: exempt", grant(GrantRecord{Others: []SiteTruth{writable}, External: external}), nil, 0},
		{"external, heard only before it", grant(GrantRecord{Others: []SiteTruth{writable}, External: external,
			Evidence: map[string]int{"beta": 10}}), nil, 0},
		{"external, heard after it", grant(GrantRecord{Others: []SiteTruth{writable}, External: external,
			Evidence: map[string]int{"beta": 11}}), nil, 1},
		{"external, demoted since", grant(GrantRecord{Others: []SiteTruth{writable}, External: external}),
			[]demotion{{poll: 6, seq: 12}}, 1},
		{"external, demoted at its poll", grant(GrantRecord{Others: []SiteTruth{writable}, External: external}),
			[]demotion{{poll: 5, seq: 11}}, 1},
		// Review 4, codex verify F9: a demotion published after the grant
		// is no part of it.
		{"external, demoted only after the grant", grant(GrantRecord{Others: []SiteTruth{writable}, External: external}),
			[]demotion{{poll: 9, seq: 21}}, 0},
		{"external, demoted before it", grant(GrantRecord{Others: []SiteTruth{writable}, External: external}),
			[]demotion{{poll: 4, seq: 8}}, 0},
		{"not an external write", grant(GrantRecord{Others: []SiteTruth{writable}}), nil, 1},
		{"an old pod", grant(GrantRecord{Others: []SiteTruth{{Name: "beta", Crashed: true}}, Ghosts: []string{"beta"},
			External: external}), nil, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &trialRunner{}
			for _, d := range tc.demotions {
				r.noteDemoted("beta", d.poll, d.seq)
			}
			r.checkGrants(9, []GrantRecord{tc.grant})
			if got := violationsNamed(r.violations, "TwoWritersAtGrant"); len(got) != tc.want {
				t.Fatalf("TwoWritersAtGrant %d, want %d: %v", len(got), tc.want, r.violations)
			}
		})
	}
}

// TestGrantRecord_ExternalStartAndEvidence: the model records what began a
// writer's writable period and what the operator had heard of it when the
// grant's statement was issued; an operator grant begins the granted
// site's own period, and a restart forgets the evidence.
func TestGrantRecord_ExternalStartAndEvidence(t *testing.T) {
	r := handRunner(t, false)
	ctx := context.Background()
	r.cluster.BeginPoll(1)
	r.cluster.RogueFence("alpha")
	r.cluster.RogueWritable("beta")
	if err := r.cluster.NewChecker("alpha").SetReadOnly(ctx, false); err != nil {
		t.Fatal(err)
	}
	g := r.cluster.PollGrants()
	if len(g) != 1 || g[0].Site != "alpha" || !g[0].External["beta"].External || len(g[0].Evidence) != 0 {
		t.Fatalf("grant %+v, want beta's external start and no evidence", g)
	}
	// The operator reads beta writable, then grants: evidence.
	r.cluster.BeginPoll(2)
	r.cluster.RogueFence("alpha")
	if _, err := r.cluster.NewChecker("beta").CheckReadOnly(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.cluster.NewChecker("alpha").SetReadOnly(ctx, false); err != nil {
		t.Fatal(err)
	}
	g = r.cluster.PollGrants()
	if len(g) != 1 || g[0].Evidence["beta"] <= g[0].External["beta"].Seq {
		t.Fatalf("grant %+v, want beta's evidence after its external start", g)
	}
	r.cluster.ForgetOperatorEvidence()
	r.cluster.BeginPoll(3)
	r.cluster.RogueFence("alpha")
	if err := r.cluster.NewChecker("alpha").SetReadOnly(ctx, false); err != nil {
		t.Fatal(err)
	}
	if g = r.cluster.PollGrants(); len(g) != 1 || len(g[0].Evidence) != 0 {
		t.Fatalf("grant %+v, want no evidence after the process was replaced", g)
	}
	// An operator grant on beta begins an operator period: not external.
	r.cluster.BeginPoll(4)
	r.cluster.RogueFence("beta")
	if err := r.cluster.NewChecker("beta").SetReadOnly(ctx, false); err != nil {
		t.Fatal(err)
	}
	r.cluster.RogueFence("alpha")
	if err := r.cluster.NewChecker("alpha").SetReadOnly(ctx, false); err != nil {
		t.Fatal(err)
	}
	g = r.cluster.PollGrants()
	if len(g) != 2 || g[1].Site != "alpha" || g[1].External["beta"].External {
		t.Fatalf("grants %+v, want beta's period the operator's", g)
	}
}

// TestGrantRecord_OperatorStatementOnAWritableSiteIsItsPeriod: an operator
// read_only=0 on a site an external write had already opened grants
// nothing, but the site is writable from then on because the operator made
// it so: its period is the operator's, and a later grant beside it is
// judged, not exempted as an unseen external writer.
func TestGrantRecord_OperatorStatementOnAWritableSiteIsItsPeriod(t *testing.T) {
	ctx := context.Background()
	for _, stmt := range []struct {
		name string
		run  func(m mysql.Checker) error
	}{
		{"read_only=0", func(m mysql.Checker) error {
			return m.SetReadOnly(ctx, false)
		}},
		{"promote", func(m mysql.Checker) error {
			return m.Promote(ctx)
		}},
	} {
		t.Run(stmt.name, func(t *testing.T) {
			r := handRunner(t, false)
			r.cluster.BeginPoll(1)
			r.cluster.RogueWritable("beta")
			if err := stmt.run(r.cluster.NewChecker("beta")); err != nil {
				t.Fatal(err)
			}
			if g := r.cluster.PollGrants(); len(g) != 0 {
				t.Fatalf("grants %+v, want none: beta was writable already", g)
			}
			r.cluster.RogueFence("alpha")
			if err := r.cluster.NewChecker("alpha").SetReadOnly(ctx, false); err != nil {
				t.Fatal(err)
			}
			g := r.cluster.PollGrants()
			if len(g) != 1 || g[0].Site != "alpha" {
				t.Fatalf("grants %+v, want alpha's", g)
			}
			if _, ok := g[0].External["beta"]; ok {
				t.Fatalf("grant %+v: beta's period is still the external write's", g[0])
			}
			r.checkGrants(1, g)
			if got := violationsNamed(r.violations, "TwoWritersAtGrant"); len(got) != 1 {
				t.Fatalf("TwoWritersAtGrant %d, want 1: %v", len(got), r.violations)
			}
		})
	}
}

// TestGrantRecord_FlagReadsAreEvidence: every operator read of a site's
// read_only is evidence that it answers writable, not only the poll's
// probe: the follower fence audit's flags read and fence, and the follower
// key rotation's check. A grant beside a writer one of them read is
// judged.
func TestGrantRecord_FlagReadsAreEvidence(t *testing.T) {
	ctx := context.Background()
	reads := map[string]func(m *simChecker) error{
		"CheckReadOnlyFlags": func(m *simChecker) error {
			_, _, err := m.CheckReadOnlyFlags(ctx)
			return err
		},
		"FenceReadOnlyFollower": func(m *simChecker) error {
			_, err := m.FenceReadOnlyFollower(ctx)
			return err
		},
		"RotateFollowerInnoDBMasterKey": func(m *simChecker) error {
			if _, err := m.RotateFollowerInnoDBMasterKey(ctx, nil); err != nil && !errors.Is(err, mysql.ErrFollowerWritable) {
				return err
			}
			return nil
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			r := handRunner(t, false)
			r.cluster.BeginPoll(1)
			r.cluster.RogueWritable("beta")
			if err := read(r.cluster.NewChecker("beta").(*simChecker)); err != nil {
				t.Fatal(err)
			}
			r.cluster.RogueFence("alpha")
			if err := r.cluster.NewChecker("alpha").SetReadOnly(ctx, false); err != nil {
				t.Fatal(err)
			}
			g := r.cluster.PollGrants()
			if len(g) != 1 || g[0].Evidence["beta"] <= g[0].External["beta"].Seq {
				t.Fatalf("grant %+v, want beta's evidence after its external start", g)
			}
			r.checkGrants(1, g)
			if got := violationsNamed(r.violations, "TwoWritersAtGrant"); len(got) != 1 {
				t.Fatalf("TwoWritersAtGrant %d, want 1: %v", len(got), r.violations)
			}
		})
	}
}
