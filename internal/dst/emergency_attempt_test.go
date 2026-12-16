package dst

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/state"
)

// scheduleGoldenBeforeAttemptFaults is scheduleGolden without the attempt
// marker faults (denyAttemptStore, loseClearAnswer, holdClear; wrap-up P2)
// with every other stream of the wrap-up PR included.
const scheduleGoldenBeforeAttemptFaults = "38926dbd8978f7d657008ba00d5107da8608a283a5519681c5a3ceaf03a6d719"

// The attempt marker faults come from a PRNG stream of their own: with them
// taken out, every seed's schedule is what it was before they existed.
func TestGenerateTrial_AttemptFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	counts := map[OpKind]int{}
	deaths, both := 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		for _, op := range tr.Ops {
			if !isAttemptFaultOp(op) {
				kept = append(kept, op)
				continue
			}
			counts[op.Kind]++
			early := tr.WarmupPolls + max(1, (tr.HealAt-tr.WarmupPolls)/2)
			switch op.Kind {
			case OpDenyAttemptStore:
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.K < 0 || op.K > 2 || op.N < 2 || op.N > 20 || op.Site != "" {
					t.Fatalf("seed %d: store denial outside its shape: %s", seed, op)
				}
				if op.K == 2 {
					both++
				}
			case OpLoseClearAnswer:
				if op.At < tr.WarmupPolls || op.At >= early || op.K < 0 || op.K > 2 || op.N < 0 || op.N > 2 || op.Site != "" {
					t.Fatalf("seed %d: lost clear answer outside its shape: %s", seed, op)
				}
				if op.N > 0 && op.K < 2 {
					deaths++
				}
			case OpHoldClear:
				if op.At < tr.WarmupPolls || op.At >= early || op.K < 0 || op.K > 1 || op.N < 0 || op.N > 4 || op.Site != "" {
					t.Fatalf("seed %d: held clear outside its shape: %s", seed, op)
				}
			}
		}
		tr.Ops = kept
		fmt.Fprint(h, tr.String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeAttemptFaults {
		t.Fatalf("the attempt marker faults changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeAttemptFaults)
	}
	if counts[OpDenyAttemptStore] < 560 || counts[OpDenyAttemptStore] > 760 || both < counts[OpDenyAttemptStore]/5 ||
		counts[OpLoseClearAnswer] < 560 || counts[OpLoseClearAnswer] > 760 || deaths < counts[OpLoseClearAnswer]/4 ||
		counts[OpHoldClear] < 400 || counts[OpHoldClear] > 600 {
		t.Fatalf("attempt faults over 2000 seeds: %v (%d denials of both stores, %d lost answers with a death); want about one trial in three, three and four",
			counts, both, deaths)
	}
}

// The attempt faults reach what they exist for over the shared 600-seed
// sweep (actorEventCounts, which TestDST_Quick also judges violation-free):
// stores denied, clear answers lost, clears held and the held sessions
// killed by the resolution.
func TestAttemptFaults_SweepReachesTheResolution(t *testing.T) {
	counts := actorEventCounts()
	for _, key := range []string{
		string(EvAttemptStoreDenied),
		string(EvClearAnswerLost),
		string(EvClearHeld),
		string(EvKillConnection) + ":killed",
	} {
		if counts[key] == 0 {
			t.Errorf("no trial of the sweep produced %s", key)
		}
	}
	t.Logf("trials with: denial %d, lost answer %d, held clear %d, held session killed %d",
		counts[string(EvAttemptStoreDenied)], counts[string(EvClearAnswerLost)], counts[string(EvClearHeld)],
		counts[string(EvKillConnection)+":killed"])
}

// attemptHandTrial is a two-site trial whose primary, alpha, crashes at
// p010 and stays down until heal-all: the operator fails over to beta once
// alpha's sidecar lease has run out, with ops added.
func attemptHandTrial(ops ...Op) Trial {
	return Trial{
		Seed:              1,
		SiteNames:         []string{"alpha", "beta"},
		Roles:             []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate},
		CooldownSec:       30,
		SeedHistory:       true,
		WarmupPolls:       8,
		HealAt:            50,
		Polls:             135,
		SidecarLeasePolls: 8,
		SidecarTopology:   true,
		Ops:               append(append([]Op(nil), ops...), Op{At: 10, Kind: OpCrash, Site: "alpha"}),
	}
}

// runAttemptHandTrial runs tr with the operator's logs and fails t on any
// violation.
func runAttemptHandTrial(t *testing.T, tr Trial) (TrialResult, string) {
	t.Helper()
	var buf bytes.Buffer
	r := RunTrial(tr, true, slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	if r.FinalStatus.ActiveSite == "" {
		t.Errorf("the trial ended with no active site")
	}
	return r, buf.String()
}

// attemptEvents returns the events of kind.
func attemptEvents(r TrialResult, kind EventKind) []Event {
	var out []Event
	for _, e := range r.Events {
		if e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

func wantAttemptLog(t *testing.T, logs string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(logs, w) {
			t.Errorf("the operator log lacks %s", w)
		}
	}
}

// The read_only clear lands and its answer is lost: the promotion keeps its
// marker, and the next poll's resolution finds beta writable and records
// the failover.
func TestAttemptFault_LostAnswerIsRecordedByTheResolution(t *testing.T) {
	r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 8, Kind: OpLoseClearAnswer, K: 1}))
	if len(attemptEvents(r, EvClearAnswerLost)) != 1 {
		t.Fatalf("the read_only clear's answer was not lost: %v", attemptEvents(r, EvClearAnswerLost))
	}
	wantAttemptLog(t, logs,
		`msg="emergency promotion attempt recorded" attempt=`,
		`candidate=beta outcome=landed reason="the candidate is writable"`)
	if rec := r.FinalFailoverRecord; rec == nil || rec.LastFailoverTarget != "beta" {
		t.Errorf("the durable failover record is %+v, want beta", rec)
	}
	wantArmedAt(t, r, attemptGrantPoll(t, r))
}

// The read_only clear lands and the process dies before its answer: the
// restarted process (another leader identity) restores the prepared marker
// from the stores and records the failover on its first poll.
func TestAttemptFault_DeathAfterTheClearIsRecordedByTheNextProcess(t *testing.T) {
	r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 8, Kind: OpLoseClearAnswer, K: 1, N: 1}))
	if len(r.RestartPolls) != 1 {
		t.Fatalf("restarts at %v, want one after the death", r.RestartPolls)
	}
	wantAttemptLog(t, logs,
		`reason="restored at operator start; resolved on the first poll"`,
		`candidate=beta outcome=landed reason="the candidate is writable"`)
	if rec := r.FinalFailoverRecord; rec == nil || rec.LastFailoverTarget != "beta" {
		t.Errorf("the durable failover record is %+v, want beta", rec)
	}
	wantArmedAt(t, r, attemptGrantPoll(t, r))
}

// The super_read_only clear lands and its answer is lost: beta is left at
// read_only=1, super_read_only=0 with exactly the attempt's watermark. The
// resolution raises super_read_only, removes the marker as not landed, and
// the failover is decided again.
func TestAttemptFault_PartialClearIsNotLandedAndRetried(t *testing.T) {
	r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 8, Kind: OpLoseClearAnswer, K: 0}))
	if len(attemptEvents(r, EvClearAnswerLost)) != 1 {
		t.Fatalf("the super_read_only clear's answer was not lost")
	}
	wantAttemptLog(t, logs, `candidate=beta outcome=notLanded`)
	if r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("active site %q, want beta after the retry", r.FinalStatus.ActiveSite)
	}
}

// The server holds the read_only clear (a delayed statement) for three
// polls: the resolution finds the attempt's session listed, kills it,
// proves beta did not take the clear, and the retry promotes beta. The held
// statement never applies.
func TestAttemptFault_HeldClearIsKilledBeforeItApplies(t *testing.T) {
	r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 8, Kind: OpHoldClear, K: 1, N: 3}))
	if held := attemptEvents(r, EvClearHeld); len(held) != 1 {
		t.Fatalf("held clears %v, want one", held)
	}
	killed := 0
	for _, e := range attemptEvents(r, EvKillConnection) {
		if e.Outcome == "killed" {
			killed++
		}
	}
	if killed != 1 {
		t.Errorf("the held session was killed %d times, want once", killed)
	}
	if rel := attemptEvents(r, EvHeldClearReleased); len(rel) != 0 {
		t.Errorf("the held clear applied after the kill: %v", rel)
	}
	wantAttemptLog(t, logs, `msg="emergency promotion attempt: ending the attempt's session"`, `candidate=beta outcome=notLanded`)
	if r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("active site %q, want beta after the retry", r.FinalStatus.ActiveSite)
	}
}

// Both stores reject writes for twenty polls from the crash: the emergency
// failover waits (no clear is sent without a durable prepared marker), and
// promotes on the first poll after the stores accept writes again.
func TestAttemptFault_BothStoresDeniedHoldsThePromotion(t *testing.T) {
	// The fence gate holds the promotion until p30 (the lease), so the
	// denial (p10-p39) covers its first attempts; it ends before
	// alpha heals (p50).
	r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 10, Kind: OpDenyAttemptStore, K: 2, N: 30}))
	wantAttemptLog(t, logs, `msg="emergency promotion held: attempt marker not durable"`)
	for _, e := range r.Events {
		if e.Kind == EvSetRO && e.Detail == "on=false" && e.Site == "beta" && e.Poll < 40 {
			t.Fatalf("beta was granted writes at p%03d, while both attempt stores were denied", e.Poll)
		}
	}
	if r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("active site %q, want beta once the stores accept writes", r.FinalStatus.ActiveSite)
	}
}

// One store denied: the other holds the marker, and the failover is not held.
func TestAttemptFault_OneStoreDeniedDoesNotHoldThePromotion(t *testing.T) {
	for _, k := range []int{0, 1} {
		r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 10, Kind: OpDenyAttemptStore, K: k, N: 20}))
		if strings.Contains(logs, `msg="emergency promotion held: attempt marker not durable"`) {
			t.Errorf("k=%d: the promotion was held with one store accepting writes", k)
		}
		if r.FinalStatus.ActiveSite != "beta" {
			t.Errorf("k=%d: active site %q, want beta", k, r.FinalStatus.ActiveSite)
		}
	}
}

// With both record paths denied (antiFlapTrial: beta promoted at p52,
// restart at p60, beta lost at p62), the prepared marker is what carries
// the cooldown: the next process resolves it as landed, records the
// promotion as of the attempt, and refuses the failover back to alpha.
// TestAntiFlapLostWhenEveryDurablePathIsDenied is the same trial with the
// marker wiped.
func TestAttemptMarker_CarriesTheCooldownWhenBothRecordPathsAreDenied(t *testing.T) {
	trial := antiFlapTrial(
		Op{At: 9, Kind: OpStatusOutage},
		Op{At: 9, Kind: OpStateOutage},
	)
	var logs strings.Builder
	r := RunTrial(trial, true, slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if len(r.PromotionPolls) != 1 {
		t.Fatalf("promotions at %v, want one (the restarted process must keep the cooldown)", r.PromotionPolls)
	}
	wantAttemptLog(t, logs.String(), `outcome=landed`)
	wantAttemptLog(t, logs.String(), `msg="failover blocked by anti-flap cooldown"`)
	for _, name := range []string{"AntiFlapStateLost", "CooldownViolated", "PromotionUnrecorded", "PromotionRecordedTwice"} {
		if got := violationsNamed(r.Violations, name); len(got) > 0 {
			t.Errorf("%s: %v", name, got)
		}
	}
	if len(r.LostStatePolls) > 0 {
		t.Errorf("restart at polls %v counted as lost, while the prepared marker was durable", r.LostStatePolls)
	}
}

// attemptGrantPoll is the poll of beta's read_only=OFF grant, which the
// hand trials' promotion makes.
func attemptGrantPoll(t *testing.T, r TrialResult) int {
	t.Helper()
	for _, e := range r.Events {
		if e.Kind == EvSetRO && e.Detail == "on=false" && e.Site == "beta" {
			return e.Poll
		}
	}
	t.Fatal("beta was never granted writes")
	return -1
}

// wantArmedAt asserts that the promotion whose answer was not read counts
// for the anti-flap bookkeeping at its grant's poll once the resolution
// recorded it (armRecordedAttempts), and only once.
func wantArmedAt(t *testing.T, r TrialResult, poll int) {
	t.Helper()
	if n := len(slices.DeleteFunc(slices.Clone(r.PromotionPolls), func(p int) bool { return p != poll })); n != 1 {
		t.Errorf("promotion polls %v: the recorded promotion of p%03d counted %d times, want once", r.PromotionPolls, poll, n)
	}
}

// attemptCheckRunner is a trial runner with a cluster and the attempt store
// only, for the invariants' own tests: alpha is the writable primary.
func attemptCheckRunner() *trialRunner {
	r := &trialRunner{trial: Trial{HealAt: 100}}
	r.cluster = NewCluster([]SiteSpec{
		{Name: "alpha", Host: "alpha.mysql.sim", LoadBalancerIP: "10.0.0.1", UUID: "00000000-0000-0000-0000-000000000001"},
		{Name: "beta", Host: "beta.mysql.sim", LoadBalancerIP: "10.0.0.2", UUID: "00000000-0000-0000-0000-000000000002"},
	}, 100)
	r.pollStartAt = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	return r
}

func preparedAttemptMarker(id, site string, conn uint64, at time.Time) controller.EmergencyAttempt {
	return controller.EmergencyAttempt{V: 1, ID: id, Phase: controller.AttemptPhasePrepared, AttemptAt: at,
		Candidate: controller.AttemptCandidate{Site: site, ConnID: conn}}
}

func TestSimAttemptStore_StoresFailIndependently(t *testing.T) {
	r := attemptCheckRunner()
	s := r.attemptStore()
	ctx := context.Background()
	a := preparedAttemptMarker("a1", "beta", 7, r.pollStartAt)
	s.deniedUntil[controller.AttemptStoreAnnotation] = 5
	if err := s.WriteAttempt(ctx, controller.AttemptStoreAnnotation, a); err == nil {
		t.Fatal("the denied annotation store accepted a write")
	}
	if err := s.WriteAttempt(ctx, controller.AttemptStoreConfigMap, a); err != nil {
		t.Fatalf("the ConfigMap store refused a write while only the annotation store is denied: %v", err)
	}
	if got, _ := s.ReadAttempts(ctx, controller.AttemptStoreAnnotation); len(got) != 0 {
		t.Fatalf("the annotation store holds %v", got)
	}
	if got, _ := s.ReadAttempts(ctx, controller.AttemptStoreConfigMap); len(got) != 1 || got[0].ID != "a1" || !got[0].AttemptAt.Equal(a.AttemptAt) {
		t.Fatalf("the ConfigMap store holds %+v", got)
	}
	if !s.preparedFor("beta", 7) || s.preparedFor("beta", 8) || s.preparedFor("alpha", 0) {
		t.Fatal("preparedFor does not match the marker's site and session")
	}
	// An upsert by id; a fifth unresolved prepared marker is refused.
	for i := 2; i <= 4; i++ {
		if err := s.WriteAttempt(ctx, controller.AttemptStoreConfigMap, preparedAttemptMarker(fmt.Sprintf("a%d", i), "beta", uint64(i), r.pollStartAt)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.WriteAttempt(ctx, controller.AttemptStoreConfigMap, a); err != nil {
		t.Fatalf("an upsert of a held marker: %v", err)
	}
	if err := s.WriteAttempt(ctx, controller.AttemptStoreConfigMap, preparedAttemptMarker("a5", "beta", 5, r.pollStartAt)); err == nil {
		t.Fatal("a fifth unresolved prepared marker was accepted")
	}
	if err := s.DeleteAttempt(ctx, controller.AttemptStoreConfigMap, "a1"); err != nil {
		t.Fatal(err)
	}
	if s.preparedFor("beta", 7) {
		t.Fatal("the deleted marker is still held")
	}
	r.cluster.KillOperator("test")
	if _, err := s.ReadAttempts(ctx, controller.AttemptStoreConfigMap); err == nil {
		t.Fatal("a dead process read the store")
	}
}

func TestClearWithoutDurableMarker_Checker(t *testing.T) {
	r := attemptCheckRunner()
	r.noteAttemptClearSent("beta", 3, EvSetSuperRO)
	if len(r.violations) != 1 || r.violations[0].Invariant != "ClearWithoutDurableMarker" {
		t.Fatalf("a clear with no marker: %v", r.violations)
	}
	r.violations = nil
	s := r.attemptStore()
	if err := s.WriteAttempt(context.Background(), controller.AttemptStoreAnnotation, preparedAttemptMarker("x", "beta", 4, r.pollStartAt)); err != nil {
		t.Fatal(err)
	}
	r.noteAttemptClearSent("beta", 3, EvSetSuperRO)
	if len(r.violations) != 1 {
		t.Fatalf("a clear on another session than the marker's: %v", r.violations)
	}
	r.violations = nil
	r.noteAttemptClearSent("beta", 4, EvSetRO)
	if len(r.violations) != 0 {
		t.Fatalf("a clear with its prepared marker held: %v", r.violations)
	}
}

func TestPromotionUnrecordedAndRecordedTwice_Checker(t *testing.T) {
	// alpha is the only writable site; an emergency promotion's clear on
	// session 9 is what made it so.
	r := attemptCheckRunner()
	r.noteAttemptLanded("alpha", 9, false)
	for p := 0; p <= promotionUnrecordedPolls; p++ {
		r.checkAttemptInvariants(p)
	}
	if len(r.violations) != 1 || r.violations[0].Invariant != "PromotionUnrecorded" {
		t.Fatalf("an unnamed promotion: %v", r.violations)
	}

	r = attemptCheckRunner()
	r.noteAttemptLanded("alpha", 9, false)
	at := r.pollStartAt.Add(time.Second)
	r.persistedFailover = &controller.FailoverRecord{LastFailover: at, LastFailoverTarget: "alpha"}
	for p := 0; p <= promotionUnrecordedPolls+2; p++ {
		r.checkAttemptInvariants(p)
	}
	if len(r.violations) != 0 {
		t.Fatalf("a recorded promotion: %v", r.violations)
	}
	// The status copy names the same site with another event: two
	// failovers for one promotion.
	r.persisted = &controller.TopologySnapshot{LastFailover: at.Add(5 * time.Second), LastFailoverTarget: "alpha"}
	r.checkAttemptInvariants(10)
	if len(r.violations) != 1 || r.violations[0].Invariant != "PromotionRecordedTwice" {
		t.Fatalf("one promotion recorded twice: %v", r.violations)
	}

	// An older record of the site (a promotion before this one) is not
	// counted.
	r = attemptCheckRunner()
	r.noteAttemptLanded("alpha", 9, false)
	r.persisted = &controller.TopologySnapshot{LastFailover: r.pollStartAt.Add(-time.Hour), LastFailoverTarget: "alpha"}
	r.persistedFailover = &controller.FailoverRecord{LastFailover: at, LastFailoverTarget: "alpha"}
	r.checkAttemptInvariants(1)
	if len(r.violations) != 0 {
		t.Fatalf("an older record counted: %v", r.violations)
	}
}

// An unread grant counts for the anti-flap bookkeeping from the poll it
// lands in, as production stamps the cooldown from an unresolved attempt's
// attemptAt. A resolution that finds it not landed disarms it: it leaves
// the promotions, and the target it replaced is restored. A promotion made
// while it was still unresolved keeps it, so the cooldown judges that
// promotion against it.
func TestArmUnreadAttempts_DisarmOnlyWhatNothingFollowed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		laterPoll int // a promotion of alpha before the resolution; 0: none
		outcome   controller.AttemptOutcome
		wantPolls []int
		wantTgt   string
	}{
		{name: "not landed", outcome: controller.AttemptNotLanded, wantPolls: nil, wantTgt: "alpha"},
		{name: "stale", outcome: controller.AttemptStale, wantPolls: nil, wantTgt: "alpha"},
		{name: "landed", outcome: controller.AttemptLanded, wantPolls: []int{10}, wantTgt: "beta"},
		{name: "promoted while unresolved", laterPoll: 15, outcome: controller.AttemptNotLanded, wantPolls: []int{10, 15}, wantTgt: "alpha"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := attemptCheckRunner()
			r.clk = clock.NewFakeClock(r.pollStartAt)
			r.legacyNotes = &legacyGrantNotes{}
			r.currentTarget = "alpha"
			at := r.pollStartAt
			m := preparedAttemptMarker("a1", "beta", 7, at)
			if err := r.attemptStore().WriteAttempt(context.Background(), controller.AttemptStoreAnnotation, m); err != nil {
				t.Fatal(err)
			}
			r.noteUnreadGrant("beta", 7, 10, at)
			r.armUnreadAttempts()
			if !slices.Equal(r.promotionPolls, []int{10}) || r.currentTarget != "beta" {
				t.Fatalf("after the grant: promotions %v, target %q; want [10], beta", r.promotionPolls, r.currentTarget)
			}
			if tc.laterPoll != 0 {
				r.pollStartAt = at.Add(5 * time.Second)
				r.notePromotionPoll(tc.laterPoll)
				r.armPromotion("alpha", r.pollStartAt)
			}
			r.legacyNotes.addResolution(attemptResolution{id: "a1", outcome: string(tc.outcome)})
			r.armUnreadAttempts()
			if !slices.Equal(r.promotionPolls, tc.wantPolls) || r.currentTarget != tc.wantTgt {
				t.Errorf("promotions %v, target %q; want %v, %q", r.promotionPolls, r.currentTarget, tc.wantPolls, tc.wantTgt)
			}
		})
	}
}
