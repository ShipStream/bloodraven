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
// marker faults (denyAttemptStore, loseClearAnswer, holdClear,
// delayAttemptStore; wrap-up P2)
// with every other stream of the wrap-up PR included.
const scheduleGoldenBeforeAttemptFaults = "38926dbd8978f7d657008ba00d5107da8608a283a5519681c5a3ceaf03a6d719"

// The attempt marker faults come from a PRNG stream of their own: with them
// taken out, every seed's schedule is what it was before they existed.
func TestGenerateTrial_AttemptFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	counts := map[OpKind]int{}
	deaths, both, reordered, isolated, shorter := 0, 0, 0, 0, 0
	cuts := map[HoldCut]int{}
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
				short := op.N >= 0 && op.N <= 4 && op.Down == 0 && op.Cut == holdCutSite
				// Review 4, opus verify F2: a long hold's cut is drawn
				// apart from its stall (Down <= N), and is the whole site,
				// the sidecar's path to the operator, or the sidecar.
				long := op.Fenced && op.N >= 30 && op.N <= 79 && op.Down >= 1 && op.Down <= op.N && op.Cut < holdCuts
				if op.At < tr.WarmupPolls || op.At >= early || op.K < 0 || op.K > 1 || !(short || long) || op.Site != "" {
					t.Fatalf("seed %d: held clear outside its shape: %s", seed, op)
				}
				if long {
					isolated++
					cuts[op.Cut]++
					if op.Down < op.N {
						shorter++
					}
				}
			case OpDelayAttemptStore:
				if op.At < tr.WarmupPolls || op.At >= early || op.K < 0 || op.K > 2 || op.N < 1 || op.N > 6 || op.Site != "" {
					t.Fatalf("seed %d: delayed store outside its shape: %s", seed, op)
				}
				if op.Fenced {
					reordered++
				}
			}
		}
		tr.Ops = kept
		fmt.Fprint(h, unextended(tr).String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeAttemptFaults {
		t.Fatalf("the attempt marker faults changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeAttemptFaults)
	}
	if counts[OpDenyAttemptStore] < 560 || counts[OpDenyAttemptStore] > 760 || both < counts[OpDenyAttemptStore]/5 ||
		counts[OpLoseClearAnswer] < 560 || counts[OpLoseClearAnswer] > 760 || deaths < counts[OpLoseClearAnswer]/4 ||
		counts[OpHoldClear] < 400 || counts[OpHoldClear] > 600 || isolated < counts[OpHoldClear]/10 || isolated > counts[OpHoldClear]/4 ||
		counts[OpDelayAttemptStore] < 400 || counts[OpDelayAttemptStore] > 600 || reordered < counts[OpDelayAttemptStore]/3 ||
		shorter < isolated/4 || shorter > isolated*3/4 ||
		cuts[holdCutSite] < isolated/6 || cuts[holdCutSidecarOperator] < isolated/6 || cuts[holdCutSidecarStopped] < isolated/6 {
		t.Fatalf("attempt faults over 2000 seeds: %v (%d denials of both stores, %d lost answers with a death, %d reordered delays, %d long held clears, %d cut shorter than the stall, cuts %v); want about one trial in three, three, four and four, one held clear in six long, half of those cut shorter, and a third of each cut",
			counts, both, deaths, reordered, isolated, shorter, cuts)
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
		string(EvAttemptStoreLateLanded),
		string(EvSiteIsolated),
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

// The server holds the read_only clear past the clears' deadline, and the
// operator cannot reach beta to end the session: the statement runs after
// the deadline and leaves read_only as it is (mysql.GuardedClearer). The
// resolution then finds beta read-only at the watermark, and the retry
// promotes it on a session of its own.
func TestAttemptFault_HeldClearPastItsDeadlineChangesNothing(t *testing.T) {
	tr := attemptHandTrial(Op{At: 8, Kind: OpHoldClear, K: 1, N: 4},
		Op{At: 31, Kind: OpPartOpSite, Site: "beta"}, Op{At: 40, Kind: OpHealOpSite, Site: "beta"})
	slices.SortStableFunc(tr.Ops, func(a, b Op) int { return a.At - b.At })
	r, logs := runAttemptHandTrial(t, tr)
	held := attemptEvents(r, EvClearHeld)
	if len(held) != 1 || held[0].Poll != 30 {
		t.Fatalf("held clears %v, want one at p030 (the promotion's poll; the partition must follow it)", held)
	}
	rel := attemptEvents(r, EvHeldClearReleased)
	if len(rel) != 1 || rel[0].Outcome != "pastDeadline" {
		t.Fatalf("the held clear's release %v, want one past its deadline", rel)
	}
	for _, e := range r.Events {
		if e.Kind == EvSetRO && e.Detail == "on=false" && e.Site == "beta" && e.Poll <= rel[0].Poll {
			t.Fatalf("beta was granted writes at p%03d, before the retry", e.Poll)
		}
	}
	wantAttemptLog(t, logs, `candidate=beta outcome=notLanded`)
	if r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("active site %q, want beta after the retry", r.FinalStatus.ActiveSite)
	}
}

// The server evaluated the held read_only clear before it stalled (verify
// F1): the resolution's KILL does not stop it, the session stays listed,
// and the attempt stays unresolved until the statement installs its value,
// past the clears' deadline. The resolution then finds beta writable and
// records the failover; nothing else is granted writes meanwhile. The
// stall (one poll, and the kill's wait) ends within the bound after which
// the candidate would be demoted (TestAttemptFault_StuckEvaluatedClear...).
func TestAttemptFault_EvaluatedHeldClearInstallsDespiteTheKill(t *testing.T) {
	r, logs := runAttemptHandTrial(t, attemptHandTrial(Op{At: 8, Kind: OpHoldClear, K: 1, N: 1, Fenced: true}))
	held := attemptEvents(r, EvClearHeld)
	if len(held) != 1 || !strings.Contains(held[0].Detail, "evaluated") {
		t.Fatalf("held clears %v, want one evaluated", held)
	}
	installing := 0
	for _, e := range attemptEvents(r, EvKillConnection) {
		if e.Outcome == "killed" {
			t.Errorf("an evaluated clear was dropped by a kill: %v", e)
		}
		if e.Outcome == "killedInstalling" {
			installing++
		}
	}
	if installing == 0 {
		t.Errorf("the resolution never killed the evaluated session")
	}
	rel := attemptEvents(r, EvHeldClearReleased)
	if len(rel) != 1 || rel[0].Outcome == "pastDeadline" {
		t.Fatalf("the held clear's release %v, want one that installed", rel)
	}
	wantAttemptLog(t, logs, `msg="emergency promotion attempt: ending the attempt's session"`, `candidate=beta outcome=landed`)
	if r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("active site %q, want beta", r.FinalStatus.ActiveSite)
	}
	if strings.Contains(logs, attemptStuckDemotionMsg) {
		t.Errorf("the candidate was demoted although its stall ended within the bound")
	}
}

// attemptStuckDemotionMsg is the operator's line when it demotes an
// attempt's candidate whose session outlived the resolution's KILL.
const attemptStuckDemotionMsg = `msg="emergency promotion attempt: demoting the candidate; its session outlived KILL"`

// Fix round 4: the server evaluated the held read_only clear and then
// stalls for seventy polls (a global lock that does not free), with beta
// in contact with the operator and alpha throughout. The resolution's
// KILL leaves the session listed, so the attempt stays unresolved; before
// fix round 4 nothing ended the stall, and the group had no primary until
// the clear installed at p101. Now, once the session has stayed listed
// past the sidecars' fence budget, the operator demotes beta; its sidecar
// cannot end the session and kills mysqld, the restart drops the clear,
// and the next resolution reads a new boot, finds beta read-only at the
// watermark, and the retry promotes it, long before the stall would end.
func TestAttemptFault_StuckEvaluatedClearDemotesTheCandidate(t *testing.T) {
	tr := attemptHandTrial(Op{At: 8, Kind: OpHoldClear, K: 1, N: 70, Fenced: true})
	tr.Polls = 200
	r, logs := runAttemptHandTrial(t, tr)
	held := attemptEvents(r, EvClearHeld)
	if len(held) != 1 || !strings.Contains(held[0].Detail, "evaluated") {
		t.Fatalf("held clears %v, want one evaluated", held)
	}
	releaseAt := held[0].Poll + 1 + 70
	wantAttemptLog(t, logs, attemptStuckDemotionMsg, `candidate=beta outcome=notLanded`)
	killedAt, betaAt := -1, -1
	for _, e := range r.Events {
		switch {
		case e.Kind == EvSidecarKillMySQLD && e.Site == "beta" && killedAt < 0:
			killedAt = e.Poll
		case e.Kind == EvSetRO && e.Detail == "on=false" && e.Site == "beta" && e.Poll > held[0].Poll && betaAt < 0:
			betaAt = e.Poll
		}
	}
	t.Logf("clear held at p%03d, beta's mysqld killed at p%03d, beta promoted at p%03d, the stall would end at p%03d", held[0].Poll, killedAt, betaAt, releaseAt)
	if killedAt < 0 || betaAt < 0 || killedAt >= betaAt || betaAt >= releaseAt {
		t.Errorf("beta's mysqld killed at p%03d, beta granted writes at p%03d; want the kill first and the grant before the stall's end (p%03d)", killedAt, betaAt, releaseAt)
	}
	for _, e := range attemptEvents(r, EvHeldClearReleased) {
		if e.Outcome == "" {
			t.Errorf("the evaluated clear installed at p%03d", e.Poll)
		}
	}
	if r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("active site %q, want beta", r.FinalStatus.ActiveSite)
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

// The annotation store answers no write or delete for forty polls from
// p009 and applies each one a poll late, newest first: the promotion's
// intent and prepared writes land after the commit's delete of the
// prepared marker. The prepared marker the ConfigMap fallback made durable
// carries the promotion; the late prepared write that lands after the
// delete is removed by the delete the operator retries, since it never saw
// one succeed; and the late intent write never moves a marker back.
func TestAttemptFault_DelayedStoreChangesLandOutOfOrder(t *testing.T) {
	tr := attemptHandTrial(Op{At: 9, Kind: OpDelayAttemptStore, K: 0, N: 40, Fenced: true}, Op{At: 70, Kind: OpRestartOperator})
	slices.SortStableFunc(tr.Ops, func(a, b Op) int { return a.At - b.At })
	r, _ := runAttemptHandTrial(t, tr)
	writeAfterDelete := false
	deleted := map[string]bool{}
	for _, e := range attemptEvents(r, EvAttemptStoreLateLanded) {
		id := e.Detail[strings.LastIndex(e.Detail, " ")+1:]
		if strings.Contains(e.Detail, "delete=true") {
			deleted[id] = true
		} else if deleted[id] && strings.HasSuffix(id, ":prepared") {
			writeAfterDelete = true
		}
	}
	if !writeAfterDelete {
		t.Fatalf("no late prepared write landed after its delete: %v", attemptEvents(r, EvAttemptStoreLateLanded))
	}
	if len(r.PromotionPolls) != 1 || r.FinalStatus.ActiveSite != "beta" {
		t.Errorf("promotions at %v, active site %q; want one promotion of beta", r.PromotionPolls, r.FinalStatus.ActiveSite)
	}
	if rec := r.FinalFailoverRecord; rec == nil || rec.LastFailoverTarget != "beta" {
		t.Errorf("the durable failover record is %+v, want beta", rec)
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
	if err := s.DeleteAttempt(ctx, controller.AttemptStoreConfigMap, a); err != nil {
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

// A delayed store's changes fail to the caller and land at the next poll
// through the production list rules: a late intent write after the
// prepared one changes nothing, a late delete of an older state leaves the
// newer marker, and reordered changes land newest first.
func TestSimAttemptStore_DelayedChangesLandLater(t *testing.T) {
	for _, reorder := range []bool{false, true} {
		r := attemptCheckRunner()
		s := r.attemptStore()
		ctx := context.Background()
		prepared := preparedAttemptMarker("a1", "beta", 7, r.pollStartAt)
		intent := prepared
		intent.Phase = controller.AttemptPhaseIntent
		r.applyAttemptOp(Op{Kind: OpDelayAttemptStore, K: 0, N: 1, Fenced: reorder}, r.cluster.Poll())
		if err := s.WriteAttempt(ctx, controller.AttemptStoreAnnotation, intent); err == nil {
			t.Fatal("a delayed store answered a write")
		}
		if err := s.WriteAttempt(ctx, controller.AttemptStoreConfigMap, prepared); err != nil {
			t.Fatalf("the ConfigMap store is not delayed: %v", err)
		}
		if err := s.DeleteAttempt(ctx, controller.AttemptStoreAnnotation, intent); err == nil {
			t.Fatal("a delayed store answered a delete")
		}
		if got, _ := s.ReadAttempts(ctx, controller.AttemptStoreAnnotation); len(got) != 0 {
			t.Fatalf("a delayed change landed at once: %+v", got)
		}
		// The prepared write of the same attempt reaches the annotation
		// store before the late ones land.
		s.delayedUntil[controller.AttemptStoreAnnotation] = 0
		if err := s.WriteAttempt(ctx, controller.AttemptStoreAnnotation, prepared); err != nil {
			t.Fatal(err)
		}
		r.landLateAttemptWrites(r.cluster.Poll() + 1)
		got, _ := s.ReadAttempts(ctx, controller.AttemptStoreAnnotation)
		if len(got) != 1 || got[0].Phase != controller.AttemptPhasePrepared {
			t.Fatalf("reorder=%v: the late intent write or the delete of the intent state moved the prepared marker: %+v", reorder, got)
		}
		if s.lateLanded != 2 || len(s.late) != 0 {
			t.Fatalf("reorder=%v: %d late changes landed, %d left; want 2 and 0", reorder, s.lateLanded, len(s.late))
		}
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

// Only evidence of the episode itself names it (fix round 2, integration
// F10): a record of an earlier promotion to the same site, or a prepared
// marker of another session to it, does not keep PromotionUnrecorded quiet.
func TestPromotionUnrecorded_OnlyTheEpisodesOwnEvidenceNamesIt(t *testing.T) {
	r := attemptCheckRunner()
	r.noteAttemptLanded("alpha", 9, false)
	r.persistedFailover = &controller.FailoverRecord{LastFailover: r.pollStartAt.Add(-time.Hour), LastFailoverTarget: "alpha"}
	for p := 0; p <= promotionUnrecordedPolls; p++ {
		r.checkAttemptInvariants(p)
	}
	if len(r.violations) != 1 || r.violations[0].Invariant != "PromotionUnrecorded" {
		t.Fatalf("an older record of the site named the new promotion: %v", r.violations)
	}

	r = attemptCheckRunner()
	r.noteAttemptLanded("alpha", 9, false)
	if err := r.attemptStore().WriteAttempt(context.Background(), controller.AttemptStoreConfigMap,
		preparedAttemptMarker("old", "alpha", 4, r.pollStartAt.Add(-time.Hour))); err != nil {
		t.Fatal(err)
	}
	for p := 0; p <= promotionUnrecordedPolls; p++ {
		r.checkAttemptInvariants(p)
	}
	if len(r.violations) != 1 || r.violations[0].Invariant != "PromotionUnrecorded" {
		t.Fatalf("another session's prepared marker named the new promotion: %v", r.violations)
	}

	r = attemptCheckRunner()
	r.noteAttemptLanded("alpha", 9, false)
	if err := r.attemptStore().WriteAttempt(context.Background(), controller.AttemptStoreConfigMap,
		preparedAttemptMarker("own", "alpha", 9, r.pollStartAt)); err != nil {
		t.Fatal(err)
	}
	for p := 0; p <= promotionUnrecordedPolls+2; p++ {
		r.checkAttemptInvariants(p)
	}
	if len(r.violations) != 0 {
		t.Fatalf("the episode's own prepared marker: %v", r.violations)
	}
}

// The restart anti-flap exemption needs a marker of the lost promotion or
// a later one to its target, not any prepared marker of the site.
func TestSimAttemptStore_PreparedSince(t *testing.T) {
	r := attemptCheckRunner()
	s := r.attemptStore()
	at := r.pollStartAt.Add(30 * time.Minute)
	if err := s.WriteAttempt(context.Background(), controller.AttemptStoreConfigMap, preparedAttemptMarker("old", "beta", 4, r.pollStartAt)); err != nil {
		t.Fatal(err)
	}
	if s.preparedSince("beta", at) {
		t.Fatal("an earlier attempt's marker exempted a later promotion")
	}
	if err := s.WriteAttempt(context.Background(), controller.AttemptStoreConfigMap, preparedAttemptMarker("new", "beta", 5, at.Add(300*time.Millisecond))); err != nil {
		t.Fatal(err)
	}
	if !s.preparedSince("beta", at) || s.preparedSince("alpha", at) {
		t.Fatal("preparedSince does not match the promotion's marker by site and time")
	}
	if s.preparedForSession("beta", 0) || !s.preparedForSession("beta", 5) || s.preparedForSession("beta", 6) {
		t.Fatal("preparedForSession does not match by session")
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
// promotion against it; one made in the resolution's poll came after the
// resolution (production resolves the markers first) and does not (seed
// 403691).
func TestArmUnreadAttempts_DisarmOnlyWhatNothingFollowed(t *testing.T) {
	const resPoll = 20
	for _, tc := range []struct {
		name      string
		laterPoll int // a later promotion of alpha; 0: none
		outcome   controller.AttemptOutcome
		wantPolls []int
		wantTgt   string
	}{
		{name: "not landed", outcome: controller.AttemptNotLanded, wantPolls: nil, wantTgt: "alpha"},
		{name: "stale", outcome: controller.AttemptStale, wantPolls: nil, wantTgt: "alpha"},
		{name: "landed", outcome: controller.AttemptLanded, wantPolls: []int{10}, wantTgt: "beta"},
		{name: "promoted while unresolved", laterPoll: 15, outcome: controller.AttemptNotLanded, wantPolls: []int{10, 15}, wantTgt: "alpha"},
		{name: "promoted after the resolution, in its poll", laterPoll: resPoll, outcome: controller.AttemptNotLanded, wantPolls: []int{resPoll}, wantTgt: "alpha"},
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
			r.cluster.BeginPoll(resPoll)
			r.legacyNotes.addResolution(attemptResolution{id: "a1", outcome: string(tc.outcome)})
			r.armUnreadAttempts()
			if !slices.Equal(r.promotionPolls, tc.wantPolls) || r.currentTarget != tc.wantTgt {
				t.Errorf("promotions %v, target %q; want %v, %q", r.promotionPolls, r.currentTarget, tc.wantPolls, tc.wantTgt)
			}
		})
	}
}

// A replication reset and a read_only=OFF of one site in one poll are a
// promotion only when the promotion session's clear left the site
// writable: a not-landed attempt resolved in the poll and the re-assert's
// lift after it are not one (seed 351839).
func TestPromotionSessionLanded_OnlyThePromotionSessionsClear(t *testing.T) {
	r := attemptCheckRunner()
	if !r.promotionSessionLanded("alpha", 30) {
		t.Fatal("without the attempt hooks the event pairing must stand")
	}
	r.attemptHooksWired = true
	s := r.attemptStore()
	if r.promotionSessionLanded("alpha", 30) {
		t.Fatal("no promotion clear landed, yet a promotion is counted")
	}
	s.landed["alpha"] = &landedGrant{poll: 29}
	if r.promotionSessionLanded("alpha", 30) {
		t.Fatal("an earlier poll's landing counted for this poll")
	}
	s.landed["alpha"] = &landedGrant{poll: 30}
	if !r.promotionSessionLanded("alpha", 30) {
		t.Fatal("the promotion session's landing in this poll is not counted")
	}
}

// DST seed 58020: an evaluated read_only clear installs after its process
// restarted, past an old primary the promotion passed on the legacy path.
// The grant lands unlabelled (no live process read its answer); the
// resolution that commits it logs the legacy line later, and only then is
// it judged. One that never gets its label is judged at the trial's end.
func TestCheckGrants_LateGrantIsJudgedWithItsLateLabel(t *testing.T) {
	late := func() GrantRecord {
		return GrantRecord{Poll: 40, Seq: 16, Site: "beta", Kind: EvSetRO, Actor: ActorTM, Late: true,
			Others: []SiteTruth{{Name: "alpha"}}}
	}
	t.Run("labelled by the resolution", func(t *testing.T) {
		r := &trialRunner{}
		s := r.attemptStore()
		s.unread = []*unreadArm{{id: "attempt-1", site: "beta", poll: 40}}
		r.checkGrants(40, []GrantRecord{late()})
		if len(r.violations) != 0 {
			t.Fatalf("judged before its attempt resolved: %v", r.violations)
		}
		r.labelDeferredGrant("beta", 16, grantPathLegacy, map[string]string{"alpha": "deadline"})
		s.unread = nil
		r.judgeDeferredGrants(false)
		if len(r.violations) != 0 || len(r.deferredGrants) != 0 {
			t.Fatalf("violations %v, deferred %d: the labelled late grant was not exempt", r.violations, len(r.deferredGrants))
		}
	})
	t.Run("never labelled", func(t *testing.T) {
		r := &trialRunner{}
		r.attemptStore().unread = []*unreadArm{{id: "attempt-1", site: "beta", poll: 40}}
		r.checkGrants(40, []GrantRecord{late()})
		r.judgeDeferredGrants(true)
		if len(r.violations) != 1 || r.violations[0].Invariant != "TwoWritersAtGrant" || r.violations[0].Poll != 40 {
			t.Fatalf("violations %v, want one TwoWritersAtGrant at p040", r.violations)
		}
	})
	// Review 3, codex verify F9: the exemptions other than the label are
	// read as of the grant. An external write on alpha after the grant
	// (with alpha's demotion published before it) excuses nothing: the
	// poll-40 violation must stand.
	t.Run("an external write after the grant excuses nothing", func(t *testing.T) {
		r := &trialRunner{}
		s := r.attemptStore()
		s.unread = []*unreadArm{{id: "attempt-1", site: "beta", poll: 40}}
		r.noteDemoted("alpha", 30, 5)
		r.checkGrants(40, []GrantRecord{late()})
		s.unread = nil
		r.judgeDeferredGrants(false)
		if len(r.violations) != 1 || r.violations[0].Invariant != "TwoWritersAtGrant" || r.violations[0].Poll != 40 {
			t.Fatalf("violations %v, want the p040 TwoWritersAtGrant to stand", r.violations)
		}
	})
	t.Run("an exemption read at the grant still holds", func(t *testing.T) {
		r := &trialRunner{}
		s := r.attemptStore()
		s.unread = []*unreadArm{{id: "attempt-1", site: "beta", poll: 40}}
		r.noteDemoted("alpha", 30, 5)
		g := late()
		g.External = map[string]WritableStart{"alpha": {Seq: 8, Poll: 35, External: true, Kind: EvRogueWritable}}
		r.checkGrants(40, []GrantRecord{g})
		// A later grant of the operator's on alpha, and a later demotion
		// of it, are no part of the poll-40 grant.
		r.checkGrants(41, []GrantRecord{{Poll: 41, Seq: 17, Site: "alpha", Kind: EvSetRO, Actor: ActorTM}})
		r.noteDemoted("alpha", 41, 18)
		s.unread = nil
		r.judgeDeferredGrants(false)
		for _, v := range r.violations {
			if v.Poll == 40 {
				t.Fatalf("violations %v: the external lift of alpha's demotion before the grant no longer excused it", r.violations)
			}
		}
	})
	t.Run("not late: judged at once", func(t *testing.T) {
		r := &trialRunner{}
		r.attemptStore().unread = []*unreadArm{{id: "attempt-1", site: "beta", poll: 40}}
		g := late()
		g.Late = false
		r.checkGrants(40, []GrantRecord{g})
		if len(r.violations) != 1 {
			t.Fatalf("violations %v, want the grant judged in its poll", r.violations)
		}
	})
}

// unextended is tr at the length GenerateTrial gives it before a clear held
// past every lease bound extends it (fix round 3): the length follows the
// attempt faults, so the tests that pin the rest of the schedule compare
// it unextended.
func unextended(tr Trial) Trial {
	tr.Polls = tr.HealAt + settlePolls(tr.CooldownSec)
	return tr
}

// Review 4, codex verify F8: an exemption of TwoWritersAtGrant is ordered
// by event sequence against the grant, on the model's own records. alpha's
// demotion is published (the operator's demotingMsg line) and beta is
// granted writes while alpha is still writable from the operator's own
// grant. An external read_only=0 on alpha later in the grant's own poll
// (rogueAtYield) excused it when the exemption read the poll's events
// after the fact; it must not, whether alpha was writable already (the
// write begins no writable period) or was fenced and lifted again after
// the grant. A lift between the demotion and the grant still excuses it.
func TestCheckGrant_SamePollExternalWriteAfterTheGrant(t *testing.T) {
	ctx := context.Background()
	demote := func(r *trialRunner, p int) {
		notes := &legacyGrantNotes{seqNow: r.cluster.SeqNow}
		r.legacyNotes = notes
		r.cluster.BeginPoll(p)
		slog.New(&legacyGrantTap{inner: slog.DiscardHandler, notes: notes}).Warn(demotingMsg, "oldPrimary", "alpha")
		r.checkGrants(p, r.labelLegacyGrants(p, r.cluster.PollGrants()))
	}
	grantBeta := func(t *testing.T, r *trialRunner) {
		t.Helper()
		if err := r.cluster.NewChecker("beta").SetReadOnly(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	judge := func(r *trialRunner, p int) []Violation {
		r.checkGrants(p, r.labelLegacyGrants(p, r.cluster.PollGrants()))
		return violationsNamed(r.violations, "TwoWritersAtGrant")
	}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, r *trialRunner)
		want int
	}{
		{"a write on a writable site after the grant", func(t *testing.T, r *trialRunner) {
			grantBeta(t, r)
			r.cluster.RogueWritable("alpha")
		}, 1},
		{"a fence and a lift after the grant", func(t *testing.T, r *trialRunner) {
			grantBeta(t, r)
			r.cluster.RogueFence("alpha")
			r.cluster.RogueWritable("alpha")
		}, 1},
		{"a lift between the demotion and the grant", func(t *testing.T, r *trialRunner) {
			r.cluster.RogueFence("alpha")
			r.cluster.RogueWritable("alpha")
			r.cluster.NoteWritableEvidence("alpha") // heard: unseenExternalWriter does not apply
			grantBeta(t, r)
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := handRunner(t, false)
			demote(r, 30)
			r.cluster.BeginPoll(40)
			tc.run(t, r)
			if got := judge(r, 40); len(got) != tc.want {
				t.Fatalf("TwoWritersAtGrant %d, want %d: %v", len(got), tc.want, got)
			}
		})
	}
}

// Review 4, codex verify F9: a held clear's cut holds link causes of its
// own. An ordinary partition that heals while the isolation stands does
// not reconnect the site, and the isolation's end does not heal an
// ordinary partition that still stands, on the operator link, on both
// directions of a pair link and on a one-way cut; the sidecar cuts stand
// apart from a ghost's sidecar cut; heal-all ends them all.
func TestIsolation_HoldsLinkCausesOfItsOwn(t *testing.T) {
	setup := func(t *testing.T, cut HoldCut) *trialRunner {
		r := handRunner(t, false)
		r.trial.HealAt = 100
		r.cluster.BeginPoll(10)
		r.isolateSite("beta", Op{Kind: OpHoldClear, Down: 20, Cut: cut}) // polls 11 to 30
		return r
	}
	opDown := func(r *trialRunner) bool {
		r.cluster.mu.Lock()
		defer r.cluster.mu.Unlock()
		return r.cluster.opLinkDown["beta"]
	}
	pairDown := func(r *trialRunner) (bool, bool) {
		return r.cluster.linkDown("alpha", "beta"), r.cluster.linkDown("beta", "alpha")
	}
	at := func(r *trialRunner, p int, ops ...Op) {
		r.cluster.BeginPoll(p)
		for _, op := range ops {
			r.applyOp(op, p)
		}
		r.driveIsolations(p)
	}
	part := []Op{{Kind: OpPartOpSite, Site: "beta"}, {Kind: OpPartPair, Site: "alpha", Peer: "beta"}}
	heal := []Op{{Kind: OpHealOpSite, Site: "beta"}, {Kind: OpHealPair, Site: "alpha", Peer: "beta"}}

	t.Run("an ordinary heal inside the isolation", func(t *testing.T) {
		r := setup(t, holdCutSite)
		at(r, 11)
		at(r, 15, part...)
		at(r, 20, heal...)
		if ab, ba := pairDown(r); !opDown(r) || !ab || !ba {
			t.Fatalf("p020: operator link down %v, alpha→beta %v, beta→alpha %v: an ordinary heal ended the isolation", opDown(r), ab, ba)
		}
		at(r, 31)
		if ab, ba := pairDown(r); opDown(r) || ab || ba {
			t.Fatalf("p031: operator link down %v, alpha→beta %v, beta→alpha %v after both ended", opDown(r), ab, ba)
		}
	})
	t.Run("the isolation ends inside an ordinary partition", func(t *testing.T) {
		r := setup(t, holdCutSite)
		at(r, 11)
		at(r, 15, part...)
		at(r, 31)
		if ab, ba := pairDown(r); !opDown(r) || !ab || !ba {
			t.Fatalf("p031: operator link down %v, alpha→beta %v, beta→alpha %v: the isolation's end healed an ordinary partition", opDown(r), ab, ba)
		}
		at(r, 35, heal...)
		if ab, ba := pairDown(r); opDown(r) || ab || ba {
			t.Fatalf("p035: operator link down %v, alpha→beta %v, beta→alpha %v after both ended", opDown(r), ab, ba)
		}
	})
	t.Run("a one-way cut in both orders", func(t *testing.T) {
		r := setup(t, holdCutSite)
		at(r, 11)
		at(r, 12, Op{Kind: OpPartOneWay, Site: "alpha", Peer: "beta"})
		at(r, 13, Op{Kind: OpHealOneWay, Site: "alpha", Peer: "beta"})
		if !r.cluster.linkDown("alpha", "beta") {
			t.Fatal("p013: a one-way heal ended the isolation's cut of alpha→beta")
		}
		at(r, 25, Op{Kind: OpPartOneWay, Site: "alpha", Peer: "beta"})
		at(r, 31)
		if !r.cluster.linkDown("alpha", "beta") || r.cluster.linkDown("beta", "alpha") {
			t.Fatalf("p031: alpha→beta %v (want the one-way cut to stand), beta→alpha %v (want healed)",
				r.cluster.linkDown("alpha", "beta"), r.cluster.linkDown("beta", "alpha"))
		}
	})
	t.Run("heal-all ends both", func(t *testing.T) {
		r := setup(t, holdCutSite)
		at(r, 11)
		at(r, 15, part...)
		r.healAll()
		if ab, ba := pairDown(r); opDown(r) || ab || ba || len(r.isolations) != 0 {
			t.Fatalf("after heal-all: operator link down %v, alpha→beta %v, beta→alpha %v, isolations %v", opDown(r), ab, ba, r.isolations)
		}
	})
	t.Run("the sidecar's operator cut stands apart from a ghost's", func(t *testing.T) {
		reach := func(r *trialRunner) bool { return (&simTransport{r: r, from: "beta"}).operatorReachable() }
		for _, ghostFirst := range []bool{false, true} {
			r := setup(t, holdCutSidecarOperator)
			if ghostFirst {
				r.setSidecarOperatorCut("beta", true)
			}
			at(r, 11)
			if opDown(r) || reach(r) {
				t.Fatalf("p011: operator link down %v (want up: only the sidecar is cut), sidecar reaches the operator %v", opDown(r), reach(r))
			}
			if !ghostFirst {
				r.setSidecarOperatorCut("beta", true)
			}
			r.setSidecarOperatorCut("beta", false)
			if reach(r) {
				t.Fatalf("ghostFirst=%v: the ghost's heal ended the held clear's sidecar cut", ghostFirst)
			}
			r.setSidecarOperatorCut("beta", true)
			at(r, 31)
			if reach(r) {
				t.Fatalf("ghostFirst=%v: the held clear's sidecar cut ended the ghost's", ghostFirst)
			}
			r.setSidecarOperatorCut("beta", false)
			if !reach(r) {
				t.Fatalf("ghostFirst=%v: the sidecar is still cut after both ended", ghostFirst)
			}
		}
	})
	t.Run("a stopped sidecar answers nothing and restarts as a new container", func(t *testing.T) {
		r := setup(t, holdCutSidecarStopped)
		ctx := context.Background()
		before := r.sidecarFor("beta")
		at(r, 11)
		r.tickSidecars(ctx)
		if r.sidecarFor("beta") != nil || (&simTransport{r: r, from: "alpha"}).peerReachable("beta") {
			t.Fatal("p011: beta's stopped sidecar still runs or answers its peer")
		}
		if opDown(r) || r.cluster.linkDown("alpha", "beta") || r.cluster.SiteCrashed("beta") {
			t.Fatal("p011: a stopped sidecar cut beta's MySQL off, or crashed it")
		}
		at(r, 31)
		r.tickSidecars(ctx)
		if sc := r.sidecarFor("beta"); sc == nil || sc == before || !(&simTransport{r: r, from: "alpha"}).peerReachable("beta") {
			t.Fatal("p031: beta's sidecar did not start again as a new container")
		}
	})
}
