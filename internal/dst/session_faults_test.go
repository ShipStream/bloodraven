package dst

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/state"
)

// scheduleGoldenBeforeSessionFaults is scheduleGolden at the commit before
// the pinned-session break (breakPinnedSession) was added, follower key
// ops (rotateKeyring, unfenceFollower, issue #393) included.
const scheduleGoldenBeforeSessionFaults = "958ff6f696ee4237c9e29620457cd8d6cde6a52a7072ffe7a165c59bff915bcf"

// The session faults come from a PRNG stream of their own: with them taken
// out, every seed's schedule is what it was before they existed.
func TestGenerateTrial_SessionFaultsOnlyAdd(t *testing.T) {
	h := sha256.New()
	breaks, first := 0, 0
	for seed := uint64(1); seed <= 2000; seed++ {
		tr := GenerateTrial(seed)
		kept := tr.Ops[:0:0]
		for _, op := range tr.Ops {
			if isSidecarRotationOp(op) || isAuxAuthOp(op) || isAttemptFaultOp(op) || isGhostBootOp(op) {
				// Drawn from a stream of their own, after the session
				// faults existed
				// (TestGenerateTrial_SidecarRotationFaultsOnlyAdd).
				// Authentication faults: a stream of its own, drawn later
				// (TestGenerateTrial_AuxAuthFaultsOnlyAdd). Attempt marker
				// faults: a later stream of their own
				// (TestGenerateTrial_AttemptFaultsOnlyAdd).
				continue
			}
			if op.Kind == OpBreakPinnedSession {
				breaks++
				if op.Site == tr.SiteNames[0] {
					first++
				}
				if op.At < tr.WarmupPolls || op.At >= tr.HealAt || op.N < 1 || op.N > 10 || op.Site == "" {
					t.Fatalf("seed %d: session break outside its shape: %s", seed, op)
				}
				continue
			}
			kept = append(kept, op)
		}
		tr.Ops = kept
		fmt.Fprint(h, unextended(tr).String())
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != scheduleGoldenBeforeSessionFaults {
		t.Fatalf("the session faults changed the rest of the schedule: hash %s, want %s", got, scheduleGoldenBeforeSessionFaults)
	}
	if breaks < 400 || breaks > 600 || first < breaks*2/3 {
		t.Fatalf("session breaks over 2000 seeds: %d (%d on the first site); want about one trial in four, mostly on the first site", breaks, first)
	}
}

// V2: the connection of the emergency catch-up's pinned session to the
// fenced old primary breaks (a read cancelled at its timeout closes it; a
// sidecar's fence eviction used to kill it). The catch-up must pin a new
// session, prove it reaches the same server, still fenced with its fenced
// set, and go on; before the fix it counted the old primary lost after
// OldPrimaryLossWindow and promoted without its transactions.
//
// The schedule is GenerateTrial(8)'s, written out: alpha, the primary,
// restarts on older data at p023 and boots read-only, not fenced, at p031
// (beta holds what it lost, so it is not re-asserted); the operator fences
// it over SQL at p033, failing over to gamma. The break hits alpha's fifth
// pinned statement from p033: after the identity read, the GTID snapshot,
// the fence, the read-back and the eviction, the catch-up's first read.
func TestSessionBreak_EmergencyCatchUpRepinsTheFencedOldPrimary(t *testing.T) {
	trial := Trial{
		Seed:              8,
		SiteNames:         []string{"alpha", "beta", "gamma"},
		Roles:             []state.SiteRole{state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate, state.SiteRolePrimaryCandidate},
		CooldownSec:       60,
		WarmupPolls:       8,
		HealAt:            37,
		Polls:             152,
		SidecarLeasePolls: 15,
		SidecarTopology:   true,
		Ops: []Op{
			{At: 8, Kind: OpRestartOperator},
			{At: 21, Kind: OpRecloneWait, Site: "gamma", N: 30, K: 2},
			{At: 23, Kind: OpRegressSite, Site: "alpha", K: 3},
			{At: 28, Kind: OpPartPair, Site: "alpha", Peer: "gamma"},
			{At: 31, Kind: OpRegressBoot, Site: "alpha"},
			{At: 31, Kind: OpSilentWitness, Site: "beta", N: 24, K: 1},
			{At: 33, Kind: OpBreakPinnedSession, Site: "alpha", N: 5},
			{At: 36, Kind: OpHealPair, Site: "alpha", Peer: "gamma"},
		},
	}
	var buf bytes.Buffer
	r := RunTrial(trial, true, slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	logs := buf.String()

	broke := false
	for _, e := range r.Events {
		broke = broke || (e.Kind == EvPinBreak && e.Site == "alpha" && e.Poll == 33)
	}
	if !broke {
		t.Errorf("no pinned statement to alpha broke at p033: the trial does not reach the catch-up")
	}
	for _, want := range []string{
		`msg="fenced old primary with super_read_only=ON" oldPrimary=alpha`,
		`msg="emergency failover: catch-up re-pinned the fenced old primary" oldPrimary=alpha`,
		`msg="emergency failover: candidate caught up with fenced old primary" candidate=gamma oldPrimary=alpha`,
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("the operator log lacks %s", want)
		}
	}
	if strings.Contains(logs, "stopped answering during catch-up") {
		t.Error("the catch-up counted the fenced old primary lost after its connection broke")
	}
	for _, v := range r.Violations {
		t.Errorf("violation: %s", v)
	}
	if t.Failed() {
		t.Logf("events:\n%s", formatEvents(r.Events))
	}
}
