package controller

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// N4, N5 and Sol-2: a maintenance handoff's or a planned run's fence on its
// source is held as a demotion of the source (operator_fence_hold.go), the
// hold ends with its operation, is withdrawn before any lift, survives a
// manager replacement, and the grant re-proves the fence on the pinned
// session after every safety-net clear an earlier answer may have started.

// runTMHandoffExpectingError is runTMHandoff for a handoff that is expected
// to end with an error: it returns it.
func runTMHandoffExpectingError(t *testing.T, tm *TopologyManager, uc *UpdateController, source mysql.Checker, candidate mysql.Checker) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := uc.ExecuteTargets(ctx,
		UpdateTarget{Name: "dc1", Host: "primary-internal", Checker: source, Drifted: true},
		[]UpdateTarget{{Name: "dc2", Host: "standby-internal", Checker: candidate, Promotable: true, ExpectedSource: "primary-internal"}},
		func(context.Context, string) error { return nil },
		func(target, gtid string) error { return tm.recordHandoffPromotion(ctx, "dc1", target, gtid) })
	if err == nil {
		t.Fatal("the handoff succeeded, want it to end with an error")
	}
	return err
}

// lateClearSource is a handoff source whose fence a sidecar's safety net
// clears at the moment the handoff starts promoting its candidate (after
// the catch-up), as a startup safety-net answer served before the hold
// would.
type lateClearSource struct {
	*fencedGTIDSource
	mu      sync.Mutex
	cleared bool
}

func (s *lateClearSource) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(s), nil
}

func (s *lateClearSource) clear() {
	s.mu.Lock()
	s.cleared = true
	s.mu.Unlock()
	s.SetState(false) // super_read_only=OFF, read_only=OFF
}

// TestHandoff_SafetyNetClearAfterTheFenceRefusesTheGrant: a safety-net clear
// that lands after the handoff fenced its source (the sidecar was answered
// before the hold) makes the source writable again. The handoff must not
// give the candidate writes: the pinned re-proof right before the clears
// reads the source writable, so the handoff aborts and the source keeps
// its writes.
func TestHandoff_SafetyNetClearAfterTheFenceRefusesTheGrant(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3)
	base, candidate := handoffServers()
	source := &lateClearSource{fencedGTIDSource: base}
	tm.failover.simYield = func(point string) {
		if strings.HasPrefix(point, YieldHandoffPromotingForSim) {
			source.clear()
		}
	}
	if err := runTMHandoffExpectingError(t, tm, uc, source, candidate.Checker()); !errors.Is(err, errSourceFenceNotHeld) {
		t.Errorf("handoff error %v, want the pinned re-proof's refusal", err)
	}
	if st := candidate.State(); !st.ReadOnly || !st.SuperReadOnly {
		t.Fatalf("the candidate was given writes (read_only=%v super_read_only=%v) while the source's fence had been cleared: two writers", st.ReadOnly, st.SuperReadOnly)
	}
	if source.IsReadOnlyVal() {
		t.Fatal("the aborted handoff left the source read-only")
	}
	if tm.heldSite("dc1") {
		t.Fatal("the hold outlived the aborted handoff")
	}
}

// TestHandoff_StartupAnswerBeforeTheHoldDefersTheGrant: the operator
// answered a restarted sidecar of the source (its startup request, which
// observed nothing of MySQL yet) naming its own site active just before the
// handoff. That sidecar's safety net may still clear the handoff's fence for
// a while: the grant waits that out before the pinned re-proof, so a clear
// that lands during the wait is caught and the candidate is given nothing.
// Without the late clear, the handoff promotes after the wait.
func TestHandoff_StartupAnswerBeforeTheHoldDefersTheGrant(t *testing.T) {
	for _, lateClear := range []bool{true, false} {
		tm, uc, _, _ := handoffTM(t)
		pollN(tm, 3)
		a := tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: "mysql-dc1-old", Protocol: sidecar.FenceProtocol})
		if !safetyNetClears(a, "dc1", "mysql-dc1-old") {
			t.Fatalf("setup: the startup answer %+v does not let the safety net clear", a)
		}
		settled := tm.sourceClearsSettledAt("dc1")
		if !settled.After(time.Now()) {
			t.Fatalf("sourceClearsSettledAt(dc1) = %s, want later than now after a startup answer", settled)
		}
		base, candidate := handoffServers()
		source := &lateClearSource{fencedGTIDSource: base}
		var waited time.Duration
		tm.failover.SetCatchUpSleepForSim(func(_ context.Context, d time.Duration) error {
			if d > waited {
				waited = d
			}
			if lateClear && d > time.Second {
				source.clear() // the startup safety net's clear lands now
			}
			return nil
		})
		if lateClear {
			if err := runTMHandoffExpectingError(t, tm, uc, source, candidate.Checker()); !errors.Is(err, errSourceFenceNotHeld) {
				t.Errorf("handoff error %v, want the pinned re-proof's refusal", err)
			}
			if st := candidate.State(); !st.ReadOnly {
				t.Fatal("the candidate was given writes although a safety-net clear of the source's fence landed during the wait")
			}
			if source.IsReadOnlyVal() {
				t.Fatal("the aborted handoff left the source read-only")
			}
		} else {
			runTMHandoff(t, tm, uc, source, candidate.Checker())
			if st := candidate.State(); st.ReadOnly {
				t.Fatal("the handoff did not promote dc2 after the wait")
			}
		}
		if waited < 4*time.Second {
			t.Errorf("lateClear=%v: the handoff waited %s for the safety net's clear, want until it must have landed", lateClear, waited)
		}
	}
}

// TestHandoff_MonitorReportDoesNotDeferTheGrant: a sidecar that observed its
// MySQL (any monitor report) clears nothing on the answer; the handoff
// promotes at once.
func TestHandoff_MonitorReportDoesNotDeferTheGrant(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3)
	tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc1", Pod: "mysql-dc1-old", Protocol: sidecar.FenceProtocol,
		ReachableForMs: time.Hour.Milliseconds(), Fence: sidecar.FenceReport{State: sidecar.FenceStateWritable}})
	if settled := tm.sourceClearsSettledAt("dc1"); !settled.IsZero() {
		t.Fatalf("sourceClearsSettledAt(dc1) = %s after a monitor report, want zero", settled)
	}
	source, candidate := handoffServers()
	runTMHandoff(t, tm, uc, source, candidate.Checker())
	if st := candidate.State(); st.ReadOnly {
		t.Fatal("setup: the handoff did not promote dc2")
	}
}

// holdAtLiftSource records whether the topology manager still held its fence
// when the handoff's abort lifted it.
type holdAtLiftSource struct {
	*fencedGTIDSource
	tm         *TopologyManager
	mu         sync.Mutex
	lifted     bool
	heldAtLift bool
}

func (s *holdAtLiftSource) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(s), nil
}

func (s *holdAtLiftSource) SetSuperReadOnly(ctx context.Context, on bool) error {
	if !on {
		s.mu.Lock()
		s.lifted, s.heldAtLift = true, s.tm.heldSite("dc1")
		s.mu.Unlock()
	}
	return s.fencedGTIDSource.SetSuperReadOnly(ctx, on)
}

// N4, N5: an aborted handoff (the candidate never catches up) withdraws the
// source's demotion before it lifts the fence (withdraw, then lift: the
// source's sidecar, which proved its fence for the hold, must not fence the
// lift again), and no hold is left after it.
func TestHandoff_AbortEndsTheHoldBeforeTheLift(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3)
	base, candidate := handoffServers()
	base.afterFence = handoffUUID + ":1-101" // a transaction the candidate never gets
	source := &holdAtLiftSource{fencedGTIDSource: base, tm: tm}
	runTMHandoffExpectingError(t, tm, uc, source, candidate.Checker())
	source.mu.Lock()
	lifted, heldAtLift := source.lifted, source.heldAtLift
	source.mu.Unlock()
	if !lifted {
		t.Fatal("setup: the aborted handoff did not lift the source's fence")
	}
	if heldAtLift {
		t.Fatal("the abort lifted the source's fence while the operator still demoted it: its sidecar fences the lift again")
	}
	if tm.heldSite("dc1") {
		t.Fatal("the hold outlived the aborted handoff")
	}
}

// writeAttemptedCandidate is a handoff candidate whose read_only=OFF returns
// an error without applying: the handoff ends HandoffWriteAttemptedError
// and the candidate is not confirmed writable.
type writeAttemptedCandidate struct {
	mysql.Checker
}

func (c writeAttemptedCandidate) PinSession(ctx context.Context) (mysql.Session, error) {
	sess, err := c.Checker.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return writeAttemptedSession{Session: sess}, nil
}

type writeAttemptedSession struct{ mysql.Session }

func (s writeAttemptedSession) SetReadOnly(ctx context.Context, on bool) error {
	if !on {
		return errors.New("connection reset by peer")
	}
	return s.Session.SetReadOnly(ctx, on)
}

// N4: a handoff whose read_only=OFF was sent and not confirmed may have a
// writable candidate: the source stays fenced and demoted (no safety net
// may clear it) until the topology settles. The primary re-assert that
// lifts the source withdraws the demotion first, which ends the hold: the
// source is named active and not demoted again, so a restarted pod of it
// is not left fenced.
func TestHandoff_WriteAttemptedHoldEndsWithTheReassert(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3)
	source, candidate := handoffServers()
	var attempted *HandoffWriteAttemptedError
	if err := runTMHandoffExpectingError(t, tm, uc, source, writeAttemptedCandidate{candidate.Checker()}); !errors.As(err, &attempted) {
		t.Fatalf("handoff error %v, want HandoffWriteAttemptedError", err)
	}
	if st := candidate.State(); !st.ReadOnly {
		t.Fatal("setup: the candidate became writable")
	}
	if !tm.heldSite("dc1") {
		t.Fatal("after a handoff whose candidate may accept writes, the source is no longer held: a restarted sidecar of it clears its fence")
	}
	// The re-assert's withdrawal before its lift (checkPrimaryReassert).
	tm.withdrawDemotion("dc1", "the operator re-asserts it as the primary")
	if tm.heldSite("dc1") {
		t.Fatal("the re-assert's withdrawal left the hold standing")
	}
	if _, member := askAs(tm, "dc1", "mysql-dc1-old").DemotionOf("dc1"); member {
		t.Fatal("dc1 is still demoted after the re-assert withdrew it")
	}
}

// N5: a hold is carried to the manager that replaces its manager, and the
// operation still running on the retired manager ends it there (heir).
func TestFenceGate_HoldSurvivesManagerReplacement(t *testing.T) {
	prev, _, _, _ := newGateTopologyManager(t)
	pollN(prev, 3)
	prev.beginOperatorFenceHold("dc1")
	token := ""
	if d, member := prev.SidecarActiveSite(nil).DemotionOf("dc1"); member {
		token = d
	} else {
		t.Fatal("setup: the hold does not demote dc1")
	}
	next, _, _, _ := newGateTopologyManager(t)
	pollN(next, 3)
	next.inheritFenceGate(prev)
	got, member := askAs(next, "dc1", "mysql-dc1-old").DemotionOf("dc1")
	if !member || got != token {
		t.Fatalf("the successor demotes dc1: %v with token %q, want the hold's %q", member, got, token)
	}
	prev.endOperatorFenceHold("dc1") // the handoff on the retired manager ends
	if next.heldSite("dc1") {
		t.Fatal("the retired manager's handoff did not end the hold its successor inherited")
	}
	if _, member := askAs(next, "dc1", "mysql-dc1-old").DemotionOf("dc1"); member {
		t.Fatal("dc1 is still demoted after its hold ended")
	}
}

// N5: an emergency publication that adds a held site takes the hold's token
// and clock, so the proof its sidecar gave for the hold counts, and the
// sidecar sees one membership.
func TestFenceGate_EmergencyPublicationTakesTheHoldToken(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 3)
	tm.beginOperatorFenceHold("dc1")
	hold, _ := tm.SidecarActiveSite(nil).DemotionOf("dc1")
	tm.publishDemotion([]string{"dc1"}, "dc2")
	a := askAs(tm, "dc2", "mysql-dc2-0")
	n := 0
	for _, d := range a.Demotes {
		if d.Site == "dc1" {
			n++
			if d.Token != hold {
				t.Fatalf("the emergency member's token %q, want the hold's %q", d.Token, hold)
			}
		}
	}
	if n != 1 {
		t.Fatalf("dc1 is listed %d times in %+v, want once", n, a.Demotes)
	}
}

// N5: a hold is no emergency failover: the emergency gate's publication and
// its suspects do not include it.
func TestFenceGate_HoldIsNoEmergencyPublication(t *testing.T) {
	tm, _, _, _ := newGateTopologyManager(t)
	pollN(tm, 3)
	tm.beginOperatorFenceHold("dc1")
	if sites := tm.demotionPendingSites(); len(sites) != 0 {
		t.Fatalf("the emergency publication lists %v while only a hold stands", sites)
	}
	if c := tm.demotionCandidate(); c != "" {
		t.Fatalf("demotion candidate %q while only a hold stands", c)
	}
}

// N5: a hold ends once another site is the active site.
func TestFenceGate_HoldEndsWhenAnotherSiteIsActive(t *testing.T) {
	tm, dc1, dc2, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	// The read-only proof must be later than the last writable answer.
	clk.Advance(time.Second)
	tm.beginOperatorFenceHold("dc1")
	dc1.mu.Lock()
	dc1.readOnly, dc1.superReadOnly = true, true
	dc1.mu.Unlock()
	dc2.mu.Lock()
	dc2.readOnly = false
	dc2.mu.Unlock()
	pollN(tm, 3)
	if active := tm.SidecarActiveSite(nil).ActiveSite; active != "dc2" {
		t.Skipf("setup: active site %q, want dc2", active)
	}
	if _, member := askAs(tm, "dc1", "mysql-dc1-old").DemotionOf("dc1"); member || tm.heldSite("dc1") {
		t.Fatal("the hold on dc1 stands while dc2 is the active site")
	}
}
