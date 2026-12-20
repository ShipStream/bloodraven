package dst

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// A trial that stops making progress is reported as TrialStalled, with the
// poll it stalled in, its schedule and the stuck goroutine's stack, and its
// caller gets the result instead of waiting forever.
func TestStallGuard_ReportsAStalledTrial(t *testing.T) {
	trial := GenerateTrial(1)
	release := make(chan struct{})
	defer close(release)
	start := time.Now()
	res := guardTrialWithin(trial, 50*time.Millisecond, func(w *trialWatch) TrialResult {
		w.at(0)
		w.at(3)
		stallGuardTestBlock(release)
		return TrialResult{Trial: trial}
	})
	if waited := time.Since(start); waited > 10*time.Second {
		t.Fatalf("the guard took %s to give up on a trial with a 50ms bound", waited)
	}
	if len(res.Violations) != 1 || res.Violations[0].Invariant != stalledInvariant {
		t.Fatalf("violations %v, want one %s", res.Violations, stalledInvariant)
	}
	v := res.Violations[0]
	if v.Poll != 3 {
		t.Errorf("stalled at poll %d, want 3", v.Poll)
	}
	for _, want := range []string{"stuck in poll 3 of", "seed 1 ", "schedule:", "stallGuardTestBlock"} {
		if !strings.Contains(v.Detail, want) {
			t.Errorf("detail lacks %q:\n%.2000s", want, v.Detail)
		}
	}
	if got := fingerprint(res.Violations); got != stalledInvariant {
		t.Errorf("fingerprint %q, want %q", got, stalledInvariant)
	}
	if res.Trial.Seed != trial.Seed {
		t.Errorf("result names seed %d, want %d", res.Trial.Seed, trial.Seed)
	}
}

// stallGuardTestBlock blocks until release is closed: the stuck frame the
// stalled detail must show.
func stallGuardTestBlock(release <-chan struct{}) { <-release }

// The bound is time without progress, not the trial's length: a trial that
// keeps starting polls runs past it.
func TestStallGuard_ProgressKeepsTheTrialAlive(t *testing.T) {
	trial := GenerateTrial(1)
	res := guardTrialWithin(trial, time.Second, func(w *trialWatch) TrialResult {
		for p := range 60 {
			w.at(p)
			time.Sleep(25 * time.Millisecond)
		}
		return TrialResult{Trial: trial, Signature: "finished"}
	})
	if res.Signature != "finished" || res.Failed() {
		t.Fatalf("a trial that made progress every 25ms for 1.5s was stopped by a 1s bound: %v", res.Violations)
	}
}

// Each kind of trial gets the report its sweeps read.
func TestStallGuard_StalledResultCarriesItsKindsReport(t *testing.T) {
	for _, tc := range []struct {
		name  string
		trial Trial
		ok    func(TrialResult) bool
	}{
		{"planned", GeneratePlannedTrial(1), func(r TrialResult) bool { return r.Planned != nil }},
		{"rollout", GenerateRolloutTrial(1), func(r TrialResult) bool { return r.Rollout != nil }},
		{"restoreGuard", GenerateRestoreGuardTrial(1), func(r TrialResult) bool { return r.RestoreGuard != nil }},
	} {
		res := stalledResult(tc.trial, -1, time.Minute)
		if !tc.ok(res) {
			t.Errorf("%s: a stalled result without its kind's report", tc.name)
		}
		if !strings.Contains(res.Violations[0].Detail, "before its first poll") {
			t.Errorf("%s: detail %.200q", tc.name, res.Violations[0].Detail)
		}
	}
}

// A stalled trial that comes back to life stops at its next poll.
func TestStallGuard_AbandonedTrialStopsAtItsNextPoll(t *testing.T) {
	trial := GenerateTrial(1)
	release := make(chan struct{})
	stopped := make(chan error, 1)
	res := guardTrialWithin(trial, 50*time.Millisecond, func(w *trialWatch) TrialResult {
		defer func() {
			err, _ := recover().(error)
			stopped <- err
		}()
		w.at(0)
		<-release
		w.at(1)
		return TrialResult{Trial: trial}
	})
	if !res.Failed() {
		t.Fatal("the stalled trial was not reported")
	}
	close(release)
	select {
	case err := <-stopped:
		if !errors.Is(err, errTrialAbandoned) {
			t.Fatalf("the abandoned trial went on past its next poll (stopped with %v)", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the abandoned trial never stopped")
	}
}

// A suspended scheduler steps no actor and runs no observer: the harness
// suspends it while it joins a stopped update goroutine, whose yields would
// otherwise run the scheduler on that goroutine (plannedHarness.
// shutdownActors).
func TestYieldScheduler_SuspendedYieldStepsNothing(t *testing.T) {
	s := newYieldScheduler(1)
	steps, observed := 0, 0
	s.addActor(&schedActor{name: "a", pct: 100, step: func(context.Context) { steps++ }})
	s.observe(func(string) { observed++ })
	resume := s.suspend()
	s.Yield("x")
	if steps != 0 || observed != 0 {
		t.Fatalf("a suspended yield stepped %d actors and ran %d observers", steps, observed)
	}
	resume()
	s.Yield("x")
	if steps != 1 || observed != 1 {
		t.Fatalf("after resume: %d steps, %d observers, want 1 and 1", steps, observed)
	}
}

// An update actor being stopped is never stepped again: its goroutine
// unwinds on its own, and a step would send on the channel only that
// goroutine receives.
func TestUpdateActor_StoppingIsNeverReady(t *testing.T) {
	a := &updateActor{state: pauseYield, stopping: true}
	if a.ready() {
		t.Fatal("a stopping update actor reported ready")
	}
}
