package dst

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// The stall guard. Every trial runs on a goroutine of its own, watched: a
// trial that stops making progress fails as TrialStalled instead of hanging
// the sweep that runs it until the test binary's -timeout kills the whole
// package with it.
//
// Progress is a poll started (trialWatch.at, from the loop of the failover
// and planned-failover trials). The rollout and restore-guard trials report
// none, so for them the bound runs from the trial's start. A trial normally
// takes milliseconds (a rollout trial about a second), so the bound, five
// minutes without progress by default, is reached only by a trial that will
// never finish: two of the harness's goroutines waiting on each other (the
// planned seeds 552 and 677 of origin/main's campaign; see
// yieldScheduler.suspend), a production goroutine waiting for something the
// model never produces, or a loop that never returns. DST_STALL_SECONDS sets
// another bound.
//
// A stalled trial's goroutines cannot be stopped. They are abandoned where
// they are blocked, and one that comes back to life stops at its next poll.
// The result names the trial, the poll it stalled in and every goroutine's
// stack, and reads nothing of the abandoned runner's state, which its
// goroutines may still be using.

// stalledInvariant is the stall guard's violation (and fingerprint).
const stalledInvariant = "TrialStalled"

// defaultStallLimit is how long a trial may go without progress.
const defaultStallLimit = 5 * time.Minute

// stallStackLimit caps the goroutine dump in a TrialStalled detail.
const stallStackLimit = 256 << 10

// errTrialAbandoned stops a trial its guard gave up on, at its next poll.
var errTrialAbandoned = errors.New("dst: the stall guard abandoned this trial")

// stallLimit is the bound in force: DST_STALL_SECONDS, or the default.
var stallLimit = sync.OnceValue(func() time.Duration {
	v := os.Getenv("DST_STALL_SECONDS")
	if v == "" {
		return defaultStallLimit
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		panic(fmt.Sprintf("dst: DST_STALL_SECONDS=%q is not a positive number of seconds", v))
	}
	return time.Duration(n) * time.Second
})

// trialWatch is a trial's progress, shared by the trial's goroutine and
// its guard.
type trialWatch struct {
	poll      atomic.Int64 // the last poll started; -1 before the first
	last      atomic.Int64 // when progress was last made (UnixNano)
	abandoned atomic.Bool
}

func newTrialWatch(now time.Time) *trialWatch {
	w := &trialWatch{}
	w.poll.Store(-1)
	w.last.Store(now.UnixNano())
	return w
}

// at records that poll p started. A trial its guard abandoned stops here.
func (w *trialWatch) at(p int) {
	if w == nil {
		return
	}
	if w.abandoned.Load() {
		panic(errTrialAbandoned)
	}
	w.poll.Store(int64(p))
	w.last.Store(time.Now().UnixNano())
}

// guardTrial runs run on a goroutine of its own and returns its result, or
// a TrialStalled result once the trial has gone stallLimit() without
// progress.
func guardTrial(trial Trial, run func(*trialWatch) TrialResult) TrialResult {
	return guardTrialWithin(trial, stallLimit(), run)
}

// guardTrialWithin is guardTrial with the bound limit.
func guardTrialWithin(trial Trial, limit time.Duration, run func(*trialWatch) TrialResult) TrialResult {
	w := newTrialWatch(time.Now())
	done := make(chan TrialResult, 1)
	go func() { done <- run(w) }()
	check := time.NewTicker(min(max(limit/10, time.Millisecond), time.Second))
	defer check.Stop()
	for {
		select {
		case res := <-done:
			return res
		case now := <-check.C:
			if now.Sub(time.Unix(0, w.last.Load())) < limit {
				continue
			}
			// A trial that finished as the bound passed is not stalled.
			select {
			case res := <-done:
				return res
			default:
			}
			w.abandoned.Store(true)
			return stalledResult(trial, int(w.poll.Load()), now.Sub(time.Unix(0, w.last.Load())))
		}
	}
}

// stalledResult is the result of a trial its guard abandoned after idle
// without progress, last seen starting poll (-1: none).
func stalledResult(trial Trial, poll int, idle time.Duration) TrialResult {
	where := "before its first poll"
	if poll >= 0 {
		where = fmt.Sprintf("in poll %d of %d", poll, trial.Polls)
	}
	buf := make([]byte, stallStackLimit)
	n := runtime.Stack(buf, true)
	stacks := string(buf[:n])
	if n == len(buf) {
		stacks += "\n... (truncated)"
	}
	res := TrialResult{
		Trial: trial,
		Violations: []Violation{{
			Invariant: stalledInvariant,
			Poll:      poll,
			Detail: fmt.Sprintf("seed %d made no progress for %s, stuck %s: a deadlock in the harness or a liveness bug, never a slow trial (DST_STALL_SECONDS sets the bound)\nschedule:\n%s\ngoroutines:\n%s",
				trial.Seed, idle.Round(time.Millisecond), where, trial, stacks),
		}},
		Signature:  stalledInvariant,
		BaselineOK: true,
	}
	// Sweeps read the report of the trial's kind.
	switch {
	case trial.Rollout.Enabled:
		res.Rollout = &RolloutResult{}
	case trial.RestoreGuard.Enabled:
		res.RestoreGuard = &RestoreGuardResult{}
	case trial.Actors.Enabled:
		res.Planned = &PlannedResult{}
	}
	return res
}
