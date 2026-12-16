package dst

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
)

// quiesceClock wraps the trial's FakeClock for one real UpdateController
// goroutine. It acts as a fake-timer quiescence detector: timers created by
// the updater do not fire automatically when FakeClock.Advance runs (which
// would wake the updater concurrently with the single-threaded DST loop).
// Instead, each timer notifies the coordinator when the updater parks on
// C(), and the coordinator explicitly delivers due timers during stepOnce.
//
// WatchClock returns a view used by UpdateController's primaryWatch goroutine
// (watchClockProvider) so watch timers are tracked and delivered separately
// without racing with the main updater goroutine's pause handshake.
type quiesceClock struct {
	base *clock.FakeClock

	mu          sync.Mutex
	timers      []*quiesceTimer
	onMainWait  func(*quiesceTimer)
	watchParked chan struct{}
	aborted     bool
}

func newQuiesceClock(base *clock.FakeClock) *quiesceClock {
	return &quiesceClock{
		base:        base,
		watchParked: make(chan struct{}, 1),
	}
}

func (q *quiesceClock) Now() time.Time                  { return q.base.Now() }
func (q *quiesceClock) Since(t time.Time) time.Duration { return q.base.Since(t) }

func (q *quiesceClock) NewTimer(d time.Duration) clock.Timer {
	return q.newTimer(d, 0, false)
}

func (q *quiesceClock) NewTicker(d time.Duration) clock.Ticker {
	return quiesceTicker{q.newTimer(d, d, false)}
}

type quiesceTicker struct{ *quiesceTimer }

func (t quiesceTicker) Stop() { t.quiesceTimer.Stop() }

// WatchClock implements UpdateController's watchClockProvider interface.
func (q *quiesceClock) WatchClock() clock.Clock {
	return watchQuiesceClock{q: q}
}

type watchQuiesceClock struct{ q *quiesceClock }

func (w watchQuiesceClock) Now() time.Time                  { return w.q.base.Now() }
func (w watchQuiesceClock) Since(t time.Time) time.Duration { return w.q.base.Since(t) }
func (w watchQuiesceClock) NewTimer(d time.Duration) clock.Timer {
	return w.q.newTimer(d, 0, true)
}
func (w watchQuiesceClock) NewTicker(d time.Duration) clock.Ticker {
	return quiesceTicker{w.q.newTimer(d, d, true)}
}

type quiesceTimer struct {
	q        *quiesceClock
	out      chan time.Time
	fire     time.Time
	interval time.Duration // > 0 for ticker
	isWatch  bool

	mu       sync.Mutex
	stopped  bool
	fired    bool
	waiting  bool
	notified bool
}

func (q *quiesceClock) newTimer(d, interval time.Duration, isWatch bool) *quiesceTimer {
	q.mu.Lock()
	defer q.mu.Unlock()
	t := &quiesceTimer{
		q:        q,
		out:      make(chan time.Time, 1),
		fire:     q.base.Now().Add(d),
		interval: interval,
		isWatch:  isWatch,
	}
	if q.aborted || d <= 0 {
		t.fired = true
		t.out <- q.base.Now()
		return t
	}
	q.timers = append(q.timers, t)
	return t
}

func (t *quiesceTimer) C() <-chan time.Time {
	t.mu.Lock()
	alreadyDone := t.stopped || t.fired
	if !alreadyDone {
		t.waiting = true
	}
	notify := !alreadyDone && !t.notified
	if notify {
		t.notified = true
	}
	t.mu.Unlock()

	if notify {
		if t.isWatch {
			select {
			case t.q.watchParked <- struct{}{}:
			default:
			}
		} else {
			t.q.mu.Lock()
			cb := t.q.onMainWait
			t.q.mu.Unlock()
			if cb != nil {
				cb(t)
			}
		}
	}
	return t.out
}

func (t *quiesceTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	was := !t.stopped && !t.fired
	t.stopped = true
	return was
}

func (t *quiesceTimer) isDue(now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return false
	}
	if t.interval == 0 && t.fired {
		return false
	}
	return !now.Before(t.fire)
}

func (t *quiesceTimer) isStopped() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}

func (t *quiesceTimer) deliver(now time.Time) bool {
	t.mu.Lock()
	if t.stopped || (t.interval == 0 && t.fired) {
		t.mu.Unlock()
		return false
	}
	if t.interval == 0 {
		t.fired = true
	} else {
		t.fire = now.Add(t.interval)
		t.notified = false
		t.waiting = false
	}
	t.mu.Unlock()
	select {
	case t.out <- now:
	default:
	}
	return true
}

// hasDueWatchTimer reports whether any active, waiting watch timer is due at now.
func (q *quiesceClock) hasDueWatchTimer(now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, t := range q.timers {
		if !t.isWatch {
			continue
		}
		t.mu.Lock()
		due := !t.stopped && !t.fired && t.waiting && !now.Before(t.fire)
		t.mu.Unlock()
		if due {
			return true
		}
	}
	return false
}

// popDueWatchTimer returns the first active, waiting watch timer due at now.
func (q *quiesceClock) popDueWatchTimer(now time.Time) *quiesceTimer {
	q.mu.Lock()
	defer q.mu.Unlock()
	active := q.timers[:0]
	var found *quiesceTimer
	for _, t := range q.timers {
		t.mu.Lock()
		dead := t.stopped || (t.interval == 0 && t.fired)
		due := !dead && t.isWatch && t.waiting && !now.Before(t.fire)
		t.mu.Unlock()
		if dead {
			continue
		}
		active = append(active, t)
		if found == nil && due {
			found = t
		}
	}
	q.timers = active
	return found
}

// abortAll unblocks every pending timer on shutdown so goroutines waiting
// on non-cancellable timers (e.g. handoffCandidateWritable) exit cleanly.
func (q *quiesceClock) abortAll() {
	q.mu.Lock()
	q.aborted = true
	timers := q.timers
	q.timers = nil
	now := q.base.Now()
	q.mu.Unlock()
	for _, t := range timers {
		t.mu.Lock()
		t.fired = true
		t.mu.Unlock()
		select {
		case t.out <- now:
		default:
		}
	}
}

// ---------------------------------------------------------------------------
// Real ordered-update actor (production UpdateController + ExecuteHandoff)
// ---------------------------------------------------------------------------

var errUpdateActorStopped = errors.New("update actor stopped")

type pauseKind int

const (
	pauseStart pauseKind = iota
	pauseYield
	pauseTimer
	pauseGate
	pauseDone
)

type pauseEvent struct {
	kind  pauseKind
	point string
	timer *quiesceTimer
}

// updateActor drives a real production UpdateController.ExecuteTargets (and
// FailoverController.ExecuteHandoff) on a lockstep coroutine goroutine. At
// every moment either the main DST goroutine runs or this goroutine runs,
// never both concurrently: yields, fake timers, and follower-mutation gate
// waits hand control back to the main goroutine.
type updateActor struct {
	pl  *plannedHarness
	r   *trialRunner
	tm  *controller.TopologyManager
	upd *controller.SimRealUpdate
	clk *quiesceClock

	ctx    context.Context
	cancel context.CancelFunc

	resume chan struct{}
	paused chan pauseEvent
	stopCh chan struct{}
	exited chan struct{}

	state     pauseKind
	waitTimer *quiesceTimer
	done      bool
	// stopping is set when shutdown releases the goroutine: from then on
	// it unwinds on its own, and the actor is never stepped again.
	stopping bool
	stopOnce sync.Once
}

// startUpdateActor prepares a real ordered update on tm (refused wherever
// startUpdate refuses) and spawns its lockstep goroutine parked at pauseStart.
func startUpdateActor(pl *plannedHarness, tm *controller.TopologyManager) *updateActor {
	upd, err := tm.PrepareRealOrderedUpdateForSim()
	if err != nil {
		return nil
	}
	uClk := pl.updaterClocks[tm]
	if uClk == nil {
		// Fallback if tm was not registered via newManager with actors.
		return nil
	}
	ctx, cancel := context.WithCancel(WithActor(context.Background(), ActorUpdate))
	a := &updateActor{
		pl:     pl,
		r:      pl.r,
		tm:     tm,
		upd:    upd,
		clk:    uClk,
		ctx:    ctx,
		cancel: cancel,
		resume: make(chan struct{}),
		paused: make(chan pauseEvent, 1),
		stopCh: make(chan struct{}),
		exited: make(chan struct{}),
		state:  pauseStart,
	}
	uClk.mu.Lock()
	uClk.aborted = false
	uClk.onMainWait = a.onTimerWait
	uClk.mu.Unlock()

	tm.SetSimGateHooksForSim(a.onGateWait, a.onGateWake)

	go a.run()
	return a
}

func (a *updateActor) run() {
	defer func() {
		a.clk.mu.Lock()
		a.clk.onMainWait = nil
		a.clk.mu.Unlock()
		a.tm.SetSimGateHooksForSim(nil, nil)
		close(a.exited)
		select {
		case a.paused <- pauseEvent{kind: pauseDone}:
		case <-a.stopCh:
		}
	}()

	// Wait for the first stepOnce before touching any cluster/manager state.
	select {
	case <-a.resume:
	case <-a.stopCh:
		return
	}

	applyUpdate := func(ctx context.Context, siteName string) error {
		if a.r.cluster.OperatorDead() {
			return errOperatorDead
		}
		if err := a.yieldFromActorCtx(ctx, YieldUpdateApply+":"+siteName); err != nil {
			return err
		}
		if a.r.cluster.OperatorDead() {
			return errOperatorDead
		}
		return nil
	}

	onPromoted := func(target, _ string) {
		a.r.armPromotion(target, a.r.clk.Now())
		if a.tm != a.r.tm {
			a.r.replacedBeforeRecord = true
			if a.r.retiredRecordPolls == nil {
				a.r.retiredRecordPolls = map[int]bool{}
			}
			a.r.retiredRecordPolls[a.r.cluster.Poll()] = true
		}
	}

	_ = a.upd.Run(a.ctx, applyUpdate, onPromoted)
}

func (a *updateActor) yieldFromActor(point string) {
	_ = a.yieldFromActorCtx(context.Background(), point)
}

func (a *updateActor) yieldFromActorCtx(ctx context.Context, point string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case a.paused <- pauseEvent{kind: pauseYield, point: point}:
	case <-ctx.Done():
		return ctx.Err()
	case <-a.stopCh:
		return errUpdateActorStopped
	}
	select {
	case <-a.resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-a.stopCh:
		return errUpdateActorStopped
	}
}

func (a *updateActor) onTimerWait(t *quiesceTimer) {
	select {
	case a.paused <- pauseEvent{kind: pauseTimer, timer: t}:
	case <-a.stopCh:
	}
}

func (a *updateActor) onGateWait() {
	select {
	case a.paused <- pauseEvent{kind: pauseGate}:
	case <-a.stopCh:
	}
}

func (a *updateActor) onGateWake() {
	select {
	case <-a.resume:
	case <-a.stopCh:
	}
}

// active reports whether the update goroutine has not finished.
func (a *updateActor) active() bool { return !a.done }

// claimed reports whether the update holds its mutation window on tm.
func (a *updateActor) claimed() bool { return !a.done && a.tm.OrderedUpdateClaimedForSim() }

// ready reports whether the update actor can advance now without blocking.
func (a *updateActor) ready() bool {
	if a.done || a.stopping || a.r.cluster.OperatorDead() {
		return false
	}
	now := a.r.clk.Now()
	if a.clk.hasDueWatchTimer(now) {
		return true
	}
	switch a.state {
	case pauseStart, pauseYield:
		return true
	case pauseTimer:
		return a.waitTimer == nil || a.waitTimer.isStopped() || a.waitTimer.isDue(now)
	case pauseGate:
		return !a.tm.FollowerMutationBusyForSim()
	default:
		return false
	}
}

// stepOnce advances the real UpdateController goroutine to its next pause
// point (yield, fake timer, gate wait, or completion).
func (a *updateActor) stepOnce(_ context.Context) {
	if !a.ready() {
		return
	}
	now := a.r.clk.Now()
	a.pl.activeUpd = a

	// First deliver any due primaryWatch timers one at a time.
	for wt := a.clk.popDueWatchTimer(now); wt != nil; wt = a.clk.popDueWatchTimer(now) {
		select {
		case <-a.clk.watchParked:
		default:
		}
		if !wt.deliver(now) {
			continue
		}
		select {
		case <-a.clk.watchParked:
			// Watch probed primary and parked on its next timer.
		case ev := <-a.paused:
			// Watch detected primary loss and woke the main updater goroutine.
			a.pl.activeUpd = nil
			a.handlePause(ev)
			return
		}
	}

	// Now wake the main updater goroutine if it is eligible to advance.
	switch a.state {
	case pauseStart, pauseYield, pauseGate:
		if a.state == pauseGate && a.tm.FollowerMutationBusyForSim() {
			a.pl.activeUpd = nil
			return
		}
		a.resume <- struct{}{}
	case pauseTimer:
		if a.waitTimer == nil || a.waitTimer.isStopped() || !a.waitTimer.isDue(now) {
			a.pl.activeUpd = nil
			return
		}
		if !a.waitTimer.deliver(now) {
			a.pl.activeUpd = nil
			return
		}
	default:
		a.pl.activeUpd = nil
		return
	}

	ev := <-a.paused
	a.pl.activeUpd = nil
	a.handlePause(ev)
}

func (a *updateActor) handlePause(ev pauseEvent) {
	a.state = ev.kind
	a.waitTimer = ev.timer
	if ev.kind == pauseDone {
		a.done = true
		<-a.exited
		return
	}
	if ev.kind == pauseYield {
		a.pl.sched.Yield(ev.point)
	}
}

// shutdown cancels and joins the updater goroutine so no goroutine leaks
// across operator restarts or after a trial finishes.
//
// The released goroutine runs on its own until it returns, outside the
// lockstep: callers suspend the yield scheduler around it
// (plannedHarness.shutdownActors), and stepOnce refuses to send on resume,
// which only that goroutine receives.
func (a *updateActor) shutdown() {
	a.stopOnce.Do(func() {
		a.stopping = true
		a.cancel()
		close(a.stopCh)
		a.clk.abortAll()
		<-a.exited
		a.done = true
		a.state = pauseDone
	})
}

// ---------------------------------------------------------------------------
// Follower-mutation actor (simulated non-blocking gate contention)
// ---------------------------------------------------------------------------

// followerMutationActor admits a follower-mutation section through the
// production followerMutationGate (BeginFollowerMutationForSim) and holds it
// across yields/polls before releasing it. That exercises both the planned-
// failover engine's non-blocking tryAdmit gate (FollowerMutationInFlight +
// tryPending starvation prevention) and the ordered updater's blocking admit
// gate (pauseGate).
type followerMutationActor struct {
	pl      *plannedHarness
	tm      *controller.TopologyManager
	release func()
	heldFor int
}

func (f *followerMutationActor) holding() bool { return f.release != nil }

func (f *followerMutationActor) step() {
	if f.release != nil {
		f.drop()
		return
	}
	tm := f.pl.reg.Current()
	if tm == nil || f.pl.r.cluster.OperatorDead() {
		return
	}
	rel, ok := tm.BeginFollowerMutationForSim()
	if !ok {
		f.pl.counts["followerMutationsRefused"]++
		return
	}
	f.tm = tm
	f.release = rel
	f.heldFor = 0
	f.pl.counts["followerMutationsStarted"]++
}

func (f *followerMutationActor) tick() {
	if f.release == nil {
		return
	}
	f.heldFor++
	if f.heldFor >= 2 {
		f.drop()
	}
}

func (f *followerMutationActor) drop() {
	if f.release == nil {
		return
	}
	rel := f.release
	f.release = nil
	f.tm = nil
	f.heldFor = 0
	rel()
	f.pl.counts["followerMutationsReleased"]++
}
