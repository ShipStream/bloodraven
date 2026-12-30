package controller

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/testutil"
)

const preflushMiB = uint64(1 << 20)

// preflushRecorder is the ordered log of what the pre-flush tests'
// fakes saw, across sites.
type preflushRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *preflushRecorder) add(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf(format, args...))
}

func (r *preflushRecorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// index returns the position of the first event equal to e at or after
// from, or -1.
func (r *preflushRecorder) index(e string, from int) int {
	events := r.list()
	for i := max(from, 0); i < len(events); i++ {
		if events[i] == e {
			return i
		}
	}
	return -1
}

// has reports whether any event starts with prefix.
func (r *preflushRecorder) has(prefix string) bool {
	return slices.ContainsFunc(r.list(), func(e string) bool { return strings.HasPrefix(e, prefix) })
}

// preflushFakeSession is a pinned session that implements
// mysql.DirtyPageFlusher from a script. Every other Session method goes to
// the checker it was pinned from.
type preflushFakeSession struct {
	mysql.Session
	name string
	rec  *preflushRecorder

	mu       sync.Mutex
	state    mysql.DirtyPageState
	stateErr error
	// stateHook runs before the state read.
	stateHook func()
	// statuses are the status reads in order (the first is the read
	// before the flush starts); the last one repeats.
	statuses []mysql.BufferPoolFlushStatus
	// statusHook runs before status read n (from 0), with its context;
	// a non-nil error is the read's.
	statusHook  func(ctx context.Context, n int) error
	statusReads int
	startErr    error
	restoreErr  error
	restores    []mysql.DirtyPageRestore
	closes      int
	// deadlines are the deadlines of the contexts the state reads and the
	// restores ran with, in order (the zero time for none).
	deadlines []time.Time
}

func (s *preflushFakeSession) noteDeadline(ctx context.Context) {
	d, _ := ctx.Deadline()
	s.mu.Lock()
	s.deadlines = append(s.deadlines, d)
	s.mu.Unlock()
}

func (s *preflushFakeSession) ReadDirtyPageState(ctx context.Context) (mysql.DirtyPageState, error) {
	s.noteDeadline(ctx)
	s.mu.Lock()
	hook := s.stateHook
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	s.rec.add("%s:state", s.name)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, s.stateErr
}

func (s *preflushFakeSession) ReadBufferPoolFlushStatus(ctx context.Context) (mysql.BufferPoolFlushStatus, error) {
	s.mu.Lock()
	n := s.statusReads
	s.statusReads++
	hook := s.statusHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, n); err != nil {
			s.rec.add("%s:status error", s.name)
			return mysql.BufferPoolFlushStatus{}, err
		}
	}
	s.rec.add("%s:status", s.name)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.statuses[min(n, len(s.statuses)-1)], nil
}

func (s *preflushFakeSession) StartDirtyPageFlush(_ context.Context, ioCapacity uint64) error {
	s.rec.add("%s:start(%d)", s.name, ioCapacity)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.startErr
}

func (s *preflushFakeSession) RestoreDirtyPageSettings(ctx context.Context, want mysql.DirtyPageRestore) error {
	s.noteDeadline(ctx)
	s.rec.add("%s:restore(%s)", s.name, want)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.restores = append(s.restores, want)
	return s.restoreErr
}

func (s *preflushFakeSession) Close() error {
	s.mu.Lock()
	s.closes++
	s.mu.Unlock()
	return s.Session.Close()
}

// preflushFakeChecker is a FakeMySQL whose pinned session is sess.
type preflushFakeChecker struct {
	*testutil.FakeMySQL
	sess *preflushFakeSession

	mu        sync.Mutex
	pinErr    error
	noFlusher bool
	pins      int
	// pinHook runs after pin n (from 0) is taken.
	pinHook func(n int)
	// later are the sessions of the pins after the first, in order; sess
	// once they run out.
	later []*preflushFakeSession
	// replica, when set, is what ShowReplicaStatus returns.
	replica *mysql.ReplicaStatus
}

func (c *preflushFakeChecker) ShowReplicaStatus(ctx context.Context) (*mysql.ReplicaStatus, error) {
	c.mu.Lock()
	rs := c.replica
	c.mu.Unlock()
	if rs != nil {
		return rs, nil
	}
	return c.FakeMySQL.ShowReplicaStatus(ctx)
}

func (c *preflushFakeChecker) setReplica(rs *mysql.ReplicaStatus) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.replica = rs
}

func newPreflushChecker(name string, rec *preflushRecorder, fake *testutil.FakeMySQL, statuses ...mysql.BufferPoolFlushStatus) *preflushFakeChecker {
	c := &preflushFakeChecker{FakeMySQL: fake}
	c.sess = &preflushFakeSession{
		Session: mysql.CheckerSession(c), name: name, rec: rec,
		state: mysql.DirtyPageState{ServerUUID: name + "-uuid", ReadOnly: true, SuperReadOnly: true,
			// What a crashed pre-flush could have left (pct and lwm at 0):
			// never what is restored.
			Settings:      mysql.DirtyPageSettings{MaxDirtyPagesPct: 0, MaxDirtyPagesPctLwm: 0, IOCapacity: 10000},
			IOCapacityMax: 20000},
		statuses: statuses,
	}
	return c
}

func (c *preflushFakeChecker) PinSession(context.Context) (mysql.Session, error) {
	c.mu.Lock()
	n := c.pins
	c.pins++
	hook := c.pinHook
	sess, pinErr, noFlusher := c.sess, c.pinErr, c.noFlusher
	if n > 0 && len(c.later) > 0 {
		sess, c.later = c.later[0], c.later[1:]
	}
	c.mu.Unlock()
	if hook != nil {
		hook(n)
	}
	if pinErr != nil {
		return nil, pinErr
	}
	if noFlusher {
		return mysql.CheckerSession(c), nil
	}
	return sess, nil
}

func (c *preflushFakeChecker) pinCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pins
}

// preflushDirty is a status read with dirtyMiB dirty at 16 KiB pages and flushed
// pages flushed so far.
func preflushDirty(dirtyMiB, flushed uint64) mysql.BufferPoolFlushStatus {
	b := dirtyMiB * preflushMiB
	return mysql.BufferPoolFlushStatus{DirtyBytes: b, DirtyPages: b / 16384, PagesFlushed: flushed, TotalPages: 1 << 20}
}

// preflushConfigured is what the site's my.cnf configures in these tests:
// innodb_max_dirty_pages_pct and innodb_io_capacity, not the low-water
// mark, which is restored to the server's default.
var preflushConfigured = func() mysql.DirtyPageRestore {
	pct, io := 75.0, uint64(300)
	return mysql.DirtyPageRestore{MaxDirtyPagesPct: &pct, IOCapacity: &io}
}()

const preflushRestoreEvent = "restore(75/DEFAULT/300)"

// preflushTarget is a follower target of chk that is pre-flushed, and the
// results its observer receives.
func preflushTarget(name string, chk *preflushFakeChecker, rec *preflushRecorder) (UpdateTarget, *[]PreflushResult) {
	var mu sync.Mutex
	var observed []PreflushResult
	return UpdateTarget{
		Name: name, Checker: chk, Drifted: true, ExpectedSource: "primary-internal",
		PreflushRestore: func(context.Context) (mysql.DirtyPageRestore, error) {
			rec.add("%s:configured", name)
			return preflushConfigured, nil
		},
		PreflushObserved: func(r PreflushResult) {
			mu.Lock()
			defer mu.Unlock()
			observed = append(observed, r)
		},
	}, &observed
}

// preflushAutoClock is a clock whose timers fire at once and move it
// forward by their duration, so a pre-flush runs through its whole
// schedule without waiting.
type preflushAutoClock struct {
	mu  sync.Mutex
	now time.Time
}

func newPreflushAutoClock() *preflushAutoClock {
	return &preflushAutoClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *preflushAutoClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *preflushAutoClock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

func (c *preflushAutoClock) NewTimer(d time.Duration) clock.Timer {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	c.mu.Unlock()
	ch := make(chan time.Time, 1)
	ch <- now
	return preflushFiredTimer{ch}
}

func (c *preflushAutoClock) NewTicker(d time.Duration) clock.Ticker {
	return clock.RealClock{}.NewTicker(d)
}

type preflushFiredTimer struct{ ch chan time.Time }

func (t preflushFiredTimer) C() <-chan time.Time { return t.ch }
func (t preflushFiredTimer) Stop() bool          { return false }

func newPreflushController(clk clock.Clock) *UpdateController {
	return NewUpdateControllerWithClock(NewFailoverController(testutil.TestLogger()), testutil.TestLogger(), clk)
}

func preflushReplica() *testutil.FakeMySQL {
	return &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "primary-internal",
	}}
}

func TestPreflushSite_NotWiredDoesNothing(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
	target, observed := preflushTarget("dc2", chk, rec)
	target.PreflushRestore = nil
	res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
	if res.Outcome != PreflushSkipped || res.Reason != "not wired" {
		t.Fatalf("result = %+v, want skipped (not wired)", res)
	}
	if len(*observed) != 0 || chk.pinCount() != 0 || len(rec.list()) != 0 {
		t.Fatalf("an unwired pre-flush did something: observed=%v pins=%d events=%v", *observed, chk.pinCount(), rec.list())
	}
}

// A site already under the clean floor is read and left alone: no SET, so
// no restore.
func TestPreflushSite_CleanSiteChangesNothing(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(32, 100))
	target, observed := preflushTarget("dc2", chk, rec)
	res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
	if res.Outcome != PreflushClean || res.DirtyBytesStart != 32*preflushMiB {
		t.Fatalf("result = %+v, want clean from 32 MiB", res)
	}
	if rec.has("dc2:start") || rec.has("dc2:restore") {
		t.Fatalf("a clean site was changed: %v", rec.list())
	}
	if chk.pinCount() != 1 || chk.sess.closes != 1 {
		t.Fatalf("pins=%d closes=%d, want one session, closed", chk.pinCount(), chk.sess.closes)
	}
	if len(*observed) != 1 || (*observed)[0].Outcome != PreflushClean {
		t.Fatalf("observed = %+v", *observed)
	}
}

// The stop rules, each on a fake clock that moves one poll per read.
func TestPreflushSite_StopRules(t *testing.T) {
	declining := func(n int) []mysql.BufferPoolFlushStatus {
		// 1 GiB falling 1% a second, no measurable flush rate: never a
		// plateau, never under the floor within the budget.
		out := make([]mysql.BufferPoolFlushStatus, n)
		v := float64(1024)
		for i := range out {
			out[i] = preflushDirty(uint64(v), 0)
			v *= 0.99
		}
		return out
	}
	// drain is dirtyMiB falling mibPerSecond while the cleaners flush
	// exactly that (16 KiB pages): an idle, fenced server draining at
	// whatever rate its storage allows, n reads long.
	drain := func(dirtyMiB, mibPerSecond uint64, n int) []mysql.BufferPoolFlushStatus {
		out := make([]mysql.BufferPoolFlushStatus, n)
		for i := range out {
			out[i] = preflushDirty(dirtyMiB-uint64(i)*mibPerSecond, uint64(i)*mibPerSecond*64)
		}
		return out
	}
	// redirtied is dirtyMiB falling 1 MiB a second while the cleaners
	// flush 1000 pages (about 16 MiB) a second: a replicating follower
	// writes pages again about as fast as they are flushed.
	redirtied := func(dirtyMiB uint64, n int) []mysql.BufferPoolFlushStatus {
		out := make([]mysql.BufferPoolFlushStatus, n)
		for i := range out {
			out[i] = preflushDirty(dirtyMiB-uint64(i), uint64(i)*1000)
		}
		return out
	}
	// flatFlushing is dirtyMiB that does not move while the cleaners flush
	// 2000 pages a second.
	flatFlushing := func(dirtyMiB uint64, n int) []mysql.BufferPoolFlushStatus {
		out := make([]mysql.BufferPoolFlushStatus, n)
		for i := range out {
			out[i] = preflushDirty(dirtyMiB, uint64(i)*2000)
		}
		return out
	}
	// stallThenDrain is dirtyMiB that neither falls nor flushes for
	// stall seconds, then falls 156 MiB a second while 10000 pages a
	// second are flushed.
	stallThenDrain := func(dirtyMiB uint64, stall int) []mysql.BufferPoolFlushStatus {
		var out []mysql.BufferPoolFlushStatus
		for range stall {
			out = append(out, preflushDirty(dirtyMiB, 0))
		}
		for i := 1; uint64(i)*156 < dirtyMiB; i++ {
			out = append(out, preflushDirty(dirtyMiB-uint64(i)*156, uint64(i)*10000))
		}
		return append(out, preflushDirty(10, 200000))
	}
	var projected []mysql.BufferPoolFlushStatus
	for i := range 20 {
		// 1 GiB dirty, about 1 MiB less each second while 10000 pages
		// (156 MiB) a second are flushed: the rest flushes in under 10s.
		projected = append(projected, preflushDirty(1024-uint64(i), uint64(i)*10000))
	}
	for _, tc := range []struct {
		name     string
		budget   time.Duration
		statuses []mysql.BufferPoolFlushStatus
		want     string
		took     time.Duration
	}{
		{name: "under the floor", statuses: []mysql.BufferPoolFlushStatus{preflushDirty(200, 0), preflushDirty(150, 3200), preflushDirty(60, 9000)},
			want: PreflushClean, took: 2 * time.Second},
		{name: "projected clean", statuses: projected, want: PreflushClean, took: 5 * time.Second},
		// Stalled storage: nothing flushed, nothing fell. Not a plateau
		// (no page was written again); it waits out the budget.
		{name: "a stalled flush runs to the budget", statuses: []mysql.BufferPoolFlushStatus{preflushDirty(200, 0)}, want: PreflushTimeout, took: 120 * time.Second},
		// Storage stalls for 30 s, then drains at 156 MiB/s: the drain
		// after the stall ends it clean, not a plateau at 20 s.
		{name: "a stall that resumes drains clean", statuses: stallThenDrain(2048, 30), want: PreflushClean, took: 34 * time.Second},
		{name: "flat dirty while the cleaners flush is a plateau", statuses: flatFlushing(2048, 40), want: PreflushPlateau, took: 20 * time.Second},
		{name: "a small decline while pages are written again is a plateau", statuses: redirtied(2048, 40), want: PreflushPlateau, took: 20 * time.Second},
		// 100 GiB draining at 125 MiB/s (about 8000 pages/s, the measured
		// NVMe shutdown rate) falls 2.4% in 20 s: a drain, not a
		// plateau, so it runs to the budget and ends timeout.
		{name: "a large pool draining at device speed runs to the budget", statuses: drain(100<<10, 125, 130), want: PreflushTimeout, took: 120 * time.Second},
		// The benchmark's false plateau: 8 GiB at 18 MiB/s on contended
		// storage falls 4.4% in 20 s.
		{name: "a slow idle drain runs to the budget", statuses: drain(8<<10, 18, 130), want: PreflushTimeout, took: 120 * time.Second},
		{name: "timeout", budget: 10 * time.Second, statuses: []mysql.BufferPoolFlushStatus{preflushDirty(200, 0)}, want: PreflushTimeout, took: 10 * time.Second},
		{name: "steady decline runs to the budget", statuses: declining(200), want: PreflushTimeout, took: 120 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &preflushRecorder{}
			chk := newPreflushChecker("dc2", rec, preflushReplica(), tc.statuses...)
			target, observed := preflushTarget("dc2", chk, rec)
			u := newPreflushController(newPreflushAutoClock())
			if tc.budget > 0 {
				u.preflushBudget = tc.budget
			}
			res := u.preflushSite(context.Background(), target)
			if res.Outcome != tc.want || res.Duration != tc.took {
				t.Fatalf("result = %+v, want %s after %s", res, tc.want, tc.took)
			}
			if res.DirtyBytesStart != tc.statuses[0].DirtyBytes {
				t.Fatalf("dirtyBytesStart = %d", res.DirtyBytesStart)
			}
			// The boost is the live io_capacity_max, and the restore
			// writes the configured values and DEFAULT, not the live ones
			// (0/0/10000).
			if rec.index("dc2:start(20000)", 0) < 0 || rec.index("dc2:"+preflushRestoreEvent, 0) < 0 {
				t.Fatalf("events = %v", rec.list())
			}
			if len(chk.sess.restores) != 1 || chk.sess.closes != 1 || chk.pinCount() != 1 {
				t.Fatalf("restores=%v closes=%d pins=%d", chk.sess.restores, chk.sess.closes, chk.pinCount())
			}
			if rec.list()[len(rec.list())-1] != "dc2:"+preflushRestoreEvent {
				t.Fatalf("the restore is not the last statement: %v", rec.list())
			}
			if len(*observed) != 1 || (*observed)[0].Outcome != tc.want {
				t.Fatalf("observed = %+v", *observed)
			}
		})
	}
	t.Run("pages per second", func(t *testing.T) {
		rec := &preflushRecorder{}
		chk := newPreflushChecker("dc2", rec, preflushReplica(), projected...)
		target, _ := preflushTarget("dc2", chk, rec)
		res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		if res.PagesPerSecond != 10000 {
			t.Fatalf("pagesPerSecond = %v, want 10000", res.PagesPerSecond)
		}
	})
}

func TestPreflushSite_SkipsAndErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(c *preflushFakeChecker, target *UpdateTarget)
		want    string
		reason  string
		changed bool
	}{
		{name: "the configured settings cannot be read", want: PreflushSkipped, reason: "configured settings",
			mutate: func(_ *preflushFakeChecker, target *UpdateTarget) {
				target.PreflushRestore = func(context.Context) (mysql.DirtyPageRestore, error) {
					return mysql.DirtyPageRestore{}, errors.New(`spec.mysqlConf innodb-io-capacity="2K" is not a whole number`)
				}
			}},
		{name: "super_read_only is off", want: PreflushSkipped, reason: "not fenced",
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) { c.sess.state.SuperReadOnly = false }},
		{name: "read_only is off", want: PreflushSkipped, reason: "not fenced",
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) { c.sess.state.ReadOnly = false }},
		{name: "the session cannot pre-flush", want: PreflushSkipped, reason: "unsupported",
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) { c.noFlusher = true }},
		{name: "the site does not answer", want: PreflushSkipped, reason: "site does not answer",
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) { c.pinErr = errors.New("connection refused") }},
		{name: "the state read fails", want: PreflushSkipped, reason: "site does not answer",
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) { c.sess.stateErr = errors.New("gone") }},
		{name: "the flush cannot start", want: PreflushError, reason: "refused", changed: true,
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) {
				// It stops halfway; the restore still sets all three.
				c.sess.startErr = errors.New("SET GLOBAL innodb_max_dirty_pages_pct = 0: refused")
			}},
		{name: "a status read fails", want: PreflushError, reason: "lost", changed: true,
			mutate: func(c *preflushFakeChecker, _ *UpdateTarget) {
				c.sess.statusHook = func(_ context.Context, n int) error {
					if n == 2 {
						return errors.New("connection lost")
					}
					return nil
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &preflushRecorder{}
			chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
			target, observed := preflushTarget("dc2", chk, rec)
			tc.mutate(chk, &target)
			res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
			if res.Outcome != tc.want || !strings.Contains(res.Reason, tc.reason) {
				t.Fatalf("result = %+v, want %s (%s)", res, tc.want, tc.reason)
			}
			if got := rec.has("dc2:start"); got != tc.changed {
				t.Fatalf("started = %t, want %t: %v", got, tc.changed, rec.list())
			}
			if tc.changed {
				if len(chk.sess.restores) != 1 || chk.sess.restores[0].String() != preflushConfigured.String() {
					t.Fatalf("restores = %v, want the configured settings once", chk.sess.restores)
				}
			} else if rec.has("dc2:restore") {
				t.Fatalf("a site that was not changed was restored: %v", rec.list())
			}
			if len(*observed) != 1 || (*observed)[0].Outcome != tc.want {
				t.Fatalf("observed = %+v", *observed)
			}
		})
	}

	t.Run("no boost when io_capacity is already at its maximum", func(t *testing.T) {
		rec := &preflushRecorder{}
		chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0), preflushDirty(10, 0))
		chk.sess.state.Settings.IOCapacity = 20000
		target, _ := preflushTarget("dc2", chk, rec)
		newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		if rec.index("dc2:start(0)", 0) < 0 {
			t.Fatalf("events = %v, want the flush started without a boost", rec.list())
		}
	})
	t.Run("a failed restore is reported and keeps the outcome", func(t *testing.T) {
		rec := &preflushRecorder{}
		chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0), preflushDirty(10, 0))
		chk.sess.restoreErr = errors.New("read back innodb_max_dirty_pages_pct=0 (want 75)")
		target, _ := preflushTarget("dc2", chk, rec)
		res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		if res.Outcome != PreflushClean || res.RestoreErr == nil {
			t.Fatalf("result = %+v, want clean with the restore error", res)
		}
	})
}

// A pre-flush that runs out its budget still lets the Deployment write go
// ahead: the outcome is only recorded.
func TestApplyWatchingPrimaryPreflushed_TimeoutStillApplies(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
	target, observed := preflushTarget("dc2", chk, rec)
	u := newPreflushController(newPreflushAutoClock())
	u.preflushBudget = 10 * time.Second
	err := u.applyWatchingPrimaryPreflushed(context.Background(), target, nil, nil, func(_ context.Context, site string) error {
		rec.add("apply:%s", site)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(*observed) != 1 || (*observed)[0].Outcome != PreflushTimeout {
		t.Fatalf("observed = %+v", *observed)
	}
	restore, apply := rec.index("dc2:"+preflushRestoreEvent, 0), rec.index("apply:dc2", 0)
	if restore < 0 || apply < restore {
		t.Fatalf("events = %v, want the restore before the apply", rec.list())
	}
}

// The update is cancelled while a status read is in flight. The read runs
// on a context detached from the update's, so the driver does not close
// the pinned connection under it; the restore then runs on that same
// session, and no Deployment is written.
func TestApplyWatchingPrimaryPreflushed_CancelDuringAReadStillRestores(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
	inFlight, release := make(chan struct{}), make(chan struct{})
	readCtxEnded := make(chan error, 1)
	var readDeadline time.Duration
	chk.sess.statusHook = func(ctx context.Context, n int) error {
		if n != 1 {
			return nil
		}
		if d, ok := ctx.Deadline(); ok {
			readDeadline = time.Until(d)
		}
		close(inFlight)
		select {
		case <-release:
		case <-ctx.Done():
			readCtxEnded <- ctx.Err()
			return ctx.Err()
		}
		return nil
	}
	target, observed := preflushTarget("dc2", chk, rec)
	u := newPreflushController(newPreflushAutoClock())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- u.applyWatchingPrimaryPreflushed(ctx, target, nil, nil, func(_ context.Context, site string) error {
			rec.add("apply:%s", site)
			return nil
		})
	}()
	<-inFlight
	cancel()
	select {
	case err := <-readCtxEnded:
		t.Fatalf("the in-flight read's context ended with the update's: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if readDeadline <= 0 || readDeadline > mysqlSafetyProbeTimeout {
		t.Fatalf("the read's deadline was %s away, want at most %s", readDeadline, mysqlSafetyProbeTimeout)
	}
	if rec.has("apply:") {
		t.Fatalf("a Deployment was written after the update was cancelled: %v", rec.list())
	}
	if len(chk.sess.restores) != 1 || chk.pinCount() != 1 || chk.sess.closes != 1 {
		t.Fatalf("restores=%v pins=%d closes=%d, want one restore on the one pinned session", chk.sess.restores, chk.pinCount(), chk.sess.closes)
	}
	if len(*observed) != 1 || (*observed)[0].Outcome != PreflushAborted {
		t.Fatalf("observed = %+v, want aborted", *observed)
	}
}

// A direct-replica follower is pre-flushed, restored to its configured
// settings and only then rolled.
func TestExecuteTargets_PreflushesADirectFollowerBeforeItsRoll(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(200, 0), preflushDirty(10, 12000))
	target, observed := preflushTarget("dc2", chk, rec)
	u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	u.tickInterval = time.Millisecond
	u.preflushPollInterval = time.Millisecond
	processed, err := u.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}},
		[]UpdateTarget{target}, func(_ context.Context, site string) error {
			rec.add("apply:%s", site)
			return nil
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(processed, ",") != "dc2" {
		t.Fatalf("processed = %v", processed)
	}
	want := []string{"dc2:configured", "dc2:state", "dc2:status", "dc2:start(20000)", "dc2:status", "dc2:" + preflushRestoreEvent, "apply:dc2"}
	if got := rec.list(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if len(*observed) != 1 || (*observed)[0].Outcome != PreflushClean {
		t.Fatalf("observed = %+v", *observed)
	}
}

// The primary answers read_only=ON while a follower is pre-flushed: the
// update ends as for any lost primary, the follower is restored and never
// rolled.
func TestExecuteTargets_PrimaryLostDuringAPreflush(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
	chk.sess.statusHook = func(context.Context, int) error {
		time.Sleep(time.Millisecond)
		return nil
	}
	target, observed := preflushTarget("dc2", chk, rec)
	u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	u.tickInterval = time.Millisecond
	u.primaryLossWindow = 30 * time.Millisecond
	u.preflushPollInterval = time.Millisecond
	// Only the lost primary can end this pre-flush.
	u.preflushBudget, u.preflushPlateauWindow = time.Hour, time.Hour
	start := time.Now()
	_, err := u.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: true}},
		[]UpdateTarget{target}, func(_ context.Context, site string) error {
			rec.add("apply:%s", site)
			return nil
		}, nil)
	if !errors.Is(err, errActivePrimaryLost) {
		t.Fatalf("err = %v, want errActivePrimaryLost", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("took %s", took)
	}
	if rec.has("apply:") {
		t.Fatalf("the follower was rolled under a lost primary: %v", rec.list())
	}
	if len(chk.sess.restores) != 1 || chk.sess.restores[0].String() != preflushConfigured.String() {
		t.Fatalf("restores = %v", chk.sess.restores)
	}
	if len(*observed) != 1 || (*observed)[0].Outcome != PreflushAborted {
		t.Fatalf("observed = %+v, want aborted", *observed)
	}
}

// preflushStandby records the new primary's read_only answers once it is
// promoted.
type preflushStandby struct {
	*testutil.FakeMySQL
	rec *preflushRecorder
}

func (s *preflushStandby) CheckReadOnly(ctx context.Context) (bool, error) {
	ro, err := s.FakeMySQL.CheckReadOnly(ctx)
	if err == nil && !ro {
		s.rec.add("standby:writable")
	}
	return ro, err
}

// The old active is pre-flushed only after the handoff and the new
// primary's writable confirmation, against its own MySQL, and rolled after
// the restore.
func TestExecuteTargets_PreflushesTheOldActiveAfterTheHandoff(t *testing.T) {
	rec := &preflushRecorder{}
	oldFake := &testutil.FakeMySQL{ReadOnlyVal: false}
	old := newPreflushChecker("old-primary", rec, oldFake, preflushDirty(200, 0), preflushDirty(10, 12000))
	activeTarget, observed := preflushTarget("old-primary", old, rec)
	activeTarget.Host, activeTarget.Promotable, activeTarget.ExpectedSource = "old-primary-internal", true, ""
	standby := &preflushStandby{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "old-primary-internal",
	}}, rec: rec}
	u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	u.tickInterval = time.Millisecond
	u.preflushPollInterval = time.Millisecond
	processed, err := u.ExecuteTargets(context.Background(), activeTarget, []UpdateTarget{
		{Name: "standby", Host: "new-primary-internal", Checker: standby, Promotable: true, ExpectedSource: "old-primary-internal"},
	}, func(_ context.Context, name string) error {
		rec.add("apply:%s", name)
		if name == "old-primary" {
			oldFake.ReplicaStatusVal = &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "new-primary-internal"}
		}
		return nil
	}, func(site, _ string) error { rec.add("promoted:%s", site); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(processed, ",") != "old-primary" {
		t.Fatalf("processed = %v", processed)
	}
	promoted := rec.index("promoted:standby", 0)
	confirmed := rec.index("standby:writable", promoted)
	configured := rec.index("old-primary:configured", 0)
	state := rec.index("old-primary:state", 0)
	restore := rec.index("old-primary:"+preflushRestoreEvent, 0)
	apply := rec.index("apply:old-primary", 0)
	if promoted < 0 || confirmed < 0 || configured < confirmed || state < configured || restore < state || apply < restore {
		t.Fatalf("events = %v, want handoff, writable confirmation, pre-flush, restore, apply in that order", rec.list())
	}
	if len(*observed) != 1 || (*observed)[0].Outcome != PreflushClean {
		t.Fatalf("observed = %+v", *observed)
	}
}

// preflushCloneRecipient is a fenced, identifiable MySQL that does not
// replicate: a clone recipient.
type preflushCloneRecipient struct {
	*preflushFakeChecker
}

func (c *preflushCloneRecipient) ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error) {
	return mysql.GTIDSnapshot{ServerUUID: "recipient-uuid"}, nil
}

func (c *preflushCloneRecipient) CheckSuperReadOnly(context.Context) (bool, error) { return true, nil }

func (c *preflushCloneRecipient) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(c), nil
}

// A clone recipient that is not a direct replica is rolled without a
// pre-flush.
func TestExecuteTargets_CloneRecipientIsNotPreflushed(t *testing.T) {
	rec := &preflushRecorder{}
	inner := newPreflushChecker("dc2", rec, &testutil.FakeMySQL{ReadOnlyVal: true}, preflushDirty(500, 0))
	recipient := &preflushCloneRecipient{inner}
	target, observed := preflushTarget("dc2", inner, rec)
	target.Checker = recipient
	target.CloneRecipient = true
	target.CloneRecipientValid = func(context.Context) (CloneUnsealRollState, error) { return CloneUnsealRollState{}, nil }
	u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	u.tickInterval = time.Millisecond
	u.rolledSiteTimeout = 50 * time.Millisecond
	_, _ = u.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}},
		[]UpdateTarget{target}, func(_ context.Context, site string) error {
			rec.add("apply:%s", site)
			return nil
		}, nil)
	if rec.index("apply:dc2", 0) < 0 {
		t.Fatalf("the clone recipient was not rolled: %v", rec.list())
	}
	if rec.has("dc2:") || len(*observed) != 0 {
		t.Fatalf("the clone recipient was pre-flushed: events=%v observed=%+v", rec.list(), *observed)
	}
}

// Without PreflushRestore (every caller but the topology manager) the
// update runs exactly as before: no session is pinned for a pre-flush.
func TestExecuteTargets_UnwiredPreflushChangesNothing(t *testing.T) {
	rec := &preflushRecorder{}
	chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
	target, observed := preflushTarget("dc2", chk, rec)
	target.PreflushRestore = nil
	u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	u.tickInterval = time.Millisecond
	_, err := u.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}},
		[]UpdateTarget{target}, func(_ context.Context, site string) error {
			rec.add("apply:%s", site)
			return nil
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := rec.list(); !slices.Equal(got, []string{"apply:dc2"}) || chk.pinCount() != 0 || len(*observed) != 0 {
		t.Fatalf("events=%v pins=%d observed=%+v, want only the apply", got, chk.pinCount(), *observed)
	}
}

// V5: the update ending during a setup step aborts the pre-flush at that
// step: no further statement starts, and the result is aborted even when
// the step failed too.
func TestPreflushSite_CancelDuringSetupAborts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		arm    func(c *preflushFakeChecker, cancel context.CancelFunc)
		absent string
	}{
		{name: "during the pin", absent: "dc2:state", arm: func(c *preflushFakeChecker, cancel context.CancelFunc) {
			c.pinHook = func(int) { cancel() }
		}},
		{name: "during the state read", absent: "dc2:status", arm: func(c *preflushFakeChecker, cancel context.CancelFunc) {
			c.sess.stateHook = cancel
		}},
		{name: "during a first status read that fails", absent: "dc2:start", arm: func(c *preflushFakeChecker, cancel context.CancelFunc) {
			c.sess.statusHook = func(_ context.Context, n int) error {
				if n == 0 {
					cancel()
					return errors.New("invalid connection")
				}
				return nil
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &preflushRecorder{}
			chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
			target, observed := preflushTarget("dc2", chk, rec)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tc.arm(chk, cancel)
			res := newPreflushController(newPreflushAutoClock()).preflushSite(ctx, target)
			if res.Outcome != PreflushAborted {
				t.Fatalf("result = %+v, want aborted", res)
			}
			if rec.has(tc.absent) || rec.has("dc2:start") || rec.has("dc2:restore") {
				t.Fatalf("events = %v, want nothing from %q on", rec.list(), tc.absent)
			}
			if chk.pinCount() != 1 || chk.sess.closes != 1 {
				t.Fatalf("pins=%d closes=%d, want the one session closed", chk.pinCount(), chk.sess.closes)
			}
			if len(*observed) != 1 || (*observed)[0].Outcome != PreflushAborted {
				t.Fatalf("observed = %+v", *observed)
			}
		})
	}
}

// V6: a restore that fails because the driver closed the pinned connection
// (a status read hit its bound) runs again on a new session, only on the
// server the pre-flush changed.
func TestPreflushSite_RestoresOnANewSessionWhenThePinnedOneBroke(t *testing.T) {
	broken := fmt.Errorf("SET GLOBAL innodb_max_dirty_pages_pct = 75: %w", driver.ErrBadConn)
	setup := func(uuid string, restoreErr error) (*preflushRecorder, *preflushFakeChecker, *preflushFakeSession, UpdateTarget) {
		rec := &preflushRecorder{}
		chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0), preflushDirty(10, 12000))
		chk.sess.restoreErr = restoreErr
		second := &preflushFakeSession{Session: mysql.CheckerSession(chk), name: "dc2-new", rec: rec,
			state: chk.sess.state, statuses: []mysql.BufferPoolFlushStatus{preflushDirty(10, 0)}}
		second.state.ServerUUID = uuid
		chk.later = []*preflushFakeSession{second}
		target, _ := preflushTarget("dc2", chk, rec)
		return rec, chk, second, target
	}
	t.Run("same server", func(t *testing.T) {
		rec, chk, second, target := setup("dc2-uuid", broken)
		res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		if res.Outcome != PreflushClean || res.RestoreErr != nil {
			t.Fatalf("result = %+v, want clean and restored", res)
		}
		if chk.pinCount() != 2 || len(second.restores) != 1 || second.restores[0].String() != preflushConfigured.String() || second.closes != 1 {
			t.Fatalf("pins=%d second restores=%v closes=%d, want the configured settings restored on a second session",
				chk.pinCount(), second.restores, second.closes)
		}
		if rec.index("dc2-new:state", 0) > rec.index("dc2-new:"+preflushRestoreEvent, 0) {
			t.Fatalf("events = %v, want the identity read before the restore", rec.list())
		}
	})
	t.Run("the new session's statements share one bound", func(t *testing.T) {
		_, _, second, target := setup("dc2-uuid", broken)
		start := time.Now()
		newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		second.mu.Lock()
		deadlines := append([]time.Time(nil), second.deadlines...)
		second.mu.Unlock()
		if len(deadlines) != 2 || deadlines[0].IsZero() || !deadlines[0].Equal(deadlines[1]) ||
			deadlines[1].After(start.Add(preflushRestoreTimeout+time.Second)) {
			t.Fatalf("deadlines of the identity read and the restore = %v, want one shared deadline within %s, so the fallback adds at most that to an abort",
				deadlines, preflushRestoreTimeout)
		}
	})
	t.Run("another server", func(t *testing.T) {
		_, chk, second, target := setup("other-uuid", broken)
		res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		if res.RestoreErr == nil || !strings.Contains(res.RestoreErr.Error(), "not restoring there") ||
			!errors.Is(res.RestoreErr, driver.ErrBadConn) {
			t.Fatalf("restoreErr = %v, want the refusal joined to the broken connection", res.RestoreErr)
		}
		if chk.pinCount() != 2 || len(second.restores) != 0 {
			t.Fatalf("pins=%d second restores=%v, want nothing restored on another server", chk.pinCount(), second.restores)
		}
	})
	t.Run("a refusal on a working connection is not retried", func(t *testing.T) {
		_, chk, second, target := setup("dc2-uuid", errors.New("dirty page settings read back as innodb_io_capacity=200 (want 300)"))
		res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
		if res.RestoreErr == nil || chk.pinCount() != 1 || len(second.restores) != 0 {
			t.Fatalf("restoreErr=%v pins=%d second restores=%v, want the error and no second session", res.RestoreErr, chk.pinCount(), second.restores)
		}
	})
}

// V8: a configured value MySQL would not take as it is skips the
// pre-flush before anything is changed.
func TestPreflushSite_InvalidConfiguredSettingsChangeNothing(t *testing.T) {
	for _, value := range []v1beta1.MysqlConfValue{"NaN", "+Inf", "-1", "100"} {
		t.Run(string(value), func(t *testing.T) {
			rec := &preflushRecorder{}
			chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0))
			target, _ := preflushTarget("dc2", chk, rec)
			fg := preflushConfigGroup(map[string]v1beta1.MysqlConfValue{"innodb_max_dirty_pages_pct": value}, nil)
			target.PreflushRestore = func(context.Context) (mysql.DirtyPageRestore, error) {
				return configuredDirtyPageSettings(fg, "dc2")
			}
			res := newPreflushController(newPreflushAutoClock()).preflushSite(context.Background(), target)
			if res.Outcome != PreflushSkipped || !strings.Contains(res.Reason, "configured settings") {
				t.Fatalf("result = %+v, want skipped for the configured settings", res)
			}
			if chk.pinCount() != 0 || rec.has("dc2:start") || rec.has("dc2:restore") {
				t.Fatalf("pins=%d events=%v, want nothing done", chk.pinCount(), rec.list())
			}
		})
	}
}

// preflushFlakyPrimary is a primary whose probes fail while failing is set.
type preflushFlakyPrimary struct {
	*testutil.FakeMySQL
	mu      sync.Mutex
	failing bool
	once    sync.Once
	// failed is closed at the first failed probe.
	failed chan struct{}
}

func newPreflushFlakyPrimary() *preflushFlakyPrimary {
	return &preflushFlakyPrimary{FakeMySQL: &testutil.FakeMySQL{}, failed: make(chan struct{})}
}

func (p *preflushFlakyPrimary) setFailing(v bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failing = v
}

func (p *preflushFlakyPrimary) isFailing() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.failing
}

func (p *preflushFlakyPrimary) CheckReadOnly(context.Context) (bool, error) {
	if p.isFailing() {
		p.once.Do(func() { close(p.failed) })
		return false, errors.New("connection refused")
	}
	return false, nil
}

// V2: the pre-flush ends after the watch saw the primary fail once, before
// the loss window closed. The Deployment is not written while that failure
// is the latest answer: it is written once a probe finds the primary
// writable again, and never if the window closes first.
func TestApplyWatchingPrimaryPreflushed_WaitsForASuspectPrimary(t *testing.T) {
	run := func(t *testing.T, window time.Duration, recoverAfter time.Duration) (error, []bool) {
		t.Helper()
		primary := newPreflushFlakyPrimary()
		u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
		u.tickInterval = time.Millisecond
		u.primaryLossWindow = window
		u.preflushPollInterval = time.Millisecond
		watch := u.newPrimaryWatch(primary)
		watchSawAFailure := func() bool {
			watch.mu.Lock()
			defer watch.mu.Unlock()
			return watch.last == "connection refused"
		}
		rec := &preflushRecorder{}
		chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0), preflushDirty(10, 12000))
		chk.sess.statusHook = func(_ context.Context, n int) error {
			if n == 1 {
				// The primary fails; the pre-flush ends right after the
				// watch recorded its first failed probe.
				primary.setFailing(true)
				deadline := time.Now().Add(10 * time.Second)
				for !watchSawAFailure() {
					if time.Now().After(deadline) {
						return errors.New("the watch never saw the primary fail")
					}
					time.Sleep(100 * time.Microsecond)
				}
			}
			return nil
		}
		target, _ := preflushTarget("dc2", chk, rec)
		if recoverAfter > 0 {
			go func() {
				<-primary.failed
				time.Sleep(recoverAfter)
				primary.setFailing(false)
			}()
		}
		var mu sync.Mutex
		var appliedWhileFailing []bool
		err := u.applyWatchingPrimaryPreflushed(context.Background(), target, watch, nil, func(context.Context, string) error {
			mu.Lock()
			defer mu.Unlock()
			appliedWhileFailing = append(appliedWhileFailing, primary.isFailing())
			return nil
		})
		mu.Lock()
		defer mu.Unlock()
		return err, slices.Clone(appliedWhileFailing)
	}
	t.Run("the primary recovers", func(t *testing.T) {
		err, applied := run(t, 10*time.Second, 50*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(applied, []bool{false}) {
			t.Fatalf("applied (failing at the time) = %v, want one write after the primary recovered", applied)
		}
	})
	t.Run("the primary is lost", func(t *testing.T) {
		err, applied := run(t, 200*time.Millisecond, 0)
		if !errors.Is(err, errActivePrimaryLost) {
			t.Fatalf("err = %v, want errActivePrimaryLost", err)
		}
		if len(applied) != 0 {
			t.Fatalf("a Deployment was written under a suspect primary that was then lost: %v", applied)
		}
	})
}

// V3: what the update checked before a follower's pre-flush is checked
// again after it, before the Deployment write.
func TestExecuteTargets_RechecksAfterTheFollowerPreflush(t *testing.T) {
	notReady := func(ready *bool, mu *sync.Mutex) func(context.Context) (PodReadiness, error) {
		return func(context.Context) (PodReadiness, error) {
			mu.Lock()
			defer mu.Unlock()
			if *ready {
				return PodReadiness{Ready: true, Pod: "dc3-pod"}, nil
			}
			return PodReadiness{Pod: "dc3-pod", Reason: "sidecar not ready: crash looping"}, nil
		}
	}
	for _, tc := range []struct {
		name string
		// during runs during dc2's pre-flush.
		during      func(chk *preflushFakeChecker, setReady func(bool))
		wantStall   bool
		wantRetains bool
	}{
		{name: "a site on the template stops being Ready", wantStall: true,
			during: func(_ *preflushFakeChecker, setReady func(bool)) { setReady(false) }},
		{name: "the follower becomes writable", wantRetains: true,
			during: func(chk *preflushFakeChecker, _ func(bool)) { chk.SetState(false) }},
		{name: "the follower stops replicating from the primary", wantRetains: true,
			during: func(chk *preflushFakeChecker, _ func(bool)) {
				chk.setReplica(&mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "elsewhere"})
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &preflushRecorder{}
			chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(500, 0), preflushDirty(10, 12000))
			var mu sync.Mutex
			ready := true
			setReady := func(v bool) {
				mu.Lock()
				defer mu.Unlock()
				ready = v
			}
			chk.sess.statusHook = func(_ context.Context, n int) error {
				if n == 1 {
					tc.during(chk, setReady)
				}
				return nil
			}
			target, _ := preflushTarget("dc2", chk, rec)
			rolled := UpdateTarget{Name: "dc3", Checker: preflushReplica(), ExpectedSource: "primary-internal", PodReady: notReady(&ready, &mu)}
			u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
			u.tickInterval = time.Millisecond
			u.preflushPollInterval = time.Millisecond
			// A regression rolls the site and then waits for it: fail fast.
			u.rolledSiteTimeout = 200 * time.Millisecond
			processed, err := u.ExecuteTargets(context.Background(), UpdateTarget{Name: "primary", Checker: &testutil.FakeMySQL{ReadOnlyVal: false}},
				[]UpdateTarget{rolled, target}, func(_ context.Context, site string) error {
					rec.add("apply:%s", site)
					return nil
				}, nil)
			if rec.has("apply:") {
				t.Fatalf("dc2 was rolled after its pre-flush although a check no longer held: %v", rec.list())
			}
			if len(processed) != 0 {
				t.Fatalf("processed = %v", processed)
			}
			if rec.index("dc2:"+preflushRestoreEvent, 0) < 0 {
				t.Fatalf("events = %v, want the restore", rec.list())
			}
			var stall *PodNotReadyError
			switch {
			case tc.wantStall:
				if !errors.As(err, &stall) || stall.Site != "dc3" {
					t.Fatalf("err = %v, want a stall on dc3's pod", err)
				}
			case tc.wantRetains:
				if err != nil {
					t.Fatalf("err = %v, want dc2's drift retained without an error", err)
				}
			}
		})
	}
}

// V3: after the old active's pre-flush, the pods of the sites on the
// template are checked again before its Deployment is written.
func TestExecuteTargets_RechecksPodsAfterTheOldActivePreflush(t *testing.T) {
	rec := &preflushRecorder{}
	oldFake := &testutil.FakeMySQL{ReadOnlyVal: false}
	old := newPreflushChecker("old-primary", rec, oldFake, preflushDirty(200, 0), preflushDirty(10, 12000))
	activeTarget, _ := preflushTarget("old-primary", old, rec)
	activeTarget.Host, activeTarget.Promotable, activeTarget.ExpectedSource = "old-primary-internal", true, ""
	var mu sync.Mutex
	ready := true
	old.sess.statusHook = func(_ context.Context, n int) error {
		if n == 1 {
			mu.Lock()
			ready = false
			mu.Unlock()
		}
		return nil
	}
	standby := &preflushStandby{FakeMySQL: &testutil.FakeMySQL{ReadOnlyVal: true, ReplicaStatusVal: &mysql.ReplicaStatus{
		IORunning: true, SQLRunning: true, SourceHost: "old-primary-internal",
	}}, rec: rec}
	u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
	u.tickInterval = time.Millisecond
	u.preflushPollInterval = time.Millisecond
	// A regression rolls the site and then waits for it: fail fast.
	u.rolledSiteTimeout = 200 * time.Millisecond
	_, err := u.ExecuteTargets(context.Background(), activeTarget, []UpdateTarget{
		{Name: "standby", Host: "new-primary-internal", Checker: standby, Promotable: true, ExpectedSource: "old-primary-internal",
			PodReady: func(context.Context) (PodReadiness, error) {
				mu.Lock()
				defer mu.Unlock()
				return PodReadiness{Ready: ready, Pod: "standby-pod", Reason: "liveness failing"}, nil
			}},
	}, func(_ context.Context, name string) error {
		rec.add("apply:%s", name)
		return nil
	}, func(site, _ string) error { rec.add("promoted:%s", site); return nil })
	var stall *PodNotReadyError
	if !errors.As(err, &stall) || stall.Site != "standby" {
		t.Fatalf("err = %v, want a stall on standby's pod", err)
	}
	if rec.index("promoted:standby", 0) < 0 || rec.has("apply:old-primary") {
		t.Fatalf("events = %v, want the handoff and no write of the old active", rec.list())
	}
	if rec.index("old-primary:"+preflushRestoreEvent, 0) < 0 {
		t.Fatalf("events = %v, want the old active restored", rec.list())
	}
}

// V9: a pre-flush observed after the runner stopped the manager and
// deleted its series (an update worker outlives Run) does not create them
// again.
func TestPreflushObservedAfterTheManagerStoppedIsDropped(t *testing.T) {
	tm := &TopologyManager{sites: []siteTracker{{name: "dc2"}}}
	tm.cfg.Namespace, tm.cfg.Name = "preflush-halted", "orders"
	t.Cleanup(func() { metrics.DeleteRestartCostSite(tm.cfg.Namespace, tm.cfg.Name, "dc2") })
	observe := tm.preflushObserved()
	counter := func() float64 {
		return promtestutil.ToFloat64(metrics.OrderedUpdatePreflushesTotal.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, "dc2", PreflushTimeout))
	}
	observe(PreflushResult{Site: "dc2", Outcome: PreflushTimeout, Duration: time.Minute})
	if v := counter(); v != 1 {
		t.Fatalf("timeout = %v, want 1 while the manager runs", v)
	}
	clearManagedSiteGauges(tm)
	observe(PreflushResult{Site: "dc2", Outcome: PreflushTimeout, Duration: time.Minute})
	if metrics.OrderedUpdatePreflushesTotal.DeleteLabelValues(tm.cfg.Namespace, tm.cfg.Name, "dc2", PreflushTimeout) {
		t.Fatal("a pre-flush observed after the manager stopped created its series again")
	}
	if metrics.OrderedUpdatePreflushDurationSeconds.DeleteLabelValues(tm.cfg.Namespace, tm.cfg.Name) {
		t.Fatal("a pre-flush observed after the manager stopped created its duration series again")
	}
}

// preflushProbedPrimary is a primary that answers every probe with
// readOnly and records each probe in rec.
type preflushProbedPrimary struct {
	*testutil.FakeMySQL
	rec      *preflushRecorder
	readOnly bool
}

func (p *preflushProbedPrimary) CheckReadOnly(context.Context) (bool, error) {
	p.rec.add("primary:probe")
	return p.readOnly, nil
}

// R1: the Deployment write rests on a probe sent after the pre-flush, not
// on the watch's state: here the watch's own cadence never probes (an
// hour), so only the update's probe can confirm the primary.
func TestApplyWatchingPrimaryPreflushed_ConfirmsThePrimaryAfterThePreflush(t *testing.T) {
	run := func(t *testing.T, readOnly bool, window time.Duration) (error, *preflushRecorder) {
		t.Helper()
		rec := &preflushRecorder{}
		primary := &preflushProbedPrimary{FakeMySQL: &testutil.FakeMySQL{}, rec: rec, readOnly: readOnly}
		u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
		u.tickInterval = time.Hour
		u.primaryLossWindow = window
		u.preflushPollInterval = time.Millisecond
		watch := u.newPrimaryWatch(primary)
		// A pool under the floor: the pre-flush ends clean at once.
		chk := newPreflushChecker("dc2", rec, preflushReplica(), preflushDirty(10, 0))
		target, _ := preflushTarget("dc2", chk, rec)
		err := u.applyWatchingPrimaryPreflushed(context.Background(), target, watch, nil, func(context.Context, string) error {
			rec.add("apply")
			return nil
		})
		return err, rec
	}
	t.Run("a writable primary is probed after the pre-flush, then written", func(t *testing.T) {
		err, rec := run(t, false, 10*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		// The pre-flush's last statement is its status read (a pool under
		// the floor is not changed, so there is nothing to restore).
		read := rec.index("dc2:status", 0)
		probe := rec.index("primary:probe", max(read, 0))
		apply := rec.index("apply", 0)
		if read < 0 || probe < 0 || apply < probe {
			t.Fatalf("events = %v, want a probe of the primary after the pre-flush and before the write", rec.list())
		}
	})
	t.Run("a primary read-only since the update began is never written under", func(t *testing.T) {
		err, rec := run(t, true, 200*time.Millisecond)
		if !errors.Is(err, errActivePrimaryLost) {
			t.Fatalf("err = %v, want errActivePrimaryLost", err)
		}
		if rec.has("apply") {
			t.Fatalf("events = %v, want no write while the primary answered read_only=ON", rec.list())
		}
	})
	t.Run("not wired: no extra probe", func(t *testing.T) {
		rec := &preflushRecorder{}
		primary := &preflushProbedPrimary{FakeMySQL: &testutil.FakeMySQL{}, rec: rec}
		u := NewUpdateController(NewFailoverController(testutil.TestLogger()), testutil.TestLogger())
		u.tickInterval = time.Hour
		watch := u.newPrimaryWatch(primary)
		target := UpdateTarget{Name: "dc2", Drifted: true}
		if err := u.applyWatchingPrimaryPreflushed(context.Background(), target, watch, nil, func(context.Context, string) error {
			rec.add("apply")
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if rec.has("primary:probe") || !rec.has("apply") {
			t.Fatalf("events = %v, want the write without a probe when no pre-flush is wired", rec.list())
		}
	})
}
