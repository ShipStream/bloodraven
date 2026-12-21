package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// A planned pre-flush lowers a fenced site's dirty buffer pool pages before
// the ordered update replaces its pod, so mysqld's shutdown flush, which
// runs while the site is out of service and is cut short by the grace
// period, has little left to write. It runs only from ExecuteTargets, for
// a direct-replica follower and for the old active after the handoff (see
// applyWatchingPrimaryPreflushed), never from the pod's preStop: a preStop
// that waited would keep a deleted primary reachable and fenced, so the
// operator would see NoPrimary instead of failing over, and it would save
// no time over the shutdown flush itself.

// Pre-flush outcomes, the outcome label of
// bloodraven_ordered_update_preflushes_total.
const (
	PreflushClean   = "clean"
	PreflushPlateau = "plateau"
	PreflushTimeout = "timeout"
	PreflushAborted = "aborted"
	PreflushError   = "error"
	PreflushSkipped = "skipped"
)

const (
	// defaultPreflushBudget bounds one site's pre-flush, well under the
	// paced rollout's StartGrace. The page cleaners then flush at up to
	// the server's innodb_io_capacity_max pages a second (the boost), as
	// far as the storage keeps up.
	defaultPreflushBudget = 120 * time.Second
	// defaultPreflushPollInterval is the cadence of the status reads on the
	// pinned session.
	defaultPreflushPollInterval = time.Second
	// defaultPreflushCleanBytes is the dirty size below which the shutdown
	// flush, which runs unthrottled, is negligible. A site under it is not
	// changed at all, which is every playground and E2E site.
	defaultPreflushCleanBytes uint64 = 64 << 20
	// defaultPreflushCleanProjection ends the pre-flush once the dirty
	// bytes left would flush within it at the measured rate.
	defaultPreflushCleanProjection = 10 * time.Second
	// defaultPreflushPlateauWindow ends the pre-flush once, over it, the
	// dirty bytes fell by less than preflushPlateauDrop while the page
	// cleaners flushed at least preflushRedirtyFactor times what they fell
	// by (preflushPlateaued): a replicating follower settles at an
	// equilibrium that depends on its write rate.
	defaultPreflushPlateauWindow = 20 * time.Second
	// preflushRateWindow is the shortest span the flush rate is measured
	// over.
	preflushRateWindow = 5 * time.Second
	// preflushPlateauDrop is the fraction the dirty bytes must fall by
	// over the plateau window to keep going without regard to the flush
	// counter.
	preflushPlateauDrop = 0.05
	// preflushRedirtyFactor is how many times the drop in dirty pages the
	// pages flushed over the plateau window must be for a small drop to be
	// a plateau: pages written again as fast as they are flushed. A server
	// that drains slowly flushes about as many pages as its dirty count
	// falls by, and is not a plateau, however large its pool.
	preflushRedirtyFactor = 2.0
	// preflushRestoreTimeout bounds the restore of the configured
	// settings. It runs on a context detached from the update's, so a
	// cancelled update or a lost primary still restores.
	preflushRestoreTimeout = 5 * time.Second
	// defaultInnoDBPageSize is used for the flush rate when the server
	// reports no dirty pages to derive the page size from.
	defaultInnoDBPageSize = 16 << 10
)

// PreflushResult is the result of one planned pre-flush.
type PreflushResult struct {
	Site string
	// Outcome is one of PreflushClean, PreflushPlateau, PreflushTimeout,
	// PreflushAborted, PreflushError or PreflushSkipped.
	Outcome string
	// Reason says why for skipped and error (log only, never a label).
	Reason          string
	Duration        time.Duration
	DirtyBytesStart uint64
	DirtyBytesEnd   uint64
	PagesPerSecond  float64
	// RestoreErr is the restore's failure, if any. It does not change the
	// outcome.
	RestoreErr error
}

func (u *UpdateController) preflushBudgetOrDefault() time.Duration {
	if u.preflushBudget > 0 {
		return u.preflushBudget
	}
	return defaultPreflushBudget
}

func (u *UpdateController) preflushPollIntervalOrDefault() time.Duration {
	if u.preflushPollInterval > 0 {
		return u.preflushPollInterval
	}
	return defaultPreflushPollInterval
}

func (u *UpdateController) preflushCleanBytesOrDefault() uint64 {
	if u.preflushCleanBytes > 0 {
		return u.preflushCleanBytes
	}
	return defaultPreflushCleanBytes
}

func (u *UpdateController) preflushCleanProjectionOrDefault() time.Duration {
	if u.preflushCleanProjection > 0 {
		return u.preflushCleanProjection
	}
	return defaultPreflushCleanProjection
}

func (u *UpdateController) preflushPlateauWindowOrDefault() time.Duration {
	if u.preflushPlateauWindow > 0 {
		return u.preflushPlateauWindow
	}
	return defaultPreflushPlateauWindow
}

// preflushSample is one status read of a pre-flush.
type preflushSample struct {
	at           time.Time
	dirtyBytes   uint64
	pagesFlushed uint64
}

// preflushSamples is the history of one pre-flush's status reads, oldest
// first.
type preflushSamples []preflushSample

// atOrBefore returns the newest sample taken at or before t.
func (s preflushSamples) atOrBefore(t time.Time) (preflushSample, bool) {
	for i := len(s) - 1; i >= 0; i-- {
		if !s[i].at.After(t) {
			return s[i], true
		}
	}
	return preflushSample{}, false
}

// pagesPerSecond is the flush rate between from and to; false when it
// cannot be measured (no time passed, or the counter went back, as it
// does when mysqld restarts).
func pagesPerSecond(from, to preflushSample) (float64, bool) {
	elapsed := to.at.Sub(from.at)
	if elapsed <= 0 || to.pagesFlushed < from.pagesFlushed {
		return 0, false
	}
	return float64(to.pagesFlushed-from.pagesFlushed) / elapsed.Seconds(), true
}

// preflushPlateaued reports whether the dirty pages settled between from
// and to: they fell by less than preflushPlateauDrop while the pages
// flushed, at least one, were at least preflushRedirtyFactor times the
// pages they fell by. That is a follower whose replication writes pages
// again as fast as the cleaners flush them. A drain at whatever rate the
// storage allows flushes about what it removes, so it is not a plateau: it
// runs on until the clean projection or the budget ends it. Nor is a
// server whose cleaners flushed nothing (storage stalled): the pages it
// holds are still to be written, so it waits for the storage until the
// budget ends it as timeout. A flush counter that went back (mysqld
// restarted) says nothing, and is not a plateau either.
func preflushPlateaued(from, to preflushSample, pageSize float64) bool {
	if float64(to.dirtyBytes) <= float64(from.dirtyBytes)*(1-preflushPlateauDrop) {
		return false
	}
	if to.pagesFlushed <= from.pagesFlushed {
		return false
	}
	dropPages := max(float64(from.dirtyBytes)-float64(to.dirtyBytes), 0) / pageSize
	return float64(to.pagesFlushed-from.pagesFlushed) >= preflushRedirtyFactor*dropPages
}

// preflushSite pre-flushes target's MySQL before the ordered update replaces
// its pod, and always restores the settings its my.cnf configures (the
// server's compiled-in defaults for those it does not set) before it
// returns. It never fails the update: the result is only logged and
// recorded, and the caller goes on to the Deployment write unless ctx
// ended.
//
// Every SQL statement runs on one pinned session, on a context detached
// from ctx (context.WithoutCancel) with its own bound: the driver closes a
// connection whose query's context is cancelled, and the restore must run
// on the same connection, which never reconnects and so can only reach the
// mysqld it lowered. ctx is checked after every step and in the wait
// between status reads. Once ctx ends (the primary was lost, the update
// was cancelled) this returns within the statement in flight, at most
// mysqlSafetyProbeTimeout, plus the restore, at most
// preflushRestoreTimeout: about 10 seconds. A read that timed out has had
// its connection closed by the driver; the restore then runs on a new
// session of the same server (restoreOnNewSession), which adds at most
// preflushRestoreTimeout more: its three statements share that one bound.
func (u *UpdateController) preflushSite(ctx context.Context, target UpdateTarget) PreflushResult {
	res := PreflushResult{Site: target.Name}
	if target.PreflushRestore == nil {
		// Not wired (tests, simulations, the rolls that are not
		// pre-flushed): nothing is logged or recorded.
		res.Outcome, res.Reason = PreflushSkipped, "not wired"
		return res
	}
	clk := u.clk()
	start := clk.Now()
	res = u.runPreflush(ctx, target, clk)
	res.Site = target.Name
	res.Duration = clk.Since(start)
	u.logger.Info("ordered update: pre-flush ended",
		"site", res.Site, "outcome", res.Outcome, "reason", res.Reason,
		"duration", res.Duration,
		"dirtyBytesStart", res.DirtyBytesStart, "dirtyBytesEnd", res.DirtyBytesEnd,
		"pagesPerSecond", res.PagesPerSecond)
	if target.PreflushObserved != nil {
		target.PreflushObserved(res)
	}
	return res
}

func (u *UpdateController) runPreflush(ctx context.Context, target UpdateTarget, clk clock.Clock) (res PreflushResult) {
	skip := func(reason string) PreflushResult {
		res.Outcome, res.Reason = PreflushSkipped, reason
		return res
	}
	abort := func() PreflushResult {
		res.Outcome, res.Reason = PreflushAborted, context.Cause(ctx).Error()
		return res
	}
	if ctx.Err() != nil {
		return abort()
	}
	restoreCtx, cancel := context.WithTimeout(ctx, keyringRollProbeTimeout)
	want, err := target.PreflushRestore(restoreCtx)
	cancel()
	if ctx.Err() != nil {
		return abort()
	}
	if err != nil {
		return skip("configured settings: " + err.Error())
	}
	if target.Checker == nil {
		return skip("no MySQL checker")
	}

	// Detached from ctx: see preflushSite. ctx is checked after each
	// step, before its error: an update that ended meanwhile is aborted,
	// not skipped, and starts no further statement.
	sqlCtx := context.WithoutCancel(ctx)
	sess, err := withMySQLSafetyTimeoutValue(sqlCtx, target.Checker.PinSession)
	if err == nil {
		defer sess.Close()
	}
	if ctx.Err() != nil {
		return abort()
	}
	if err != nil {
		return skip("site does not answer: " + err.Error())
	}
	f, ok := sess.(mysql.DirtyPageFlusher)
	if !ok {
		return skip("unsupported")
	}
	st, err := withMySQLSafetyTimeoutValue(sqlCtx, f.ReadDirtyPageState)
	if ctx.Err() != nil {
		return abort()
	}
	if err != nil {
		return skip("site does not answer: " + err.Error())
	}
	first, err := withMySQLSafetyTimeoutValue(sqlCtx, f.ReadBufferPoolFlushStatus)
	if err == nil {
		res.DirtyBytesStart, res.DirtyBytesEnd = first.DirtyBytes, first.DirtyBytes
	}
	if ctx.Err() != nil {
		return abort()
	}
	if err != nil {
		return skip("site does not answer: " + err.Error())
	}
	// Only a provably fenced server, which takes no writes of its own, is
	// pre-flushed.
	if !st.ReadOnly || !st.SuperReadOnly {
		return skip("not fenced")
	}
	cleanBytes := u.preflushCleanBytesOrDefault()
	if first.DirtyBytes <= cleanBytes {
		res.Outcome = PreflushClean
		return res
	}

	var boost uint64
	if st.IOCapacityMax > st.Settings.IOCapacity {
		boost = st.IOCapacityMax
	}
	budget := u.preflushBudgetOrDefault()
	u.logger.Info("ordered update: pre-flushing a site before its pod is replaced",
		"site", target.Name, "dirtyBytes", first.DirtyBytes, "dirtyPages", first.DirtyPages,
		"ioCapacity", st.Settings.IOCapacity, "ioCapacityBoost", boost, "budget", budget)

	// From here the configured settings (the server's defaults for those
	// the site's my.cnf does not set) are restored, whatever happens, on
	// the same session, before the caller writes the Deployment: that
	// write can still be refused (pacing, the keyring guard, an invalid
	// render), and the site must not be left flushing flat out. A
	// session the driver closed (a read that hit its bound) restores on a
	// new session of the same server instead.
	defer func() {
		rctx, cancel := context.WithTimeout(sqlCtx, preflushRestoreTimeout)
		err := f.RestoreDirtyPageSettings(rctx, want)
		cancel()
		if err != nil && mysql.IsBrokenConnection(err) {
			err = u.restoreOnNewSession(sqlCtx, target, st.ServerUUID, want, err)
		}
		if err != nil {
			res.RestoreErr = err
			u.logger.Warn("ordered update: could not restore a site's dirty page settings after its pre-flush",
				"site", target.Name, "error", err)
		}
	}()
	if err := withMySQLSafetyTimeout(sqlCtx, func(c context.Context) error { return f.StartDirtyPageFlush(c, boost) }); err != nil {
		res.Outcome, res.Reason = PreflushError, err.Error()
		return res
	}

	pageSize := float64(defaultInnoDBPageSize)
	if first.DirtyPages > 0 && first.DirtyBytes >= first.DirtyPages {
		pageSize = float64(first.DirtyBytes) / float64(first.DirtyPages)
	}
	flushStart := clk.Now()
	samples := preflushSamples{{at: flushStart, dirtyBytes: first.DirtyBytes, pagesFlushed: first.PagesFlushed}}
	defer func() {
		if rate, ok := pagesPerSecond(samples[0], samples[len(samples)-1]); ok {
			res.PagesPerSecond = rate
		}
	}()
	poll := u.preflushPollIntervalOrDefault()
	projection := u.preflushCleanProjectionOrDefault()
	plateau := u.preflushPlateauWindowOrDefault()
	for {
		if err := waitClock(ctx, clk, poll); err != nil {
			return abort()
		}
		cur, err := withMySQLSafetyTimeoutValue(sqlCtx, f.ReadBufferPoolFlushStatus)
		if ctx.Err() != nil {
			return abort()
		}
		if err != nil {
			res.Outcome, res.Reason = PreflushError, err.Error()
			return res
		}
		now := clk.Now()
		sample := preflushSample{at: now, dirtyBytes: cur.DirtyBytes, pagesFlushed: cur.PagesFlushed}
		samples = append(samples, sample)
		res.DirtyBytesEnd = cur.DirtyBytes
		if cur.DirtyBytes <= cleanBytes {
			res.Outcome = PreflushClean
			return res
		}
		if from, ok := samples.atOrBefore(now.Add(-preflushRateWindow)); ok {
			if rate, ok := pagesPerSecond(from, sample); ok && rate > 0 {
				left := time.Duration(float64(cur.DirtyBytes) / (rate * pageSize) * float64(time.Second))
				if left <= projection {
					res.Outcome = PreflushClean
					return res
				}
			}
		}
		if from, ok := samples.atOrBefore(now.Add(-plateau)); ok && preflushPlateaued(from, sample, pageSize) {
			res.Outcome = PreflushPlateau
			return res
		}
		if now.Sub(flushStart) >= budget {
			res.Outcome = PreflushTimeout
			return res
		}
	}
}

// restoreOnNewSession restores want on a new session of target's MySQL
// after the pinned session broke (broken is its error), so a pre-flush
// whose connection the driver closed does not leave the site flushing flat
// out. It restores only on the server the pre-flush changed: one that
// still reports uuid as its server_uuid. The pin, the identity read and
// the restore share one bound, preflushRestoreTimeout, so the fallback
// holds an aborting update (and so an emergency failover) back by at most
// that much; each statement keeps its own shorter bound as well. ctx is
// the pre-flush's detached context. The error, if any, includes broken.
func (u *UpdateController) restoreOnNewSession(ctx context.Context, target UpdateTarget, uuid string,
	want mysql.DirtyPageRestore, broken error) error {
	fail := func(err error) error {
		return errors.Join(broken, fmt.Errorf("restore on a new session: %w", err))
	}
	ctx, cancel := context.WithTimeout(ctx, preflushRestoreTimeout)
	defer cancel()
	sess, err := withMySQLSafetyTimeoutValue(ctx, target.Checker.PinSession)
	if err != nil {
		return fail(err)
	}
	defer sess.Close()
	f, ok := sess.(mysql.DirtyPageFlusher)
	if !ok {
		return fail(errors.New("the session cannot restore dirty page settings"))
	}
	st, err := withMySQLSafetyTimeoutValue(ctx, f.ReadDirtyPageState)
	if err != nil {
		return fail(err)
	}
	if st.ServerUUID != uuid {
		return fail(fmt.Errorf("it reached server_uuid %q, not %q, the server the pre-flush changed; not restoring there", st.ServerUUID, uuid))
	}
	if err := f.RestoreDirtyPageSettings(ctx, want); err != nil {
		return fail(err)
	}
	u.logger.Info("ordered update: restored a site's dirty page settings on a new session; its pinned session broke",
		"site", target.Name, "error", broken)
	return nil
}

// waitClock waits d on clk, or until ctx ends (its error).
func waitClock(ctx context.Context, clk clock.Clock, d time.Duration) error {
	t := clk.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}

// preflushRecheckError is a precondition of a site's roll that no longer
// held once its pre-flush ended (recheck in
// applyWatchingPrimaryPreflushed): no Deployment was written. Err is the
// refusal, as the check before the pre-flush would have returned it.
type preflushRecheckError struct {
	Err error
}

func (e *preflushRecheckError) Error() string {
	return "after its pre-flush: " + e.Err.Error()
}

func (e *preflushRecheckError) Unwrap() error { return e.Err }

// applyWatchingPrimaryPreflushed is applyWatchingPrimary for a site the
// update pre-flushes first: under the same watch, so one loss window spans
// the pre-flush, the rollout and the wait. The pre-flush's outcome is only
// recorded and never holds the apply back; a lost primary or a cancelled
// update ends it, and then no Deployment is written. A lost primary is
// noticed within the loss window and the pre-flush returns about 10
// seconds after that at most (see preflushSite), so emergency failover is
// held off that much longer than without one.
//
// The pre-flush can take minutes, so what the update checked before it
// may no longer hold. Before the Deployment write:
//   - the primary must be confirmed writable by the watch's last probe
//     (primaryWatch.awaitWritable). While a failed or read-only answer is
//     the latest, the write waits for a probe that finds it writable, and
//     the loss window, which this does not restart, ends the update if
//     none does in time;
//   - recheck, when set, runs again what the update checked before the
//     pre-flush (the pods of the sites on the new template, and for a
//     follower that it is a fenced direct replica). Its refusal is
//     returned as a *preflushRecheckError and nothing is written;
//   - last, when the pre-flush is wired (target.PreflushRestore), a probe
//     sent after all of that must find the primary writable
//     (primaryWatch.confirmWritable): the update sends one at once and,
//     if it does not, waits for one of the watch's that does, within the
//     same loss window. So the write never rests on a confirmation older
//     than the pre-flush, however quickly it ended.
func (u *UpdateController) applyWatchingPrimaryPreflushed(ctx context.Context, target UpdateTarget, watch *primaryWatch,
	recheck func(context.Context) error, applyUpdate func(context.Context, string) error) error {
	err := u.whileWatching(ctx, watch, func(c context.Context) error {
		u.preflushSite(c, target)
		if err := c.Err(); err != nil {
			return err
		}
		if err := watch.awaitWritable(c); err != nil {
			return err
		}
		if recheck != nil {
			if err := recheck(c); err != nil {
				if cerr := c.Err(); cerr != nil {
					return cerr
				}
				return &preflushRecheckError{Err: err}
			}
			// The recheck's probes take time too.
			if err := watch.awaitWritable(c); err != nil {
				return err
			}
		}
		if target.PreflushRestore != nil {
			if err := watch.confirmWritable(c); err != nil {
				return err
			}
		}
		return applyUpdate(c, target.Name)
	})
	if errors.Is(err, errActivePrimaryLost) {
		u.logger.Warn("ordered update: active primary lost while rolling a site; ending the update",
			"site", target.Name, "error", err)
	}
	return err
}
