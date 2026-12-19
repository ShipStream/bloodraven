package controller

import (
	"context"
	"errors"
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
	// defaultPreflushPlateauWindow ends the pre-flush once the dirty bytes
	// fell by less than preflushPlateauDrop over it: a replicating
	// follower settles at an equilibrium that depends on its write rate.
	defaultPreflushPlateauWindow = 20 * time.Second
	// preflushRateWindow is the shortest span the flush rate is measured
	// over.
	preflushRateWindow = 5 * time.Second
	// preflushPlateauDrop is the fraction the dirty bytes must fall by
	// over the plateau window to keep going.
	preflushPlateauDrop = 0.05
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
// mysqld it lowered. ctx is checked between the steps and in the wait
// between status reads. Once ctx ends (the primary was lost, the update
// was cancelled) this returns within the read in flight, at most
// mysqlSafetyProbeTimeout, plus the restore, at most
// preflushRestoreTimeout: about 10 seconds.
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

	// Detached from ctx: see preflushSite.
	sqlCtx := context.WithoutCancel(ctx)
	sess, err := withMySQLSafetyTimeoutValue(sqlCtx, target.Checker.PinSession)
	if err != nil {
		return skip("site does not answer: " + err.Error())
	}
	defer sess.Close()
	f, ok := sess.(mysql.DirtyPageFlusher)
	if !ok {
		return skip("unsupported")
	}
	st, err := withMySQLSafetyTimeoutValue(sqlCtx, f.ReadDirtyPageState)
	if err != nil {
		return skip("site does not answer: " + err.Error())
	}
	first, err := withMySQLSafetyTimeoutValue(sqlCtx, f.ReadBufferPoolFlushStatus)
	if err != nil {
		return skip("site does not answer: " + err.Error())
	}
	res.DirtyBytesStart, res.DirtyBytesEnd = first.DirtyBytes, first.DirtyBytes
	if ctx.Err() != nil {
		return abort()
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
	// render), and the site must not be left flushing flat out.
	defer func() {
		rctx, cancel := context.WithTimeout(sqlCtx, preflushRestoreTimeout)
		defer cancel()
		if err := f.RestoreDirtyPageSettings(rctx, want); err != nil {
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
		if from, ok := samples.atOrBefore(now.Add(-plateau)); ok &&
			float64(cur.DirtyBytes) > float64(from.dirtyBytes)*(1-preflushPlateauDrop) {
			res.Outcome = PreflushPlateau
			return res
		}
		if now.Sub(flushStart) >= budget {
			res.Outcome = PreflushTimeout
			return res
		}
	}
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

// applyWatchingPrimaryPreflushed is applyWatchingPrimary for a site the
// update pre-flushes first: under the same watch, so one loss window spans
// the pre-flush, the rollout and the wait. The pre-flush's outcome is only
// recorded and never holds the apply back; a lost primary or a cancelled
// update ends it, and then no Deployment is written. A lost primary is
// noticed within the loss window and the pre-flush returns about 10
// seconds after that at most (see preflushSite), so emergency failover is
// held off that much longer than without one.
func (u *UpdateController) applyWatchingPrimaryPreflushed(ctx context.Context, target UpdateTarget, watch *primaryWatch,
	applyUpdate func(context.Context, string) error) error {
	err := u.whileWatching(ctx, watch, func(c context.Context) error {
		u.preflushSite(c, target)
		if err := c.Err(); err != nil {
			return err
		}
		return applyUpdate(c, target.Name)
	})
	if errors.Is(err, errActivePrimaryLost) {
		u.logger.Warn("ordered update: active primary lost while rolling a site; ending the update",
			"site", target.Name, "error", err)
	}
	return err
}
