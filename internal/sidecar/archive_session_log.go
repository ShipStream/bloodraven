package sidecar

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// archiveSessionLogEvery bounds how often a failing archive session is
// logged. The archiver retries on every scan (every poll interval and
// every binlog rotation), so logging each attempt would flood the log
// while storage is down; /archiver/status carries every attempt's error.
const archiveSessionLogEvery = time.Minute

// sessionInitLog is the episode of an archive session that leaves the
// store not ready. It is owned by the scan goroutine.
type sessionInitLog struct {
	failures     int
	firstFailure time.Time
	// warned is set once the episode logged a WARN: only such an
	// episode logs its end, so a suppressed one stays silent.
	warned bool
	// identity is set while the latest failure is an unusable archive
	// identity rather than a store error.
	identity bool
	// lastLogged is the time of the last WARN. It outlives the episode,
	// so storage that flaps between failing and answering is still
	// logged at most once per archiveSessionLogEvery.
	lastLogged time.Time
}

// storeNotReady reports whether the archive session leaves the store not
// ready (/archiver/status storeReady=false): the configured identity is
// unusable, cannot create the descriptor, or opening or establishing the
// archive failed on a store error. A refusal of a reachable archive does
// not count.
func (a *BinlogArchiver) storeNotReady() bool {
	if a.session == nil {
		return true
	}
	if a.session.Status().State == pitrarchive.StateVerified {
		return false
	}
	return a.session.transientFailure() || errors.Is(a.session.Err(), errArchiveIdentityConfig)
}

// storeInitErr is the error a session open reports: a store error is
// prefixed "archive store init: " (the text /archiver/status and the
// operator's ArchiveStoreInitFailed carry), and an empty prefix a reader
// waits on is no error.
func (a *BinlogArchiver) storeInitErr(err error) error {
	if errors.Is(err, ErrDescriptorAbsent) {
		return nil
	}
	if err != nil && a.session != nil && a.session.transientFailure() {
		return fmt.Errorf("archive store init: %w", err)
	}
	return err
}

// logSessionInit logs what the scan that started at scanStart left the
// archive session in, like the supervisor logs store construction: WARN
// "failed to init archive store" while the store is not ready, at most
// once per archiveSessionLogEvery, and INFO "archive store initialized
// after retries" once when it is ready again. It runs when the scan ends,
// so every open of the scan counts, also the maintenance pass's after a
// failed role probe, and the log matches the storeReady the scan leaves.
// A scan that did not open an unverified session changed nothing, and one
// cut short by shutdown is not an outcome.
func (a *BinlogArchiver) logSessionInit(ctx context.Context, scanStart time.Time) {
	if ctx.Err() != nil {
		return
	}
	l := &a.sessionInit
	if a.session != nil && !a.session.Verified() && !a.session.attemptedSince(scanStart) {
		return
	}
	now := a.now()
	if a.storeNotReady() {
		err := a.identityErr
		if a.session != nil {
			err = a.storeInitErr(a.session.Err())
		}
		l.failures++
		if l.failures == 1 {
			l.firstFailure = now
		}
		l.identity = a.session == nil || errors.Is(err, errArchiveIdentityConfig)
		if l.lastLogged.IsZero() || now.Sub(l.lastLogged) >= archiveSessionLogEvery {
			l.lastLogged = now
			l.warned = true
			a.logger.Warn("failed to init archive store",
				"error", err, "attempt", l.failures, "retryIn", a.cfg.PollInterval, "stage", archiveStoreStageOpen)
		}
		return
	}
	if l.failures == 0 {
		return
	}
	// An identity that could not create the descriptor ends its episode
	// without a fix when the site turns read-only and only waits for the
	// writer: that is no recovery, and the store never failed.
	if l.warned && (!l.identity || a.session.Verified()) {
		a.logger.Info("archive store initialized after retries",
			"attempts", l.failures+1, "failingFor", now.Sub(l.firstFailure).Round(time.Second), "stage", archiveStoreStageOpen)
	}
	*l = sessionInitLog{lastLogged: l.lastLogged}
}
