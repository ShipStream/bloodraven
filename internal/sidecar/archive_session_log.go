package sidecar

import (
	"errors"
	"time"

	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// archiveSessionLogEvery bounds how often a failing archive session is
// logged. The archiver retries on every scan (every poll interval and
// every binlog rotation), so logging each attempt would flood the log
// while storage is down; /archiver/status carries every attempt's error.
const archiveSessionLogEvery = time.Minute

// sessionInitLog is the episode of an archive session that cannot reach
// the store. It is owned by the scan goroutine.
type sessionInitLog struct {
	failures     int
	firstFailure time.Time
	lastLogged   time.Time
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

// logSessionInit logs the outcome of ensureSession like the supervisor
// logs store construction: WARN "failed to init archive store" for the
// first failure of an episode and then at most once per
// archiveSessionLogEvery, and INFO "archive store initialized after
// retries" once when the session reaches the store again.
func (a *BinlogArchiver) logSessionInit(err error) {
	l := &a.sessionInit
	now := a.now()
	if err != nil && a.storeNotReady() {
		l.failures++
		if l.failures == 1 {
			l.firstFailure = now
		}
		if l.failures == 1 || now.Sub(l.lastLogged) >= archiveSessionLogEvery {
			l.lastLogged = now
			a.logger.Warn("failed to init archive store",
				"error", err, "attempt", l.failures, "retryIn", a.cfg.PollInterval, "stage", archiveStoreStageOpen)
		}
		return
	}
	if l.failures == 0 {
		return
	}
	a.logger.Info("archive store initialized after retries",
		"attempts", l.failures+1, "failingFor", now.Sub(l.firstFailure).Round(time.Second), "stage", archiveStoreStageOpen)
	*l = sessionInitLog{}
}
