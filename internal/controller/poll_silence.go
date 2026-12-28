package controller

import (
	"context"
	"errors"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// A server that hangs answers nothing, and each read of it costs the poll
// loop its connection's whole read timeout. The liveness probes of a poll
// find that out once (siteTracker.probeFailed). A server that hangs just
// after it answered its probe used to be read again by every later step of
// the poll, one timeout each, so the first failed probe that counts toward
// Unreachable came about 16s late.
//
// The first read that gets no answer therefore marks the site
// (siteTracker.readFailed). The next optional step of the poll that needs
// the site asks it once more, for as long as the step's own read would wait:
// a server that only lost a connection, or is slow, answers, the mark goes
// and the step runs as if nothing had happened. So it does when the recheck
// fails at once (another lost connection, or a refused one): such reads cost
// the poll nothing. A server that lets the recheck run out as well is
// skipped by the optional steps left, which run at the next poll that finds
// it answering, and no ordered update starts in that poll, so none hands the
// role to a standby one of them would have reported. A hung server thus
// costs the poll it hangs in two read timeouts, however many steps are left.
// The mark is a scheduling hint and no evidence: detection still
// takes FailureThreshold failed liveness probes, and no step takes a marked
// site for unreachable, empty or fenced.

// silentReadMin is how long a failed recheck must have taken to be silence
// rather than an error. A hung server takes the driver's whole read timeout
// (4s).
const silentReadMin = time.Second

// noteReadFailed marks site when err says that it did not answer a read of
// this poll. A SQL error is an answer. A read cut short by a budget it
// shared with others marks the site too, which only moves the optional
// steps left to the next poll.
func (tm *TopologyManager) noteReadFailed(site *siteTracker, err error) {
	var answered *mysqldriver.MySQLError
	if err == nil || errors.Is(err, context.Canceled) || errors.As(err, &answered) ||
		errors.Is(err, errServerUUIDUnsupported) || errors.Is(err, errServerUUIDEmpty) {
		return
	}
	tm.mu.Lock()
	site.readFailed = true
	tm.mu.Unlock()
}

// silentThisPoll reports whether an optional step should skip site: it
// failed this poll's liveness probe, or a later read of this poll got no
// answer and the recheck after it ran into its timeout. It may read the site, so the caller holds
// neither tm.mu nor a lock another goroutine takes under it.
func (tm *TopologyManager) silentThisPoll(ctx context.Context, site *siteTracker) bool {
	tm.mu.RLock()
	probeFailed, readFailed, confirmed := site.probeFailed, site.readFailed, site.silenceConfirmed
	tm.mu.RUnlock()
	if probeFailed || !readFailed || confirmed {
		return probeFailed || readFailed
	}
	start := tm.clock.Now()
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		_, err := site.mysql.CheckReadOnly(c)
		return err
	})
	var answered *mysqldriver.MySQLError
	silent := err != nil && !errors.As(err, &answered) && tm.clock.Since(start) >= silentReadMin
	tm.mu.Lock()
	site.readFailed, site.silenceConfirmed = silent, silent
	tm.mu.Unlock()
	return silent
}

// silenceFoundLocked reports whether steps of this poll were skipped because
// a site hangs. Callers hold tm.mu.
func (tm *TopologyManager) silenceFoundLocked() bool {
	for i := range tm.sites {
		if tm.sites[i].silenceConfirmed {
			return true
		}
	}
	return false
}
