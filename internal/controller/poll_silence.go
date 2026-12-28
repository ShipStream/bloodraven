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
// the site asks it once more, for at most silenceRecheckTimeout: a server
// that only lost a connection answers, the mark goes and the step runs as if
// nothing had happened. One that does not answer that either is skipped by
// the optional steps left, which run at the next poll that finds it
// answering. The mark is a scheduling hint and no evidence: detection still
// takes FailureThreshold failed liveness probes, and no step takes a marked
// site for unreachable, empty or fenced.

// silenceRecheckTimeout bounds the one read that tells a lost connection
// from a server that hangs. A hung server costs each poll it hangs in at
// most this much on top of the read that found it.
const silenceRecheckTimeout = 2 * time.Second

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
// failed this poll's liveness probe, or it left a later read of this poll and
// the recheck after it unanswered. It may read the site, so the caller holds
// no lock.
func (tm *TopologyManager) silentThisPoll(ctx context.Context, site *siteTracker) bool {
	tm.mu.RLock()
	probeFailed, readFailed, confirmed := site.probeFailed, site.readFailed, site.silenceConfirmed
	tm.mu.RUnlock()
	if probeFailed || !readFailed || confirmed {
		return probeFailed || readFailed
	}
	readCtx, cancel := context.WithTimeout(ctx, silenceRecheckTimeout)
	defer cancel()
	_, err := site.mysql.CheckReadOnly(readCtx)
	var answered *mysqldriver.MySQLError
	silent := err != nil && !errors.As(err, &answered)
	tm.mu.Lock()
	site.readFailed, site.silenceConfirmed = silent, silent
	tm.mu.Unlock()
	return silent
}
