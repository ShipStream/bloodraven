package controller

import (
	"context"
	"errors"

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
// (siteTracker.readFailed) and the optional steps left in the poll skip it.
// They run at the next poll that finds it answering. The mark is a
// scheduling hint and no evidence: detection still takes FailureThreshold
// failed liveness probes, and no step takes a marked site for unreachable,
// empty or fenced.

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

// silentThisPoll reports whether site failed this poll's liveness probe, or
// a later read of this poll.
func (tm *TopologyManager) silentThisPoll(site *siteTracker) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return site.probeFailed || site.readFailed
}
