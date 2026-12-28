package controller

import (
	"context"
	"errors"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/state"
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

// briefProbeTimeout bounds the liveness probe of a down reader in a poll that
// must not wait for it (briefDownProbes): long enough for a new connection
// to a server that is alive, half of what a hung one costs otherwise.
const briefProbeTimeout = 2 * time.Second

// primaryFailureCounting reports whether a writable primary-candidate
// failed its last probes and is not declared Unreachable yet. A poll waits
// for all its probes, so while it is so, a hung reader's due probe would
// delay the next count by a full timeout; the poll gives it
// briefProbeTimeout instead (downNonPromotable). It is not skipped: a
// reader that comes back writable must be seen by the poll that decides the
// failover, which then fences it first.
func (tm *TopologyManager) primaryFailureCounting() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	for i := range tm.sites {
		if s := &tm.sites[i]; s.state == state.StateWritable && s.isPromotable() && s.failCount > 0 {
			return true
		}
	}
	return false
}

// downNonPromotable reports whether site is declared Unreachable and is
// never promoted (a reader or a DR site). A promotable site keeps the full
// probe timeout: the failover may need it.
func (tm *TopologyManager) downNonPromotable(site *siteTracker) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return !site.isPromotable() && site.state == state.StateUnreachable
}
