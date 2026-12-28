package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// A primary that hangs answers nothing, and each read of it costs the poll
// loop its connection's whole read timeout. The liveness probes of a poll
// find that out once (siteTracker.probeFailed). A primary that hangs just
// after it answered its probe used to be read again by every later step of
// the poll, one timeout each, so the first failed probe that counts toward
// Unreachable came 16 to 24s late.
//
// The first later read of a poll that runs into its timeout therefore marks
// the primary (siteTracker.readTimedOut), and the empty-site check with its
// fallback, the last reads of a poll, wait for the next poll that finds it
// answering: there is nothing to clone from a primary that does not answer.
// A read that succeeds takes the mark off again, and the check waits for one
// poll at most (siteTracker.silenceSpent): a primary that keeps failing one
// read of every poll can still be cloned from.
//
// No other step is skipped. Source convergence, the GTID audit, old-primary
// recovery and the look at an interrupted clone all find out what decides
// whether a standby may be promoted, so each asks the primary itself,
// whatever an earlier step ran into.
//
// The mark is a scheduling hint and no evidence: detection still takes
// FailureThreshold failed liveness probes, and no step takes a marked site
// for unreachable, empty or fenced.

// hungReadMin tells a read that ran into the driver's timeout (4s,
// statusNetTimeout in internal/mysql) from a lost connection.
const hungReadMin = 3500 * time.Millisecond

// pollRead is withMySQLSafetyTimeout for a read of site by a step of the poll.
func (tm *TopologyManager) pollRead(ctx context.Context, site *siteTracker, read func(context.Context) error) error {
	start := tm.clock.Now()
	err := withMySQLSafetyTimeout(ctx, read)
	tm.notePollRead(site, start, err)
	return err
}

// notePollRead marks site when a read of it that began at start and ended
// now with err ran into its timeout, and takes the mark off when it was
// answered. A SQL error is an answer.
func (tm *TopologyManager) notePollRead(site *siteTracker, start time.Time, err error) {
	var sqlErr *mysqldriver.MySQLError
	answered := err == nil || errors.As(err, &sqlErr)
	if !answered && tm.clock.Since(start) < hungReadMin {
		return
	}
	tm.mu.Lock()
	site.readTimedOut = !answered
	tm.mu.Unlock()
}

// resetSilenceLocked starts a poll with no mark on site. When the poll
// before ended with one, this poll's empty-site check runs whatever the
// reads before it run into. Callers hold tm.mu.
func (site *siteTracker) resetSilenceLocked() {
	site.silenceSpent = site.readTimedOut && !site.silenceSpent
	site.readTimedOut = false
}

// silentThisPoll reports whether the empty-site check skips site: it failed
// this poll's liveness probe, or its latest read of this poll ran into its
// timeout and the poll before did not end that way.
func (tm *TopologyManager) silentThisPoll(site *siteTracker) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return site.probeFailed || (site.readTimedOut && !site.silenceSpent)
}

// polledActivePrimary is confirmedActivePrimary for a step of the poll: it
// marks a primary that lets the confirmation run into its timeout.
func (tm *TopologyManager) polledActivePrimary(ctx context.Context) (*siteTracker, error) {
	tm.mu.RLock()
	polled := tm.getSite(tm.activeSiteLocked())
	tm.mu.RUnlock()
	start := tm.clock.Now()
	active, err := tm.confirmedActivePrimary(ctx)
	if polled != nil {
		tm.notePollRead(polled, start, err)
	}
	return active, err
}

// answeringActivePrimary is polledActivePrimary for the empty-site check: it
// does not ask a primary that is silent in this poll.
func (tm *TopologyManager) answeringActivePrimary(ctx context.Context) (*siteTracker, error) {
	tm.mu.RLock()
	name := tm.activeSiteLocked()
	site := tm.getSite(name)
	tm.mu.RUnlock()
	if site != nil && tm.silentThisPoll(site) {
		return nil, fmt.Errorf("active site %q stopped answering during this poll", name)
	}
	return tm.polledActivePrimary(ctx)
}
