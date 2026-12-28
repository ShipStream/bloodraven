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
// the site (siteTracker.readTimedOut), and the steps that only repair or
// create something skip a marked primary until the next poll that finds it
// answering: source convergence of further followers, a follower's key work,
// the look at an interrupted clone and the empty-site check.
//
// The GTID audit and old-primary recovery are never skipped, and neither is
// a reclone's look at its donor: what they find decides whether a standby may
// be promoted, so each asks the primary itself, whatever an earlier step ran
// into.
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
// now with err ran into its timeout. A SQL error is an answer.
func (tm *TopologyManager) notePollRead(site *siteTracker, start time.Time, err error) {
	var answered *mysqldriver.MySQLError
	if err == nil || errors.As(err, &answered) || tm.clock.Since(start) < hungReadMin {
		return
	}
	tm.mu.Lock()
	site.readTimedOut = true
	tm.mu.Unlock()
}

// silentThisPoll reports whether a step that can wait should skip site: it
// failed this poll's liveness probe, or a later read of this poll ran into
// its timeout.
func (tm *TopologyManager) silentThisPoll(site *siteTracker) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return site.probeFailed || site.readTimedOut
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

// answeringActivePrimary is polledActivePrimary for a step that can wait: it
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
