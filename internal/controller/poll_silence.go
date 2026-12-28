package controller

import (
	"context"
	"errors"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// A server that hangs answers nothing, and each read of it costs the poll
// loop its connection's whole read timeout. The liveness probes of a poll
// find that out once (siteTracker.probeFailed). A server that hangs just
// after it answered its probe used to be read again by every later step of
// the poll, one timeout each, so the first failed probe that counts toward
// Unreachable came about 16s late.
//
// The poll's optional steps therefore read a site through pollRead, which
// counts the reads that ran into their timeout. After hungReads of them, one
// after the other, the optional steps left in that poll skip the site and run
// at the next poll that finds it answering. One such read changes nothing,
// and neither does a lost connection or a slow answer: those steps include
// the comparisons that decide whether a standby may be promoted. For the
// same reason no ordered update starts for recoveryRetryDelay after steps
// were skipped: the comparisons that were put off come first.
//
// The count is a scheduling hint and no evidence: detection still takes
// FailureThreshold failed liveness probes, and no step takes a skipped site
// for unreachable, empty or fenced.
const (
	hungReads = 2
	// hungReadMin tells a read that ran into the driver's timeout (4s,
	// statusNetTimeout in internal/mysql) from any other failure.
	hungReadMin = 3500 * time.Millisecond
)

// pollRead is withMySQLSafetyTimeout for a read of site by an optional step
// of the poll.
func (tm *TopologyManager) pollRead(ctx context.Context, site *siteTracker, read func(context.Context) error) error {
	start := tm.clock.Now()
	err := withMySQLSafetyTimeout(ctx, read)
	tm.notePollRead(site, start, err)
	return err
}

// notePollRead counts a read of site that began at start and ended now with
// err, when it ran into its timeout. A SQL error is an answer. Reads that overlap (a detached worker
// reads the site too), or that began before the poll's probe was answered,
// count once at most: together they are one timeout of silence.
func (tm *TopologyManager) notePollRead(site *siteTracker, start time.Time, err error) {
	var answered *mysqldriver.MySQLError
	if err == nil || errors.Is(err, context.Canceled) || errors.As(err, &answered) ||
		errors.Is(err, errStillReadOnly) || errors.Is(err, mysql.ErrBinlogPositionUnavailable) {
		return
	}
	now := tm.clock.Now()
	if now.Sub(start) < hungReadMin {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if start.Before(site.readsCountFrom) {
		return
	}
	site.readsTimedOut++
	site.readsCountFrom = now
	if site.readsTimedOut >= hungReads {
		tm.stepsSkippedAt = now
	}
}

// silentLocked reports whether the optional steps left in this poll skip
// site although it answered the poll's probe. Callers hold tm.mu.
func (s *siteTracker) silentLocked() bool { return s.readsTimedOut >= hungReads }

// silentThisPoll reports whether an optional step should skip site: it
// failed this poll's liveness probe, or it hangs since (silentLocked).
func (tm *TopologyManager) silentThisPoll(site *siteTracker) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return site.probeFailed || site.silentLocked()
}
