package controller

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// An emergency promotion attempt whose candidate is read-only, whose
// session is ended and whose data alone leaves the outcome open (a GTID
// set that diverged from the watermark) is never resolved automatically:
// no read the operator can make settles which set is authoritative. It
// holds every topology decision (attemptHold). It does not keep the old
// primary demoted (attemptBlocksLift, DST seed 408074): no clear of the
// attempt can apply any more, and the re-assert reads the candidate like
// any peer, so it lifts the old primary only while the candidate answers
// read-only and holds nothing the old primary lacks; a candidate that
// holds more still needs a person. The decision has one form: an
// administrator's reclone of the candidate (kubectl bloodraven reclone),
// which discards the candidate's data. That one reclone runs past the
// hold (attemptRecloneExitLocked); the clone gives the candidate a new
// server_uuid, the next resolution ends the attempt as superseded, and
// the hold ends. An automatic reclone, a restore queue's and every other
// remedy stay held.

// errNoRecloneExitDonor is recloneExitDonor's error when no site can give
// the candidate its data.
var errNoRecloneExitDonor = errors.New("no donor for the attempt's candidate")

// recloneDonor returns the donor of an administrator's reclone of
// recipient: the confirmed active primary, or, when no site is writable
// and the reclone is the exit of the supersedable attempts that hold the
// group (exit), recloneExitDonor's site.
func (tm *TopologyManager) recloneDonor(ctx context.Context, recipient string, exit bool) (*siteTracker, error) {
	donor, err := tm.confirmedActivePrimary(ctx)
	if err == nil || !exit {
		return donor, err
	}
	exitDonor, exitErr := tm.recloneExitDonor(ctx, recipient)
	if exitErr != nil {
		return nil, fmt.Errorf("%w; %w", err, exitErr)
	}
	return exitDonor, nil
}

// recloneExitDonor returns the site an administrator's reclone of the
// candidate takes its data from while no site is writable: the site the
// primary re-assert makes writable once the attempt is superseded (the
// recorded failover target, else the last active site, else
// status.fenceGate.lastPrimary; checkPrimaryReassert), when it is another
// promotable site this poll reached and a fresh read of it answers. Its
// data is what the group keeps, so the clone copies it.
func (tm *TopologyManager) recloneExitDonor(ctx context.Context, recipient string) (*siteTracker, error) {
	tm.mu.RLock()
	target := tm.lastFailoverTarget
	if target == "" {
		target = tm.lastActiveSite
	}
	if target == "" {
		target = tm.lastPrimarySite
	}
	tm.mu.RUnlock()
	if target == "" {
		return nil, fmt.Errorf("%w: no failover target, active site or last primary is recorded", errNoRecloneExitDonor)
	}
	if target == recipient {
		return nil, fmt.Errorf("%w: the recorded authority %s is the candidate itself", errNoRecloneExitDonor, target)
	}
	site := tm.getSite(target)
	if site == nil || !site.isPromotable() || site.host == "" {
		return nil, fmt.Errorf("%w: the recorded authority %s is not a valid donor", errNoRecloneExitDonor, target)
	}
	if tm.unresolvedAttemptCandidate(target) {
		return nil, fmt.Errorf("%w: the recorded authority %s is the candidate of an unresolved attempt", errNoRecloneExitDonor, target)
	}
	tm.mu.RLock()
	probeFailed := site.probeFailed
	tm.mu.RUnlock()
	if probeFailed {
		return nil, fmt.Errorf("%w: the recorded authority %s failed its liveness probe this poll", errNoRecloneExitDonor, target)
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := site.mysql.CheckReadOnly(readCtx); err != nil {
		return nil, fmt.Errorf("%w: the recorded authority %s does not answer: %v", errNoRecloneExitDonor, target, err)
	}
	return site, nil
}

// recloneExitPending reports whether the pending reclone request is an
// administrator's reclone that the supersedable attempts holding the group
// admit (recloneExitForLocked).
func (tm *TopologyManager) recloneExitPending() bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.recloneExitForLocked(tm.reclonePendingSite, tm.recloneRequestSeq) != ""
}

// recloneExitStill reports whether the supersedable attempts naming
// recipient still alone hold the group, for the bootstrap's last donor
// check before CLONE INSTANCE: an attempt whose resolution changed since
// the admission (its candidate unreachable, a new attempt) fails the
// clone closed.
func (tm *TopologyManager) recloneExitStill(recipient string) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.attemptRecloneExitLocked(recipient)
}

// AttemptAwaitsRecloneForSim reports whether the only attempts holding the
// group are supersedable ones whose candidate is site: the operator holds
// site for an administrator's reclone and says so (FailoverAttemptDiverged,
// FailoverAttemptUnresolved, bloodraven_failover_attempt_unresolved). The
// simulation's convergence check counts such a site as reported.
func (tm *TopologyManager) AttemptAwaitsRecloneForSim(site string) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.attemptRecloneExitLocked(site)
}
