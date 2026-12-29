package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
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
// recipient: the confirmed active primary, or, when no site was last seen
// writable and the reclone is the exit of the supersedable attempts that hold the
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
	// Another site may be the writable primary all the same: only its
	// confirming read failed. Its data is then what the group keeps (#418).
	// Beside a second writable site the donor still qualifies when it is
	// writable itself: nothing else ends that split brain while the attempt
	// holds the group.
	if slices.Contains(tm.writableElsewhere(recipient), exitDonor.name) {
		return exitDonor, nil
	}
	if objection := tm.readOnlyDonorObjection(recipient, exitDonor.name); objection != "" {
		return nil, fmt.Errorf("%w; %w: %s", err, errNoRecloneExitDonor, objection)
	}
	return exitDonor, nil
}

// recloneExitDonor returns the site an administrator's reclone of the
// candidate takes its data from while no site is writable: the site the
// primary re-assert makes writable once the attempt is superseded (the
// recorded failover target, else the last active site, else
// status.fenceGate.lastPrimary; checkPrimaryReassert), when it is another
// promotable site this poll reached and a fresh read of it answers. Its
// data is what the group keeps, so the clone copies it. When that site is
// the candidate itself (the attempt promoted the recorded target again),
// the re-assert lifts the candidate once it is recloned, so the donor is
// the peer whose data the lift would accept (recloneExitPeerDonor). When an
// older attempt to another candidate was proven landed and waits only for
// the recipient's attempt (landedProven), that candidate is the donor
// instead: once the recipient's attempt is superseded, the older one is
// recorded and its candidate is the authority.
func (tm *TopologyManager) recloneExitDonor(ctx context.Context, recipient string) (*siteTracker, error) {
	tm.mu.RLock()
	landed := tm.recloneExitLandedDonorLocked(recipient)
	tm.mu.RUnlock()
	if landed != "" {
		return tm.recloneExitAnswering(ctx, landed, "the landed attempt's candidate")
	}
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
		return tm.recloneExitPeerDonor(ctx, recipient)
	}
	if tm.unresolvedAttemptCandidate(target) {
		return nil, fmt.Errorf("%w: the recorded authority %s is the candidate of an unresolved attempt", errNoRecloneExitDonor, target)
	}
	return tm.recloneExitAnswering(ctx, target, "the recorded authority")
}

// recloneExitAnswering returns the site name as the exit's donor when it
// is a promotable site with a host that this poll's probe reached and a
// fresh read answers; what names it (role) goes into the error.
func (tm *TopologyManager) recloneExitAnswering(ctx context.Context, name, role string) (*siteTracker, error) {
	site := tm.getSite(name)
	if site == nil || !site.isPromotable() || site.host == "" {
		return nil, fmt.Errorf("%w: %s %s is not a valid donor", errNoRecloneExitDonor, role, name)
	}
	tm.mu.RLock()
	probeFailed := site.probeFailed
	tm.mu.RUnlock()
	if probeFailed {
		return nil, fmt.Errorf("%w: %s %s failed its liveness probe this poll", errNoRecloneExitDonor, role, name)
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := site.mysql.CheckReadOnly(readCtx); err != nil {
		return nil, fmt.Errorf("%w: %s %s does not answer: %v", errNoRecloneExitDonor, role, name, err)
	}
	return site, nil
}

// recloneExitPeerDonor returns the donor of the reclone of recipient, the
// candidate of the attempt and the recorded authority at once (the
// re-assert never lifts an unresolved attempt's own candidate, so without a
// reclone the group has no writer): the other promotable site whose GTID
// set contains every other promotable site's and the recorded promotion
// watermark, read now. After the clone the candidate holds that set under a
// new server_uuid, the attempt ends as superseded, and the re-assert lifts
// the candidate, which then holds everything its peers hold. A site that
// cannot be read, or no site that holds everything the others do, leaves
// the exit without a donor: which data the group keeps is then a person's
// decision. Ties (equal sets) go to the first site in spec order.
func (tm *TopologyManager) recloneExitPeerDonor(ctx context.Context, recipient string) (*siteTracker, error) {
	type peer struct {
		site *siteTracker
		set  mysql.GTIDSet
	}
	var peers []peer
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name == recipient || !s.isPromotable() {
			continue
		}
		tm.mu.RLock()
		probeFailed := s.probeFailed
		tm.mu.RUnlock()
		if probeFailed || s.host == "" {
			return nil, fmt.Errorf("%w: the recorded authority is the candidate itself, and its peer %s cannot be compared (unreachable this poll, or no host)", errNoRecloneExitDonor, s.name)
		}
		if tm.unresolvedAttemptCandidate(s.name) {
			return nil, fmt.Errorf("%w: the recorded authority is the candidate itself, and its peer %s is the candidate of an unresolved attempt", errNoRecloneExitDonor, s.name)
		}
		raw, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (string, error) { return s.mysql.GetGtidExecuted(c) })
		if err != nil {
			return nil, fmt.Errorf("%w: the recorded authority is the candidate itself, and its peer %s does not answer: %v", errNoRecloneExitDonor, s.name, err)
		}
		set, err := mysql.ParseGTIDSet(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: the GTID set of %s does not parse: %v", errNoRecloneExitDonor, s.name, err)
		}
		peers = append(peers, peer{site: s, set: set})
	}
	tm.mu.RLock()
	watermark := tm.promotionGtidExecuted
	tm.mu.RUnlock()
	var recorded mysql.GTIDSet
	if watermark != "" {
		w, err := mysql.ParseGTIDSet(watermark)
		if err != nil {
			return nil, fmt.Errorf("%w: the recorded promotion watermark does not parse: %v", errNoRecloneExitDonor, err)
		}
		recorded = w
	}
	for _, p := range peers {
		freshest := true
		for _, o := range peers {
			if !p.set.Contains(o.set) {
				freshest = false
				break
			}
		}
		if !freshest {
			continue
		}
		if watermark != "" && !p.set.Contains(recorded) {
			return nil, fmt.Errorf("%w: the recorded authority is the candidate itself, and its freshest peer %s lacks the recorded promotion watermark", errNoRecloneExitDonor, p.site.name)
		}
		return p.site, nil
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("%w: the recorded authority is the candidate itself, and it has no promotable peer", errNoRecloneExitDonor)
	}
	return nil, fmt.Errorf("%w: the recorded authority is the candidate itself, and no peer holds every transaction the others hold", errNoRecloneExitDonor)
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

// readOnlyDonorObjection says why recipient must not be cloned from the
// read-only donor now ("" when it may): another site may be the writable
// primary, whose data the clone would leave out. That is a site seen writable
// (donor included: it answered read-only only just now), a promotable site
// whose current state is not known, as after an operator start, and the
// group's last primary while it does not answer. Any other site that has been
// unreachable for long enough to be classified so does not object: it had
// not the writes, and would block the reclone for as long as it is gone.
func (tm *TopologyManager) readOnlyDonorObjection(recipient, donor string) string {
	if writable := tm.writableElsewhere(recipient); len(writable) > 0 {
		return strings.Join(writable, ", ") + " was last seen writable"
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	for i := range tm.sites {
		s := &tm.sites[i]
		if s.name == recipient || s.name == donor || !s.isPromotable() {
			continue
		}
		switch {
		case s.state == state.StateReadOnly && !s.probeFailed:
		case s.state == state.StateUnreachable && s.name != tm.lastPrimarySite && s.name != tm.lastActiveSite:
		default:
			return s.name + " may be writable: it does not answer, or was not classified yet"
		}
	}
	return ""
}
