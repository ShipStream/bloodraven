package sidecar

import (
	"context"
	"time"

	internalmysql "github.com/shipstream/bloodraven/internal/mysql"
)

// A guarded clear of an emergency promotion is bounded by the moment the
// server evaluates it, not by the moment it installs its value: one that
// evaluated in time and stalled can make this server writable after the
// operator's deadline, after this sidecar's fence, and after the operator
// promoted another site on that fence (internal/mysql/promotion_sessions.go).
// So the monitor ends every promotion session (program_name=
// bloodraven-operator-promotion) before it fences or proves a fence that a
// failover may rest on:
//
//   - every fence write (the main loop's self-fence and the watchdog's)
//     runs after the promotion sessions were ended, and a session that
//     outlives the end's bound leaves the fence unconfirmed: the existing
//     kill path follows, and a killed mysqld ends every session;
//   - under a demotion of this site, a fenced state counts as a proof only
//     when the operation that confirmed it began after the promotion
//     sessions were ended under the same demotion (noteFenceState): a
//     proof without it is recorded read-only, which arms the watchdog,
//     whose write ends the sessions first;
//   - the report says so (SidecarReport.PromotionSessionsEnded), and the
//     operator's fence gate accepts a fence of an unresolved attempt's
//     candidate only with it;
//   - every fence episode ends them once, whether or not a fence write
//     follows (fix round 3, verify F1): a read-only server whose sidecar
//     must fence takes no write, but a clear its server evaluated can
//     still make it writable after the operator promoted another site on
//     the lease bound, which assumes only that this sidecar runs. An
//     episode starts when a fence reason appears, when a demotion of this
//     site is learned or changes, when the operator stops answering for a
//     lease timeout while a reason stands (the partition the gate's lease
//     bound covers), and, while the operator does not answer, every time a
//     read finds super_read_only OFF (a promotion's first clear installed,
//     and its second may be pending). The end runs before the flags are
//     read for the report (confirmFenceForReport) and from the watchdog
//     within its fence budget; one that fails or outlives that budget
//     kills mysqld, as the write paths do. A healthy replica (it always
//     has a reason: the operator names another site active) pays one
//     query per episode, not one per tick. An episode does not start on a
//     reachable operator's answers alone: the operator promotes a
//     replica whose sidecar still names the old primary, and ending its
//     session then would break that promotion; such a sidecar learns the
//     demotion that precedes any failover past it.

// PromotionSessionEnder is the optional part of a Fencer that ends the
// operator's promotion sessions (internalmysql.EndPromotionSessions). A
// Fencer without it (a test fake) has none to end.
type PromotionSessionEnder interface {
	EndPromotionSessions(ctx context.Context) (internalmysql.PromotionSessionsEnded, error)
}

// EndPromotionSessions ends the operator's promotion sessions on this
// server and waits until none is listed.
func (m *LiveMysql) EndPromotionSessions(ctx context.Context) (internalmysql.PromotionSessionsEnded, error) {
	return internalmysql.EndPromotionSessions(ctx, m.db)
}

// promoEndRecord is the latest completed end of the promotion sessions:
// the demotion generation and the episode current when it began, and when
// it completed. A kill of mysqld ends them too.
type promoEndRecord struct {
	ok      bool
	gen     uint64
	episode uint64
	done    time.Time
}

// promoEpisodeState tracks the fence episodes (guarded by mu): episode
// counts them, reason and lost are whether a fence reason stood and the
// operator was out of contact at the latest note.
type promoEpisodeState struct {
	episode uint64
	reason  bool
	lost    bool
}

// operatorContactLostLocked reports whether no /active-site request this
// monitor sent was answered within the lease timeout. The caller holds mu.
func (f *FencingMonitor) operatorContactLostLocked(now time.Time) bool {
	return f.topologyEnabled() && f.bloodravenAddr != "" && now.Sub(f.lastOperatorAnswer) > f.leaseTimeout
}

// notePromoEpisode records the fence reason the caller just computed: a
// reason that appears, or that stands when the operator's contact is lost,
// starts a new episode. The caller does not hold mu.
func (f *FencingMonitor) notePromoEpisode(reason string, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	has := reason != ""
	lost := f.operatorContactLostLocked(now)
	if has && (!f.promoEp.reason || (lost && !f.promoEp.lost)) {
		f.promoEp.episode++
	}
	f.promoEp.reason, f.promoEp.lost = has, lost
}

// notePromoFenceDown records a read that found super_read_only OFF on a
// server that must fence: while the operator does not answer, it starts a
// new episode (a promotion's super_read_only clear installed, and its
// read_only clear may still be pending). It reports whether it did.
func (f *FencingMonitor) notePromoFenceDown(now time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.promoEp.reason || !f.operatorContactLostLocked(now) {
		return false
	}
	f.promoEp.episode++
	return true
}

// promoEndOwedLocked reports whether a fence reason stands and no end of
// the promotion sessions covers the current episode under the current
// demotion. A Fencer that cannot end them owes none. The caller holds mu.
func (f *FencingMonitor) promoEndOwedLocked() bool {
	if _, ok := f.mysql.(PromotionSessionEnder); !ok {
		return false
	}
	e := f.promoEnd
	return f.promoEp.reason && !(e.ok && e.episode == f.promoEp.episode && e.gen == f.demoteGen)
}

// endOwedPromotionSessions ends the promotion sessions when the current
// episode owes it, under writeMu (blocking, or skipping when another write
// holds it and block is false). An end that fails kills mysqld, unless
// mysqld refuses connections (it runs no statement then). It reports
// whether the sessions are known ended for the episode: none was owed, or
// the end succeeded.
func (f *FencingMonitor) endOwedPromotionSessions(ctx context.Context, reason string, block bool) (ended, busy bool) {
	f.mu.Lock()
	owed := f.promoEndOwedLocked()
	f.mu.Unlock()
	if !owed {
		return true, false
	}
	if block {
		f.writeMu.Lock()
	} else if !f.writeMu.TryLock() {
		return false, true
	}
	defer f.writeMu.Unlock()
	f.mu.Lock()
	owed = f.promoEndOwedLocked()
	f.mu.Unlock()
	if !owed {
		return true, false
	}
	err := f.endPromotionSessions(ctx, watchdogFenceTimeout, reason)
	if err == nil {
		return true, false
	}
	if f.spareRefusedMySQLD(reason, err) {
		return false, false
	}
	f.logger.Error("SELF-FENCING: the operator's promotion sessions outlived the fence budget; killing mysqld",
		"site", f.mySite, "reason", reason, "error", err)
	f.killForPromotionSessions(reason)
	return false, false
}

// endPromotionSessions ends every promotion session of this server within
// bound, and records the end (promoEnd) when none is listed any more. An
// error means a session may still run a statement: the caller confirms no
// fence on it.
func (f *FencingMonitor) endPromotionSessions(ctx context.Context, bound time.Duration, reason string) error {
	ender, ok := f.mysql.(PromotionSessionEnder)
	if !ok {
		return nil
	}
	f.mu.Lock()
	gen, episode := f.demoteGen, f.promoEp.episode
	f.mu.Unlock()
	ectx, cancel := context.WithTimeout(ctx, bound)
	res, err := ender.EndPromotionSessions(ectx)
	cancel()
	if len(res.IDs) > 0 {
		f.logger.Warn("fencing: ended the operator's promotion sessions before the fence",
			"site", f.mySite, "reason", reason, "sessions", res.IDs, "attributesUnavailable", res.AttributesUnavailable)
	}
	if err != nil {
		f.logger.Error("fencing: the operator's promotion sessions could not be ended; the fence is not confirmed",
			"site", f.mySite, "reason", reason, "error", err)
		return err
	}
	f.mu.Lock()
	f.promoEnd = promoEndRecord{ok: true, gen: gen, episode: episode, done: f.clock.Now()}
	f.mu.Unlock()
	return nil
}

// promoEndedForLocked reports whether a proving operation stamped st began
// after the promotion sessions were ended under its demotion generation.
// A Fencer that cannot end them has none. The caller holds mu.
func (f *FencingMonitor) promoEndedForLocked(st proofStamp) bool {
	if _, ok := f.mysql.(PromotionSessionEnder); !ok {
		return true
	}
	e := f.promoEnd
	return e.ok && e.gen == st.gen && !e.done.After(st.at)
}
