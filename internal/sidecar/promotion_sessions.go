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
//     candidate only with it.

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
// the demotion generation current when it began, and when it completed.
type promoEndRecord struct {
	ok   bool
	gen  uint64
	done time.Time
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
	gen := f.demoteGen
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
	f.promoEnd = promoEndRecord{ok: true, gen: gen, done: f.clock.Now()}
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
