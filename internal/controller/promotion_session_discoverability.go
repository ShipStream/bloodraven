package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// An emergency promotion clears the candidate's read-only flags on a
// session of its own, tagged program_name=bloodraven-operator-promotion,
// and a sidecar that must fence ends every such session before it reports
// its fence (internal/mysql/promotion_sessions.go). Between its
// statements the session is found by that tag alone, and a server that
// keeps no connection attributes for it (performance_schema off,
// performance_schema_session_connect_attrs_size 0 or too small) lists it
// untagged: a sidecar's end of the promotion sessions would miss it, and
// its next guarded clear, sent before its deadline, could install after
// the sidecar reported its fence, beside a writer the gate granted.
//
// So the operator never sends a clear on a session the candidate's
// sidecar cannot find by its tag: right after the promotion pins and
// identifies its session, before anything changes the candidate, it reads
// the session's own program_name (mysql.PromotionTagVerifier) and holds the
// promotion when the server does not list the tag
// (PromotionSessionUndiscoverableError). The poll reads the same settings
// on every primary-candidate site ahead of time
// (bloodraven_promotion_session_discoverable), so a group that could not
// emergency-promote is warned before a failover needs it. Planned
// failovers do not use the tag and are unaffected.

// PromotionSessionUndiscoverableError holds an emergency promotion whose
// pinned session the candidate's sidecar could not find by its tag. The
// candidate was not touched: nothing was sent past the session's
// identification. Reason says why (mysql.PromotionUndiscoverableReason);
// a read that failed (a broken connection) has Err set and no Reason.
type PromotionSessionUndiscoverableError struct {
	Site        string
	Reason      mysql.PromotionUndiscoverableReason
	ProgramName string
	Err         error
}

// Transient reports whether the check could not read the tag (a failed
// read), rather than reading that the server does not keep it.
func (e *PromotionSessionUndiscoverableError) Transient() bool { return e.Err != nil }

// reasonLabel is the reason logged and raised: the server's answer, or
// promotionSessionReadFailed.
func (e *PromotionSessionUndiscoverableError) reasonLabel() string {
	if e.Transient() {
		return promotionSessionReadFailed
	}
	return string(e.Reason)
}

// promotionSessionReadFailed is the logged reason of a check whose read
// failed: the hold is the same, but nothing says the server's settings are
// wrong.
const promotionSessionReadFailed = "readFailed"

func (e *PromotionSessionUndiscoverableError) Error() string {
	if e.Transient() {
		return fmt.Sprintf("emergency promotion held: could not verify that the promotion session on %q is discoverable by its program_name: %v", e.Site, e.Err)
	}
	return fmt.Sprintf("emergency promotion held: the promotion session on %q is not discoverable by its program_name (%s; the server lists %q)", e.Site, e.Reason, e.ProgramName)
}

func (e *PromotionSessionUndiscoverableError) Unwrap() error { return e.Err }

// verifyPromotionSessionDiscoverable refuses a promotion session the
// server does not list as program_name=bloodraven-operator-promotion. A
// session that cannot read its own attributes is not checked: every
// session of the production checker can (mysql.PromotionTagVerifier on
// connSession, the pool's included, whose operator tag is refused), and a
// test fake without the capability is a model that keeps the tag.
func verifyPromotionSessionDiscoverable(ctx context.Context, sess mysql.Session, site string) error {
	v, ok := sess.(mysql.PromotionTagVerifier)
	if !ok {
		return nil
	}
	d, err := withMySQLSafetyTimeoutValue(ctx, v.VerifyPromotionTag)
	if err != nil {
		return &PromotionSessionUndiscoverableError{Site: site, Err: err}
	}
	if !d.Discoverable {
		return &PromotionSessionUndiscoverableError{Site: site, Reason: d.Reason, ProgramName: d.ProgramName}
	}
	return nil
}

// refusePromotionSessionUndiscoverable signals an emergency promotion held
// because its session is not discoverable, and arms the retry for the next
// poll, like the attempt store's hold: a held promotion is retried, never
// forced. The Warning Event is rate-limited. A definite refusal (the
// server's answer, not a failed read) is remembered on the site, so the
// retry selects another candidate that holds every transaction the refused
// one holds, when there is one (fix round 6, codex F4): otherwise every
// poll would select the same candidate and be refused again, and the group
// would stay without a writer beside an equally current replica.
func (tm *TopologyManager) refusePromotionSessionUndiscoverable(run *emergencyAttemptRun, e *PromotionSessionUndiscoverableError) {
	errText := ""
	if e.Err != nil {
		errText = e.Err.Error()
	}
	tm.logger.Warn("emergency promotion held: promotion session not discoverable",
		"attempt", run.id(), "candidate", e.Site, "reason", e.reasonLabel(), "programName", e.ProgramName, "error", errText)
	now := tm.clock.Now()
	tm.mu.Lock()
	if !e.Transient() {
		// The server answered that it does not list the session by its
		// tag: that holds until mysqld restarts with other settings, so the
		// next selection passes over the site for a candidate that holds
		// every transaction it holds (pickFreshestCandidate). A failed read
		// says nothing about the server and changes no selection.
		if site := tm.getSite(e.Site); site != nil {
			site.promotionSession.refused = e.Reason
		}
	}
	emit := tm.attempt.lastUndiscoverableEvent.IsZero() || tm.clock.Since(tm.attempt.lastUndiscoverableEvent) >= attemptEventInterval
	if emit {
		tm.attempt.lastUndiscoverableEvent = now
	}
	tm.mu.Unlock()
	if emit && tm.attempt.recorder != nil && tm.attempt.object != nil {
		if e.Transient() {
			tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverPromotionSessionUndiscoverable,
				"emergency promotion of %s held: could not read whether its promotion session carries program_name=%s (%v); "+
					"the candidate was not changed and the promotion is retried every poll", e.Site, mysql.ProgramNamePromotion, e.Err)
		} else {
			tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventFailoverPromotionSessionUndiscoverable,
				"emergency promotion of %s held: the server does not list its promotion session as program_name=%s (%s), "+
					"so the site's sidecar could not end it before it reports a fence; the candidate was not changed and the promotion "+
					"is retried every poll. Remove any spec.mysqlConf override of performance_schema or performance_schema_session_connect_attrs_size",
				e.Site, mysql.ProgramNamePromotion, e.Reason)
		}
	}
	tm.armCrossSiteRetryFor(CrossSiteRetryPromotionSession)
}

// promotionSessionProbeInterval is how often the poll reads a site's
// attribute settings. performance_schema and
// performance_schema_session_connect_attrs_size change only when mysqld
// restarts, and the promotion checks its own session anyway: the probe
// is the early warning.
const promotionSessionProbeInterval = time.Minute

// promotionSessionProbeTimeout bounds one probe, as the poll's other
// per-site reads are bounded.
const promotionSessionProbeTimeout = 5 * time.Second

// promotionSessionProbe is a site's latest discoverability probe.
// Protected by TopologyManager.mu.
type promotionSessionProbe struct {
	inFlight bool
	// at is when the latest probe was issued (zero: never).
	at time.Time
	// known: a probe answered; discoverable and reason are its answer.
	known        bool
	discoverable bool
	reason       mysql.PromotionUndiscoverableReason
	// refused is the reason of the site's latest definite refusal of an
	// emergency promotion (refusePromotionSessionUndiscoverable), "" when
	// none stands: pickFreshestCandidate passes over the site for an
	// eligible candidate whose GTID set contains its own. A probe that
	// answers discoverable (mysqld restarted without the override) ends
	// it.
	refused mysql.PromotionUndiscoverableReason
}

// startPromotionSessionProbes starts, on every primary-candidate site that
// answered this poll's probe and whose checker can tell
// (mysql.PromotionDiscoverabilityProber), a read of whether an emergency
// promotion session there would be discoverable by its tag, at most every
// promotionSessionProbeInterval. The poll does not wait for it; each read
// records its own answer (recordPromotionSessionProbe) and is counted in
// detachedWork, since it may raise an Event.
func (tm *TopologyManager) startPromotionSessionProbes(ctx context.Context) {
	now := tm.clock.Now()
	tm.mu.Lock()
	defer tm.mu.Unlock()
	for i := range tm.sites {
		site := &tm.sites[i]
		prober, ok := site.mysql.(mysql.PromotionDiscoverabilityProber)
		if !ok || !site.isPromotable() || site.probeFailed || site.promotionSession.inFlight {
			continue
		}
		if !site.promotionSession.at.IsZero() && now.Sub(site.promotionSession.at) < promotionSessionProbeInterval {
			continue
		}
		site.promotionSession.inFlight = true
		site.promotionSession.at = now
		tm.detachedWork.Add(1)
		go func(i int, prober mysql.PromotionDiscoverabilityProber) {
			defer tm.detachedWork.Done()
			readCtx, cancel := context.WithTimeout(ctx, promotionSessionProbeTimeout)
			d, err := prober.ProbePromotionDiscoverability(readCtx)
			cancel()
			tm.recordPromotionSessionProbe(i, d, err)
		}(i, prober)
	}
}

// recordPromotionSessionProbe records one site's probe: the gauge, and on
// a change of the answer a log line and, when it turns undiscoverable, a
// Warning Event. A failed read changes nothing (the gauge keeps the last
// answer); a checker that cannot tell is not probed again.
func (tm *TopologyManager) recordPromotionSessionProbe(i int, d mysql.PromotionDiscoverability, err error) {
	tm.mu.Lock()
	site := &tm.sites[i]
	p := &site.promotionSession
	p.inFlight = false
	if err != nil {
		tm.mu.Unlock()
		tm.logger.Debug("promotion session probe failed", "site", site.name, "error", err)
		return
	}
	changed := !p.known || p.discoverable != d.Discoverable || p.reason != d.Reason
	wasKnown := p.known
	p.known, p.discoverable, p.reason = true, d.Discoverable, d.Reason
	if d.Discoverable {
		p.refused = ""
	}
	name := site.name
	tm.mu.Unlock()

	if !tm.siteMetricsHalted() {
		v := 0.0
		if d.Discoverable {
			v = 1
		}
		metrics.PromotionSessionDiscoverable.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, name).Set(v)
	}
	if !changed {
		return
	}
	if d.Discoverable {
		if wasKnown {
			tm.logger.Info("promotion session discoverable", "site", name)
		}
		return
	}
	tm.logger.Warn("promotion session not discoverable",
		"site", name, "reason", string(d.Reason), "programName", d.ProgramName,
		"performanceSchema", d.PerformanceSchema, "connectAttrsSize", d.ConnectAttrsSize,
		"connectAttrsNeeded", d.ConnectAttrsNeeded, "connectAttrsLost", d.ConnectAttrsLost)
	if tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventPromotionSessionUndiscoverable,
			"site %s: an emergency promotion there would be held, because the server would not list its promotion session as "+
				"program_name=%s (%s; performance_schema=%t, performance_schema_session_connect_attrs_size=%d, needed %d). "+
				"Remove any spec.mysqlConf override of performance_schema or performance_schema_session_connect_attrs_size",
			name, mysql.ProgramNamePromotion, d.Reason, d.PerformanceSchema, d.ConnectAttrsSize, d.ConnectAttrsNeeded)
	}
}
