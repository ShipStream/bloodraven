package controller

import (
	"context"
	"time"

	"github.com/shipstream/bloodraven/internal/mysql"
)

// The post-fence application session drain of old-primary recovery (#392).
//
// After the defensive fence, recovery evicts the application sessions that
// were connected to the old primary when the drain began, and continues
// once they are all gone (or spec.connectionDrainTimeout runs out). It does
// not wait for sessions that connected later: clients reconnect to a fenced
// server at once, and the operator's and the sidecar's pools keep their
// own connections; none of them can write past super_read_only. The drain
// is mysql.DrainAppSessions, one pass per poll on a pinned connection;
// mysql/app_session_drain.go describes the cohort and what it leaves out.
//
// The cohort lives in tm.appDrains for the life of one drain: it is taken
// at the drain's first pass, dropped when the drain completes, and taken
// again whenever the drain restarts (pauseRecoveryDrains, a recovery
// record that was reset, or a new manager after an operator restart), so a
// drain never ends on a cohort an earlier drain took.

// appSessionDrainPass runs one drain pass on c. It pins a connection and
// runs the pass on it when the pinned session implements
// mysql.AppSessionDrainer, which the production checker's always does.
// A Checker whose pinned session does not (test doubles that model only
// the Checker) gets the pass the drain had before the cohort: one
// Checker.KillAppConnections, which kills every session and is complete
// only when it found none. Remaining is then the number it found.
func appSessionDrainPass(ctx context.Context, c mysql.Checker, cohort *mysql.DrainCohort) (mysql.DrainPass, error) {
	sess, err := c.PinSession(ctx)
	if err != nil {
		return mysql.DrainPass{}, err
	}
	d, ok := sess.(mysql.AppSessionDrainer)
	if !ok {
		_ = sess.Close()
		killed, err := c.KillAppConnections(ctx)
		if err != nil {
			return mysql.DrainPass{}, err
		}
		pass := mysql.DrainPass{Killed: killed, Remaining: killed}
		if killed == 0 {
			pass.Complete, pass.Reason = true, mysql.DrainCohortGone
		}
		return pass, nil
	}
	defer func() { _ = sess.Close() }()
	return d.DrainAppSessions(ctx, cohort)
}

// advanceSiteAppConnectionDrain performs at most one drain pass for a
// fenced site. Its state lives in siteRecovery and tm.appDrains, so the
// serialized poll loop stays free to observe failures and process failover
// thresholds between passes. It returns true once the drain is complete or
// its best-effort budget has run out.
func (tm *TopologyManager) advanceSiteAppConnectionDrain(ctx context.Context, site *siteTracker) bool {
	timeout := time.Duration(tm.cfg.ConnectionDrainTimeout)
	if timeout <= 0 {
		// Only an internally built config leaves it unset; the API path
		// (CRConfigToTopologyConfig) always supplies the bounded value.
		timeout = defaultConnectionDrainTimeout
	}

	now := tm.clock.Now()
	tm.mu.Lock()
	rec := tm.recovery[site.name]
	if rec == nil {
		rec = &siteRecovery{}
		tm.recovery[site.name] = rec
	}
	if rec.drainComplete {
		delete(tm.appDrains, site.name)
		tm.mu.Unlock()
		return true
	}
	if tm.appDrains == nil {
		tm.appDrains = make(map[string]*mysql.DrainCohort)
	}
	if rec.drainStartedAt.IsZero() {
		// A drain (re)starts: it takes its own cohort.
		rec.drainStartedAt = now
		delete(tm.appDrains, site.name)
	}
	cohort := tm.appDrains[site.name]
	if cohort == nil {
		cohort = &mysql.DrainCohort{}
		tm.appDrains[site.name] = cohort
	}
	deadline := rec.drainStartedAt.Add(timeout)
	tm.mu.Unlock()

	remaining := deadline.Sub(now)
	if remaining <= 0 {
		tm.completeSiteAppConnectionDrain(site.name)
		tm.logger.Warn("post-fence application connection drain timed out",
			"site", site.name, "timeout", timeout, "fg", tm.cfg.Name)
		return true
	}
	attemptTimeout := min(5*time.Second, remaining)
	passCtx, cancelPass := context.WithTimeout(ctx, attemptTimeout)
	pass, err := appSessionDrainPass(passCtx, site.mysql, cohort)
	cancelPass()
	if err == nil && pass.ConnectAttrsUnavailable {
		tm.logger.Debug("post-fence application connection drain: connection attributes are unreadable; the operator's and the sidecar's sessions are in the cohort",
			"site", site.name, "fg", tm.cfg.Name)
	}
	if err == nil && pass.Killed > 0 {
		tm.logger.Info("post-fence application connections evicted",
			"site", site.name, "count", pass.Killed, "remaining", pass.Remaining, "fg", tm.cfg.Name)
	}
	if err == nil && pass.Complete {
		tm.completeSiteAppConnectionDrain(site.name)
		tm.logger.Info("post-fence application connection drain complete",
			"site", site.name, "reason", pass.Reason, "fg", tm.cfg.Name)
		return true
	}
	if err != nil {
		tm.logger.Warn("post-fence application connection drain retry failed",
			"site", site.name, "error", err, "fg", tm.cfg.Name)
	}
	if !tm.clock.Now().Before(deadline) {
		tm.completeSiteAppConnectionDrain(site.name)
		tm.logger.Warn("post-fence application connection drain timed out",
			"site", site.name, "timeout", timeout, "fg", tm.cfg.Name)
		return true
	}
	return false
}

// completeSiteAppConnectionDrain marks the site's drain complete and drops
// its cohort.
func (tm *TopologyManager) completeSiteAppConnectionDrain(site string) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if rec := tm.recovery[site]; rec != nil {
		rec.drainComplete = true
	}
	delete(tm.appDrains, site)
}
