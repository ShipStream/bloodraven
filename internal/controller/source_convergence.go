package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"

	"github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/metrics/labels"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

const sourceConvergenceOperationTimeout = 20 * time.Second

func canonicalSourceHost(host string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	host = strings.TrimSuffix(host, ":3306")
	return strings.TrimSuffix(host, ".")
}

// confirmedActivePrimary returns the unique observed writable promotable site
// after directly confirming it still accepts writes.
func (tm *TopologyManager) confirmedActivePrimary(ctx context.Context) (*siteTracker, error) {
	tm.mu.RLock()
	name := tm.activeSiteLocked()
	tm.mu.RUnlock()
	if name == "" {
		return nil, fmt.Errorf("no unique writable primary-candidate")
	}
	site := tm.getSite(name)
	if site == nil || !site.isPromotable() || site.host == "" {
		return nil, fmt.Errorf("active site %q is not a valid donor", name)
	}
	tm.mu.RLock()
	probeFailed := site.probeFailed
	tm.mu.RUnlock()
	if probeFailed {
		return nil, fmt.Errorf("active site %q failed its liveness probe this poll", name)
	}
	if err := tm.confirmWritable(ctx, site); err != nil {
		return nil, err
	}
	return site, nil
}

// answeringActivePrimary is confirmedActivePrimary for the poll's optional
// steps, which skip a primary that stopped answering during the poll
// (poll_silence.go). A reclone and its detached worker use
// confirmedActivePrimary: they choose a donor and may use up a request, so
// they take a read of their own.
func (tm *TopologyManager) answeringActivePrimary(ctx context.Context) (*siteTracker, error) {
	tm.mu.RLock()
	name := tm.activeSiteLocked()
	site := tm.getSite(name)
	tm.mu.RUnlock()
	if site == nil {
		return tm.confirmedActivePrimary(ctx)
	}
	if tm.silentThisPoll(site) {
		return nil, fmt.Errorf("active site %q stopped answering during this poll", name)
	}
	start := tm.clock.Now()
	active, err := tm.confirmedActivePrimary(ctx)
	tm.notePollRead(site, start, err)
	return active, err
}

// sourceConvergenceSuppressed reports whether convergence must leave
// replication alone this poll. Beyond the shared follower-mutation gate
// it also yields to restore-driven bootstrap suppression and to the
// updater itself, which restarts replication on the sites it rolls.
func (tm *TopologyManager) sourceConvergenceSuppressed() bool {
	tm.mu.RLock()
	suppressed := tm.autoBootstrapSuppressed || tm.followerMutationSuppressedLocked()
	tm.mu.RUnlock()
	return suppressed || (tm.updater != nil && tm.updater.IsUpdating())
}

// checkSourceConvergence converges followers with existing replication
// metadata directly onto the confirmed active primary. Source-less followers
// remain the responsibility of bootstrap/old-primary recovery.
func (tm *TopologyManager) checkSourceConvergence(ctx context.Context, siteRepl []*mysql.ReplicaStatus) (map[string]struct{}, bool) {
	handled := make(map[string]struct{})
	tm.mu.Lock()
	changed := tm.clearActiveSourceConvergenceLocked()
	tm.mu.Unlock()
	active, err := tm.answeringActivePrimary(ctx)
	if err != nil {
		return handled, changed
	}
	suppressed := tm.sourceConvergenceSuppressed()

	for i := range tm.sites {
		site := &tm.sites[i]
		if site.name == active.name || site.state != state.StateReadOnly {
			continue
		}
		var repl *mysql.ReplicaStatus
		if i < len(siteRepl) {
			repl = siteRepl[i]
		}
		if repl == nil || strings.TrimSpace(repl.SourceHost) == "" {
			continue
		}
		handled[site.name] = struct{}{}
		current := canonicalSourceHost(repl.SourceHost)
		expected := canonicalSourceHost(active.host)
		if current == expected && repl.IORunning && repl.SQLRunning {
			changed = tm.setSourceConvergence(site, repl, sourceConvergenceConverged, sourceReasonDirectSource, active.host) || changed
			continue
		}

		if tm.ownLossHoleSite(site.name) {
			// It lacks transactions it issued itself that the primary
			// holds: its replication is not restarted or repointed, it is
			// recloned (own_transactions_lost.go).
			changed = tm.setSourceConvergence(site, repl, sourceConvergenceBlocked, sourceReasonOwnLoss, active.host) || changed
			continue
		}
		if tm.restorePeerHeldSite(site.name) {
			// Awaiting its post-restore reclone: its replication stays
			// stopped (restore_peer_replication.go).
			changed = tm.setSourceConvergence(site, repl, sourceConvergencePending, sourceReasonRestoreHold, active.host) || changed
			continue
		}
		if suppressed {
			changed = tm.setSourceConvergence(site, repl, sourceConvergencePending, sourceReasonSourceMismatch, active.host) || changed
			continue
		}
		if tm.silentThisPoll(active) {
			// It stopped answering while an earlier follower was converged.
			changed = tm.setSourceConvergence(site, repl, sourceConvergencePending, sourceReasonActiveProbeFailed, active.host) || changed
			continue
		}
		// The mutation runs as an admitted follower mutation, so a handoff
		// that claims the sites meanwhile waits for it to finish.
		release, admitted := tm.beginFollowerMutation()
		if !admitted {
			suppressed = true
			changed = tm.setSourceConvergence(site, repl, sourceConvergencePending, sourceReasonSourceMismatch, active.host) || changed
			continue
		}

		opCtx, cancel := context.WithTimeout(ctx, sourceConvergenceOperationTimeout)
		// The gate re-checks the hold and keeps a restore from stopping
		// this site's receiver until the operation (including its rollback
		// starts) has finished.
		err = tm.withReplicaStartGate(site.name, func() error {
			if current == expected {
				return tm.restartDirectReplica(opCtx, active, site)
			}
			return tm.repointReplica(opCtx, active, site, repl.SourceHost)
		})
		if errors.Is(err, errRestorePeerHeld) {
			release()
			cancel()
			changed = tm.setSourceConvergence(site, repl, sourceConvergencePending, sourceReasonRestoreHold, active.host) || changed
			continue
		}
		if err != nil {
			release()
			cancel()
			stateValue, reason := sourceConvergencePending, sourceReasonMutationFailed
			if strings.Contains(err.Error(), string(sourceReasonGTIDDiverged)) {
				stateValue, reason = sourceConvergenceBlocked, sourceReasonGTIDDiverged
			} else if strings.Contains(err.Error(), string(sourceReasonOwnLoss)) || errors.Is(err, errOwnTransactionsLost) {
				stateValue, reason = sourceConvergenceBlocked, sourceReasonOwnLoss
			} else if strings.Contains(err.Error(), string(sourceReasonActiveProbeFailed)) {
				reason = sourceReasonActiveProbeFailed
			} else if strings.Contains(err.Error(), string(sourceReasonProbeFailed)) {
				reason = sourceReasonProbeFailed
			}
			changed = tm.setSourceConvergence(site, repl, stateValue, reason, active.host) || changed
			continue
		}

		verified, verifyErr := tm.verifyDirectReplica(opCtx, site, active.host)
		release()
		cancel()
		if verifyErr != nil {
			tm.logSourceFailure(site, active, "verify", verifyErr)
			changed = tm.setSourceConvergence(site, repl, sourceConvergencePending, sourceReasonMutationFailed, active.host) || changed
			continue
		}
		if i < len(siteRepl) {
			siteRepl[i] = verified
		}
		tm.logger.Info("replication source convergence complete", "site", site.name, "source", active.host, "fg", tm.cfg.Name)
		changed = tm.setSourceConvergence(site, verified, sourceConvergenceConverged, sourceReasonDirectSource, active.host) || changed
	}
	return handled, changed
}

func (tm *TopologyManager) restartDirectReplica(ctx context.Context, active, follower *siteTracker) error {
	if err := tm.ensureGTIDContained(ctx, active, follower, "pre-start-gtid"); err != nil {
		return err
	}
	tm.logger.Info("replication source convergence started",
		"site", follower.name, "activeSite", active.name, "currentSource", active.host,
		"expectedSource", active.host, "fg", tm.cfg.Name)
	if err := follower.mysql.StartReplica(ctx); err != nil {
		tm.logSourceFailure(follower, active, "start", err)
		return err
	}
	return nil
}

func (tm *TopologyManager) repointReplica(ctx context.Context, active, follower *siteTracker, currentSource string) error {
	if err := tm.ensureGTIDContained(ctx, active, follower, "pre-stop-gtid"); err != nil {
		return err
	}
	tm.logger.Info("replication source convergence started",
		"site", follower.name, "activeSite", active.name, "currentSource", currentSource,
		"expectedSource", active.host, "fg", tm.cfg.Name)
	// Rollback restarts must not reuse the operation context: if the probe or
	// source change below consumed its deadline, StartReplica(ctx) would fail
	// immediately and leave the unchanged channel stopped. Derive a fresh
	// bounded rollback context before stopping replication.
	rollbackCtx, rollbackCancel := context.WithTimeout(context.WithoutCancel(ctx), sourceConvergenceOperationTimeout)
	defer rollbackCancel()
	if err := follower.mysql.StopReplica(ctx); err != nil {
		tm.logSourceFailure(follower, active, "stop", err)
		return err
	}
	if err := tm.ensureGTIDContained(ctx, active, follower, "post-stop-gtid"); err != nil {
		// The unchanged channel is safe to resume when the failure was a probe;
		// divergence deliberately remains stopped for operator review.
		if !strings.Contains(err.Error(), string(sourceReasonGTIDDiverged)) && !strings.Contains(err.Error(), string(sourceReasonOwnLoss)) {
			_ = follower.mysql.StartReplica(rollbackCtx)
		}
		return err
	}
	if err := follower.mysql.ChangeReplicationSource(ctx, mysql.ReplicationSourceOpts{
		Host: active.host, User: tm.bootstrapCfg.ReplUser, Password: tm.bootstrapCfg.ReplPassword, UseSSL: tm.bootstrapCfg.UseSSL,
	}); err != nil {
		tm.logSourceFailure(follower, active, "change-source", err)
		_ = follower.mysql.StartReplica(rollbackCtx)
		return err
	}
	if err := follower.mysql.StartReplica(ctx); err != nil {
		tm.logSourceFailure(follower, active, "start", err)
		return err
	}
	return nil
}

func (tm *TopologyManager) ensureGTIDContained(ctx context.Context, active, follower *siteTracker, stage string) error {
	start := tm.clock.Now()
	activeRaw, err := active.mysql.GetGtidExecuted(ctx)
	tm.notePollRead(active, start, err)
	if err != nil {
		tm.logSourceFailure(follower, active, stage, err)
		return fmt.Errorf("%s: %w", sourceReasonActiveProbeFailed, err)
	}
	start = tm.clock.Now()
	followerSnap, identityKnown, err := readSiteGTIDSnapshot(ctx, follower.mysql)
	tm.notePollRead(follower, start, err)
	if err != nil {
		tm.logSourceFailure(follower, active, stage, err)
		return fmt.Errorf("%s: %w", sourceReasonProbeFailed, err)
	}
	followerRaw := followerSnap.GtidExecuted
	activeGTID, activeErr := mysql.ParseGTIDSet(activeRaw)
	followerGTID, followerErr := mysql.ParseGTIDSet(followerRaw)
	if activeErr != nil {
		tm.logSourceFailure(follower, active, stage, activeErr)
		return fmt.Errorf("%s: %w", sourceReasonActiveProbeFailed, activeErr)
	}
	if followerErr != nil {
		tm.logSourceFailure(follower, active, stage, followerErr)
		return fmt.Errorf("%s: %w", sourceReasonProbeFailed, followerErr)
	}
	if !activeGTID.Contains(followerGTID) {
		tm.logger.Warn("replication source convergence blocked",
			"site", follower.name, "activeSite", active.name, "stage", stage,
			"followerGtid", followerRaw, "activeGtid", activeRaw, "fg", tm.cfg.Name)
		return fmt.Errorf("%s: active does not contain follower GTID", sourceReasonGTIDDiverged)
	}
	if identityKnown {
		// A follower whose channel is about to be started or repointed
		// and that lacks transactions it issued itself (it restarted on an
		// older volume) would drop them again: record it and leave the
		// channel alone. It is recloned.
		uuids := tm.noteSiteServerUUID(ctx, follower.name, followerSnap.ServerUUID)
		if lost := ownLostTransactions(activeGTID, followerGTID, uuids); !lost.IsEmpty() {
			tm.mu.Lock()
			_, lossLog := tm.settleOwnLossLocked(follower.name, lost, active.name, divergenceDetectedByAudit, uuids, false)
			tm.mu.Unlock()
			if lossLog != nil {
				lossLog()
			}
			return fmt.Errorf("%s: the follower lacks transactions it issued itself", sourceReasonOwnLoss)
		}
	}
	return nil
}

func (tm *TopologyManager) verifyDirectReplica(ctx context.Context, follower *siteTracker, expectedHost string) (*mysql.ReplicaStatus, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		rs, err := follower.mysql.ShowReplicaStatus(ctx)
		if err == nil && rs != nil && rs.IORunning && rs.SQLRunning && canonicalSourceHost(rs.SourceHost) == canonicalSourceHost(expectedHost) {
			return rs, nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("replica source or threads not converged")
		}
		if attempt < 2 {
			tm.sleep(100 * time.Millisecond)
		}
	}
	return nil, lastErr
}

func (tm *TopologyManager) logSourceFailure(follower, active *siteTracker, stage string, err error) {
	tm.logger.Error("replication source convergence failed",
		"site", follower.name, "activeSite", active.name, "stage", stage, "error", err, "fg", tm.cfg.Name)
}

func (tm *TopologyManager) setSourceConvergence(site *siteTracker, repl *mysql.ReplicaStatus, convergence SourceConvergenceState, reason v1beta1.SourceConvergenceReason, expectedHost string) bool {
	host := ""
	if repl != nil {
		host = repl.SourceHost
	}
	serving := site.role == state.SiteRoleReadOnly && site.state == state.StateReadOnly && site.replicating &&
		convergence == sourceConvergenceConverged && canonicalSourceHost(host) == canonicalSourceHost(expectedHost) &&
		repl != nil && repl.SecondsBehindSource != nil && *repl.SecondsBehindSource <= tm.cfg.ReadOnlyMaxLagSeconds
	tm.mu.Lock()
	defer tm.mu.Unlock()
	changed := site.sourceHost != host || site.sourceConvergenceState != convergence ||
		site.sourceConvergenceReason != reason || site.servingHealthy != serving
	site.sourceHost = host
	site.sourceConvergenceState = convergence
	site.sourceConvergenceReason = reason
	site.servingHealthy = serving
	return changed
}

// clearActiveSourceConvergenceLocked drops the source record (sourceHost,
// state, reason) of the active site, which has no source. The loop in
// checkSourceConvergence only evaluates followers, so a follower promoted
// while its last attempt was Pending or Blocked kept that state, and status
// reported it, gating every deployment lease, until the site was demoted
// again (#319). Every promotion path (emergency and planned failover,
// handoff, bootstrap, restore) and a record restored from status after an
// operator restart end with the site observed as the unique writable
// primary-candidate, so clearing here on each poll covers them all. A site
// demoted later is evaluated afresh as a follower.
//
// Status can name a promoted site as active before a poll observes it
// writable (the recorded authority, a pending promotion), so what is
// published is projected as well: see stripActiveSiteSourceStatus and
// Status.
//
// It reports whether anything changed. Must be called with tm.mu held.
func (tm *TopologyManager) clearActiveSourceConvergenceLocked() bool {
	site := tm.getSite(tm.activeSiteLocked())
	if site == nil || (site.sourceHost == "" && site.sourceConvergenceState == "" && site.sourceConvergenceReason == "") {
		return false
	}
	tm.logger.Info("source convergence cleared on the active site",
		"site", site.name, "previousState", string(site.sourceConvergenceState),
		"previousReason", string(site.sourceConvergenceReason), "previousSource", site.sourceHost, "fg", tm.cfg.Name)
	site.sourceHost = ""
	site.sourceConvergenceState = ""
	site.sourceConvergenceReason = ""
	return true
}

// stripActiveSiteSourceStatus empties sourceHost, sourceConvergenceState
// and sourceConvergenceReason on the status.sites[] entry of
// status.activeSite. Both status merges (MergeTopologySnapshotStatus and
// MergePlannedAuthority) call it once they have resolved the active site,
// because the authority they publish can name a promoted site before the
// manager has observed it writable and cleared its tracker: the first
// status write after an emergency promotion (the recorded authority), a
// replayed status retry, and a planned failover's terminal write. Only the
// published entry changes; the manager's record stays until a poll sees
// the site as the active writer, so a promotion that does not hold
// reports the site's follower state again on the next write.
func stripActiveSiteSourceStatus(st *v1beta1.MysqlFailoverGroupStatus) {
	if st.ActiveSite == "" {
		return
	}
	for i := range st.Sites {
		if st.Sites[i].Name == st.ActiveSite {
			st.Sites[i].SourceHost = ""
			st.Sites[i].SourceConvergenceState = ""
			st.Sites[i].SourceConvergenceReason = ""
		}
	}
}

func (tm *TopologyManager) markSourceProbeFailed(site *siteTracker) bool {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	changed := site.sourceConvergenceState != sourceConvergencePending ||
		site.sourceConvergenceReason != sourceReasonProbeFailed || site.servingHealthy
	site.sourceConvergenceState = sourceConvergencePending
	site.sourceConvergenceReason = sourceReasonProbeFailed
	site.servingHealthy = false
	return changed
}

func (tm *TopologyManager) emitSourceConvergenceMetrics() {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	active := tm.activeSiteLocked()
	for i := range tm.sites {
		site := &tm.sites[i]
		if site.name == active {
			for _, value := range labels.SourceStates {
				metrics.ReplicationSourceState.DeleteLabelValues(tm.cfg.Namespace, tm.cfg.Name, site.name, value)
			}
			continue
		}
		current := ""
		if site.sourceConvergenceState != "" {
			current = labels.SourceState(site.sourceConvergenceState)
		}
		for _, value := range labels.SourceStates {
			v := 0.0
			if current == value {
				v = 1
			}
			metrics.ReplicationSourceState.WithLabelValues(tm.cfg.Namespace, tm.cfg.Name, site.name, value).Set(v)
		}
	}
}
