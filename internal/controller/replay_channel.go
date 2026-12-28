package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The replication channel of a parallel binlog replay
// (mysql.ReplayChannelName).
//
// The restore Job creates it on the server it loads and removes it. A Job
// killed part-way does not, and the server goes on applying what its relay
// log holds, with the settings the Job relaxed. So the operator removes it
// too, always in this order: nothing of the restore runs any more, the
// channel is gone, the settings go back (ensureInitRestoreSettings). It does
// so before the restore counts as Succeeded, before a new Job, and after a
// failure until it is confirmed (cleanUpFailedInitRestore).

const (
	// replayChannelRemoveTimeout bounds how long the operator waits for one
	// removal. STOP REPLICA takes a minute when the relay log ends inside a
	// transaction.
	replayChannelRemoveTimeout = 10 * time.Minute
	// replayChannelRemoveGrace is how long a reconcile waits for it.
	replayChannelRemoveGrace = 3 * time.Second
)

// errReplayChannelRemoving means the channel's removal still runs, which is
// not a failure.
var errReplayChannelRemoving = errors.New("the replication channel of the binlog replay is being removed; MySQL first waits up to a minute for a transaction it received only in part")

// restoreWorkRunning reports whether err only says that the server is still
// busy with what the operator asked for.
func restoreWorkRunning(err error) bool {
	return errors.Is(err, errRedoLogEnabling) || errors.Is(err, errReplayChannelRemoving)
}

// EnsureReplayChannelRemoved returns nil once site has no replay channel. It
// starts removing one, one attempt at a time, waits for grace at most and
// returns errReplayChannelRemoving while the removal runs. serverUUID is the
// server the restore loaded, the only one a channel is removed from, "" when
// that is not recorded.
func (tm *TopologyManager) EnsureReplayChannelRemoved(ctx context.Context, site, serverUUID string, grace time.Duration) error {
	s := tm.getSite(site)
	if s == nil {
		return fmt.Errorf("unknown site %q", site)
	}
	k, ok := s.mysql.(mysql.ReplayChannelKeeper)
	if !ok {
		return errRestoreSettingsUnsupported
	}
	// A removal that runs may still send its statements, whatever the server
	// answers now.
	work := &tm.replayChannelRemoval
	if tm.restoreWorkInProgress(work) {
		return tm.restoreWorkPending(work, site, errReplayChannelRemoving)
	}
	present, err := withMySQLSafetyTimeoutValue(ctx, func(ctx context.Context) (bool, error) {
		return k.ReplayChannelPresent(ctx, serverUUID)
	})
	switch {
	case errors.Is(err, mysql.ErrReplayChannelBusy):
		return tm.restoreWorkPending(work, site, errReplayChannelRemoving)
	case errors.Is(err, mysql.ErrReplayChannelOtherServer):
		// Not clean: the recorded server was not asked. A server that was
		// replaced is found by restoreTargetReplaced.
		return err
	case err != nil:
		return fmt.Errorf("%w: %w", mysql.ErrRestoreSettingsUnread, err)
	}
	if !present {
		tm.forgetRestoreWorkFailure(work)
		return nil
	}
	done, err := tm.startRestoreWork(work, site, replayChannelRemoveTimeout, errReplayChannelRemoving, mysql.ErrReplayChannelBusy, func(ctx context.Context) error {
		start := time.Now()
		err := k.RemoveReplayChannel(ctx, serverUUID)
		switch {
		case err == nil:
			tm.logger.Warn("removed the replay channel a restore left", "site", site, "channel", mysql.ReplayChannelName, "duration", time.Since(start).String())
		case !errors.Is(err, mysql.ErrReplayChannelBusy):
			tm.logger.Error("could not remove the replay channel a restore left", "site", site, "channel", mysql.ReplayChannelName, "error", err)
		}
		return err
	})
	if err != nil {
		return err
	}
	return tm.awaitRestoreWork(ctx, work, site, done, grace, errReplayChannelRemoving, mysql.ErrReplayChannelBusy)
}

// EnsureReplayChannelRemoved is the TopologyManager method on the group's
// running manager.
func (r *TopologyManagerRunner) EnsureReplayChannelRemoved(ctx context.Context, nn types.NamespacedName, site, serverUUID string, grace time.Duration) error {
	tm, err := r.restoreFenceManager(nn)
	if err != nil {
		return err
	}
	return tm.EnsureReplayChannelRemoved(ctx, site, serverUUID, grace)
}

// restoreWork is one kind of statement the operator sends after a restore and
// does not wait out.
type restoreWork struct {
	// cancel ends the wait for the one that runs now, nil when none does.
	cancel context.CancelFunc
	// failed is why the last attempt on site failed, nil once one succeeded.
	// A failure after the grace period is known only here.
	site   string
	failed error
}

// startRestoreWork runs work on site in the background and returns the channel
// its outcome arrives on. While slot has one that runs no second one starts,
// and the error is running, or why the last attempt failed. The work outlives
// the reconcile that asked for it, so it is part of what joinWork waits for,
// and a manager that is retired or stopped gives up its wait
// (abortRestoreWork). busy is the error of work that found another session at
// it, which is no failure.
func (tm *TopologyManager) startRestoreWork(slot *restoreWork, site string, timeout time.Duration, running, busy error, work func(context.Context) error) (<-chan error, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.retired || tm.Stopped() {
		return nil, errors.New("the topology manager is stopping")
	}
	if slot.cancel != nil {
		return nil, slot.pending(site, running)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	slot.cancel = cancel
	done := make(chan error, 1)
	tm.detachedWork.Add(1)
	go func() {
		defer tm.detachedWork.Done()
		defer cancel()
		err := work(ctx)
		tm.mu.Lock()
		slot.cancel = nil
		if !errors.Is(err, busy) && !errors.Is(err, context.Canceled) {
			slot.site, slot.failed = site, err
		}
		tm.mu.Unlock()
		done <- err
	}()
	return done, nil
}

// pending is what to report while work on site has no outcome: running, or
// why the last attempt failed. A failure is so reported until one succeeds,
// and not taken back by every retry.
func (w *restoreWork) pending(site string, running error) error {
	if w.failed != nil && w.site == site {
		return fmt.Errorf("trying again; the last attempt failed: %w", w.failed)
	}
	return running
}

func (tm *TopologyManager) restoreWorkPending(slot *restoreWork, site string, running error) error {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return slot.pending(site, running)
}

// forgetRestoreWorkFailure is called once the server reads as wanted.
func (tm *TopologyManager) forgetRestoreWorkFailure(slot *restoreWork) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	slot.failed = nil
}

// awaitRestoreWork waits for grace at most, and returns restoreWorkPending
// when the work is not done by then or found another session at it (busy).
func (tm *TopologyManager) awaitRestoreWork(ctx context.Context, slot *restoreWork, site string, done <-chan error, grace time.Duration, running, busy error) error {
	wait := time.NewTimer(grace)
	defer wait.Stop()
	select {
	case err := <-done:
		if errors.Is(err, busy) {
			return tm.restoreWorkPending(slot, site, running)
		}
		return err
	case <-wait.C:
		return tm.restoreWorkPending(slot, site, running)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// restoreWorkInProgress reports whether the work of slot has no outcome yet.
func (tm *TopologyManager) restoreWorkInProgress(slot *restoreWork) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return slot.cancel != nil
}

// abortRestoreWork ends the waits for what startRestoreWork started, on the
// client side only. Whoever asks next finds the statement on the server.
func (tm *TopologyManager) abortRestoreWork() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	for _, cancel := range []context.CancelFunc{tm.redoLogEnable.cancel, tm.replayChannelRemoval.cancel} {
		if cancel != nil {
			cancel()
		}
	}
}

// initRestoreCleanup is how far cleanUpFailedInitRestore is with one Job.
type initRestoreCleanup struct {
	job    string
	done   bool
	tried  time.Time
	reason string
}

// cleanUpFailedInitRestore removes the replay channel and puts back the
// settings that the Job of a failed initFromBackup restore left on its
// target, once nothing of the restore runs any more. A killed Job leaves a
// server that goes on applying the replay, so every reconcile tries again
// until it is confirmed once for that Job, or there is nothing left to clean:
// the site runs another server, or the data directory is lost. An operator
// that restarted confirms it again.
//
// It returns when to look again and never holds the rest of the reconcile
// up. The recorded failure is final and is not touched, and nothing but the
// log tells about a retry.
func (r *MysqlFailoverGroupReconciler) cleanUpFailedInitRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) time.Duration {
	rs := fg.Status.Restore
	if r.Runner == nil || fg.Spec.InitFromBackup == nil || rs == nil || rs.Phase != v1beta1.BackupPhaseFailed || rs.JobName == "" ||
		fg.Spec.SiteByName(rs.TargetSite) == nil {
		return 0
	}
	c := r.initRestoreCleanupOf(fg)
	if c.done {
		return 0
	}
	if left := restoreSettingsRetry - time.Since(c.tried); !c.tried.IsZero() && left > 0 {
		return left
	}
	logger := log.FromContext(ctx).WithValues("site", rs.TargetSite, "job", rs.JobName)
	reason, err := r.tryCleanUpInitRestore(log.IntoContext(ctx, logger), fg)
	r.noteInitRestoreCleanup(fg, reason)
	if reason == "" {
		return 0
	}
	if reason != c.reason {
		logger.Info("the failed restore's target is not clean yet; retrying", "reason", reason, "error", fmt.Sprint(err))
	}
	return restoreSettingsRetry
}

// initRestoreCleanupOf returns how far the cleanup after fg's recorded
// failure is.
func (r *MysqlFailoverGroupReconciler) initRestoreCleanupOf(fg *v1beta1.MysqlFailoverGroup) initRestoreCleanup {
	id := fg.Status.Restore.JobName + "/" + fg.Status.Restore.JobUID
	r.initRestoreCleanupMu.Lock()
	defer r.initRestoreCleanupMu.Unlock()
	if c := r.initRestoreCleanups[client.ObjectKeyFromObject(fg)]; c.job == id {
		return c
	}
	return initRestoreCleanup{job: id}
}

// noteInitRestoreCleanup records an attempt at it.
func (r *MysqlFailoverGroupReconciler) noteInitRestoreCleanup(fg *v1beta1.MysqlFailoverGroup, reason string) {
	c := r.initRestoreCleanupOf(fg)
	c.done, c.tried, c.reason = reason == "", time.Now(), reason
	r.initRestoreCleanupMu.Lock()
	defer r.initRestoreCleanupMu.Unlock()
	if r.initRestoreCleanups == nil {
		r.initRestoreCleanups = map[types.NamespacedName]initRestoreCleanup{}
	}
	r.initRestoreCleanups[client.ObjectKeyFromObject(fg)] = c
}

// settlePreviousInitRestore cleans up after the recorded attempt whose Job is
// gone, before a retry may replace its record: only the record names the site
// and the server to clean. Nothing of the new Job is looked at before that.
// It returns how long to wait, 0 once the target is clean or there is nothing
// left to clean. A recorded failure stays, and says that the retry waits;
// an attempt without an outcome is recorded as Pending, with its identity.
func (r *MysqlFailoverGroupReconciler) settlePreviousInitRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	rs := fg.Status.Restore
	if r.Runner == nil || rs == nil || rs.JobName == "" || fg.Spec.SiteByName(rs.TargetSite) == nil {
		return 0, nil
	}
	failed := rs.Phase == v1beta1.BackupPhaseFailed
	if failed && r.initRestoreCleanupOf(fg).done {
		// The my.cnf may have changed since. prepareInitRestoreSettings sets
		// what can be put back and leaves the rest alone, so that is set here,
		// while the attempt is still recorded.
		if _, err := restoreSettingsForSite(fg, rs.TargetSite); err == nil {
			return 0, nil
		}
	}
	var live batchv1.Job
	if err := r.restoreHoldReader().Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: rs.JobName}, &live); err == nil && live.DeletionTimestamp.IsZero() {
		// Not in the cache yet.
		return restorePodStopRetry, nil
	} else if client.IgnoreNotFound(err) != nil {
		return 0, fmt.Errorf("get restore job: %w", err)
	}
	logger := log.FromContext(ctx).WithValues("site", rs.TargetSite, "job", rs.JobName)
	reason, err := r.tryCleanUpInitRestore(log.IntoContext(ctx, logger), fg)
	if failed {
		// cleanUpFailedInitRestore, later in this pass, does not repeat it.
		r.noteInitRestoreCleanup(fg, reason)
	}
	if reason == "" {
		return 0, nil
	}
	wait := restoreSettingsRetry
	if reason == reasonPodsNotStopped {
		wait, reason = restorePodStopRetry, waitingForEarlierRestorePods
	}
	next := &v1beta1.RestoreStatus{Phase: v1beta1.BackupPhasePending, JobName: rs.JobName, JobUID: rs.JobUID, TargetSite: rs.TargetSite, TargetServerUUID: rs.TargetServerUUID}
	if failed {
		next = rs.DeepCopy()
		next.Message, _, _ = strings.Cut(rs.Message, "; "+retryWaitsForSite)
		next.Message += "; "
	}
	next.Message += fmt.Sprintf("%s%s is clean after restore Job %s: %s", retryWaitsForSite, rs.TargetSite, rs.JobName, reason) + r.pinnedBackupDeletionNote(ctx, fg)
	if (rs.Phase != next.Phase || rs.Message != next.Message) && r.setRestoreStatus(ctx, fg, next) {
		logger.Info("the retry waits until the previous restore's target is clean", "reason", reason, "error", fmt.Sprint(err))
	}
	return wait, nil
}

// retryWaitsForSite begins the message of a retry that waits, after which the
// message of a recorded failure is its own again.
const retryWaitsForSite = "the retry waits until site "

// tryCleanUpInitRestore is one attempt. reason is why the target is not known
// to be clean, "" once there is nothing left to do, which it logs. The redo
// log capacity is no reason: only space on the volume depends on it.
func (r *MysqlFailoverGroupReconciler) tryCleanUpInitRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (reason string, err error) {
	rs := fg.Status.Restore
	stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
	if err != nil || !stopped {
		return reasonPodsNotStopped, err
	}
	// What the Job tuned decides what to put back. It may be deleted by now.
	job := &batchv1.Job{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: rs.JobName}, job); err != nil || !sameRestoreJob(rs, job) {
		job = nil
	}
	nothingLeft := func(why string) (string, error) {
		log.FromContext(ctx).Info("nothing to clean up after the failed restore", "reason", why)
		return "", nil
	}
	lost, err := r.restoreTargetReplaced(ctx, fg, rs.TargetServerUUID, rs.TargetSite)
	if lost != "" {
		return nothingLeft(lost)
	}
	if err == nil {
		err = r.ensureInitRestoreSettings(ctx, fg, rs.TargetSite, rs.TargetServerUUID, job)
	}
	if err == nil {
		if err := r.Runner.ResetRedoLogCapacity(ctx, client.ObjectKeyFromObject(fg), rs.TargetSite, raisedRedoLogCapacity(fg, rs.TargetSite, job)); err != nil {
			log.FromContext(ctx).Error(err, "the failed restore's target is clean, but the redo log capacity it raised is not back")
		} else {
			log.FromContext(ctx).Info("the failed restore's target is clean: no replay channel, and the MySQL settings are back")
		}
		return "", nil
	}
	if restoreWorkRunning(err) {
		return err.Error(), nil
	}
	reason = restoreSettingsReason(err)
	if nb := (*restoreSettingsNotBack)(nil); errors.As(err, &nb) {
		reason = nb.reason
	}
	if reason == reasonNoAnswer {
		if lost, _ := r.lostRestoreSeed(ctx, fg, rs.TargetSite); lost != "" {
			return nothingLeft(lost)
		}
	}
	return reason, err
}

// readReplicationChannels is ShowReplicaStatus, with whether the server has
// the replay channel. A reader that cannot tell answers false.
func readReplicationChannels(ctx context.Context, r promotionReader) (*mysql.ReplicaStatus, bool, error) {
	if c, ok := r.(mysql.ReplicationChannelsReader); ok {
		return c.ShowReplicationChannels(ctx)
	}
	rs, err := r.ShowReplicaStatus(ctx)
	return rs, false, err
}

// noteReplayChannel records whether the poll's SHOW REPLICA STATUS listed the
// replay channel on site i, and raises one Warning Event when an orphan
// appears. An unfinished initFromBackup restore owns the channel.
func (tm *TopologyManager) noteReplayChannel(i int, present bool) {
	tm.mu.Lock()
	site := &tm.sites[i]
	if tm.autoBootstrapSuppressed || site.replayChannelOrphan == present {
		tm.mu.Unlock()
		return
	}
	site.replayChannelOrphan = present
	name := site.name
	tm.mu.Unlock()
	if !present {
		tm.logger.Info("orphaned replay channel is gone", "site", name, "channel", mysql.ReplayChannelName)
		return
	}
	tm.logger.Warn("replay channel without a restore", "site", name, "channel", mysql.ReplayChannelName)
	if tm.attempt.recorder != nil && tm.attempt.object != nil {
		tm.attempt.recorder.Eventf(tm.attempt.object, corev1.EventTypeWarning, v1beta1.EventRestoreReplayChannelOrphaned,
			"site %s has the replication channel %s of a restore's binlog replay, but no initFromBackup restore is in progress. "+
				"The operator does not start replication on the site or change its source while it is there. To remove it, run on that site: %s",
			name, mysql.ReplayChannelName, mysql.RemoveReplayChannelStatements)
	}
}
