package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The server settings a restore changes while it runs.
//
// restore.py enlarges the redo log for a full load, relaxes commit syncing
// for the binlog replay of a bootstrap restore, and turns local_infile on
// for every load. It puts them back itself, but a killed Job never gets
// there, and a retry would then read the changed values as the original
// ones. So the values to put back come from the site's rendered my.cnf,
// never from the server, and the operator puts them back too:
//   - initFromBackup: before the restore counts as Succeeded, and before a
//     new Job is created. Until then the group stays out of service. InnoDB's
//     redo log, which only this restore turns off, is part of it.
//   - full-instance restoreInPlace: in Resuming and before the offline_mode
//     fence is released. Only the redo log size and local_infile can be
//     left over, neither of which risks data, so a failure is reported and
//     does not keep applications out.
//   - single-schema restoreInPlace: local_infile, after a failed Job.

// restoreSettingsEnvName carries restoreSettingsDocument to restore.py.
// Without it the script tunes nothing.
const restoreSettingsEnvName = "BLOODRAVEN_RESTORE_SETTINGS"

const (
	restoreSettingsVersion = 1

	mebibyte = int64(1) << 20
	// defaultRedoLogCapacity is MySQL's compiled-in innodb_redo_log_capacity.
	defaultRedoLogCapacity = 100 * mebibyte
	// maxRestoreRedoLogCapacity bounds the redo log of a restore; the size
	// is otherwise a tenth of the site's data volume, which it shares.
	maxRestoreRedoLogCapacity = 4096 * mebibyte
	// maxRedoLogCapacity is the largest innodb_redo_log_capacity MySQL takes.
	maxRedoLogCapacity = 1 << 39

	optSyncBinlog          = "sync-binlog"
	optFlushLogAtTrxCommit = "innodb-flush-log-at-trx-commit"
	optRedoLogCapacity     = "innodb-redo-log-capacity"
	optLocalInfile         = "local-infile"

	// restoreSettingsRetry is how soon a restore that waits for its
	// settings to be put back tries again.
	restoreSettingsRetry = 15 * time.Second
	// restorePodStopRetry is how soon a restore that waits for its Job's
	// pods to stop looks again.
	restorePodStopRetry = 5 * time.Second
)

// redoLogSizingOptions are the my.cnf options, besides
// innodb-dedicated-server, that size the redo log.
var redoLogSizingOptions = []string{optRedoLogCapacity, "innodb-log-file-size", "innodb-log-files-in-group"}

// restoreSettingsDocument is the value of restoreSettingsEnvName.
type restoreSettingsDocument struct {
	Version int `json:"v"`
	// RelaxReplaySync lets the script relax commit syncing during the
	// binlog replay.
	RelaxReplaySync bool `json:"relaxReplaySync"`
	// RedoCapacityBytes is the redo log capacity to raise the server to,
	// 0 to leave it alone.
	RedoCapacityBytes int64 `json:"redoCapacityBytes"`
	// DisableRedoLog lets the script turn InnoDB's redo log off for the
	// load; see initRestoreDisablesRedoLog.
	DisableRedoLog bool `json:"disableRedoLog"`
	// Configured holds the values to put back, by variable name.
	Configured map[string]string `json:"configured"`
}

// configuredRestoreSettings are the values a site's my.cnf gives the
// settings a restore changes.
type configuredRestoreSettings struct {
	syncBinlog          *uint32
	flushLogAtTrxCommit *uint8
	localInfile         bool
	// redoLogCapacity is the configured capacity, 0 when the my.cnf sets
	// none that MySQL takes.
	redoLogCapacity uint64
	// redoLogSized reports that the my.cnf sizes the redo log one way or
	// another. A restore then leaves it alone.
	redoLogSized bool
}

// restoreSettingsForSite reads the settings from the my.cnf the operator
// renders for site. A commit-sync option with a value that could not be put
// back exactly is left nil and named in the error; the rest is still valid.
func restoreSettingsForSite(fg *v1beta1.MysqlFailoverGroup, site string) (configuredRestoreSettings, error) {
	var out configuredRestoreSettings
	spec := siteSpecNamed(fg, site)
	if spec == nil {
		return out, fmt.Errorf("site %q is not in the group's spec", site)
	}
	settings := map[string]string{}
	for _, line := range strings.Split(generateMyCnf(fg, false, *spec), "\n") {
		key, value, _ := strings.Cut(line, "=")
		settings[key] = strings.TrimSpace(value)
		if on, ok := localInfileOption(key, settings[key]); ok {
			// The lines are sorted and MySQL honours the last occurrence.
			out.localInfile = on
		}
	}

	for _, opt := range redoLogSizingOptions {
		for _, prefix := range []string{"", "loose-", "maximum-", "loose-maximum-"} {
			if _, ok := settings[prefix+opt]; ok {
				out.redoLogSized = true
			}
		}
	}
	if _, v, ok := effectiveMySQLOption(settings, "innodb-dedicated-server"); ok && mysqlOptionOn(v) {
		out.redoLogSized = true
	}
	if _, v, ok := effectiveMySQLOption(settings, optRedoLogCapacity); ok {
		if n, err := parseMySQLSize(v); err == nil && n <= maxRedoLogCapacity {
			out.redoLogCapacity = n
		}
	}

	var errs []error
	if key, v, ok := effectiveMySQLOption(settings, optSyncBinlog); ok {
		if n, err := parseMySQLSize(v); err != nil || n > 1<<32-1 {
			errs = append(errs, fmt.Errorf("spec.mysqlConf %s=%q is not a whole number from 0 to %d", key, v, uint32(1<<32-1)))
		} else {
			value := uint32(n)
			out.syncBinlog = &value
		}
	}
	if key, v, ok := effectiveMySQLOption(settings, optFlushLogAtTrxCommit); ok {
		if n, err := parseMySQLSize(v); err != nil || n > 2 {
			errs = append(errs, fmt.Errorf("spec.mysqlConf %s=%q is not 0, 1 or 2", key, v))
		} else {
			value := uint8(n)
			out.flushLogAtTrxCommit = &value
		}
	}
	return out, errors.Join(errs...)
}

func siteSpecNamed(fg *v1beta1.MysqlFailoverGroup, site string) *v1beta1.SiteSpec {
	for i := range fg.Spec.Sites {
		if fg.Spec.Sites[i].Name == site {
			return &fg.Spec.Sites[i]
		}
	}
	return nil
}

// localInfileOption reports whether a my.cnf line sets local_infile, and to
// what. skip- and disable- turn a boolean option off.
func localInfileOption(key, value string) (on, ok bool) {
	key = strings.TrimPrefix(key, "loose-")
	switch key {
	case optLocalInfile, "enable-" + optLocalInfile:
		return mysqlOptionOn(value), true
	case "skip-" + optLocalInfile, "disable-" + optLocalInfile:
		return false, true
	}
	return false, false
}

// mysqlOptionOn is how mysqld reads the value of a boolean option; an option
// named without a value is on.
func mysqlOptionOn(value string) bool {
	switch strings.ToUpper(value) {
	case "", "1", "ON", "TRUE":
		return true
	}
	return false
}

// parseMySQLSize parses a numeric my.cnf value, with the K, M, G, T, P and E
// suffixes mysqld accepts.
func parseMySQLSize(value string) (uint64, error) {
	digits, shift := value, 0
	if value != "" {
		if i := strings.IndexByte("KMGTPE", strings.ToUpper(value[len(value)-1:])[0]); i >= 0 {
			digits, shift = value[:len(value)-1], 10*(i+1)
		}
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, err
	}
	if n > (1<<64-1)>>shift {
		return 0, fmt.Errorf("%q is out of range", value)
	}
	return n << shift, nil
}

// restoreRedoCapacity is the redo log capacity a full load on site runs
// with: a tenth of the data volume, at most maxRestoreRedoLogCapacity, or 0
// when that is no gain over the server's default. The volume is the smaller
// of what the spec asks for and what the claim is observed to hold.
func restoreRedoCapacity(fg *v1beta1.MysqlFailoverGroup, site string) int64 {
	spec := siteSpecNamed(fg, site)
	if spec == nil {
		return 0
	}
	size, err := spec.Storage.Size.Quantity()
	if err != nil {
		return 0
	}
	volume := size.Value()
	if st := fg.Status.SiteStorage(site); st != nil && st.Capacity != "" {
		observed, err := v1beta1.StorageQuantity(st.Capacity).Quantity()
		if err == nil && observed.Value() > 0 {
			volume = min(volume, observed.Value())
		}
	}
	// MySQL rounds the capacity down to a whole MiB.
	capacity := min(volume/10, maxRestoreRedoLogCapacity) / mebibyte * mebibyte
	if capacity <= defaultRedoLogCapacity {
		return 0
	}
	return capacity
}

// initRestoreDisablesRedoLog reports whether the load of fg's initFromBackup
// restore into site runs without InnoDB's redo log. A mysqld that dies
// meanwhile never starts again on its data directory (MY-013598), so nothing
// the operator does by itself may stop the seed during the load.
//
// Under OrderedUpdate nothing does. Every change of an existing Deployment
// (a spec change, a rotated Secret or certificate, the keyring seal roll of
// encryption at rest, a new operator version) goes through the ordered
// update, which rolls the active site only after handing it to a replica
// that already replicates from it, and no site does before the restore has
// succeeded: nothing is cloned until then, and no other site is promoted.
// Under Recreate the same changes replace the seed's pod at once, so the
// redo log stays on.
func initRestoreDisablesRedoLog(fg *v1beta1.MysqlFailoverGroup, site string) bool {
	if fg.Spec.InitFromBackup == nil || fg.Spec.UpdateStrategy.EffectiveType() != v1beta1.UpdateStrategyOrderedUpdate {
		return false
	}
	// Without a settings document the script changes nothing.
	_, err := restoreSettingsForSite(fg, site)
	return err == nil
}

// initRestoreSettingsEnv is restoreSettingsEnv for an initFromBackup restore,
// whose target nothing else uses.
func initRestoreSettingsEnv(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) ([]corev1.EnvVar, error) {
	return restoreSettingsEnv(ctx, fg, site, fg.Spec.InitFromBackup.PointInTime != nil, initRestoreDisablesRedoLog(fg, site))
}

// restoreSettingsEnv renders the tuning a load of the whole instance on site
// runs with. replay says the Job replays binlogs on a target nothing else
// uses, disableRedoLog that the load may run without the redo log. It returns
// nothing when there is nothing to tune, and when a value could not be put
// back.
func restoreSettingsEnv(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string, replay, disableRedoLog bool) ([]corev1.EnvVar, error) {
	cfg, err := restoreSettingsForSite(fg, site)
	if err != nil {
		log.FromContext(ctx).Info("restore runs without temporary server settings: a configured value could not be put back",
			"site", site, "reason", err.Error())
		return nil, nil
	}
	doc := restoreSettingsDocument{
		Version: restoreSettingsVersion,
		// Nothing to gain where the my.cnf syncs no more than the replay would.
		RelaxReplaySync: replay && (*cfg.syncBinlog != 0 || *cfg.flushLogAtTrxCommit == 1),
		DisableRedoLog:  disableRedoLog,
		Configured: map[string]string{
			"sync_binlog":                    strconv.FormatUint(uint64(*cfg.syncBinlog), 10),
			"innodb_flush_log_at_trx_commit": strconv.FormatUint(uint64(*cfg.flushLogAtTrxCommit), 10),
			"innodb_redo_log_capacity":       "DEFAULT",
		},
	}
	if cfg.redoLogCapacity > 0 {
		doc.Configured["innodb_redo_log_capacity"] = strconv.FormatUint(cfg.redoLogCapacity, 10)
	}
	if !cfg.redoLogSized {
		doc.RedoCapacityBytes = restoreRedoCapacity(fg, site)
	}
	if !doc.RelaxReplaySync && !doc.DisableRedoLog && doc.RedoCapacityBytes == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("marshal restore settings: %w", err)
	}
	return []corev1.EnvVar{{Name: restoreSettingsEnvName, Value: string(raw)}}, nil
}

// bootstrap is what an initFromBackup restore may have changed.
func (c configuredRestoreSettings) bootstrap() mysql.RestoreSettings {
	want := c.fullLoad()
	want.SyncBinlog, want.FlushLogAtTrxCommit = c.syncBinlog, c.flushLogAtTrxCommit
	return want
}

// fullLoad is what the load of a whole instance may have changed.
func (c configuredRestoreSettings) fullLoad() mysql.RestoreSettings {
	want := c.schemaLoad()
	if !c.redoLogSized {
		want.ResetRedoLogCapacity = uint64(maxRestoreRedoLogCapacity)
	}
	return want
}

// schemaLoad is what the load of one schema may have changed.
func (c configuredRestoreSettings) schemaLoad() mysql.RestoreSettings {
	return mysql.RestoreSettings{LocalInfile: &c.localInfile}
}

// errRestoreSettingsUnsupported means the site's checker cannot put the
// restore settings back (test doubles that do not implement
// mysql.RestoreSettingsKeeper).
var errRestoreSettingsUnsupported = errors.New("the site's MySQL checker cannot put the restore settings back")

// EnsureRestoreSettings puts the settings a restore changed on site back to
// want and reads them back.
func (tm *TopologyManager) EnsureRestoreSettings(ctx context.Context, site string, want mysql.RestoreSettings) error {
	s := tm.getSite(site)
	if s == nil {
		return fmt.Errorf("unknown site %q", site)
	}
	k, ok := s.mysql.(mysql.RestoreSettingsKeeper)
	if !ok {
		return errRestoreSettingsUnsupported
	}
	var changed []string
	err := withMySQLSafetyTimeout(ctx, func(c context.Context) error {
		var e error
		changed, e = k.EnsureRestoreSettings(c, want)
		return e
	})
	if len(changed) > 0 {
		tm.logger.Warn("put server settings a restore left changed back to the configured values",
			"site", site, "changed", strings.Join(changed, ", "))
	}
	return err
}

// EnsureRestoreSettings is the TopologyManager method on the group's running
// manager.
func (r *TopologyManagerRunner) EnsureRestoreSettings(ctx context.Context, nn types.NamespacedName, site string, want mysql.RestoreSettings) error {
	tm, err := r.restoreFenceManager(nn)
	if err != nil {
		return err
	}
	return tm.EnsureRestoreSettings(ctx, site, want)
}

const (
	// redoLogEnableTimeout bounds how long the operator waits for one
	// ALTER INSTANCE ENABLE INNODB REDO_LOG. The server writes out its buffer
	// pool first and goes on when the client gives up, so this only ends the
	// wait for a server that hangs.
	redoLogEnableTimeout = 30 * time.Minute
	// redoLogEnableGrace is how long a reconcile waits for it: a server with
	// little to write is done in well under a second.
	redoLogEnableGrace = 3 * time.Second
)

// errRedoLogEnabling means the server is still turning the redo log back on,
// which is not a failure.
var errRedoLogEnabling = errors.New("InnoDB's redo log is being turned back on; the server first writes out everything the load left in memory")

// EnsureRedoLogEnabled returns nil once site's InnoDB redo log reads enabled.
// It starts turning a disabled one back on, one statement at a time, waits
// for grace at most and returns errRedoLogEnabling while the statement runs.
func (tm *TopologyManager) EnsureRedoLogEnabled(ctx context.Context, site string, grace time.Duration) error {
	s := tm.getSite(site)
	if s == nil {
		return fmt.Errorf("unknown site %q", site)
	}
	k, ok := s.mysql.(mysql.RestoreSettingsKeeper)
	if !ok {
		return errRestoreSettingsUnsupported
	}
	on, err := withMySQLSafetyTimeoutValue(ctx, k.RedoLogEnabled)
	if err != nil || on {
		return err
	}
	done, err := tm.startRedoLogEnable(k, site)
	if err != nil {
		return err
	}
	wait := time.NewTimer(grace)
	defer wait.Stop()
	select {
	case err := <-done:
		if errors.Is(err, mysql.ErrRedoLogSwitching) {
			return errRedoLogEnabling
		}
		return err
	case <-wait.C:
		return errRedoLogEnabling
	case <-ctx.Done():
		return ctx.Err()
	}
}

// startRedoLogEnable starts turning site's redo log on and returns the
// channel its outcome arrives on. While one runs it starts none and returns
// errRedoLogEnabling. The work outlives the reconcile that asked for it, so
// it is part of what joinWork waits for, and a manager that is retired or
// stopped gives up its wait (abortRedoLogEnable).
func (tm *TopologyManager) startRedoLogEnable(k mysql.RestoreSettingsKeeper, site string) (<-chan error, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.retired || tm.Stopped() {
		return nil, errors.New("the topology manager is stopping")
	}
	if tm.redoLogEnable != nil {
		return nil, errRedoLogEnabling
	}
	ctx, cancel := context.WithTimeout(context.Background(), redoLogEnableTimeout)
	tm.redoLogEnable = cancel
	done := make(chan error, 1)
	tm.detachedWork.Add(1)
	go func() {
		defer tm.detachedWork.Done()
		defer cancel()
		start := time.Now()
		err := k.EnableRedoLog(ctx)
		switch {
		case err == nil:
			tm.logger.Warn("turned InnoDB's redo log, which a restore left disabled, back on",
				"site", site, "duration", time.Since(start).String())
		case !errors.Is(err, mysql.ErrRedoLogSwitching):
			tm.logger.Error("could not turn InnoDB's redo log back on after a restore", "site", site, "error", err)
		}
		tm.mu.Lock()
		tm.redoLogEnable = nil
		tm.mu.Unlock()
		done <- err
	}()
	return done, nil
}

// abortRedoLogEnable ends the wait for a running startRedoLogEnable, on the
// client side only. Whoever asks next finds the statement on the server.
func (tm *TopologyManager) abortRedoLogEnable() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.redoLogEnable != nil {
		tm.redoLogEnable()
	}
}

// EnsureRedoLogEnabled is the TopologyManager method on the group's running
// manager.
func (r *TopologyManagerRunner) EnsureRedoLogEnabled(ctx context.Context, nn types.NamespacedName, site string, grace time.Duration) error {
	tm, err := r.restoreFenceManager(nn)
	if err != nil {
		return err
	}
	return tm.EnsureRedoLogEnabled(ctx, site, grace)
}

// ensureInitRestoreSettings puts back what an initFromBackup restore of site
// may have changed. A my.cnf value that cannot be put back is an error only
// when job was tuned: a Job built under such a value never is. The error is
// errRedoLogEnabling when that is all there is left to wait for.
func (r *MysqlFailoverGroupReconciler) ensureInitRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string, job *batchv1.Job) error {
	if r.Runner == nil {
		return nil
	}
	cfg, cfgErr := restoreSettingsForSite(fg, site)
	if cfgErr != nil && !jobTunesServer(job) {
		cfgErr = nil
	}
	nn := client.ObjectKeyFromObject(fg)
	err := errors.Join(cfgErr, r.Runner.EnsureRestoreSettings(ctx, nn, site, cfg.bootstrap()))
	redoErr := r.Runner.EnsureRedoLogEnabled(ctx, nn, site, redoLogEnableGrace)
	if err != nil && errors.Is(redoErr, errRedoLogEnabling) {
		return err
	}
	return errors.Join(err, redoErr)
}

func jobTunesServer(job *batchv1.Job) bool { return jobRestoreSettings(job) != "" }

// jobDisablesRedoLog reports whether the load of job may run without the redo
// log.
func jobDisablesRedoLog(job *batchv1.Job) bool {
	var doc restoreSettingsDocument
	return json.Unmarshal([]byte(jobRestoreSettings(job)), &doc) == nil && doc.DisableRedoLog
}

// jobRestoreSettings returns the settings document job carries, or "".
func jobRestoreSettings(job *batchv1.Job) string {
	for _, c := range job.Spec.Template.Spec.Containers {
		for _, e := range c.Env {
			if e.Name == restoreSettingsEnvName {
				return e.Value
			}
		}
	}
	return ""
}

// settleInitRestoreSettings decides whether the successful Job of an
// initFromBackup restore may be recorded as Succeeded, after which
// applications reach the server and the replicas are cloned from it. It
// returns how long to wait otherwise: for the Job's pods to stop, so nothing
// changes the settings again, and for the settings to be put back.
func (r *MysqlFailoverGroupReconciler) settleInitRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string) (time.Duration, error) {
	if r.Runner == nil {
		return 0, nil
	}
	stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
	if err != nil {
		return 0, err
	}
	if !stopped {
		r.noteInitRestoreWaiting(ctx, fg, job, site, "the restore Job succeeded; waiting for its pods to stop")
		return restorePodStopRetry, nil
	}
	err = r.ensureInitRestoreSettings(ctx, fg, site, job)
	if errors.Is(err, errRedoLogEnabling) {
		r.noteInitRestoreWaiting(ctx, fg, job, site, fmt.Sprintf("the restore Job succeeded; waiting for site %s: %v", site, err))
		return restoreSettingsRetry, nil
	}
	if err != nil {
		msg := fmt.Sprintf("the restore Job succeeded, but the MySQL settings it changed on site %s could not be put back to the configured values: %v; retrying. "+
			"The group stays out of service until they are", site, err)
		if r.noteInitRestoreWaiting(ctx, fg, job, site, msg) {
			r.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventRestoreSettingsNotRestored, msg)
		}
		return restoreSettingsRetry, nil
	}
	return 0, nil
}

// redoLogLostCode is mysqld's error when it refuses to start because it was
// killed while its redo log was off. It is final for the data directory.
const redoLogLostCode = "MY-013598"

// lostRestoreSeedWatch is how long after a failed load without the redo log
// the operator looks for a seed that does not start: the Job fails as soon as
// mysqld dies, before the next start has refused.
const lostRestoreSeedWatch = 10 * time.Minute

// lostRestoreSeed says why the seed will not come back: its mysqld was killed
// during a load without the redo log, and the log of its failed start says
// so. lost is "" without that evidence, and down then reports a mysqld that
// is not Ready. It reads through the cache and never decides an outcome.
func (r *MysqlFailoverGroupReconciler) lostRestoreSeed(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (lost string, down bool) {
	if r.Clientset == nil || fg.Spec.InitFromBackup == nil {
		return "", false
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(fg.Namespace), client.MatchingLabels{
		labelAppName: "mysql", labelInstance: fg.Name, v1beta1.SiteLabel: site,
	}); err != nil {
		log.FromContext(ctx).Error(err, "list the pods of the restore's target", "site", site)
		return "", true
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name != "mysql" || cs.Ready || pod.DeletionTimestamp != nil {
				continue
			}
			down = true
			if cs.State.Terminated == nil && cs.LastTerminationState.Terminated == nil {
				continue
			}
			// The log of the container that ended last: the previous one
			// once another runs.
			tail, err := r.Clientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
				Container: "mysql", Previous: cs.State.Running != nil, TailLines: ptr64(200), LimitBytes: ptr64(256 << 10),
			}).DoRaw(ctx)
			if err != nil {
				log.FromContext(ctx).Info("cannot read why the restore's target does not start", "site", site, "pod", pod.Name, "reason", err.Error())
				continue
			}
			if strings.Contains(string(tail), redoLogLostCode) {
				return fmt.Sprintf("mysqld on site %s was killed while the restore loaded without InnoDB's redo log, and never starts again on this data directory (%s, pod %s)",
					site, redoLogLostCode, pod.Name), true
			}
		}
	}
	return "", down
}

// noteLostSeedAfterFailure adds a lost seed to the failure recorded for job,
// and returns how soon to look again.
func (r *MysqlFailoverGroupReconciler) noteLostSeedAfterFailure(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string) time.Duration {
	rs := fg.Status.Restore
	if !jobDisablesRedoLog(job) || strings.Contains(rs.Message, redoLogLostCode) ||
		rs.CompletionTime == nil || time.Since(rs.CompletionTime.Time) > lostRestoreSeedWatch {
		return 0
	}
	lost, down := r.lostRestoreSeed(ctx, fg, site)
	if lost == "" {
		if down {
			return restoreSettingsRetry
		}
		return 0
	}
	next := rs.DeepCopy()
	next.Message += ". " + lost
	if !r.setRestoreStatus(ctx, fg, next) {
		return restoreSettingsRetry
	}
	r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreTargetLost, "%s. %s", lost, initRestoreEmptyTarget(fg))
	return 0
}

// noteInitRestoreWaiting records msg on the Running restore of job, and
// reports whether it is new.
func (r *MysqlFailoverGroupReconciler) noteInitRestoreWaiting(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site, msg string) bool {
	next := &v1beta1.RestoreStatus{StartTime: job.Status.StartTime}
	if prev := fg.Status.Restore; prev != nil && prev.JobName == job.Name {
		if prev.Phase == v1beta1.BackupPhaseRunning && prev.Message == msg {
			return false
		}
		next = prev.DeepCopy()
	}
	next.Phase, next.JobName, next.JobUID = v1beta1.BackupPhaseRunning, job.Name, string(job.UID)
	next.TargetSite, next.Message = site, msg
	if next.StartTime == nil {
		now := metav1.Now()
		next.StartTime = &now
	}
	return r.setRestoreStatus(ctx, fg, next)
}

// prepareInitRestoreSettings runs before the restore Job built is created
// against site: an earlier attempt's pod must not run beside the new one,
// and what that attempt changed is put back first. It returns how long the
// Job has to wait, 0 when it may be created now.
func (r *MysqlFailoverGroupReconciler) prepareInitRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string, built *batchv1.Job) (time.Duration, error) {
	if r.Runner == nil {
		return 0, nil
	}
	reader := r.restoreHoldReader()
	var live batchv1.Job
	if err := reader.Get(ctx, client.ObjectKeyFromObject(built), &live); err == nil && live.DeletionTimestamp.IsZero() {
		// Created by an earlier pass and not in the cache yet. The status
		// that records it stays as it is.
		return restorePodStopRetry, nil
	} else if client.IgnoreNotFound(err) != nil {
		return 0, fmt.Errorf("get restore job: %w", err)
	}
	stopped, err := restoreExecutionStopped(ctx, reader, fg.Namespace, fg.Name)
	if err != nil {
		return 0, err
	}
	if !stopped {
		r.setRestorePending(ctx, fg, site, "waiting for an earlier restore Job and its pods to stop")
		return restorePodStopRetry, nil
	}
	if err := r.ensureInitRestoreSettings(ctx, fg, site, built); err != nil {
		r.setRestorePending(ctx, fg, site, fmt.Sprintf(
			"waiting to put the MySQL settings a restore changes on site %s to the configured values: %v", site, err))
		return restoreSettingsRetry, nil
	}
	return 0, nil
}

// putBackInPlaceRestoreSettings puts back what an in-place restore of site
// may have left changed. Neither setting risks data, so a failure is
// reported with the remedy and holds nothing up.
func (r *MysqlFailoverGroupReconciler) putBackInPlaceRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string, fullInstance bool) {
	if r.Runner == nil {
		return
	}
	// The error can only be about the commit-sync settings, which an
	// in-place restore never changes, or a site that is gone.
	cfg, _ := restoreSettingsForSite(fg, site)
	want := cfg.schemaLoad()
	if fullInstance {
		want = cfg.fullLoad()
	}
	err := r.Runner.EnsureRestoreSettings(ctx, client.ObjectKeyFromObject(fg), site, want)
	if err == nil {
		return
	}
	remedy := "SET GLOBAL local_infile = "
	if cfg.localInfile {
		remedy += "ON"
	} else {
		remedy += "OFF"
	}
	if want.ResetRedoLogCapacity > 0 {
		remedy += "; SET GLOBAL innodb_redo_log_capacity = DEFAULT"
	}
	r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreSettingsNotRestored,
		"could not put the MySQL settings the in-place restore may have changed on %s back to the configured values: %v. "+
			"They last until mysqld restarts; to put them back now, run on that site: %s", site, err, remedy)
}

// inPlaceRestoreMayHaveLoaded reports whether a Job of the restore whose
// fence is being released, or of the one it repaired, may have run. A
// restore that ended before its Job existed changed nothing.
func inPlaceRestoreMayHaveLoaded(fg *v1beta1.MysqlFailoverGroup) bool {
	rip := fg.Status.RestoreInPlace
	if rip == nil || rip.JobName != "" || rip.JobCreating {
		return true
	}
	for _, c := range fg.Status.Conditions {
		if c.Type == v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced {
			return true
		}
	}
	return false
}
