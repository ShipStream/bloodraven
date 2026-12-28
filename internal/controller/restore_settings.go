package controller

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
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
//   - full-instance restoreInPlace: before the offline_mode fence is
//     released. Only the redo log size and local_infile can be left over,
//     neither of which risks data, so a failure is reported and does not keep
//     applications out.
//   - single-schema restoreInPlace: local_infile, after a failed or lost Job.
//
// The redo log size never holds anything up.

// restoreSettingsEnvName carries restoreSettingsDocument to restore.py.
// Without it the script tunes nothing.
const restoreSettingsEnvName = "BLOODRAVEN_RESTORE_SETTINGS"

// restoreTargetServerUUIDEnvName tells restore.py which server the Job was
// created to load. It refuses another one.
const restoreTargetServerUUIDEnvName = "BLOODRAVEN_RESTORE_TARGET_SERVER_UUID"

const (
	restoreSettingsVersion = 1

	mebibyte = int64(1) << 20
	// defaultRedoLogCapacity is MySQL's compiled-in innodb_redo_log_capacity.
	defaultRedoLogCapacity = 100 * mebibyte
	// maxRestoreRedoLogCapacity bounds the redo log of a restore; the size
	// is otherwise a tenth of the site's data volume, which it shares.
	maxRestoreRedoLogCapacity = 4096 * mebibyte

	optSyncBinlog          = "sync-binlog"
	optFlushLogAtTrxCommit = "innodb-flush-log-at-trx-commit"
	optRedoLogCapacity     = "innodb-redo-log-capacity"
	optLocalInfile         = "local-infile"
	optDedicatedServer     = "innodb-dedicated-server"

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
	// redoLogSized reports that the my.cnf sizes the redo log one way or
	// another. A restore then leaves it alone.
	redoLogSized bool
}

// restoreSettingsForSite reads the settings from the my.cnf the operator
// renders for site. A commit-sync option with a value that could not be put
// back exactly is left nil and named in the error; the rest is still valid.
func restoreSettingsForSite(fg *v1beta1.MysqlFailoverGroup, site string) (configuredRestoreSettings, error) {
	var out configuredRestoreSettings
	spec := fg.Spec.SiteByName(site)
	if spec == nil {
		return out, fmt.Errorf("site %q is not in the group's spec", site)
	}
	settings := map[string]string{}
	dedicated := false
	for _, line := range strings.Split(generateMyCnf(fg, false, *spec), "\n") {
		key, value, assigned := strings.Cut(line, "=")
		value = myCnfValue(value)
		settings[key] = value
		if assigned && value == "" {
			value = "OFF" // only an option without a "=" is on
		}
		// The lines are sorted and MySQL honours the last occurrence.
		if on, ok := mysqlBoolOption(optLocalInfile, key, value); ok {
			out.localInfile = on
		}
		if on, ok := mysqlBoolOption(optDedicatedServer, key, value); ok {
			dedicated = on
		}
	}

	for _, opt := range redoLogSizingOptions {
		for _, prefix := range []string{"", "loose-", "maximum-", "loose-maximum-"} {
			if _, ok := settings[prefix+opt]; ok {
				out.redoLogSized = true
			}
		}
	}
	if dedicated {
		out.redoLogSized = true
	}

	var errs []error
	// A cap sorts after the option, so mysqld starts with the lower of the
	// two values, but SET GLOBAL does not apply it.
	capped := func(opt string) bool {
		for _, key := range []string{"maximum-" + opt, "loose-maximum-" + opt} {
			if _, ok := settings[key]; ok {
				errs = append(errs, fmt.Errorf("spec.mysqlConf %s limits the value mysqld starts with", key))
				return true
			}
		}
		return false
	}
	if key, v, ok := effectiveMySQLOption(settings, optSyncBinlog); ok && !capped(optSyncBinlog) {
		if n, err := parseMySQLSize(v); err != nil || n > 1<<32-1 {
			errs = append(errs, fmt.Errorf("spec.mysqlConf %s=%q is not a whole number from 0 to %d", key, v, uint32(1<<32-1)))
		} else {
			value := uint32(n)
			out.syncBinlog = &value
		}
	}
	if key, v, ok := effectiveMySQLOption(settings, optFlushLogAtTrxCommit); ok && !capped(optFlushLogAtTrxCommit) {
		if n, err := parseMySQLSize(v); err != nil || n > 2 {
			errs = append(errs, fmt.Errorf("spec.mysqlConf %s=%q is not 0, 1 or 2", key, v))
		} else {
			value := uint8(n)
			out.flushLogAtTrxCommit = &value
		}
	}
	return out, errors.Join(errs...)
}

// myCnfValue is what mysqld makes of the value of a my.cnf option: a comment
// ends it, unless the # is quoted, and one pair of quotes around it goes.
func myCnfValue(value string) string {
	quote, escaped := byte(0), false
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case quote == 0 && c == '#':
			value = value[:i]
		case (c == '"' || c == '\'') && !escaped && quote == 0:
			quote = c
		case c == quote && !escaped:
			quote = 0
		}
		escaped = quote != 0 && c == '\\' && !escaped
	}
	value = strings.TrimSpace(value)
	if n := len(value); n > 1 && (value[0] == '"' || value[0] == '\'') && value[n-1] == value[0] {
		value = value[1 : n-1]
	}
	return value
}

// mysqlBoolOption reports whether the my.cnf line key=value sets the boolean
// option opt, and to what. After a prefix that already says on or off, mysqld
// reads any value but 0 as agreeing with the prefix, and 0 as the opposite.
func mysqlBoolOption(opt, key, value string) (on, ok bool) {
	prefix, ok := strings.CutSuffix(strings.TrimPrefix(key, "loose-"), opt)
	if !ok {
		return false, false
	}
	switch prefix {
	case "":
		return mysqlOptionOn(value), true
	case "enable-":
		return value != "0", true
	case "skip-", "disable-":
		return value == "0", true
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
// when that is no gain over the server's default.
func restoreRedoCapacity(fg *v1beta1.MysqlFailoverGroup, site string) int64 {
	// MySQL rounds the capacity down to a whole MiB.
	capacity := min(restoreTargetVolume(fg, site)/10, maxRestoreRedoLogCapacity) / mebibyte * mebibyte
	if capacity <= defaultRedoLogCapacity {
		return 0
	}
	return capacity
}

// restoreTargetVolume is the size of site's data volume, the smaller of what
// the spec asks for and what the claim is observed to hold, 0 when unknown.
func restoreTargetVolume(fg *v1beta1.MysqlFailoverGroup, site string) int64 {
	spec := fg.Spec.SiteByName(site)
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
	return volume
}

// initRestoreDisablesRedoLog reports whether the load of fg's initFromBackup
// restore into site runs without InnoDB's redo log. A mysqld that dies
// meanwhile never starts again on its data directory (MY-013598), so nothing
// the operator does by itself may stop the seed during the load. What is left
// is a fault and what others do: a crash or an OOM kill, a lost node, a drain
// or an eviction that outlasts the pod's termination grace period, and the
// seed's own sidecar, which kills a mysqld it cannot fence while the operator
// is out of reach.
//
// Under OrderedUpdate nothing does. Every change of an existing Deployment
// (a spec change, a rotated Secret or certificate, the keyring seal roll of
// encryption at rest, a new operator version) goes through the ordered
// update, which rolls the active site only after handing it to a replica
// that already replicates from it, and no site does before the restore has
// succeeded: nothing is cloned until then, and no other site is promoted.
// Under Recreate the same changes replace the seed's pod at once, so the
// redo log stays on. A strategy that becomes Recreate during a load reaches
// the seed's Deployment only after it (redoLogOffLoadRunning).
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
			// A restore raises it only where the my.cnf does not size it.
			"innodb_redo_log_capacity": "DEFAULT",
		},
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
	want := c.inPlace()
	want.SyncBinlog, want.FlushLogAtTrxCommit = c.syncBinlog, c.flushLogAtTrxCommit
	return want
}

// inPlace is what an in-place restore may have changed.
func (c configuredRestoreSettings) inPlace() mysql.RestoreSettings {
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

// ResetRedoLogCapacity puts site's redo log capacity back to the server's
// default where it is raised, the value a restore set.
func (r *TopologyManagerRunner) ResetRedoLogCapacity(ctx context.Context, nn types.NamespacedName, site string, raised uint64) error {
	if raised == 0 {
		return nil
	}
	tm, err := r.restoreFenceManager(nn)
	if err != nil {
		return err
	}
	s := tm.getSite(site)
	if s == nil {
		return fmt.Errorf("unknown site %q", site)
	}
	k, ok := s.mysql.(mysql.RestoreSettingsKeeper)
	if !ok {
		return errRestoreSettingsUnsupported
	}
	reset, err := withMySQLSafetyTimeoutValue(ctx, func(c context.Context) (bool, error) { return k.ResetRedoLogCapacity(c, raised) })
	if reset {
		tm.logger.Warn("put the redo log capacity a restore left raised back to the server's default", "site", site, "raised", raised)
	}
	return err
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

// errRedoLogUnread means the state of the redo log could not be read.
var errRedoLogUnread = errors.New("the state of InnoDB's redo log could not be read")

// EnsureRedoLogEnabled returns nil once site's InnoDB redo log reads enabled.
// It starts turning a disabled one back on, one statement at a time, waits
// for grace at most and returns errRedoLogEnabling while the statement runs,
// or, once one has failed, that failure until another succeeds.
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
	work := &tm.redoLogEnable
	if errors.Is(err, mysql.ErrRedoLogSwitching) {
		return tm.restoreWorkPending(work, site, errRedoLogEnabling)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", errRedoLogUnread, err)
	}
	if on {
		tm.forgetRestoreWorkFailure(work)
		return nil
	}
	done, err := tm.startRestoreWork(work, site, redoLogEnableTimeout, errRedoLogEnabling, mysql.ErrRedoLogSwitching, func(ctx context.Context) error {
		start := time.Now()
		err := k.EnableRedoLog(ctx)
		switch {
		case err == nil:
			tm.logger.Warn("turned InnoDB's redo log, which a restore left disabled, back on",
				"site", site, "duration", time.Since(start).String())
		case !errors.Is(err, mysql.ErrRedoLogSwitching):
			tm.logger.Error("could not turn InnoDB's redo log back on after a restore", "site", site, "error", err)
		}
		return err
	})
	if err != nil {
		return err
	}
	return tm.awaitRestoreWork(ctx, work, site, done, grace, errRedoLogEnabling, mysql.ErrRedoLogSwitching)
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

// restoreSettingsNotBack is why the settings a restore changed are not back.
// reason is one of a few fixed texts, so a status message built from it does
// not change with every retry; err has the details, for the log.
type restoreSettingsNotBack struct {
	reason string
	err    error
}

func (e *restoreSettingsNotBack) Error() string { return e.reason + ": " + e.err.Error() }
func (e *restoreSettingsNotBack) Unwrap() error { return e.err }

const (
	reasonNoManager     = "the operator does not manage the group's MySQL servers yet"
	reasonNoAnswer      = "the MySQL server did not answer"
	reasonNotTaken      = "the server did not take a setting"
	reasonReplayChannel = "the replication channel of the binlog replay could not be removed"
	// reasonNoReplicationClient names the privilege, which the server's
	// refusal of SHOW REPLICA STATUS is about.
	reasonNoReplicationClient = "the operator's MySQL account lacks the REPLICATION CLIENT privilege, which a restore with pointInTime needs to see its replication channel"
	reasonRedoLogNotOn        = "InnoDB's redo log is not confirmed to be back on"
	seeOperatorLogError       = "the operator log has the error"
	// reasonPodsNotStopped qualifies a put-back that may not last.
	reasonPodsNotStopped         = "the restore's pods are not confirmed to have stopped, so one may still change them"
	waitingForEarlierRestorePods = "waiting for an earlier restore Job and its pods to stop"
)

// restoreSettingsReason is the fixed text for an EnsureRestoreSettings error.
func restoreSettingsReason(err error) string {
	switch {
	case errors.Is(err, errNoTopologyManager):
		return reasonNoManager
	case errors.Is(err, mysql.ErrRestoreSettingsUnread):
		return reasonNoAnswer
	}
	return reasonNotTaken
}

// initRestoreSettingsAfter is what to put back on site after job, the Job of
// an initFromBackup restore. A my.cnf value that cannot be put back is an
// error only after a tuned Job: a Job built under such a value never is, and
// left the setting alone.
//
// job is nil when the one that ran is gone. It may have been tuned, and the
// value may have come after it. Nothing restarts the seed before applications
// reach it, so such a setting gets its durable value, which is right either
// way: at worst mysqld syncs more than configured until it restarts.
func initRestoreSettingsAfter(fg *v1beta1.MysqlFailoverGroup, site string, job *batchv1.Job) (mysql.RestoreSettings, error) {
	cfg, err := restoreSettingsForSite(fg, site)
	want := cfg.bootstrap()
	if job == nil {
		if want.SyncBinlog == nil {
			want.SyncBinlog = new(uint32(1))
		}
		if want.FlushLogAtTrxCommit == nil {
			want.FlushLogAtTrxCommit = new(uint8(1))
		}
	}
	if job == nil || !jobTunesServer(job) {
		err = nil
	}
	return want, err
}

// ensureInitRestoreSettings puts back what job, an initFromBackup restore of
// site that nothing runs of any more, may have changed there; nil when that
// Job is gone (initRestoreSettingsAfter). See putBackInitRestoreSettings.
func (r *MysqlFailoverGroupReconciler) ensureInitRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site, serverUUID string, job *batchv1.Job) error {
	want, cfgErr := initRestoreSettingsAfter(fg, site, job)
	return r.putBackInitRestoreSettings(ctx, fg, site, serverUUID, want, cfgErr)
}

// putBackInitRestoreSettings sets want on site once the replay channel is
// gone: a replay that still applies runs under the changed settings.
// serverUUID is the server the restore was created to load, "" when that is
// not recorded, and cfgErr says which setting want cannot name. The error
// satisfies restoreWorkRunning when the server is only busy with it, and is a
// *restoreSettingsNotBack otherwise.
//
// The redo log has to read ON whatever ran: an earlier Job the operator no
// longer knows may have turned it off.
func (r *MysqlFailoverGroupReconciler) putBackInitRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site, serverUUID string, want mysql.RestoreSettings, cfgErr error) error {
	if r.Runner == nil {
		return nil
	}
	nn := client.ObjectKeyFromObject(fg)
	// Only a replay to a point in time ever makes the channel.
	if fg.Spec.InitFromBackup != nil && fg.Spec.InitFromBackup.PointInTime != nil {
		if err := r.Runner.EnsureReplayChannelRemoved(ctx, nn, site, serverUUID, replayChannelRemoveGrace); restoreWorkRunning(err) {
			return err
		} else if err != nil {
			return &restoreSettingsNotBack{replayChannelReason(err), err}
		}
	}
	err := r.Runner.EnsureRestoreSettings(ctx, nn, site, want)
	if errors.Is(err, errNoTopologyManager) || errors.Is(err, mysql.ErrRestoreSettingsUnread) {
		return &restoreSettingsNotBack{restoreSettingsReason(err), err}
	}
	redoErr := r.Runner.EnsureRedoLogEnabled(ctx, nn, site, redoLogEnableGrace)
	if errors.Is(redoErr, errRedoLogEnabling) {
		if cfgErr == nil && err == nil {
			return errRedoLogEnabling
		}
		redoErr = nil // reported once the rest is back
	}
	switch {
	case cfgErr != nil:
		return &restoreSettingsNotBack{cfgErr.Error(), errors.Join(err, redoErr, cfgErr)}
	case err != nil:
		return &restoreSettingsNotBack{restoreSettingsReason(err), errors.Join(err, redoErr)}
	case redoErr != nil:
		return &restoreSettingsNotBack{reasonRedoLogNotOn, redoErr}
	}
	return nil
}

// replayChannelReason is the fixed text for an EnsureReplayChannelRemoved
// error.
func replayChannelReason(err error) string {
	var refused *mysqldriver.MySQLError
	switch {
	case errors.Is(err, mysql.ErrRestoreSettingsUnread) && errors.As(err, &refused) &&
		(refused.Number == specificAccessDeniedCode || refused.Number == tableAccessDeniedCode):
		return reasonNoReplicationClient
	case errors.Is(err, errNoTopologyManager), errors.Is(err, mysql.ErrRestoreSettingsUnread):
		return restoreSettingsReason(err)
	}
	return reasonReplayChannel
}

// MySQL's answers to a statement the account has no privilege for.
const (
	specificAccessDeniedCode = 1227
	tableAccessDeniedCode    = 1142
)

// raisedRedoLogCapacity is the redo log capacity the full load of job set on
// site, or, when job is gone (nil), the one it would set now. 0 is none.
func raisedRedoLogCapacity(fg *v1beta1.MysqlFailoverGroup, site string, job *batchv1.Job) uint64 {
	if cfg, _ := restoreSettingsForSite(fg, site); cfg.redoLogSized {
		return 0
	}
	if job == nil {
		return uint64(restoreRedoCapacity(fg, site))
	}
	var doc restoreSettingsDocument
	if json.Unmarshal([]byte(jobRestoreSettings(job)), &doc) != nil || doc.RedoCapacityBytes < 0 {
		return 0
	}
	return uint64(doc.RedoCapacityBytes)
}

func jobTunesServer(job *batchv1.Job) bool { return jobRestoreSettings(job) != "" }

// jobDisablesRedoLog reports whether the load of job may run without the redo
// log.
func jobDisablesRedoLog(job *batchv1.Job) bool {
	return podDisablesRedoLog(job.Spec.Template.Spec)
}

func podDisablesRedoLog(pod corev1.PodSpec) bool {
	var doc restoreSettingsDocument
	return json.Unmarshal([]byte(podRestoreSettings(pod)), &doc) == nil && doc.DisableRedoLog
}

// redoLogOffLoadRunning reports whether an initFromBackup restore may be
// loading into site without InnoDB's redo log: a Job that turns it off has
// not finished, or a pod of one still runs. Replacing the mysqld now can cost
// the data directory. A Job is only created so under OrderedUpdate, which
// leaves the seed alone by itself, but the strategy can change during the
// load.
func (r *MysqlFailoverGroupReconciler) redoLogOffLoadRunning(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (bool, error) {
	if !restoreInFlight(fg) {
		return false, nil
	}
	reader := r.restoreHoldReader()
	selector := client.MatchingLabels{labelAppName: restoreJobAppName, v1beta1.FailoverGroupLabel: fg.Name, v1beta1.SiteLabel: site}
	var jobs batchv1.JobList
	if err := reader.List(ctx, &jobs, client.InNamespace(fg.Namespace), selector); err != nil {
		return false, fmt.Errorf("list the restore jobs of site %s: %w", site, err)
	}
	for i := range jobs.Items {
		if !jobFinished(&jobs.Items[i]) && jobDisablesRedoLog(&jobs.Items[i]) {
			return true, nil
		}
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(fg.Namespace), selector); err != nil {
		return false, fmt.Errorf("list the restore pods of site %s: %w", site, err)
	}
	for i := range pods.Items {
		if phase := pods.Items[i].Status.Phase; phase != corev1.PodSucceeded && phase != corev1.PodFailed && podDisablesRedoLog(pods.Items[i].Spec) {
			return true, nil
		}
	}
	return false, nil
}

// redoLogHoldsSeed says why the mysqld on site must not be replaced now, ""
// when it may be: site is the target of an initFromBackup restore that has
// not succeeded, and its redo log, which an interrupted load leaves off, is
// not back on. A mysqld that does not stop in time then loses the data
// directory. It turns the log back on; the caller has established that no
// load runs. A server that does not answer is held only while its container is
// Ready, as its mysqld then runs and the read just timed out; otherwise
// replacing its pod may be the repair, as it is where no connection can be
// made (needsNewPod). Nor is one held that the restore did not load, which is
// not the operator's to change here.
//
// Only a restore Job turns the log off, and the record names it from before
// it is created until the log reads ON again. Without that name a log that
// cannot be read holds nothing: the new pod may be what lets the operator in.
func (r *MysqlFailoverGroupReconciler) redoLogHoldsSeed(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) string {
	if r.Runner == nil || !restoreInFlight(fg) || fg.Status.Restore == nil || fg.Status.Restore.TargetSite != site {
		return ""
	}
	tm, err := r.Runner.restoreFenceManager(client.ObjectKeyFromObject(fg))
	if err == nil {
		other, uuidErr := r.restoreTargetReplaced(ctx, fg, fg.Status.Restore.TargetServerUUID, site)
		if other != "" {
			return ""
		}
		if uuidErr != nil {
			err = fmt.Errorf("%w: %w", errRedoLogUnread, uuidErr)
		} else {
			err = tm.EnsureRedoLogEnabled(ctx, site, redoLogEnableGrace)
		}
	}
	if err == nil {
		return ""
	}
	if errors.Is(err, errRedoLogUnread) && !tm.restoreWorkInProgress(&tm.redoLogEnable) {
		if fg.Status.Restore.JobName == "" || needsNewPod(err) {
			return ""
		}
		if !mysqlAnswered(err) {
			ready, podErr := r.seedMySQLReady(ctx, fg, site)
			if podErr != nil {
				err = errors.Join(err, podErr)
			} else if !ready {
				return ""
			}
		}
	}
	return err.Error()
}

// seedMySQLReady reports whether a mysql container on site is Ready. The cache
// may be behind, and the caller acts on a false: it asks the API server.
func (r *MysqlFailoverGroupReconciler) seedMySQLReady(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (bool, error) {
	var pods corev1.PodList
	if err := r.restoreHoldReader().List(ctx, &pods, client.InNamespace(fg.Namespace), client.MatchingLabels{
		labelAppName: "mysql", labelInstance: fg.Name, v1beta1.SiteLabel: site,
	}); err != nil {
		return false, fmt.Errorf("list the pods of site %s: %w", site, err)
	}
	for i := range pods.Items {
		// The status of a pod on a lost node stays as it was; such a pod is
		// being deleted before long.
		if pods.Items[i].DeletionTimestamp != nil {
			continue
		}
		for _, cs := range pods.Items[i].Status.ContainerStatuses {
			if cs.Name == "mysql" && cs.Ready {
				return true, nil
			}
		}
	}
	return false, nil
}

// needsNewPod reports whether err says that the operator and a server that
// runs agree on no connection: a certificate that is not valid, or TLS that
// only one side wants. Waiting does not change that, and a new pod may. It
// misses a server that refuses the operator's client certificate under TLS
// 1.3: that comes after the handshake, and the driver reports it like any
// connection that was closed (ErrInvalidConn).
func needsNewPod(err error) bool {
	var refused *mysqldriver.MySQLError
	var cert *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	var alert *net.OpError
	return errors.As(err, &refused) && refused.Number == secureTransportRequiredCode ||
		errors.Is(err, mysqldriver.ErrNoTLS) || errors.As(err, &cert) || errors.As(err, &record) ||
		errors.As(err, &alert) && (alert.Op == "remote error" || alert.Op == "local error")
}

// secureTransportRequiredCode is MySQL's answer to a login without TLS under
// require_secure_transport.
const secureTransportRequiredCode = 3159

// mysqlAnswered reports whether err came from a server.
func mysqlAnswered(err error) bool {
	var refused *mysqldriver.MySQLError
	return errors.As(err, &refused)
}

// jobRestoreSettings returns the settings document job carries, or "".
func jobRestoreSettings(job *batchv1.Job) string {
	return podRestoreSettings(job.Spec.Template.Spec)
}

func podRestoreSettings(pod corev1.PodSpec) string {
	for _, c := range pod.Containers {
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
// changes the settings again, and for the settings to be put back. lost says
// that the server on site is not the one the Job loaded. deleted says that job
// only stands in for the one that ran (loadedInitRestoreJob).
func (r *MysqlFailoverGroupReconciler) settleInitRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string, deleted bool) (wait time.Duration, lost string, err error) {
	if r.Runner == nil {
		return 0, "", nil
	}
	stopped, err := restoreExecutionStopped(ctx, r.restoreHoldReader(), fg.Namespace, fg.Name)
	if err != nil {
		return 0, "", err
	}
	if !stopped {
		r.noteInitRestoreWaiting(ctx, fg, job, site, "the restore Job succeeded; waiting for its pods to stop")
		return restorePodStopRetry, "", nil
	}
	// Another server is not changed. The check after the settings read back
	// covers one that replaced the target meanwhile.
	loaded, ran := restoreJobServerUUID(fg.Status.Restore, job), job
	if deleted {
		ran = nil
	}
	lost, err = r.restoreTargetReplaced(ctx, fg, loaded, site)
	if err == nil && lost == "" {
		err = r.ensureInitRestoreSettings(ctx, fg, site, loaded, ran)
	}
	if err == nil && lost == "" {
		lost, err = r.restoreTargetReplaced(ctx, fg, loaded, site)
	}
	if lost != "" {
		return 0, lost, nil
	}
	if restoreWorkRunning(err) {
		r.noteInitRestoreWaiting(ctx, fg, job, site, fmt.Sprintf("the restore Job succeeded; waiting for site %s: %v", site, err))
		return restoreSettingsRetry, "", nil
	}
	if err != nil {
		reason := restoreSettingsReason(err)
		if nb := (*restoreSettingsNotBack)(nil); errors.As(err, &nb) {
			reason = nb.reason
		}
		log.FromContext(ctx).Error(err, "the MySQL settings a restore changed are not back; retrying", "site", site)
		msg := fmt.Sprintf("the restore Job succeeded, but the MySQL settings it changed on site %s are not confirmed to be back at the configured values: %s; retrying. "+
			"The group stays out of service until they are (%s)", site, reason, seeOperatorLogError)
		if r.noteInitRestoreWaiting(ctx, fg, job, site, msg) && !errors.Is(err, errNoTopologyManager) {
			r.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventRestoreSettingsNotRestored, msg)
		}
		return restoreSettingsRetry, "", nil
	}
	if err := r.Runner.ResetRedoLogCapacity(ctx, client.ObjectKeyFromObject(fg), site, raisedRedoLogCapacity(fg, site, ran)); err != nil {
		log.FromContext(ctx).Error(err, "the redo log capacity a restore raised is not back", "site", site)
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreSettingsNotRestored,
			"the restore raised innodb_redo_log_capacity on %s and it could not be put back (%s). "+
				"It lasts until mysqld restarts; to put it back now, run on that site: SET GLOBAL innodb_redo_log_capacity = DEFAULT", site, seeOperatorLogError)
	}
	return 0, "", nil
}

// restoreTargetServerUUID reads @@server_uuid of a restore's target. It is ""
// for a checker that cannot read it (test doubles).
func (r *TopologyManagerRunner) restoreTargetServerUUID(ctx context.Context, nn types.NamespacedName, site string) (string, error) {
	tm, err := r.restoreFenceManager(nn)
	if err != nil {
		return "", err
	}
	s := tm.getSite(site)
	if s == nil {
		return "", fmt.Errorf("unknown site %q", site)
	}
	if _, ok := s.mysql.(gtidSnapshotReader); !ok {
		return "", nil
	}
	uuid, err := readServerUUID(ctx, s.mysql)
	if err != nil {
		return "", &restoreSettingsNotBack{reasonNoAnswer, fmt.Errorf("read the server_uuid: %w", err)}
	}
	return uuid, nil
}

// restoreTargetReplaced says that site now runs another server than the one
// with server_uuid loaded, which a restore Job was created to load, "" when
// it is the same one. A new data directory comes with a new server_uuid, so
// the certified load is not in it. An unrecorded one ("") is not checked.
func (r *MysqlFailoverGroupReconciler) restoreTargetReplaced(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, loaded, site string) (string, error) {
	if loaded == "" {
		return "", nil
	}
	live, err := r.Runner.restoreTargetServerUUID(ctx, client.ObjectKeyFromObject(fg), site)
	if err != nil || live == "" || live == loaded {
		return "", err
	}
	return fmt.Sprintf("the restore Job loaded the MySQL server with server_uuid %s, but site %s now runs another one (server_uuid %s): its data directory was replaced, and what was restored is not in it", loaded, site, live), nil
}

// redoLogLostCode is mysqld's error when it refuses to start because it was
// killed while its redo log was off. It is final for the data directory.
const redoLogLostCode = "MY-013598"

// lostRestoreSeedWatch is how long after a failed load without the redo log
// the operator looks for a seed that does not start: the Job fails as soon as
// mysqld dies, before the next start has refused.
const lostRestoreSeedWatch = 10 * time.Minute

// lostRestoreSeedLogTimeout bounds one read of a log: the kubelet of a node
// that is gone never answers, and a reconcile waits for it.
const lostRestoreSeedLogTimeout = 5 * time.Second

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
			logCtx, cancel := context.WithTimeout(ctx, lostRestoreSeedLogTimeout)
			tail, err := r.Clientset.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
				Container: "mysql", Previous: cs.State.Running != nil, TailLines: ptr64(200), LimitBytes: ptr64(256 << 10),
			}).DoRaw(logCtx)
			cancel()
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
// reports whether it is new. A Job whose success is already recorded
// (initRestoreLoaded) keeps that record.
func (r *MysqlFailoverGroupReconciler) noteInitRestoreWaiting(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site, msg string) bool {
	next := &v1beta1.RestoreStatus{StartTime: job.Status.StartTime}
	if prev := fg.Status.Restore; sameRestoreJob(prev, job) {
		if prev.Phase == v1beta1.BackupPhaseRunning && prev.Message == msg {
			return false
		}
		next = prev.DeepCopy()
	}
	next.Phase, next.JobName, next.JobUID = v1beta1.BackupPhaseRunning, job.Name, string(job.UID)
	next.TargetSite, next.Message = site, msg
	next.TargetServerUUID = restoreJobServerUUID(fg.Status.Restore, job)
	if next.StartTime == nil {
		now := metav1.Now()
		next.StartTime = &now
	}
	return r.setRestoreStatus(ctx, fg, next)
}

// prepareInitRestoreSettings runs before the restore Job built is created
// against site: an earlier attempt's pod must not run beside the new one,
// and what that attempt changed is put back first. It records on built which
// server it is about to load, for its own check too. It returns how long the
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
		r.setRestorePending(ctx, fg, site, waitingForEarlierRestorePods)
		return restorePodStopRetry, nil
	}
	nn := client.ObjectKeyFromObject(fg)
	// What an earlier attempt changed is back by now
	// (settlePreviousInitRestore), so a value that cannot be put back is left
	// alone.
	cfg, _ := restoreSettingsForSite(fg, site)
	err = r.putBackInitRestoreSettings(ctx, fg, site, "", cfg.bootstrap(), nil)
	if err == nil {
		if err := r.Runner.ResetRedoLogCapacity(ctx, nn, site, raisedRedoLogCapacity(fg, site, nil)); err != nil {
			log.FromContext(ctx).Error(err, "the redo log capacity an earlier restore raised is not back; the restore goes on", "site", site)
		}
		var uuid string
		if uuid, err = r.Runner.restoreTargetServerUUID(ctx, nn, site); uuid != "" {
			metav1.SetMetaDataAnnotation(&built.ObjectMeta, v1beta1.RestoreTargetServerUUIDAnnotation, uuid)
			c := &built.Spec.Template.Spec.Containers[0]
			c.Env = append(c.Env, corev1.EnvVar{Name: restoreTargetServerUUIDEnvName, Value: uuid})
		}
	}
	if err != nil {
		reason := err.Error()
		if nb := (*restoreSettingsNotBack)(nil); errors.As(err, &nb) {
			log.FromContext(ctx).Error(err, "the restore Job waits for the target's MySQL settings", "site", site)
			reason = nb.reason + " (" + seeOperatorLogError + ")"
		}
		r.setRestorePending(ctx, fg, site, fmt.Sprintf(
			"waiting to put the MySQL settings a restore changes on site %s to the configured values: %s", site, reason))
		return restoreSettingsRetry, nil
	}
	return 0, nil
}

// putBackInPlaceRestoreSettings puts back what an in-place restore of site
// may have left changed. Neither setting risks data, so a failure holds
// nothing up: warning is what to tell the administrator once the caller's
// outcome is stored, "" for nothing. The one error is errNoTopologyManager,
// for which the caller waits.
func (r *MysqlFailoverGroupReconciler) putBackInPlaceRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string, fullInstance bool) (warning string, err error) {
	if r.Runner == nil {
		return "", nil
	}
	// The error can only be about the commit-sync settings, which an
	// in-place restore never changes, or a site that is gone.
	cfg, _ := restoreSettingsForSite(fg, site)
	nn := client.ObjectKeyFromObject(fg)
	var reason string
	var remedy []string
	if err := r.Runner.EnsureRestoreSettings(ctx, nn, site, cfg.inPlace()); errors.Is(err, errNoTopologyManager) {
		return "", err
	} else if err != nil {
		log.FromContext(ctx).Error(err, "local_infile, which the in-place restore may have changed, is not back", "site", site)
		reason = restoreSettingsReason(err)
		remedy = append(remedy, localInfileRemedy(fg, site))
	}
	if fullInstance {
		raised := raisedRedoLogCapacity(fg, site, r.inPlaceRestoreJob(ctx, fg, site))
		switch {
		case raised == 0:
		case reason == reasonNoAnswer:
			remedy = append(remedy, resetRedoLogCapacityRemedy)
		default:
			if err := r.Runner.ResetRedoLogCapacity(ctx, nn, site, raised); err != nil {
				log.FromContext(ctx).Error(err, "the redo log capacity the in-place restore raised is not back", "site", site)
				reason = reasonNotTaken
				remedy = append(remedy, resetRedoLogCapacityRemedy)
			}
		}
	}
	if len(remedy) == 0 {
		return "", nil
	}
	return restoreSettingsWarning(site, reason+" ("+seeOperatorLogError+")", remedy...), nil
}

func restoreSettingsWarning(site, reason string, remedy ...string) string {
	return fmt.Sprintf("could not put the MySQL settings the in-place restore may have changed on %s back to the configured values: %s. "+
		"They last until mysqld restarts; to put them back now, run on that site: %s", site, reason, strings.Join(remedy, "; "))
}

func localInfileRemedy(fg *v1beta1.MysqlFailoverGroup, site string) string {
	if cfg, _ := restoreSettingsForSite(fg, site); cfg.localInfile {
		return "SET GLOBAL local_infile = ON"
	}
	return "SET GLOBAL local_infile = OFF"
}

const resetRedoLogCapacityRemedy = "SET GLOBAL innodb_redo_log_capacity = DEFAULT"

// inPlaceRestoreJob returns the group's in-place restore Job on site, or nil.
func (r *MysqlFailoverGroupReconciler) inPlaceRestoreJob(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) *batchv1.Job {
	var job batchv1.Job
	if err := r.inPlaceJobReader().Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: inPlaceRestoreJobName(fg.Name, site)}, &job); err != nil {
		return nil
	}
	return &job
}

// schemaSettleLimit bounds how long the end of a failed single-schema
// restore waits for its settings: the run holds off failover until then.
const schemaSettleLimit = time.Minute

// restoreSettleWait is when this process first found a single-schema restore
// run over.
type restoreSettleWait struct {
	run   string
	since time.Time
}

// schemaSettleOverdue reports whether fg's run was found over at least
// schemaSettleLimit ago. An operator that restarted counts again.
func (r *MysqlFailoverGroupReconciler) schemaSettleOverdue(fg *v1beta1.MysqlFailoverGroup) bool {
	nn, run := client.ObjectKeyFromObject(fg), restoreRunOwner(fg)
	r.restorePeerStopMu.Lock()
	defer r.restorePeerStopMu.Unlock()
	w, ok := r.restoreSettleStart[nn]
	if !ok || w.run != run {
		w = restoreSettleWait{run: run, since: time.Now()}
		if r.restoreSettleStart == nil {
			r.restoreSettleStart = map[types.NamespacedName]restoreSettleWait{}
		}
		r.restoreSettleStart[nn] = w
	}
	return time.Since(w.since) >= schemaSettleLimit
}

// settleSchemaRestoreSettings puts back what a single-schema restore of site
// that did not succeed left changed. Applications use this server throughout
// and no fence release follows, so this is the one attempt, and it waits
// until nothing should change the settings again. wait is at most
// schemaSettleLimit in total: only local_infile is at stake, which risks no
// data, and the run holds off failover until it ends. warning is as in
// putBackInPlaceRestoreSettings.
func (r *MysqlFailoverGroupReconciler) settleSchemaRestoreSettings(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, site string) (warning string, wait time.Duration) {
	if r.Runner == nil {
		return "", 0
	}
	overdue := r.schemaSettleOverdue(fg)
	stopped, confirmed, err := schemaRestorePodsStopped(ctx, r.restoreHoldReader(), fg, site)
	if err != nil {
		log.FromContext(ctx).Error(err, "cannot tell whether the pods of the in-place restore stopped", "site", site)
	}
	if !stopped && !overdue {
		return "", restorePodStopRetry
	}
	warning, err = r.putBackInPlaceRestoreSettings(ctx, fg, site, false)
	switch {
	case err != nil && !overdue:
		return "", restorePodStopRetry
	case err != nil:
		warning = restoreSettingsWarning(site, reasonNoManager, localInfileRemedy(fg, site))
	case warning == "" && !confirmed:
		warning = restoreSettingsWarning(site, reasonPodsNotStopped, localInfileRemedy(fg, site))
	}
	return warning, 0
}

// schemaRestorePodsStopped reports whether no restore of fg can change site's
// settings any more. Unlike restoreExecutionStopped it takes the run's own Job
// as over, which the caller has established, and a pod whose deletion grace
// period passed as stopped: when its node is gone nothing ever confirms that,
// and confirmed is false.
func schemaRestorePodsStopped(ctx context.Context, reader client.Reader, fg *v1beta1.MysqlFailoverGroup, site string) (stopped, confirmed bool, err error) {
	selector := client.MatchingLabels{labelAppName: restoreJobAppName, v1beta1.FailoverGroupLabel: fg.Name}
	var jobs batchv1.JobList
	if err := reader.List(ctx, &jobs, client.InNamespace(fg.Namespace), selector); err != nil {
		return false, false, fmt.Errorf("list restore jobs of group %s: %w", fg.Name, err)
	}
	own := inPlaceRestoreJobName(fg.Name, site)
	for i := range jobs.Items {
		if jobs.Items[i].Name != own && !jobFinished(&jobs.Items[i]) {
			return false, false, nil
		}
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(fg.Namespace), selector); err != nil {
		return false, false, fmt.Errorf("list restore pods of group %s: %w", fg.Name, err)
	}
	confirmed = true
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if pod.DeletionTimestamp == nil || time.Now().Before(pod.DeletionTimestamp.Time) {
			return false, false, nil
		}
		confirmed = false
	}
	return true, confirmed, nil
}

func (r *MysqlFailoverGroupReconciler) warnRestoreSettings(fg *v1beta1.MysqlFailoverGroup, warning string) {
	if warning != "" {
		r.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventRestoreSettingsNotRestored, warning)
	}
}

// inPlaceRestoreMayHaveLoaded reports whether a Job of the restore whose
// fence is being released, or of the one it repaired, may have run. A
// restore that ended before its Job existed changed nothing.
func inPlaceRestoreMayHaveLoaded(fg *v1beta1.MysqlFailoverGroup) bool {
	rip := fg.Status.RestoreInPlace
	if rip == nil || rip.JobName != "" || rip.JobCreating {
		return true
	}
	// The status is a later run's, on another site: what the fence's own run
	// did is not known any more.
	if q := fg.Status.RestoreOfflineFence; q != nil && (!inPlaceRestoreTerminal(rip) || rip.TargetSite != q.Site) {
		return true
	}
	// An earlier restore damaged the dataset, and this one was to repair it.
	// The condition outlives the damage, so one that ended before this run
	// started says nothing.
	c := apimeta.FindStatusCondition(fg.Status.Conditions, v1beta1.ConditionRestoreInPlaceDamagedPrimaryFenced)
	if c == nil {
		return false
	}
	return c.Status == metav1.ConditionTrue ||
		c.Reason == v1beta1.ReasonAccepted && (rip.StartTime == nil || !c.LastTransitionTime.Before(rip.StartTime))
}
