package controller

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8sretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	bmetrics "github.com/shipstream/bloodraven/internal/metrics"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// filterOutVolumeByName returns a copy of vols with the entry whose
// Name matches removed. Used by the decrypt-init-container wiring to
// replace the source-PVC mount with the decrypted-staging mount.
func filterOutVolumeByName(vols []corev1.Volume, name string) []corev1.Volume {
	out := vols[:0]
	for _, v := range vols {
		if v.Name == name {
			continue
		}
		out = append(out, v)
	}
	return out
}

// filterOutMountByName mirrors filterOutVolumeByName for VolumeMount slices.
func filterOutMountByName(mounts []corev1.VolumeMount, name string) []corev1.VolumeMount {
	out := mounts[:0]
	for _, m := range mounts {
		if m.Name == name {
			continue
		}
		out = append(out, m)
	}
	return out
}

// ensureTrailingSlash normalizes a local/PVC dump prefix/location so it ends
// with a forward slash. S3 inputs must use mysqlShellDumpInput instead.
func ensureTrailingSlash(s string) string {
	if s == "" {
		return s
	}
	if strings.HasSuffix(s, "/") {
		return s
	}
	return s + "/"
}

// mysqlShellDumpInput normalizes a dump location for mysqlsh util.loadDump.
// Local/PVC paths historically need a trailing slash, but mysqlsh's S3 client
// appends its own separator while listing object prefixes. S3-compatible stores
// such as RustFS reject the resulting double-slash prefix, so S3 inputs must be
// passed without a trailing slash.
func mysqlShellDumpInput(location string, storageType v1beta1.BackupStorageType) string {
	if storageType == v1beta1.BackupStorageS3 {
		return strings.TrimRight(location, "/")
	}
	return ensureTrailingSlash(location)
}

// splitS3Location turns an S3 MysqlBackup.status.artifactStorage.location into the
// bucket it names and the object-key prefix inside that bucket, without
// surrounding slashes. mysqlsh dumps record a bare key prefix
// ("lion/nightly-abc"), for which bucket is "". The encrypt-upload
// container records a URL ("s3://bucket/lion/nightly-abc/"), which must
// not be passed through as a key prefix: S3-compatible stores reject it
// with InvalidArgument.
func splitS3Location(loc string) (bucket, key string) {
	if rest, ok := strings.CutPrefix(loc, "s3://"); ok {
		bucket, key, _ = strings.Cut(rest, "/")
	} else {
		key = loc
	}
	return bucket, strings.Trim(key, "/")
}

// restoreInFlight reports whether spec.initFromBackup is set and the
// one-shot restore has not yet reached Succeeded (pending, running, or
// failed). Callers use it to gate side effects that would race the restore
// Job (notably the topology manager's fresh-deploy auto-clone) or copy a
// failed load's partial data, and to keep applications off the group: no
// DNS record, no primary/healthy pod labels and no endpoints in the
// application Services until the restore succeeds.
func restoreInFlight(fg *v1beta1.MysqlFailoverGroup) bool {
	if fg.Spec.InitFromBackup == nil {
		return false
	}
	if fg.Status.Restore == nil {
		return true
	}
	return fg.Status.Restore.Phase != v1beta1.BackupPhaseSucceeded
}

// initRestoreSeedSite returns the site an initFromBackup restore that has
// not succeeded loads into, as the persisted status records it: the
// restore Job's target once the Job exists (the operator only creates it
// against the seed it published and observed writable), else the published
// active site. "" when no restore is unfinished or no seed is recorded.
//
// The Job's target is preferred because it outlives status.activeSite,
// which reads "" as soon as a status write observes the seed fenced. It is
// the authority the topology manager uses to lift such a fence after an
// operator restart, when the seed already holds part of the load and is
// no longer a fresh-deploy seed.
func initRestoreSeedSite(fg *v1beta1.MysqlFailoverGroup) string {
	if !restoreInFlight(fg) {
		return ""
	}
	if rs := fg.Status.Restore; rs != nil && rs.JobName != "" && rs.TargetSite != "" {
		return rs.TargetSite
	}
	return fg.Status.ActiveSite
}

// initRestoreRecovery is the recovery procedure for a failed
// initFromBackup restore, shared by the RestoreFailed Event and the Ready
// condition so both say the same thing. A partly loaded target is emptied
// by deleting the MySQL pods with their data claims: a claim a running pod
// mounts stays Terminating, and the operator re-creates both.
//
// Without a Job there is none to delete, and the next one comes by itself.
func initRestoreRecovery(fg *v1beta1.MysqlFailoverGroup) string {
	const outOfService = "The group stays out of service (no DNS record, no Service endpoints) and no site is cloned. "
	if rs := fg.Status.Restore; rs != nil && (strings.HasSuffix(rs.Message, restoreJobGone) || strings.Contains(rs.Message, retryWaitsForSite)) {
		return outOfService + "The operator creates a new restore Job by itself once the target is ready. If the target holds part of a load, or the failure says that it is not fresh: " +
			initRestoreEmptyTargetWithoutJob(fg) + " " + initFromBackupFixedAtCreation
	}
	return outOfService + "To retry: if the load had started (BLOODRAVEN_LOAD_START in the Job log), or the failure says that the target is not fresh, its data has to go. " +
		initRestoreEmptyTarget(fg) +
		" Otherwise, delete the restore Job. The operator rebuilds it. " +
		initFromBackupFixedAtCreation
}

// initRestoreEmptyTarget is how to retry after a load that had started.
func initRestoreEmptyTarget(fg *v1beta1.MysqlFailoverGroup) string {
	if fg.Spec.EncryptionEnabled() {
		return recreateEncryptedInitRestoreGroup
	}
	return deleteInitRestoreTarget(fg) +
		", wait until the operator has re-created every claim Bound and every pod Running, then delete the restore Job."
}

// initRestoreEmptyTargetWithoutJob is initRestoreEmptyTarget where no restore
// Job exists.
func initRestoreEmptyTargetWithoutJob(fg *v1beta1.MysqlFailoverGroup) string {
	if fg.Spec.EncryptionEnabled() {
		return recreateEncryptedInitRestoreGroup
	}
	return deleteInitRestoreTarget(fg) +
		". The operator re-creates the claims and the pods, and then creates the restore Job by itself."
}

// recreateEncryptedInitRestoreGroup is the only way to empty the target with
// encryption at rest. Under a sealed keyring mysqld does not initialize an
// empty data directory (sealedFirstBootGuardScript), and only a clone, which
// the unfinished restore refuses, unseals the site for that. The phase of a
// site can move to Sealed while the administrator reads this, so it is not
// asked.
const recreateEncryptedInitRestoreGroup = "Delete the group and create it again. Do not empty its volumes instead: " +
	"with encryption at rest, a MySQL pod whose keyring is sealed does not start on an empty one."

func deleteInitRestoreTarget(fg *v1beta1.MysqlFailoverGroup) string {
	return "Either delete the group and create it again, or " +
		fmt.Sprintf("delete the group's MySQL pods and PVCs (kubectl delete pvc,pod -l %s=%s,%s=mysql -n %s)", labelInstance, fg.Name, labelAppName, fg.Namespace)
}

// restoreJobGone ends the message of a restore that failed after its Job was
// deleted.
const restoreJobGone = "; the restore Job is already deleted"

// initFromBackupFixedAtCreation is the remedy for a cause inside
// spec.initFromBackup, which admission refuses to change.
const initFromBackupFixedAtCreation = "spec.initFromBackup is fixed at creation: if the cause is in it, " +
	"delete the group and create it again with the corrected block (" + initFromBackupRecoveryDoc + ")"

// initFromBackupRecoveryDoc is the failed-bootstrap procedure.
const initFromBackupRecoveryDoc = "https://bloodraven.dev/docs/backup-and-restore/backup-restore#a-failed-bootstrap-restore"

// restoreRemedy renders the remedy for a restore refused for a value inside
// the restore block fp. spec.restoreInPlace is edited: edit is the
// imperative to apply. spec.initFromBackup is fixed at creation, so the
// group is deleted and created again with the block as recreateWith says.
// Every refusal whose cause is in the block goes through here, so no
// message tells the user to edit a block admission keeps fixed.
func restoreRemedy(fp, edit, recreateWith string) string {
	if fp == "restoreInPlace" {
		return edit
	}
	return fmt.Sprintf("delete the group and create it again with %s (%s is fixed at creation; see %s)",
		recreateWith, fp, initFromBackupRecoveryDoc)
}

// restoreSpecFix is restoreRemedy for a field (a path below fp) to set.
func restoreSpecFix(fp, field string) string {
	return restoreRemedy(fp, fmt.Sprintf("set %s.%s", fp, field), fmt.Sprintf("%s.%s set", fp, field))
}

// withRestoreRemedy appends remedy to err, keeping err (and its leading
// refusal token) first and wrapped.
func withRestoreRemedy(err error, remedy string) error {
	if err == nil || remedy == "" {
		return err
	}
	return fmt.Errorf("%w; %s", err, remedy)
}

// withFixedAtCreationNote appends the fixed-at-creation note to an
// initFromBackup failure detail unless the detail already carries the
// recreate remedy, so the Ready condition states it once.
func withFixedAtCreationNote(detail string) string {
	if strings.Contains(detail, initFromBackupRecoveryDoc) {
		return detail
	}
	return detail + ". " + initFromBackupFixedAtCreation
}

// initRestoreReadyCondition returns the Ready=False reason and message for
// a group whose initFromBackup restore has not succeeded, or "" when the
// restore succeeded or none is configured.
func initRestoreReadyCondition(fg *v1beta1.MysqlFailoverGroup) (reason, message string) {
	if !restoreInFlight(fg) {
		return "", ""
	}
	rs := fg.Status.Restore
	if rs != nil && rs.Phase == v1beta1.BackupPhaseFailed {
		detail := rs.Message
		if rs.Reason != "" {
			detail = string(rs.Reason) + ": " + detail
		}
		if rs.JobName == "" {
			return v1beta1.ReasonInitFromBackupFailed, withFixedAtCreationNote(fmt.Sprintf(
				"initFromBackup restore failed before its Job was created: %s. The group stays out of service (no DNS record, no Service endpoints); the operator retries building the Job on each reconcile once the cause is fixed", detail)) + "."
		}
		return v1beta1.ReasonInitFromBackupFailed, fmt.Sprintf("initFromBackup restore failed (Job %s): %s. %s.", rs.JobName, detail, initRestoreRecovery(fg))
	}
	phase := "Pending"
	if rs != nil && rs.Phase != "" {
		phase = string(rs.Phase)
	}
	return v1beta1.ReasonInitFromBackupInProgress, fmt.Sprintf(
		"initFromBackup restore has not succeeded (phase %s); applications are kept off the group (no DNS record, no Service endpoints) until it does", phase)
}

type restoreCompletionMetadata struct {
	SourceSizeBytes    int64
	SourceGtidExecuted string
	SourceBinlogFile   string
	SourceBinlogPos    int64
	TargetGtidExecuted string
	TargetBinlogFile   string
	TargetBinlogPos    int64
	// PointInTime is the certified replay result, only ever set from a
	// PITR Job's verdict (pitrJobVerdict), never from the log.
	PointInTime *v1beta1.PointInTimeResult
}

// pitrPartial reports whether meta certifies a Partial point-in-time outcome.
func (m restoreCompletionMetadata) pitrPartial() bool {
	return m.PointInTime != nil && m.PointInTime.Outcome == v1beta1.PointInTimePartial
}

// Keep restoreCompletionMetadata, the status copy helpers below, and the
// BLOODRAVEN_RESTORE_COMPLETE parser/script fields in lockstep.
func restoreMetadataFromBackupStatus(status v1beta1.MysqlBackupStatus) restoreCompletionMetadata {
	meta := restoreCompletionMetadata{
		SourceSizeBytes:    status.SizeBytes,
		SourceGtidExecuted: status.GtidExecuted,
	}
	if bp := status.BinlogPosition; bp != nil {
		meta.SourceBinlogFile, meta.SourceBinlogPos = bp.File, bp.Position
	}
	return meta
}

func (r *MysqlFailoverGroupReconciler) restoreSourceMetadata(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, src v1beta1.RestoreSource) restoreCompletionMetadata {
	if src.BackupRef == nil {
		return restoreCompletionMetadata{}
	}
	var ref v1beta1.MysqlBackup
	if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: src.BackupRef.Name}, &ref); err != nil {
		return restoreCompletionMetadata{}
	}
	return restoreMetadataFromBackupStatus(ref.Status)
}

func applyRestoreMetadataToStatus(rs *v1beta1.RestoreStatus, meta restoreCompletionMetadata) {
	rs.Provenance = restoreProvenance(meta)
}

func applyRestoreMetadataToInPlaceStatus(rs *v1beta1.RestoreInPlaceStatus, meta restoreCompletionMetadata) {
	rs.Provenance = restoreProvenance(meta)
}

// restoreProvenance is status.restore(InPlace).provenance for meta: nil
// when meta records nothing, and each part present only when it records
// something (a zero size or an empty binlog file is unknown, not zero).
func restoreProvenance(meta restoreCompletionMetadata) *v1beta1.RestoreProvenance {
	p := &v1beta1.RestoreProvenance{PointInTime: meta.PointInTime}
	if meta.SourceSizeBytes > 0 || meta.SourceGtidExecuted != "" || meta.SourceBinlogFile != "" {
		src := &v1beta1.RestoreSourceProvenance{GtidExecuted: meta.SourceGtidExecuted}
		if meta.SourceSizeBytes > 0 {
			size := meta.SourceSizeBytes
			src.SizeBytes = &size
		}
		src.BinlogPosition = binlogCoordinate(meta.SourceBinlogFile, meta.SourceBinlogPos)
		p.Source = src
	}
	if meta.TargetGtidExecuted != "" || meta.TargetBinlogFile != "" {
		p.Target = &v1beta1.RestoreTargetProvenance{
			GtidExecuted:   meta.TargetGtidExecuted,
			BinlogPosition: binlogCoordinate(meta.TargetBinlogFile, meta.TargetBinlogPos),
		}
	}
	if p.Source == nil && p.Target == nil && p.PointInTime == nil {
		return nil
	}
	return p
}

// binlogCoordinate is the coordinate {file, position}, nil without a file.
func binlogCoordinate(file string, position int64) *v1beta1.BinlogCoordinate {
	if file == "" {
		return nil
	}
	return &v1beta1.BinlogCoordinate{File: file, Position: position}
}

// restoreMetadataFromProvenance is the inverse of restoreProvenance.
func restoreMetadataFromProvenance(p *v1beta1.RestoreProvenance) restoreCompletionMetadata {
	var meta restoreCompletionMetadata
	if p == nil {
		return meta
	}
	meta.PointInTime = p.PointInTime
	if src := p.Source; src != nil {
		meta.SourceGtidExecuted = src.GtidExecuted
		if src.SizeBytes != nil {
			meta.SourceSizeBytes = *src.SizeBytes
		}
		if bp := src.BinlogPosition; bp != nil {
			meta.SourceBinlogFile, meta.SourceBinlogPos = bp.File, bp.Position
		}
	}
	if tgt := p.Target; tgt != nil {
		meta.TargetGtidExecuted = tgt.GtidExecuted
		if bp := tgt.BinlogPosition; bp != nil {
			meta.TargetBinlogFile, meta.TargetBinlogPos = bp.File, bp.Position
		}
	}
	return meta
}

func restoreMetadataFromInPlaceStatus(rs *v1beta1.RestoreInPlaceStatus) restoreCompletionMetadata {
	if rs == nil {
		return restoreCompletionMetadata{}
	}
	return restoreMetadataFromProvenance(rs.Provenance)
}

func parseRestoreCompleteLine(line string) (restoreCompletionMetadata, bool) {
	const prefix = "BLOODRAVEN_RESTORE_COMPLETE"
	if !strings.HasPrefix(line, prefix) {
		return restoreCompletionMetadata{}, false
	}
	var meta restoreCompletionMetadata
	for _, f := range strings.Fields(strings.TrimSpace(strings.TrimPrefix(line, prefix))) {
		eq := strings.IndexByte(f, '=')
		if eq <= 0 {
			continue
		}
		key := f[:eq]
		rawVal := f[eq+1:]
		switch key {
		case "sourceSizeBytes":
			if n, err := strconv.ParseInt(rawVal, 10, 64); err == nil {
				meta.SourceSizeBytes = n
			}
		case "sourceGtidExecuted":
			if val, ok := decodeRestoreToken(rawVal); ok {
				meta.SourceGtidExecuted = strings.ReplaceAll(val, " ", "")
			}
		case "sourceBinlogFile":
			if val, ok := decodeRestoreToken(rawVal); ok {
				meta.SourceBinlogFile = val
			}
		case "sourceBinlogPos":
			if n, err := strconv.ParseInt(rawVal, 10, 64); err == nil {
				meta.SourceBinlogPos = n
			}
		case "targetGtidExecuted":
			if val, ok := decodeRestoreToken(rawVal); ok {
				meta.TargetGtidExecuted = strings.ReplaceAll(val, " ", "")
			}
		case "targetBinlogFile":
			if val, ok := decodeRestoreToken(rawVal); ok {
				meta.TargetBinlogFile = val
			}
		case "targetBinlogPos":
			if n, err := strconv.ParseInt(rawVal, 10, 64); err == nil {
				meta.TargetBinlogPos = n
			}
		}
	}
	return meta, true
}

func decodeRestoreToken(raw string) (string, bool) {
	val, err := url.QueryUnescape(raw)
	if err != nil {
		return "", false
	}
	return val, true
}

// tailRestoreCompletion reads best-effort GTID coordinates from the main
// container log. It never decides a Job's outcome.
func (r *MysqlFailoverGroupReconciler) tailRestoreCompletion(ctx context.Context, job *batchv1.Job) (restoreCompletionMetadata, bool) {
	if r.Clientset == nil {
		return restoreCompletionMetadata{}, false
	}
	pods, err := restoreJobPods(ctx, r.Client, job)
	if err != nil {
		return restoreCompletionMetadata{}, false
	}
	var pod *corev1.Pod
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodSucceeded && podBelongsToJob(p, job) {
			pod = p
			break
		}
	}
	if pod == nil {
		return restoreCompletionMetadata{}, false
	}
	candidates := []string{backupJobContainerName}
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != backupJobContainerName {
		candidates = append(candidates, pod.Spec.Containers[0].Name)
	}
	for _, container := range candidates {
		if meta, ok := r.tailRestoreContainer(ctx, job.Namespace, pod.Name, container); ok {
			return meta, true
		}
	}
	return restoreCompletionMetadata{}, false
}

func restoreJobPods(ctx context.Context, c client.Client, job *batchv1.Job) ([]corev1.Pod, error) {
	if job == nil {
		return nil, nil
	}
	var out []corev1.Pod
	selectors := []client.MatchingLabels{
		{"batch.kubernetes.io/job-name": job.Name},
		{"job-name": job.Name},
	}
	for _, selector := range selectors {
		var pods corev1.PodList
		if err := c.List(ctx, &pods, client.InNamespace(job.Namespace), selector); err != nil {
			return nil, err
		}
		out = append(out, pods.Items...)
	}
	return out, nil
}

func podBelongsToJob(pod *corev1.Pod, job *batchv1.Job) bool {
	if pod == nil || job == nil {
		return false
	}
	for _, owner := range pod.OwnerReferences {
		if owner.Kind == "Job" && owner.UID != "" && job.UID != "" {
			return owner.UID == job.UID
		}
	}

	if pod.Labels["batch.kubernetes.io/job-name"] == job.Name || pod.Labels["job-name"] == job.Name {
		return true
	}
	for _, owner := range pod.OwnerReferences {
		if job.UID != "" && owner.UID == job.UID {
			return true
		}
	}
	return false
}

func (r *MysqlFailoverGroupReconciler) tailRestoreContainer(ctx context.Context, namespace, podName, container string) (restoreCompletionMetadata, bool) {
	req := r.Clientset.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container: container,
		TailLines: ptr64(50),
	})
	stream, err := req.Stream(ctx)
	if err != nil {
		return restoreCompletionMetadata{}, false
	}
	defer func() { _ = stream.Close() }()

	var (
		last restoreCompletionMetadata
		ok   bool
	)
	sc := bufio.NewScanner(stream)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for sc.Scan() {
		if meta, hit := parseRestoreCompleteLine(sc.Text()); hit {
			last = meta
			ok = true
		}
	}
	if err := sc.Err(); err != nil && err != io.EOF {
		log.FromContext(ctx).Error(err, "tail restore completion log", "pod", podName, "container", container)
		return restoreCompletionMetadata{}, false
	}
	return last, ok
}

func emitRestoreSuccessMetrics(fg *v1beta1.MysqlFailoverGroup, restoreKind, targetSite string, sourceSizeBytes int64, start *metav1.Time, completion metav1.Time) {
	if fg == nil || targetSite == "" {
		return
	}
	labels := []string{fg.Namespace, fg.Name, restoreKind, targetSite}
	if start != nil && completion.Time.After(start.Time) {
		bmetrics.RestoreDurationSeconds.WithLabelValues(labels...).Observe(completion.Time.Sub(start.Time).Seconds())
	}
	bmetrics.RestoreLastSuccessTimestamp.WithLabelValues(labels...).Set(float64(completion.Unix()))
	if sourceSizeBytes > 0 {
		bmetrics.RestoreLastSourceSizeBytes.WithLabelValues(labels...).Set(float64(sourceSizeBytes))
	} else {
		bmetrics.RestoreLastSourceSizeBytes.DeleteLabelValues(labels...)
	}
}

// restoreTargetSite chooses the site that will receive a bootstrap
// restore load: status.activeSite once the operator has published one, or,
// before that, the site the fresh-deploy bootstrap will seed (the default
// seed site: the highest-priority primary-candidate according to
// spec.splitBrainPolicy.sitePriorities, or the first primary-candidate in
// declared order, falling back to spec.sites[0]).
//
// ready reports whether the restore Job may start now. The load needs a
// writable server, and every site boots fenced (read_only=ON, plus the
// sidecar's super_read_only until the operator names it active), so the
// Job waits until the operator has seeded the target (topology manager
// maybeStartFreshDeployBootstrap, which only seeds while the restore is in
// flight) and the target is observed writable. Starting earlier fails the
// load with ERROR 1290, and a failed restore Job is never retried.
//
// When ready is false, wait is the Pending message, and refuse is true
// when the published active site is in a state no seeding will fix
// (unreachable, unknown): the operator can't accidentally overwrite a
// recovering site with a stale dump, and the user should look.
func restoreTargetSite(fg *v1beta1.MysqlFailoverGroup) (site string, ready bool, wait string, refuse bool) {
	if fg == nil || len(fg.Spec.Sites) == 0 {
		return "", false, "no sites configured", true
	}

	active := fg.Status.ActiveSite
	if active == "" {
		seed := fg.Spec.Sites[0].Name
		if s := fg.Spec.DefaultSeedSite(); s != nil {
			seed = s.Name
		}
		return seed, false, fmt.Sprintf("waiting for the operator to seed site %q (make it writable and publish it as the active site)", seed), false
	}
	for i := range fg.Status.Sites {
		s := &fg.Status.Sites[i]
		if s.Name != active {
			continue
		}
		switch s.State {
		case v1beta1.SiteStateWritable:
			return active, true, "", false
		case "", v1beta1.SiteStateReadOnly:
			// The seed is published before the poll that observes it
			// writable, so read-only here is normally that window.
			return active, false, fmt.Sprintf("waiting for active site %q to be observed writable", active), false
		}
		return active, false, fmt.Sprintf("waiting for a writable target site (activeSite=%q is %s)", active, s.State), true
	}
	return active, false, fmt.Sprintf("waiting for active site %q to be observed writable", active), false
}

// reconcileRestoreJob creates and observes the one-shot restore Job when
// spec.initFromBackup is set. The returned duration is non-zero when the
// caller should requeue and NOT proceed to the pod-label sync / topology
// gate in the main reconcile loop.
func (r *MysqlFailoverGroupReconciler) reconcileRestoreJob(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (time.Duration, error) {
	if fg.Spec.InitFromBackup == nil {
		// Defensive: admission refuses adding or removing
		// spec.initFromBackup, so only an object stored before that rule
		// can carry a status.restore without the block. Clear it.
		if fg.Status.Restore != nil {
			patch := client.MergeFrom(fg.DeepCopy())
			fg.Status.Restore = nil
			_ = r.Status().Patch(ctx, fg, patch)
		}
		return 0, nil
	}
	// A restore that ended (Succeeded or Failed) no longer reads its
	// source backup: release the hold it took (holdRestoreBackup).
	r.releaseTerminalRestoreHold(ctx, fg, restoreKindInit)
	if initRestoreSucceeded(fg) {
		return 0, nil
	}

	if len(fg.Spec.Sites) == 0 {
		return 0, fmt.Errorf("initFromBackup set but no sites configured")
	}

	target, ready, wait, refuse := restoreTargetSite(fg)

	// A Job already created is observed whatever its target's state is
	// now, against the site it was created for: a primary fenced or
	// failed over mid-load must not turn a running restore back into a
	// Pending one that loses its outcome.
	var job batchv1.Job
	targetSite := target
	jobKey := types.NamespacedName{Namespace: fg.Namespace, Name: restoreJobName(fg.Name, target)}
	if prev := fg.Status.Restore; prev != nil && prev.JobName != "" && prev.TargetSite != "" {
		targetSite = prev.TargetSite
		jobKey.Name = prev.JobName
	}
	deleted := false
	if err := r.Get(ctx, jobKey, &job); err != nil {
		if !apierrors.IsNotFound(err) {
			return 0, fmt.Errorf("get restore job: %w", err)
		}
		// A missing Job means that the restore is to be run (again), unless
		// it has done its work: the stored status says so, the cache may not.
		live := fg.DeepCopy()
		if ok, err := r.readLiveGroup(ctx, live); !ok || err != nil {
			return 0, err
		}
		if initRestoreSucceeded(live) {
			*fg = *live
			return 0, nil
		}
		loaded := loadedInitRestoreJob(live)
		if loaded == nil {
			if wait, err := r.settlePreviousInitRestore(ctx, live); wait > 0 || err != nil {
				*fg = *live
				return wait, err
			}
			if inPlaceBlocksInitRestore(live) {
				*fg = *live
				return r.deferToInPlaceRestore(ctx, fg), nil
			}
			if live.Generation != fg.Generation {
				// What the settings are put to, and the Job is built from, is
				// not the current spec. The update requeues the group as well.
				return restorePodStopRetry, nil
			}
			return r.createRestoreJob(ctx, fg, target, ready, wait, refuse)
		}
		*fg = *live
		job, targetSite, deleted = *loaded, fg.Status.Restore.TargetSite, true
	}

	// Observe the Job.
	phase, message := jobPhase(&job, "restore")
	if phase == "" {
		if rs := fg.Status.Restore; rs == nil || rs.JobName != job.Name || rs.JobUID != string(job.UID) {
			if ok, err := r.repairRestoreJobRecord(ctx, fg, &job, targetSite); !ok || err != nil {
				return 0, err
			}
		}
		if lost, _ := r.lostRestoreSeed(ctx, fg, targetSite); lost != "" {
			msg := lost + ". " + initRestoreEmptyTarget(fg)
			if r.noteInitRestoreWaiting(ctx, fg, &job, targetSite, msg) {
				r.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventRestoreTargetLost, msg)
			}
		}
		return 15 * time.Second, nil
	}

	if restoreRecordRank(fg.Status.Restore, string(job.UID)) == 0 {
		// The cache may lag behind the record an earlier pass stored, and
		// the pod that certified it may be gone: ask the API server before
		// the Job is judged (again).
		if ok, err := r.readLiveGroup(ctx, fg); !ok || err != nil {
			return 0, err
		}
		if initRestoreSucceeded(fg) {
			return 0, nil
		}
	}
	previous := fg.Status.Restore
	// A Job's terminal outcome is read once; a recorded failure is final.
	if previous != nil && previous.Phase == v1beta1.BackupPhaseFailed && sameRestoreJob(previous, &job) {
		return r.noteLostSeedAfterFailure(ctx, fg, &job, targetSite), nil
	}
	loaded := initRestoreLoaded(previous, &job)
	pitr := jobHasPITR(&job)
	var pod *corev1.Pod
	if pitr && !loaded {
		var err error
		if pod, err = latestJobPod(ctx, r.Client, &job); err != nil {
			return 0, fmt.Errorf("list restore Job pods: %w", err)
		}
	}
	if phase == v1beta1.BackupPhaseFailed && pitr {
		if detail := pitrJobFailure(pod); detail != "" {
			message = detail
		}
	}

	now := metav1.Now()
	var meta restoreCompletionMetadata
	if loaded {
		meta, now = restoreMetadataFromProvenance(previous.Provenance), *previous.CompletionTime
	} else {
		meta = r.restoreSourceMetadata(ctx, fg, fg.Spec.InitFromBackup.Source)
	}
	if phase == v1beta1.BackupPhaseSucceeded && !loaded {
		// GTID coordinates stay best-effort log metadata and never decide
		// the outcome; a PITR Job is certified only by its verdict.
		if parsed, ok := r.tailRestoreCompletion(ctx, &job); ok {
			meta = parsed
		}
		if pitr {
			result, err := pitrJobVerdict(pod, &job)
			if err != nil {
				phase = v1beta1.BackupPhaseFailed
				message = "PITRCoverageInvalid: " + err.Error()
				meta = r.restoreSourceMetadata(ctx, fg, fg.Spec.InitFromBackup.Source)
			} else {
				meta.PointInTime = result
			}
		}
	}
	if phase == v1beta1.BackupPhaseSucceeded {
		if !loaded && !r.recordInitRestoreLoaded(ctx, fg, &job, targetSite, meta, now) {
			return restoreSettingsRetry, nil
		}
		var wait time.Duration
		var lost string
		var err error
		unrecorded := restoreJobServerUUID(fg.Status.Restore, &job) == ""
		if !unrecorded || !deleted {
			wait, lost, err = r.settleInitRestoreSettings(ctx, fg, &job, targetSite, deleted)
		}
		if wait > 0 || err != nil {
			return wait, err
		}
		if unrecorded && !deleted && lost == "" {
			// The cache may still have a Job that is gone. Asked last, so
			// that the Job outlived the check of its target.
			if deleted, err = r.restoreJobDeleted(ctx, &job); err != nil {
				return 0, err
			}
			if lost, err = r.restoreVolumeReplaced(ctx, fg, &job, targetSite); err != nil {
				return 0, err
			}
		}
		if unrecorded && deleted {
			// Its target may be another, empty server by now.
			lost = "the restore Job succeeded, but it was deleted before the operator had checked its target, and nothing recorded which MySQL server it loaded"
		}
		if lost != "" {
			if deleted {
				lost += restoreJobGone
			}
			phase, message = v1beta1.BackupPhaseFailed, lost
			meta = r.restoreSourceMetadata(ctx, fg, fg.Spec.InitFromBackup.Source)
		}
	}

	rs := &v1beta1.RestoreStatus{
		Phase:            phase,
		JobName:          job.Name,
		JobUID:           string(job.UID),
		TargetSite:       targetSite,
		TargetServerUUID: restoreJobServerUUID(fg.Status.Restore, &job),
		StartTime:        job.Status.StartTime,
		CompletionTime:   &now,
		Message:          message,
	}
	applyRestoreMetadataToStatus(rs, meta)
	if phase == v1beta1.BackupPhaseFailed {
		rs.Reason = pitrFailureReason(message)
	}
	if meta.pitrPartial() {
		rs.Message = pointInTimePartialMessage(meta.PointInTime)
	}
	if rs.StartTime == nil {
		if fg.Status.Restore != nil && fg.Status.Restore.StartTime != nil {
			rs.StartTime = fg.Status.Restore.StartTime
		} else {
			rs.StartTime = &now
		}
	}
	patched := r.setRestoreStatus(ctx, fg, rs)

	if phase == v1beta1.BackupPhaseSucceeded {
		if patched {
			emitRestoreSuccessMetrics(fg, "init_from_backup", targetSite, meta.SourceSizeBytes, rs.StartTime, now)
		}
		if !patched {
			// The outcome Events describe a recorded status.
			return 15 * time.Second, nil
		}
		emitPointInTimeEvents(r.Recorder, fg, meta.PointInTime)
		if meta.pitrPartial() {
			return 0, nil
		}
		r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreSucceeded,
			"restore Job %s completed: %s", job.Name, message)
		return 0, nil
	}

	if !patched {
		return 15 * time.Second, nil
	}
	r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreFailed,
		"restore Job %s failed: %s. %s", job.Name, rs.Message, initRestoreRecovery(fg))
	// Every later reconcile goes on with it until it is confirmed.
	r.cleanUpFailedInitRestore(ctx, fg)
	// No automatic retry. Operator must delete the Job to re-trigger.
	return r.noteLostSeedAfterFailure(ctx, fg, &job, targetSite), nil
}

// restoreJobDeleted asks the API server whether job is gone or being deleted.
func (r *MysqlFailoverGroupReconciler) restoreJobDeleted(ctx context.Context, job *batchv1.Job) (bool, error) {
	var live batchv1.Job
	if err := r.restoreHoldReader().Get(ctx, client.ObjectKeyFromObject(job), &live); apierrors.IsNotFound(err) {
		return true, nil
	} else if err != nil {
		return false, fmt.Errorf("get restore job: %w", err)
	}
	return live.UID != job.UID || !live.DeletionTimestamp.IsZero(), nil
}

// restoreVolumeReplaced says that the data claim of site is not the one job
// loaded, "" when it is. The operator creates a claim once and only ever grows
// it, and the seed was up, on its claim, before job was created.
func (r *MysqlFailoverGroupReconciler) restoreVolumeReplaced(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string) (string, error) {
	var pvc corev1.PersistentVolumeClaim
	key := types.NamespacedName{Namespace: fg.Namespace, Name: resourceName(fg.Name, site) + "-data"}
	why := ""
	switch err := r.restoreHoldReader().Get(ctx, key, &pvc); {
	case apierrors.IsNotFound(err):
		why = "is gone"
	case err != nil:
		return "", fmt.Errorf("get the data claim of site %s: %w", site, err)
	case !pvc.DeletionTimestamp.IsZero():
		why = "is being deleted"
	case pvc.CreationTimestamp.After(job.CreationTimestamp.Time):
		why = "was created after that Job"
	default:
		return "", nil
	}
	return fmt.Sprintf("the restore Job succeeded, but PersistentVolumeClaim %s of site %s %s: the volume was replaced, and what was restored is not in the new one", key.Name, site, why), nil
}

// restoreJobServerUUID is the server_uuid of the server job was created to
// load, "" when nothing recorded it. rs, the stored status, is asked first:
// anybody can take the annotation off the Job.
func restoreJobServerUUID(rs *v1beta1.RestoreStatus, job *batchv1.Job) string {
	if rs != nil && rs.TargetServerUUID != "" && rs.JobName == job.Name && (rs.JobUID == "" || rs.JobUID == string(job.UID)) {
		return rs.TargetServerUUID
	}
	return job.Annotations[v1beta1.RestoreTargetServerUUIDAnnotation]
}

// deferToInPlaceRestore records that the next restore Job waits for an
// in-place restore (inPlaceBlocksInitRestore), as Pending, with the identity of
// the attempt whose Job is gone: the site it loaded is cleaned again before
// the Job is created. The next pass then lets the in-place restore go on.
func (r *MysqlFailoverGroupReconciler) deferToInPlaceRestore(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) time.Duration {
	if rs := fg.Status.Restore; rs != nil && rs.Phase == v1beta1.BackupPhaseRunning {
		r.setRestoreStatus(ctx, fg, &v1beta1.RestoreStatus{
			Phase:            v1beta1.BackupPhasePending,
			JobName:          rs.JobName,
			JobUID:           rs.JobUID,
			TargetSite:       rs.TargetSite,
			TargetServerUUID: rs.TargetServerUUID,
			Message: fmt.Sprintf("restore Job %s is gone; the next one waits until an earlier in-place restore, or the dataset it damaged, is settled", rs.JobName) +
				r.pinnedBackupDeletionNote(ctx, fg),
		})
	}
	return restorePodStopRetry
}

// recordInitRestoreLoaded records that job succeeded and what it certified,
// before anything waits: the Job's pod holds the only copy of the verdict,
// and can be gone by the time the settings are back. The phase stays Running,
// which keeps the group out of service. It reports whether it is stored.
func (r *MysqlFailoverGroupReconciler) recordInitRestoreLoaded(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string, meta restoreCompletionMetadata, at metav1.Time) bool {
	next := &v1beta1.RestoreStatus{
		Phase:            v1beta1.BackupPhaseRunning,
		JobName:          job.Name,
		JobUID:           string(job.UID),
		TargetSite:       site,
		TargetServerUUID: restoreJobServerUUID(fg.Status.Restore, job),
		StartTime:        job.Status.StartTime,
		CompletionTime:   &at,
		Message:          "the restore Job succeeded; checking its target",
	}
	if prev := fg.Status.Restore; next.StartTime == nil && prev != nil {
		next.StartTime = prev.StartTime
	}
	if next.StartTime == nil {
		next.StartTime = &at
	}
	applyRestoreMetadataToStatus(next, meta)
	return r.setRestoreStatus(ctx, fg, next)
}

// readLiveGroup replaces fg by the group the API server stores, and reports
// false when that is gone or another one of the same name.
func (r *MysqlFailoverGroupReconciler) readLiveGroup(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) (bool, error) {
	var live v1beta1.MysqlFailoverGroup
	if err := r.restoreHoldReader().Get(ctx, client.ObjectKeyFromObject(fg), &live); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if live.UID != fg.UID {
		return false, nil
	}
	*fg = live
	return true, nil
}

// loadedInitRestoreJob stands in for a Job that was deleted after its success
// was recorded (recordInitRestoreLoaded) and before its target was settled,
// nil when fg records none. The load is done and certified, so it is settled
// from the record, never run again. What the Job tuned is not recorded, so the
// one returned does not say (initRestoreSettingsAfter).
func loadedInitRestoreJob(fg *v1beta1.MysqlFailoverGroup) *batchv1.Job {
	rs := fg.Status.Restore
	if rs == nil || rs.Phase != v1beta1.BackupPhaseRunning || rs.CompletionTime == nil || rs.JobName == "" {
		return nil
	}
	job := &batchv1.Job{}
	job.Namespace, job.Name, job.UID = fg.Namespace, rs.JobName, types.UID(rs.JobUID)
	job.Annotations = map[string]string{v1beta1.RestoreTargetServerUUIDAnnotation: rs.TargetServerUUID}
	job.Status.StartTime = rs.StartTime
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	return job
}

// initRestoreLoaded reports whether rs is recordInitRestoreLoaded's record of
// job.
func initRestoreLoaded(rs *v1beta1.RestoreStatus, job *batchv1.Job) bool {
	return rs != nil && rs.Phase == v1beta1.BackupPhaseRunning && rs.CompletionTime != nil && sameRestoreJob(rs, job)
}

// restoreRecordRank is how far rs records the outcome of the Job with uid: 0
// not at all, 1 loaded (recordInitRestoreLoaded), 2 ended.
func restoreRecordRank(rs *v1beta1.RestoreStatus, uid string) int {
	switch {
	case rs == nil || uid == "" || rs.JobUID != uid:
		return 0
	case initRestoreTerminal(rs):
		return 2
	case rs.CompletionTime != nil:
		return 1
	}
	return 0
}

// createRestoreJob creates the restore Job against targetSite once
// restoreTargetSite reports it ready and its Deployment is rolled out, and
// records Pending with the reason it waits otherwise.
func (r *MysqlFailoverGroupReconciler) createRestoreJob(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, targetSite string, ready bool, wait string, refuse bool) (time.Duration, error) {
	if !ready {
		if r.setRestoreTargetLost(ctx, fg, targetSite) {
			return 30 * time.Second, nil
		}
		if refuse {
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreTargetUnavailable,
				"refusing to run restore: active site %q is not writable / not ready",
				fg.Status.ActiveSite)
		}
		r.setRestorePending(ctx, fg, targetSite, wait)
		if refuse {
			return 30 * time.Second, nil
		}
		return 10 * time.Second, nil
	}

	// Wait for the target site's Deployment to be fully rolled out
	// before creating the restore Job; mysqlsh util.loadDump() needs a
	// live server. We accept Generation<=1 (fresh deploy where the
	// ObservedGeneration may still lag), OR the standard rolled-out
	// check (ObservedGeneration>=Generation && UpdatedReplicas>=1 &&
	// ReadyReplicas>=1). This guards against firing a load against a
	// Deployment in the middle of a rolling update.
	deployName := resourceName(fg.Name, targetSite)
	var deploy appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: deployName}, &deploy); err != nil {
		if apierrors.IsNotFound(err) {
			return 10 * time.Second, nil
		}
		return 0, fmt.Errorf("get target deployment: %w", err)
	}
	if !deploymentRolledOut(&deploy) {
		if r.setRestoreTargetLost(ctx, fg, targetSite) {
			return 30 * time.Second, nil
		}
		r.setRestorePending(ctx, fg, targetSite, "waiting for target MySQL Deployment to become ready")
		return 10 * time.Second, nil
	}

	// Ensure derived creds Secret for the restore Job.
	credsName := restoreCredsSecretName(fg.Name)
	if err := r.ensureRestoreCredsSecret(ctx, fg, credsName); err != nil {
		return 0, fmt.Errorf("ensure restore creds secret: %w", err)
	}

	sourceMeta := r.restoreSourceMetadata(ctx, fg, fg.Spec.InitFromBackup.Source)
	built, err := r.buildRestoreJob(ctx, fg, targetSite, credsName)
	// The archive's read binding is not usable yet (Δ22): a fixable state
	// (Pending, KeyMismatch, EncryptionMismatch, ListFailed, the binding
	// limit) waits in Pending, naming it; an archive that can never verify
	// fails with PITRArchiveBindingNotReady below.
	var notReady *errPITRBindingNotReady
	if errors.As(err, &notReady) && !notReady.terminal {
		r.setRestorePending(ctx, fg, targetSite, notReady.Error())
		return pitrReadBindingRequeue, nil
	}
	if err != nil {
		r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreBuildFailed, "%s", err.Error())
		r.setRestoreStatus(ctx, fg, &v1beta1.RestoreStatus{
			Phase:      v1beta1.BackupPhaseFailed,
			Reason:     pitrFailureReason(err.Error()),
			TargetSite: targetSite,
			Message:    err.Error(),
		})
		return 0, nil
	}
	if err := controllerutil.SetControllerReference(fg, built, r.Scheme); err != nil {
		return 0, fmt.Errorf("set restore job owner ref: %w", err)
	}
	if wait, err := r.prepareInitRestoreSettings(ctx, fg, targetSite, built); wait > 0 || err != nil {
		return wait, err
	}
	// Hold the source backup against retention, artifact cleanup and the
	// PITR binlog cutoff before the Job that reads it exists (#275). The
	// hold is taken only now, once the Job can be built, so a restore
	// that keeps failing its build holds nothing.
	if ref := fg.Spec.InitFromBackup.Source.BackupRef; ref != nil {
		refusal, retry, err := r.holdRestoreBackup(ctx, fg, restoreKindInit, ref.Name, built.Annotations[v1beta1.RestoreBackupUIDAnnotation], targetSite)
		if err != nil {
			return 0, fmt.Errorf("hold the restore's source backup: %w", err)
		}
		if retry {
			return restoreHoldRetry, nil
		}
		if refusal != "" {
			msg := fmt.Sprintf("initFromBackup.source.backupRef=%q cannot be held for the restore: %s", ref.Name, refusal)
			r.Recorder.Eventf(fg, corev1.EventTypeWarning, v1beta1.EventRestoreBuildFailed, "%s", msg)
			r.setRestoreStatus(ctx, fg, &v1beta1.RestoreStatus{
				Phase:      v1beta1.BackupPhaseFailed,
				TargetSite: targetSite,
				Message:    msg,
			})
			return 0, nil
		}
	}
	// What names the server to clean up is stored before the Job exists: an
	// operator that stops here, or never hears that the create succeeded,
	// must not lose it, whatever becomes of the Job.
	planned := &v1beta1.RestoreStatus{
		Phase:            v1beta1.BackupPhasePending,
		JobName:          built.Name,
		TargetSite:       targetSite,
		TargetServerUUID: built.Annotations[v1beta1.RestoreTargetServerUUIDAnnotation],
		Message:          "creating the restore Job",
	}
	if prev := fg.Status.Restore; prev != nil && prev.Phase == planned.Phase && prev.JobName != "" {
		planned.Message = prev.Message // a create that is retried
	}
	if !r.setRestoreStatus(ctx, fg, planned) {
		return restoreHoldRetry, nil
	}
	if err := r.Create(ctx, built); err != nil {
		// The attempt keeps its pin and its hold while the create is
		// retried; say why it has no Job yet, and that a backup deleted
		// meanwhile waits for it. The Job may exist all the same.
		planned.Message = fmt.Sprintf("creating the restore Job failed: %v", err) + r.pinnedBackupDeletionNote(ctx, fg)
		r.setRestoreStatus(ctx, fg, planned)
		return 0, fmt.Errorf("create restore job: %w", err)
	}
	r.recordRestoreJobRunning(ctx, fg, built, targetSite, sourceMeta)
	r.Recorder.Eventf(fg, corev1.EventTypeNormal, v1beta1.EventRestoreStarted,
		"created restore Job %s targeting site %s", built.Name, targetSite)
	return 15 * time.Second, nil
}

// recordRestoreJobRunning records job as the one that loads site.
func (r *MysqlFailoverGroupReconciler) recordRestoreJobRunning(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string, meta restoreCompletionMetadata) bool {
	started := job.CreationTimestamp
	if started.IsZero() {
		started = metav1.Now()
	}
	running := &v1beta1.RestoreStatus{
		Phase:            v1beta1.BackupPhaseRunning,
		JobName:          job.Name,
		JobUID:           string(job.UID),
		TargetSite:       site,
		TargetServerUUID: restoreJobServerUUID(fg.Status.Restore, job),
		StartTime:        &started,
		Message:          "restore Job created",
	}
	applyRestoreMetadataToStatus(running, meta)
	return r.setRestoreStatus(ctx, fg, running)
}

// repairRestoreJobRecord completes the record of the group's running Job,
// which the operator that created it could not store. The API server is asked
// for both, as the cache can be behind either. It reports false when the group
// is gone.
func (r *MysqlFailoverGroupReconciler) repairRestoreJobRecord(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, job *batchv1.Job, site string) (bool, error) {
	if ok, err := r.readLiveGroup(ctx, fg); !ok || err != nil {
		return ok, err
	}
	if rs := fg.Status.Restore; rs != nil && rs.JobName == job.Name && rs.JobUID == string(job.UID) {
		return true, nil
	}
	var live batchv1.Job
	if err := r.restoreHoldReader().Get(ctx, client.ObjectKeyFromObject(job), &live); err != nil {
		return true, client.IgnoreNotFound(err)
	}
	if live.UID == job.UID && metav1.IsControlledBy(&live, fg) && !initRestoreSucceeded(fg) {
		r.recordRestoreJobRunning(ctx, fg, &live, site, r.restoreSourceMetadata(ctx, fg, fg.Spec.InitFromBackup.Source))
	}
	return true, nil
}

// setRestorePending records a Pending restore with msg, skipping the
// write when status.restore already says exactly that.
//
// An attempt that pinned its source backup and then waits (for its target,
// for the archive's read binding, for a Job create that keeps failing)
// keeps the pin, so a backup deleted by hand meanwhile stays Terminating
// for as long as the wait lasts. The backup says which group it waits for
// (ArtifactCleanup=False/HeldByRestore); the message here names the backup,
// so the wait is visible from the restore as well.
//
// It reports whether it recorded a new message.
func (r *MysqlFailoverGroupReconciler) setRestorePending(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, targetSite, msg string) bool {
	msg += r.pinnedBackupDeletionNote(ctx, fg)
	if prev := fg.Status.Restore; prev != nil && prev.Phase == v1beta1.BackupPhasePending &&
		prev.TargetSite == targetSite && prev.Message == msg && prev.JobName == "" {
		return false
	}
	return r.setRestoreStatus(ctx, fg, &v1beta1.RestoreStatus{
		Phase:      v1beta1.BackupPhasePending,
		TargetSite: targetSite,
		Message:    msg,
	})
}

// setRestoreTargetLost records a Pending restore whose target will not come
// back, with one Event, and reports whether that is so.
func (r *MysqlFailoverGroupReconciler) setRestoreTargetLost(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, targetSite string) bool {
	lost, _ := r.lostRestoreSeed(ctx, fg, targetSite)
	if lost == "" {
		return false
	}
	msg := lost + ". " + initRestoreEmptyTargetWithoutJob(fg)
	if r.setRestorePending(ctx, fg, targetSite, msg) {
		r.Recorder.Event(fg, corev1.EventTypeWarning, v1beta1.EventRestoreTargetLost, msg)
	}
	return true
}

// pinnedBackupDeletionNote returns the sentence a waiting restore adds to
// its message when the backup it pinned is being deleted, or "". It reads
// through the cache: it only words a message, and decides nothing.
func (r *MysqlFailoverGroupReconciler) pinnedBackupDeletionNote(ctx context.Context, fg *v1beta1.MysqlFailoverGroup) string {
	rs := fg.Status.Restore
	if rs == nil || initRestoreTerminal(rs) || rs.BackupRef == nil {
		return ""
	}
	var backup v1beta1.MysqlBackup
	if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: rs.BackupRef.Name}, &backup); err != nil ||
		string(backup.UID) != rs.BackupRef.UID || backup.DeletionTimestamp.IsZero() {
		return ""
	}
	return fmt.Sprintf("; MysqlBackup %s, which this restore has pinned, is being deleted, and the deletion waits until this restore has ended (deleting the group gives the backup up)", backup.Name)
}

// deploymentRolledOut returns true when a Deployment is fully rolled
// out and has at least one ready replica. Generation<=1 is a fresh
// deploy where ObservedGeneration may briefly lag; we accept as ready
// if ReadyReplicas>=1 in that case.
func deploymentRolledOut(deploy *appsv1.Deployment) bool {
	if deploy.Status.ReadyReplicas < 1 {
		return false
	}
	if deploy.Generation <= 1 {
		return true
	}
	if deploy.Status.ObservedGeneration < deploy.Generation {
		return false
	}
	if deploy.Status.UpdatedReplicas < 1 {
		return false
	}
	return true
}

// setRestoreStatus writes fg.status.restore. IsNotFound is treated as
// a no-op (the CR was deleted out from under us) and other errors are
// logged but not propagated: this function is called from multiple
// places inside reconcileRestoreJob and we want the main Job-observation
// path to keep running rather than crash-looping the reconciler on a
// transient status write failure.
//
// The write is made against the group as the API server has it, with its
// resourceVersion as a precondition, never against the copy this pass read
// from the cache: which pin the new status carries is decided from the
// stored status (carryRestorePin). A pass whose cached copy is one write
// behind could otherwise put an ended attempt's pin back on a status that
// is not terminal, which would turn a hold that readers have seen dead
// live again, or erase the pin a newer attempt wrote.
//
// A record of the same Job's outcome that the caller did not know, or that
// rs would undo, stays: the write is refused and the caller tries again. The
// same holds for a caller whose record is no longer the stored one, a failure
// that a retry has replaced.
func (r *MysqlFailoverGroupReconciler) setRestoreStatus(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, rs *v1beta1.RestoreStatus) bool {
	known := 0
	if rs != nil {
		known = restoreRecordRank(fg.Status.Restore, rs.JobUID)
	}
	err := k8sretry.RetryOnConflict(k8sretry.DefaultRetry, func() error {
		var live v1beta1.MysqlFailoverGroup
		if err := r.restoreHoldReader().Get(ctx, client.ObjectKeyFromObject(fg), &live); err != nil {
			return err
		}
		if live.UID != fg.UID {
			// Another group under this name: the restore this status
			// belongs to is gone with its group.
			return apierrors.NewNotFound(v1beta1.GroupVersion.WithResource("mysqlfailovergroups").GroupResource(), fg.Name)
		}
		if rs != nil {
			// The caller judged this Job from a copy that lacks what is
			// stored about it, or would take the record back.
			stored := restoreRecordRank(live.Status.Restore, rs.JobUID)
			if stored != known || stored > restoreRecordRank(rs, rs.JobUID) {
				return errRestoreRecordNewer
			}
			// Without a Job, rs has no outcome of its own to put there.
			if rs.JobUID == "" && rs.Phase != v1beta1.BackupPhaseSucceeded && (initRestoreSucceeded(&live) || loadedInitRestoreJob(&live) != nil) {
				return errRestoreRecordNewer
			}
		}
		base := live.DeepCopy()
		live.Status.Restore = carryRestorePin(live.Status.Restore, rs)
		if err := r.Status().Patch(ctx, &live, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		*fg = live
		return nil
	})
	if errors.Is(err, errRestoreRecordNewer) {
		log.FromContext(ctx).Info("restore status not written: a newer record of the same Job is stored", "fg", fg.Name, "phase", rs.Phase)
		return false
	}
	if err != nil {
		if !apierrors.IsNotFound(err) {
			phase := v1beta1.BackupPhase("")
			if rs != nil {
				phase = rs.Phase
			}
			log.FromContext(ctx).Error(err, "update restore status", "fg", fg.Name, "phase", phase)
		}
		return false
	}
	return true
}

var errRestoreRecordNewer = errors.New("a newer record of the restore Job is stored")

// carryRestorePin returns the status to store for next, given the stored
// status prev. The pinned source backup stays with the attempt, and on the
// terminal status that ends it. A status that starts a new attempt after a
// terminal one does not inherit it: holdRestoreBackup pins again, under a
// new hold ID. next is not modified.
func carryRestorePin(prev, next *v1beta1.RestoreStatus) *v1beta1.RestoreStatus {
	if next == nil {
		return nil
	}
	next = next.DeepCopy()
	if next.BackupRef == nil && prev != nil && prev.BackupRef != nil &&
		(!initRestoreTerminal(prev) || initRestoreTerminal(next)) {
		next.BackupRef = prev.BackupRef.DeepCopy()
	}
	return next
}

// ensureRestoreCredsSecret creates or updates the derived Secret used by
// the restore Job. Restore Jobs run as the operator account, not the
// backup role: they DROP and CREATE schemas, set global variables
// (local_infile) and, for a full-instance in-place restore, must keep
// working under the offline_mode fence, none of which the backup role's
// grants allow.
func (r *MysqlFailoverGroupReconciler) ensureRestoreCredsSecret(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, secretName string) error {
	operatorSecretName := fg.Spec.Credentials.OperatorSecretName
	var srcSecret corev1.Secret
	if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: operatorSecretName}, &srcSecret); err != nil {
		return fmt.Errorf("get credential secret %s: %w", operatorSecretName, err)
	}

	user := string(srcSecret.Data["username"])
	password := string(srcSecret.Data["password"])
	if user == "" {
		return fmt.Errorf("secret %s has empty username", operatorSecretName)
	}

	derived := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: fg.Namespace,
		},
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, derived, func() error {
		if err := controllerutil.SetControllerReference(fg, derived, r.Scheme); err != nil {
			return err
		}
		if derived.Labels == nil {
			derived.Labels = map[string]string{}
		}
		derived.Labels[v1beta1.FailoverGroupLabel] = fg.Name
		derived.Labels[labelManagedBy] = managerName
		derived.Labels[v1beta1.ResourceLabel] = "restore"
		derived.Type = corev1.SecretTypeOpaque
		derived.Data = map[string][]byte{
			"MYSQL_USER":     []byte(user),
			"MYSQL_PASSWORD": []byte(password),
		}
		return nil
	})
	return err
}

// restoreJobInputs captures the knobs that differ between a bootstrap
// restore (spec.initFromBackup) and an in-place restore
// (spec.restoreInPlace). Both paths build the same underlying Job
// shape; only the source, load options, job name, and a handful of
// extra env vars (drop-schemas, reset-replication, PITR database
// filter) vary.
type restoreJobInputs struct {
	JobName     string
	TargetSite  string
	CredsName   string
	Source      v1beta1.RestoreSource
	LoadOptions *v1beta1.LoadOptions
	PointInTime *v1beta1.PointInTimeSpec
	// Decryption, when set, provides the passphrase Secret the restore
	// will use to decrypt the source artifact. When unset, the
	// resolver falls back to the profile's own PassphraseSecret when
	// the source is a backupRef pointing at an encrypted backup.
	Decryption *v1beta1.BackupDecryptionSpec
	// FieldPath is the root CR field name used in error messages
	// ("initFromBackup" for bootstrap restore, "restoreInPlace" for
	// in-place restore). The shared builder formats
	// "<FieldPath>.source.…" so operators see the field they actually
	// need to edit. Defaults to "initFromBackup" when empty.
	FieldPath string
	// ExtraEnv is appended to the container env verbatim. Used by
	// in-place restore to inject BLOODRAVEN_DROP_ALL_USER_SCHEMAS,
	// BLOODRAVEN_DROP_SCHEMAS, BLOODRAVEN_RESET_REPLICATION and
	// BLOODRAVEN_REQUIRE_OFFLINE_MODE, and by both paths for
	// BLOODRAVEN_RESTORE_SETTINGS.
	ExtraEnv []corev1.EnvVar
	// FreshTarget marks a restore into an empty instance with no GTID
	// history of its own (bootstrap). Only then may the load install the
	// dump's GTID set (see dumpGtidBaselineLoadOptions). In-place restores
	// target a live primary and must leave it false.
	FreshTarget bool
}

// buildRestoreJob resolves the initFromBackup source and constructs the
// one-shot batchv1.Job used by the bootstrap restore path. The Job shape
// mirrors BuildBackupJob: creds are mounted as files rather than
// injected via envFrom, the container runs with the hardened pod- and
// container-level security context defaults from mergeSecurityContexts,
// and writable mysqlsh home + /tmp emptyDirs are attached so
// ReadOnlyRootFilesystem=true is compatible with mysqlsh.
func (r *MysqlFailoverGroupReconciler) buildRestoreJob(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, targetSite, credsName string) (*batchv1.Job, error) {
	settingsEnv, err := initRestoreSettingsEnv(ctx, fg, targetSite)
	if err != nil {
		return nil, err
	}
	job, err := r.buildRestoreJobSpec(ctx, fg, restoreJobInputs{
		JobName:     restoreJobName(fg.Name, targetSite),
		TargetSite:  targetSite,
		CredsName:   credsName,
		Source:      fg.Spec.InitFromBackup.Source,
		LoadOptions: deferIndexesByDefault(fg.Spec.InitFromBackup.LoadOptions),
		PointInTime: fg.Spec.InitFromBackup.PointInTime,
		Decryption:  fg.Spec.InitFromBackup.Decryption,
		ExtraEnv:    settingsEnv,
		FreshTarget: true,
	})
	if err != nil || fg.Spec.InitFromBackup.PointInTime == nil {
		return job, err
	}
	return job, offerParallelReplay(fg, targetSite, job)
}

// backupRefS3CredentialsError reports why an S3 backupRef's profile can no
// longer supply the S3 credentials its recorded destination is read with,
// or returns nil. The destination itself comes from the backup's
// status.artifactStorage; a PVC backup needs no profile. A nil error
// guarantees profile.Storage.S3 is non-nil.
func backupRefS3CredentialsError(fp string, ref *v1beta1.MysqlBackup, profile *v1beta1.BackupProfile) error {
	location := ""
	if ref.Status.ArtifactStorage != nil {
		location = ref.Status.ArtifactStorage.Location
	}
	switch {
	case profile == nil:
		return fmt.Errorf(
			"%s.source.backupRef=%q resolves to an S3 location (%q) but profile %q is missing from spec.backup.profiles (it supplies the S3 credentials); "+
				"either restore the profile or %s",
			fp, ref.Name, location, ref.Spec.ProfileName, restoreSpecFix(fp, "source.s3"))
	case profile.Storage.Type != v1beta1.BackupStorageS3:
		return fmt.Errorf(
			"%s.source.backupRef=%q resolves to an S3 location (%q) but profile %q now stores to %s (it supplies the S3 credentials); "+
				"either restore the profile's S3 storage or %s",
			fp, ref.Name, location, ref.Spec.ProfileName, profile.Storage.Type, restoreSpecFix(fp, "source.s3"))
	case profile.Storage.S3 == nil:
		return fmt.Errorf(
			"%s.source.backupRef=%q resolves to an S3 location (%q) but profile %q has no storage.s3 configuration to supply its credentials; "+
				"either restore the profile's S3 storage or %s",
			fp, ref.Name, location, ref.Spec.ProfileName, restoreSpecFix(fp, "source.s3"))
	}
	return nil
}

// inPlacePreflightEnv lists the destructive restore.py preflight switches
// only an in-place restore of a live primary sets.
var inPlacePreflightEnv = []string{
	"BLOODRAVEN_DROP_SCHEMAS",
	"BLOODRAVEN_DROP_ALL_USER_SCHEMAS",
	"BLOODRAVEN_RESET_REPLICATION",
}

// restoreLoadOptionsJSON returns the util.loadDump() options for a
// restore Job. A PITR restore into a fresh target installs the dump's
// GTID set first (marshalDumpGtidBaselineLoadOptions): the archived
// binlogs replayed afterwards keep their original GTIDs and include
// transactions the dump already contains, which MySQL skips only when
// their GTIDs are already in gtid_executed. Every other restore keeps
// the plain serialization. A live target (in-place) never gets the
// baseline: its own executed history already holds those GTIDs, and
// "replace" requires the dump set to be disjoint from it.
func restoreLoadOptionsJSON(fp string, in restoreJobInputs) (string, error) {
	if in.FreshTarget {
		for _, e := range in.ExtraEnv {
			if slices.Contains(inPlacePreflightEnv, e.Name) {
				return "", fmt.Errorf("internal error: fresh-target restore Job carries in-place preflight %s", e.Name)
			}
		}
	}
	if !in.FreshTarget || in.PointInTime == nil {
		return marshalLoadOptions(in.LoadOptions)
	}
	opts, err := marshalDumpGtidBaselineLoadOptions(in.LoadOptions)
	if errors.Is(err, errDumpGtidBaselineNeedsSkipBinlog) {
		return "", fmt.Errorf(
			"%s.loadOptions.skipBinlog=false is incompatible with %s.pointInTime: the binlog replay needs the dump's "+
				"GTID set installed on the target, and MySQL Shell pairs that with an unlogged load (a logged load would "+
				"also binlog and archive the whole dump under new local GTIDs); %s",
			fp, fp, restoreRemedy(fp, "remove skipBinlog or set it to true", fp+".loadOptions.skipBinlog omitted or true"))
	}
	return opts, err
}

// buildRestoreJobSpec is the shared core of both bootstrap and in-place
// restore Job construction. See restoreJobInputs for the per-caller
// parameters.
func (r *MysqlFailoverGroupReconciler) buildRestoreJobSpec(ctx context.Context, fg *v1beta1.MysqlFailoverGroup, in restoreJobInputs) (*batchv1.Job, error) {
	src := in.Source
	targetSite := in.TargetSite
	credsName := in.CredsName
	fp := in.FieldPath
	if fp == "" {
		fp = "initFromBackup"
	}

	var (
		inputURL       string
		extraEnv       []corev1.EnvVar
		extraVolumes   []corev1.Volume
		extraMounts    []corev1.VolumeMount
		awsCredsSecret string
		// Encryption-aware fields, populated when the source is an
		// encrypted MysqlBackup or a direct S3/PVC source where the
		// caller supplied a decryption passphrase. decryptSourceKind
		// is "" when no decrypt step is needed.
		decryptSourceKind         string // "" | "S3" | "PVC"
		decryptS3Bucket           string
		decryptS3EndpointOverride string
		decryptS3Region           string
		decryptS3Prefix           string
		decryptAWSCredsSecret     string
		decryptPVCClaim           string
		decryptPVCPrefix          string
		// decryptObject is the access to a GCS or Azure Blob source.
		// mysqlsh cannot read these stores, so such a dump always goes
		// through the download step, which decrypts only when
		// passphraseRef is set.
		decryptObject       *objectAccess
		decryptObjectPrefix string
		// decryptObjectDirect marks a direct source.gcs or
		// source.azureBlob, which may hold a dump Bloodraven did not
		// upload (no upload manifest).
		decryptObjectDirect bool
		// identity is the ServiceAccount the pod's GCS steps need.
		identity podIdentity
		// Resolved passphrase Secret reference for the source (may
		// come from in.Decryption or from the source profile itself).
		passphraseRef *v1beta1.PassphraseSecretKeyRef
		sourceMeta    restoreCompletionMetadata
		// dumpSrc is where dump-meta reads the dump's identity; set only
		// for a point-in-time restore.
		dumpSrc *pitrDumpSource
		// sourceBackupUID is the UID of the backupRef backup the Job is
		// built from, recorded on the Job (RestoreBackupUIDAnnotation).
		sourceBackupUID string
	)

	// A point-in-time target that does not parse, or a schema-filtered
	// load, refuses before anything is built (§7.1 reconcile tokens).
	pitrReq, err := pitrRequestFromSpec(in.PointInTime)
	if err != nil {
		var tooLong *excludeGtidsTooLongError
		if errors.As(err, &tooLong) {
			return nil, withRestoreRemedy(err, restoreRemedy(fp, "exclude fewer GTIDs",
				"fewer GTIDs in "+fp+".pointInTime.excludeGtids"))
		}
		return nil, withRestoreRemedy(err, restoreRemedy(fp, "correct "+fp+".pointInTime",
			"a corrected "+fp+".pointInTime"))
	}
	if pitrReq != nil {
		if err := pitrLoadFilterRefusal(fp, in.LoadOptions); err != nil {
			return nil, err
		}
	}

	switch {
	case src.BackupRef != nil:
		var ref v1beta1.MysqlBackup
		if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: src.BackupRef.Name}, &ref); err != nil {
			return nil, fmt.Errorf("get referenced mysqlbackup: %w", err)
		}
		if ref.Status.Phase != v1beta1.BackupPhaseSucceeded {
			return nil, fmt.Errorf("referenced mysqlbackup %s is not Succeeded %s", ref.Name, backupPhaseDetail(ref.Status.Phase))
		}
		sourceBackupUID = string(ref.UID)
		// The artifact is read at the destination its producing Job
		// recorded, never at the profile's current one (a bucket,
		// endpoint, claim or prefix edited since the backup ran).
		storage, err := recordedArtifactStorage(&ref)
		if err != nil {
			return nil, fmt.Errorf("%s.source.backupRef: %w", fp, err)
		}
		// D-44 (a target before the dump ended) is enforced by dump-meta
		// against the dump's own serverClock.end. status.completionTime is
		// no bound: it includes the upload, which can end long after the
		// dump did, so it would refuse valid targets in between (F034).
		sourceMeta = restoreMetadataFromBackupStatus(ref.Status)
		inputURL = mysqlShellDumpInput(storage.Location, storage.Type)

		// The profile supplies only the S3 credentials. Resolve it before
		// anything reads its storage block: it may have been deleted or
		// moved to the other backend since the backup ran, and an explicit
		// decryption Secret must not bypass that check.
		profile := findProfile(fg, ref.Spec.ProfileName)
		var (
			s3Storage *v1beta1.BackupArtifactStorage
			pvcClaim  string
			s3Creds   string
		)
		switch storage.Type {
		case v1beta1.BackupStorageS3:
			if err := backupRefS3CredentialsError(fp, &ref, profile); err != nil {
				return nil, err
			}
			s3Storage, s3Creds = storage, profile.Storage.S3.CredentialsSecretName
		case v1beta1.BackupStoragePVC:
			pvcClaim = storage.ClaimName
		case v1beta1.BackupStorageGCS, v1beta1.BackupStorageAzureBlob:
			access, key, err := objectAccessForArtifact(storage, profile)
			if err != nil {
				return nil, fmt.Errorf("%s.source.backupRef=%q resolves to a %s location (%q): %v; either restore the profile's %s storage or %s",
					fp, ref.Name, storage.Type, storage.Location, err, storage.Type, restoreSpecFix(fp, "source.backupRef"))
			}
			decryptObject, decryptObjectPrefix = &access, key
			decryptSourceKind = string(storage.Type)
			if err := identity.need(decryptObject, fmt.Sprintf("the dump of backup %q", ref.Name)); err != nil {
				return nil, fmt.Errorf("%s: %w", fp, err)
			}
		}

		if backupStatusEncrypted(&ref.Status) {
			// The dump is decrypted with an explicit decryption Secret,
			// else the key the backup recorded (its dump-key snapshot),
			// never the profile's live Secret (Δ17, #203): that may hold
			// other bytes since the backup ran.
			switch {
			case in.Decryption != nil && in.Decryption.PassphraseSecretKeyRef.Name != "":
				ref := in.Decryption.PassphraseSecretKeyRef
				passphraseRef = &ref
			case ref.Status.ArtifactStorage != nil && ref.Status.ArtifactStorage.PassphraseSecretKeyRef != nil:
				recorded := ref.Status.ArtifactStorage.PassphraseSecretKeyRef
				var key corev1.Secret
				if err := r.Get(ctx, types.NamespacedName{Namespace: fg.Namespace, Name: recorded.Name}, &key); err != nil {
					if !apierrors.IsNotFound(err) {
						return nil, fmt.Errorf("get recorded passphrase secret %s: %w", recorded.Name, err)
					}
					return nil, fmt.Errorf(
						"%s: %s.source.backupRef=%q is encrypted and the Secret %q it recorded as its dump key is gone; "+
							"restore that Secret or %s",
						pitrarchive.TokenBackupDumpKeyMissing, fp, ref.Name, recorded.Name, restoreSpecFix(fp, "decryption.passphraseSecretKeyRef"))
				}
				passphraseRef = &v1beta1.PassphraseSecretKeyRef{Name: recorded.Name, Key: recorded.Key}
			default:
				return nil, fmt.Errorf(
					"%s: %s.source.backupRef=%q is encrypted but recorded no dump key; "+
						"%s",
					pitrarchive.TokenBackupDumpKeyMissing, fp, ref.Name, restoreSpecFix(fp, "decryption.passphraseSecretKeyRef"))
			}
			if s3Storage != nil {
				decryptSourceKind = "S3"
				// Recorded values are already resolved: render them
				// literally (as BLOODRAVEN_SOURCE_PREFIX always is).
				decryptS3Bucket = literalArtifactEnvValue(s3Storage.Bucket)
				decryptS3EndpointOverride = literalArtifactEnvValue(s3Storage.EndpointURL)
				decryptS3Region = literalArtifactEnvValue(s3Storage.Region)
				_, decryptS3Prefix = splitS3Location(s3Storage.Location)
				decryptAWSCredsSecret = s3Creds
			} else if pvcClaim != "" {
				decryptSourceKind = "PVC"
				decryptPVCClaim = pvcClaim
				// inputURL is the in-pod absolute path the backup
				// wrote to (e.g. "/backups/<backup-name>"). Derive a
				// storage-relative prefix from the PVC mount path
				// the decrypt init container will use.
				decryptPVCPrefix = strings.TrimSuffix(strings.TrimPrefix(inputURL, backupPVCMountPath+"/"), "/")
			}
		}
		if pitrReq != nil {
			ds, err := pitrDumpSourceForBackup(&ref, profile, passphraseRef)
			if err != nil {
				return nil, wrapTokenFirst(fp+".source.backupRef", err)
			}
			dumpSrc = &ds
		}
		if s3Storage != nil {
			// The recorded destination is already expanded; escape it so
			// kubelet's $(VAR) expansion cannot change it again. A direct
			// source below keeps its one expansion.
			extraEnv = append(extraEnv,
				corev1.EnvVar{Name: "BLOODRAVEN_S3_BUCKET", Value: literalArtifactEnvValue(s3Storage.Bucket)},
			)
			if s3Storage.EndpointURL != "" {
				extraEnv = append(extraEnv, corev1.EnvVar{
					Name: "BLOODRAVEN_S3_ENDPOINT_OVERRIDE", Value: literalArtifactEnvValue(s3Storage.EndpointURL),
				})
			}
			if s3Storage.Region != "" {
				extraEnv = append(extraEnv, corev1.EnvVar{Name: "AWS_REGION", Value: literalArtifactEnvValue(s3Storage.Region)})
			}
			awsCredsSecret = s3Creds
		} else if pvcClaim != "" {
			// status.artifactStorage.location is the in-pod dump path the
			// backup Job used. For PVC-backed backups that path lives under
			// /backups, so the restore Job must mount the same claim there.
			extraVolumes = append(extraVolumes, corev1.Volume{
				Name: "restore-src",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: pvcClaim,
						ReadOnly:  true,
					},
				},
			})
			extraMounts = append(extraMounts, corev1.VolumeMount{
				Name: "restore-src", MountPath: backupPVCMountPath, ReadOnly: true,
			})
		}

	case src.S3 != nil:
		// One spelling of the prefix for loading, decryption and
		// dump-meta, the one the backup writer uses ("/prod" and "prod"
		// name the same keys, F036).
		s3Prefix := strings.Trim(src.S3.Prefix, "/")
		inputURL = mysqlShellDumpInput(s3Prefix, v1beta1.BackupStorageS3)
		extraEnv = append(extraEnv,
			corev1.EnvVar{Name: "BLOODRAVEN_S3_BUCKET", Value: src.S3.Bucket},
		)
		if src.S3.EndpointURL != "" {
			extraEnv = append(extraEnv, corev1.EnvVar{
				Name: "BLOODRAVEN_S3_ENDPOINT_OVERRIDE", Value: src.S3.EndpointURL,
			})
		}
		if src.S3.Region != "" {
			extraEnv = append(extraEnv, corev1.EnvVar{Name: "AWS_REGION", Value: src.S3.Region})
		}
		awsCredsSecret = src.S3.CredentialsSecretName

		if in.Decryption != nil && in.Decryption.PassphraseSecretKeyRef.Name != "" {
			ref := in.Decryption.PassphraseSecretKeyRef
			passphraseRef = &ref
			decryptSourceKind = "S3"
			decryptS3Bucket = src.S3.Bucket
			decryptS3EndpointOverride = src.S3.EndpointURL
			decryptS3Region = src.S3.Region
			decryptS3Prefix = s3Prefix
			decryptAWSCredsSecret = src.S3.CredentialsSecretName
		}
		if pitrReq != nil {
			dumpSrc = &pitrDumpSource{
				StorageType: v1beta1.BackupStorageS3, Prefix: s3Prefix,
				S3Bucket: src.S3.Bucket, S3EndpointURL: src.S3.EndpointURL, S3Region: src.S3.Region,
				AWSCredsSecret: src.S3.CredentialsSecretName, Passphrase: passphraseRef,
			}
		}

	case src.PVC != nil:
		claim := src.PVC.ClaimName
		if claim == "" {
			return nil, fmt.Errorf(
				"%s.source.pvc.claimName is required; the restore source PVC must be created out of band and populated with the dump; %s",
				fp, restoreSpecFix(fp, "source.pvc.claimName"))
		}
		if err := checkPVCSubPath(src.PVC.SubPath); err != nil {
			return nil, fmt.Errorf("%s.source.pvc: %w", fp, err)
		}
		mountPath := "/restore"
		sub := strings.TrimLeft(src.PVC.SubPath, "/")
		inputURL = mountPath
		if sub != "" {
			inputURL = mountPath + "/" + sub
		}
		extraVolumes = append(extraVolumes, corev1.Volume{
			Name: "restore-src",
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: claim,
					ReadOnly:  true,
				},
			},
		})
		extraMounts = append(extraMounts, corev1.VolumeMount{
			Name: "restore-src", MountPath: mountPath, ReadOnly: true,
		})

		if in.Decryption != nil && in.Decryption.PassphraseSecretKeyRef.Name != "" {
			ref := in.Decryption.PassphraseSecretKeyRef
			passphraseRef = &ref
			decryptSourceKind = "PVC"
			decryptPVCClaim = claim
			decryptPVCPrefix = strings.TrimPrefix(sub, "/")
		}
		if pitrReq != nil {
			dumpSrc = &pitrDumpSource{StorageType: v1beta1.BackupStoragePVC, Prefix: strings.Trim(sub, "/"), PVCClaim: claim, Passphrase: passphraseRef}
		}

	case src.GCS != nil || src.AzureBlob != nil:
		// One spelling of the prefix for downloading and dump-meta, as for
		// S3 (F036).
		access, prefix := objectAccessFor(src.GCS, src.AzureBlob)
		block := objectStorageField(access.Type)
		decryptObject, decryptObjectPrefix = &access, strings.Trim(prefix, "/")
		decryptObjectDirect = true
		decryptSourceKind = string(access.Type)
		if decryptObjectPrefix == "" {
			return nil, fmt.Errorf("%s.source.%s.prefix must name the dump's directory; %s", fp, block, restoreSpecFix(fp, "source."+block+".prefix"))
		}
		if err := identity.need(decryptObject, "the dump"); err != nil {
			return nil, fmt.Errorf("%s: %w", fp, err)
		}
		if in.Decryption != nil && in.Decryption.PassphraseSecretKeyRef.Name != "" {
			ref := in.Decryption.PassphraseSecretKeyRef
			passphraseRef = &ref
		}
		if pitrReq != nil {
			dumpSrc = &pitrDumpSource{StorageType: access.Type, Prefix: decryptObjectPrefix, Object: decryptObject, Passphrase: passphraseRef}
		}

	default:
		return nil, fmt.Errorf("%s.source must set backupRef, s3, pvc, gcs, or azureBlob", fp)
	}

	loadOptsJSON, err := restoreLoadOptionsJSON(fp, in)
	if err != nil {
		return nil, err
	}

	// PITR replay: dump-meta identifies the dump, pitr-download opens the
	// source archive, plans and stages the replay, and restore.py replays
	// and proves it. See buildRestorePITRFragments for the shape.
	if err := validateRestoreArchiveProfile(fg, in.PointInTime); err != nil {
		return nil, err
	}
	pitrFrags, err := buildRestorePITRFragmentsFor(fg, pitrReq)
	if err != nil {
		return nil, err
	}
	var dumpMeta *corev1.Container
	if pitrReq != nil {
		if dumpSrc == nil {
			return nil, fmt.Errorf("internal error: %s.pointInTime: no dump source rendered", fp)
		}
		container, volumes, err := buildDumpMetaInitContainer(fg, *dumpSrc)
		if err != nil {
			wrapped := wrapTokenFirst(fp+".pointInTime", err)
			if errors.Is(err, errDumpAtStoreRoot) {
				wrapped = withRestoreRemedy(wrapped, restoreRemedy(fp,
					"name the dump's directory in source.s3.prefix or source.pvc.subPath, or restore from the MysqlBackup with source.backupRef",
					fp+".source.s3.prefix or "+fp+".source.pvc.subPath naming the dump's directory, or with "+fp+".source.backupRef"))
			}
			return nil, wrapped
		}
		dumpMeta = &container
		extraVolumes = append(extraVolumes, volumes...)
		if dumpSrc.ExpectedSourceUID != "" {
			extraEnv = append(extraEnv, corev1.EnvVar{Name: "BLOODRAVEN_PITR_EXPECTED_SOURCE_UID", Value: string(dumpSrc.ExpectedSourceUID)})
		}
	}
	extraEnv = append(extraEnv, pitrFrags.MainEnv...)
	extraVolumes = append(extraVolumes, pitrFrags.PodVolumes...)
	extraMounts = append(extraMounts, pitrFrags.MainMounts...)

	labels := map[string]string{
		labelAppName:               "mysql-restore",
		labelInstance:              fg.Name,
		v1beta1.FailoverGroupLabel: fg.Name,
		v1beta1.SiteLabel:          targetSite,
		labelManagedBy:             managerName,
		v1beta1.ResourceLabel:      "restore",
	}
	if pitrFrags.KeySecretName != "" {
		// Correlation label (Δ18): a release of this archive's binding
		// sees the Job and refuses while it runs.
		labels[v1beta1.PITRKeySecretLabel] = pitrFrags.KeySecretName
	}

	env := []corev1.EnvVar{
		{Name: "BLOODRAVEN_MYSQL_HOST", Value: backupMySQLHost(fg, targetSite)},
		{Name: "BLOODRAVEN_INPUT_URL", Value: literalArtifactEnvValue(inputURL)},
		{Name: "BLOODRAVEN_LOAD_OPTIONS", Value: loadOptsJSON},
		// Disable mysqlsh load-progress tracking. Its default progressFile
		// is written beside the dump: that fails on every read-only local
		// source (source PVCs and the decrypted staging dir), and for an
		// unencrypted S3 source it puts restore state into the backup
		// prefix, where a later load of the same dump would resume from
		// it and skip data an in-place restore has just dropped. Keeping
		// restore state out of backup storage costs resume: a bootstrap
		// restore that fails part-way loads the whole dump again, so its
		// target has to be emptied first (documented on the restore page).
		{Name: "BLOODRAVEN_LOAD_PROGRESS_FILE", Value: ""},
		{Name: "BLOODRAVEN_MYSQL_CREDS_DIR", Value: backupCredsMountPath},
		{Name: "BLOODRAVEN_SOURCE_SIZE_BYTES", Value: strconv.FormatInt(sourceMeta.SourceSizeBytes, 10)},
		{Name: "BLOODRAVEN_SOURCE_GTID_EXECUTED", Value: sourceMeta.SourceGtidExecuted},
		{Name: "BLOODRAVEN_SOURCE_BINLOG_FILE", Value: sourceMeta.SourceBinlogFile},
		{Name: "BLOODRAVEN_SOURCE_BINLOG_POS", Value: strconv.FormatInt(sourceMeta.SourceBinlogPos, 10)},
		{Name: "HOME", Value: mysqlshHomeMountPath},
	}
	if fg.Spec.TLS != nil {
		env = append(env,
			corev1.EnvVar{Name: "BLOODRAVEN_TLS", Value: "1"},
			// Verifies both the mysqlsh session and the mysqlbinlog|mysql
			// PITR replay against the operator-mounted CA.
			corev1.EnvVar{Name: "BLOODRAVEN_TLS_CA_FILE", Value: mysqlTLSMountPath + "/ca.crt"},
		)
	}
	env = append(env, extraEnv...)
	env = append(env, in.ExtraEnv...)

	// MySQL creds mounted as files (mode 0400).
	volumes := []corev1.Volume{
		{
			Name: "mysql-creds",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  credsName,
					DefaultMode: ptr32(0o400),
				},
			},
		},
		{
			Name: "scripts",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: backupScriptsConfigMapName(fg.Name)},
				},
			},
		},
		{
			Name:         "mysqlsh-home",
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
		{
			Name:         "tmp",
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
	}
	mounts := []corev1.VolumeMount{
		{Name: "mysql-creds", MountPath: backupCredsMountPath, ReadOnly: true},
		{Name: "scripts", MountPath: backupScriptsMountPath, ReadOnly: true},
		{Name: "mysqlsh-home", MountPath: mysqlshHomeMountPath},
		{Name: "tmp", MountPath: tmpMountPath},
	}

	if awsCredsSecret != "" {
		volumes = append(volumes, corev1.Volume{
			Name: "aws-creds",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  awsCredsSecret,
					DefaultMode: ptr32(0o400),
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: "aws-creds", MountPath: backupAWSCredsMountPath, ReadOnly: true,
		})
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_AWS_CREDS_DIR", Value: backupAWSCredsMountPath})
	}

	volumes = append(volumes, extraVolumes...)
	mounts = append(mounts, extraMounts...)

	if fg.Spec.TLS != nil {
		volumes = append(volumes, corev1.Volume{
			Name: "tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: fg.Spec.TLS.SecretName},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: "tls", MountPath: "/etc/mysql/tls", ReadOnly: true,
		})
	}

	image := backupImage(fg)

	activeDeadline := int64(7200)
	backoff := int32(0)
	var (
		pullSecrets    []corev1.LocalObjectReference
		podSCSrc       *corev1.PodSecurityContext
		containerSCSrc *corev1.SecurityContext
	)
	if fg.Spec.Backup != nil {
		if fg.Spec.Backup.ActiveDeadlineSeconds > 0 {
			activeDeadline = fg.Spec.Backup.ActiveDeadlineSeconds
		}
		pullSecrets = fg.Spec.Backup.ImagePullSecrets
		podSCSrc = fg.Spec.Backup.PodSecurityContext
		containerSCSrc = fg.Spec.Backup.ContainerSecurityContext
	}
	podSC, containerSC := mergeSecurityContexts(fg.Spec.PlatformAssignsIDs(), podSCSrc, containerSCSrc)

	// Init order (§6.3): dump-meta → pitr-download → decrypt-download.
	var initContainers []corev1.Container
	if dumpMeta != nil {
		initContainers = append(initContainers, *dumpMeta)
	}
	if pitrFrags.InitContainer != nil {
		initContainers = append(initContainers, *pitrFrags.InitContainer)
	}
	if err := identity.need(pitrFrags.ObjectIdentity, "the PITR archive"); err != nil {
		return nil, fmt.Errorf("%s.pointInTime: %w", fp, err)
	}

	// -------- Decrypt init container + volume wiring -----------------
	//
	// When the source is encrypted we run `bloodraven decrypt-download`
	// as an additional init container. It downloads ciphertext from
	// S3 or the source PVC, decrypts into a shared emptyDir
	// (/restore-decrypted), and the main mysqlsh container then runs
	// loadDump against that local path instead of hitting storage
	// itself. This keeps the passphrase off the mysqlsh side and lets
	// mysqlsh's loadDump stay completely unaware of encryption.
	if passphraseRef != nil || decryptObject != nil {
		if operatorImageFromEnv == "" {
			return nil, fmt.Errorf("%s: operator image is not configured (SetOperatorImageDefaults); required for encrypted, GCS or Azure Blob restore", fp)
		}
		const decryptDir = "/restore-decrypted"
		decryptVolume := corev1.Volume{
			Name:         "restore-decrypted",
			VolumeSource: corev1.VolumeSource{EmptyDir: stagingEmptyDirSource(fg.Spec.Backup)},
		}
		decEnv := []corev1.EnvVar{
			{Name: "BLOODRAVEN_TARGET_DIR", Value: decryptDir},
			{Name: "BLOODRAVEN_STORAGE_TYPE", Value: decryptSourceKind},
		}
		decMounts := []corev1.VolumeMount{
			{Name: "restore-decrypted", MountPath: decryptDir},
		}
		var passphraseVolume *corev1.Volume
		if passphraseRef != nil {
			passphraseVolume = &corev1.Volume{
				Name: "backup-passphrase",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName:  passphraseRef.Name,
						DefaultMode: ptr32(0o400),
						Items: []corev1.KeyToPath{
							{
								Key:  passphraseRef.PassphraseSecretKeyOrDefault(),
								Path: backupPassphraseFileName,
							},
						},
					},
				},
			}
			decEnv = append(decEnv, corev1.EnvVar{Name: "BLOODRAVEN_BACKUP_PASSPHRASE_FILE", Value: backupPassphraseMountPath + "/" + backupPassphraseFileName})
			decMounts = append(decMounts, corev1.VolumeMount{Name: "backup-passphrase", MountPath: backupPassphraseMountPath, ReadOnly: true})
		} else {
			decEnv = append(decEnv, corev1.EnvVar{Name: "BLOODRAVEN_UPLOAD_PLAINTEXT", Value: "1"})
		}
		decMounts = append(decMounts, corev1.VolumeMount{Name: "tmp", MountPath: tmpMountPath})

		switch decryptSourceKind {
		case string(v1beta1.BackupStorageGCS), string(v1beta1.BackupStorageAzureBlob):
			if decryptObjectDirect {
				decEnv = append(decEnv, corev1.EnvVar{Name: "BLOODRAVEN_SOURCE_PREFIX", Value: decryptObjectPrefix})
				if passphraseRef == nil {
					decEnv = append(decEnv, corev1.EnvVar{Name: "BLOODRAVEN_DOWNLOAD_MANIFEST_OPTIONAL", Value: "1"})
				}
			} else {
				decEnv = append(decEnv, corev1.EnvVar{Name: "BLOODRAVEN_SOURCE_PREFIX", Value: literalArtifactEnvValue(decryptObjectPrefix)})
			}
			decEnv = append(decEnv, decryptObject.jobEnv()...)
			volumes = append(volumes, decryptObject.jobVolumes()...)
			decMounts = append(decMounts, decryptObject.jobMounts()...)
		case "S3":
			decEnv = append(decEnv,
				corev1.EnvVar{Name: "BLOODRAVEN_SOURCE_PREFIX", Value: literalArtifactEnvValue(decryptS3Prefix)},
				corev1.EnvVar{Name: "BLOODRAVEN_S3_BUCKET", Value: decryptS3Bucket},
			)
			if decryptS3EndpointOverride != "" {
				decEnv = append(decEnv, corev1.EnvVar{
					Name: "BLOODRAVEN_S3_ENDPOINT_OVERRIDE", Value: decryptS3EndpointOverride,
				})
			}
			if decryptS3Region != "" {
				decEnv = append(decEnv, corev1.EnvVar{Name: "AWS_REGION", Value: decryptS3Region})
			}
			if decryptAWSCredsSecret != "" {
				// The init container reads the AWS creds from the same
				// volume that the main container would have used, so
				// no extra volume is needed — we just add the mount on
				// the init side. The main-container mount is dropped
				// below together with the S3 env.
				decMounts = append(decMounts, corev1.VolumeMount{
					Name: "aws-creds", MountPath: backupAWSCredsMountPath, ReadOnly: true,
				})
				decEnv = append(decEnv, corev1.EnvVar{
					Name: "BLOODRAVEN_AWS_CREDS_DIR", Value: backupAWSCredsMountPath,
				})
			}
		case "PVC":
			// Mount the source PVC read-only into the init container
			// under a dedicated path so the decrypt step doesn't
			// confuse filepath resolution with the mysqlsh restore-src
			// mount.
			const decPVCMount = "/restore-src-encrypted"
			volumes = append(volumes, corev1.Volume{
				Name: "decrypt-src",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: decryptPVCClaim,
						ReadOnly:  true,
					},
				},
			})
			decMounts = append(decMounts, corev1.VolumeMount{
				Name: "decrypt-src", MountPath: decPVCMount, ReadOnly: true,
			})
			decEnv = append(decEnv,
				corev1.EnvVar{Name: "BLOODRAVEN_PVC_MOUNT_PATH", Value: decPVCMount},
				corev1.EnvVar{Name: "BLOODRAVEN_SOURCE_PREFIX", Value: literalArtifactEnvValue(decryptPVCPrefix)},
			)
		default:
			return nil, fmt.Errorf("%s: decryption is set but source storage kind is empty", fp)
		}

		_, initSC := mergeSecurityContexts(false, nil, nil)
		var initBackupSrc *backupResourcesSource
		if fg.Spec.Backup != nil {
			initBackupSrc = &backupResourcesSource{Resources: fg.Spec.Backup.Resources}
		}
		initResources := effectiveBackupResources(initBackupSrc, defaultInitContainerResources())
		initContainers = append(initContainers, corev1.Container{
			Name:                     "decrypt-download",
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			Image:                    operatorImageFromEnv,
			Command:                  operatorCommand("decrypt-download"),
			Env:                      decEnv,
			Resources:                initResources,
			VolumeMounts:             decMounts,
			SecurityContext:          initSC,
		})

		// Rewire the main mysqlsh container to read the decrypted
		// staging dir. Drop any storage-env that would have pointed
		// loadDump at the encrypted source, including the aws-creds
		// mount on the main container (mysqlsh reads local files now).
		newEnv := env[:0]
		for _, e := range env {
			switch e.Name {
			case "BLOODRAVEN_S3_BUCKET",
				"BLOODRAVEN_S3_ENDPOINT_OVERRIDE",
				"AWS_REGION",
				"BLOODRAVEN_AWS_CREDS_DIR":
				continue
			case "BLOODRAVEN_INPUT_URL":
				newEnv = append(newEnv, corev1.EnvVar{
					Name:  "BLOODRAVEN_INPUT_URL",
					Value: decryptDir,
				})
				continue
			}
			newEnv = append(newEnv, e)
		}
		env = newEnv

		// Drop restore-src from the main container mounts; it is no
		// longer the mysqlsh source. aws-creds stays on the pod
		// volumes list (the init container uses it) but we remove it
		// from the main container's mounts since mysqlsh no longer
		// needs S3 auth.
		mounts = filterOutMountByName(mounts, "restore-src")
		mounts = filterOutMountByName(mounts, "aws-creds")

		// Attach the decrypted staging volume + passphrase Secret.
		volumes = append(volumes, decryptVolume)
		if passphraseVolume != nil {
			volumes = append(volumes, *passphraseVolume)
		}
		mounts = append(mounts, corev1.VolumeMount{
			Name: "restore-decrypted", MountPath: decryptDir, ReadOnly: true,
		})
	}

	jobName := in.JobName
	if jobName == "" {
		jobName = restoreJobName(fg.Name, targetSite)
	}
	// Main mysqlsh container resources flow through from
	// spec.backup.resources when set; otherwise the helper returns the
	// defaultRestoreResources() floor (100m/128Mi) so the Job is admitted
	// on LimitRange-gated clusters even during a fresh-deploy bootstrap
	// when spec.backup is unset.
	var mainBackupSrc *backupResourcesSource
	if fg.Spec.Backup != nil {
		mainBackupSrc = &backupResourcesSource{Resources: fg.Spec.Backup.Resources}
	}
	mainResources := effectiveBackupResources(mainBackupSrc, defaultRestoreResources())

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: fg.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			ActiveDeadlineSeconds: &activeDeadline,
			BackoffLimit:          &backoff,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					RestartPolicy:    corev1.RestartPolicyNever,
					ImagePullSecrets: pullSecrets,
					SecurityContext:  podSC,
					// Restore Jobs (bootstrap and in-place) run mysqlsh
					// loadDump and the optional decrypt/pitr-download
					// init containers; none of them talk to the
					// Kubernetes API.
					AutomountServiceAccountToken: boolPtr(false),
					// A restore loads into the target site over its Service.
					// Evicting it mid-load because a failover tainted its
					// node would leave a half-dropped or half-loaded schema;
					// let it finish or fail on its own instead.
					Tolerations:    groupReadOnlyTolerations(fg),
					InitContainers: initContainers,
					Containers: []corev1.Container{
						{
							Name: backupJobContainerName,
							// restore.py writes its PITR verdict and refusals here;
							// other failures fall back to the log tail.
							TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
							Image:                    image,
							Command:                  mysqlshScriptCommand("restore.py"),
							Env:                      env,
							Resources:                mainResources,
							VolumeMounts:             mounts,
							SecurityContext:          containerSC,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
	identity.apply(&job.Spec.Template)
	if sourceBackupUID != "" {
		// The Job is created only once the restore holds exactly this
		// backup (holdRestoreBackup).
		job.Annotations = map[string]string{v1beta1.RestoreBackupUIDAnnotation: sourceBackupUID}
	}
	setTerminationMessageLimit(&job.Spec.Template.Spec)
	return job, nil
}

// terminationMessageLimitEnv tells restore.py and verify.sh how many bytes
// of the main container's termination message the kubelet keeps, so the
// PITR verdict is built to fit rather than cut (review F040).
const terminationMessageLimitEnv = "BLOODRAVEN_TERMINATION_MESSAGE_LIMIT"

// setTerminationMessageLimit renders terminationMessageLimitEnv on the
// pod's main container: the kubelet divides 12 KiB of termination messages
// evenly among a pod's containers, init containers included, and keeps at
// most 4 KiB of each.
func setTerminationMessageLimit(spec *corev1.PodSpec) {
	n := len(spec.InitContainers) + len(spec.Containers)
	if n == 0 {
		return
	}
	limit := min(4096, 12288/n)
	for i := range spec.Containers {
		if spec.Containers[i].Name == backupJobContainerName {
			spec.Containers[i].Env = append(spec.Containers[i].Env, corev1.EnvVar{Name: terminationMessageLimitEnv, Value: strconv.Itoa(limit)})
		}
	}
}

func sameRestoreJob(previous *v1beta1.RestoreStatus, job *batchv1.Job) bool {
	if previous == nil || previous.JobName != job.Name {
		return false
	}
	if previous.JobUID != "" && job.UID != "" {
		return previous.JobUID == string(job.UID)
	}
	return job.CreationTimestamp.IsZero() || (previous.CompletionTime != nil && !job.CreationTimestamp.After(previous.CompletionTime.Time))
}
