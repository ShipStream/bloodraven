package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

var (
	errHoldBackupGone        = errors.New("backup is gone")
	errHoldBackupReplaced    = errors.New("backup was replaced by another object with the same name")
	errHoldBackupTerminating = errors.New("backup is being deleted")
)

func verificationHoldKey(v *v1beta1.MysqlBackupVerification) string {
	return v1beta1.VerificationHoldAnnotationPrefix + string(v.UID)
}

// BackupHasVerificationHold reports whether any verification hold is
// recorded on the backup, live or not. The PITR cutoff uses it to keep the
// binlog coverage of a backup that is being deleted while it is read.
func BackupHasVerificationHold(b *v1beta1.MysqlBackup) bool {
	for key := range b.Annotations {
		if strings.HasPrefix(key, v1beta1.VerificationHoldAnnotationPrefix) {
			return true
		}
	}
	return false
}

// verificationExecutionStopped reports whether nothing of the verification
// named name can still read its backup, and no pod labelled with the
// verification is pending or running. Pods are checked directly because Job
// status counters are updated asynchronously.
//
// With requireGone (a verification being deleted) the Job must be gone: a
// Job under foreground deletion can still have a pod creation in flight.
// Otherwise the Job may remain if it carries an explicit Complete or Failed
// condition, after which the Job controller starts no pods.
func verificationExecutionStopped(ctx context.Context, reader client.Reader, namespace, name string, requireGone bool) (bool, error) {
	var job batchv1.Job
	jobErr := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: verificationJobName(name)}, &job)
	switch {
	case apierrors.IsNotFound(jobErr):
	case jobErr != nil:
		return false, fmt.Errorf("get verification job: %w", jobErr)
	case requireGone || !jobFinished(&job):
		return false, nil
	}
	var pods corev1.PodList
	if err := reader.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{v1beta1.MysqlBackupVerificationLabel: name}); err != nil {
		return false, fmt.Errorf("list verification pods: %w", err)
	}
	for i := range pods.Items {
		if phase := pods.Items[i].Status.Phase; phase != corev1.PodSucceeded && phase != corev1.PodFailed {
			return false, nil
		}
	}
	return true, nil
}

// jobFinished reports an explicit terminal Job condition. The counter
// fallback in jobPhase is not enough to know no pod will start.
func jobFinished(job *batchv1.Job) bool {
	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// verificationReading reports whether v may still read its backup. A live,
// non-terminal verification always may, even before its Job exists; a
// terminal or deleted one may until its execution has stopped.
func verificationReading(ctx context.Context, reader client.Reader, v *v1beta1.MysqlBackupVerification) (bool, error) {
	if v.DeletionTimestamp.IsZero() && !verificationTerminal(v.Status.Phase) {
		return true, nil
	}
	stopped, err := verificationExecutionStopped(ctx, reader, v.Namespace, v.Name, !v.DeletionTimestamp.IsZero())
	return !stopped, err
}

// The kinds of artifactReader.
const (
	readerVerification = "verification"
	readerRestore      = "restore"
)

// artifactReader identifies a verification, or a group whose restore
// (initFromBackup or restoreInPlace), that may still read a backup. For a
// restore, Name and UID are the restoring group's; UID is empty when only
// a stamped hold names the group (it is gone, or its status moved on).
type artifactReader struct {
	Kind string
	Name string
	UID  string
}

// holdLive reports whether the hold recorded for verification name/uid
// still protects the backup. A holder that exists is live while it may be
// reading; a holder that is gone (or was replaced by a same-name successor)
// is live only while pods under that name still run.
func holdLive(ctx context.Context, reader client.Reader, namespace, uid, name string) (bool, error) {
	var v v1beta1.MysqlBackupVerification
	err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &v)
	switch {
	case err == nil && string(v.UID) == uid:
		return verificationReading(ctx, reader, &v)
	case err == nil || apierrors.IsNotFound(err):
		stopped, serr := verificationExecutionStopped(ctx, reader, namespace, name, false)
		return !stopped, serr
	default:
		return false, fmt.Errorf("get verification %s: %w", name, err)
	}
}

// artifactReaders returns the names of the verifications, and of the
// groups whose restore, may still be reading the backup's artifact. See
// artifactReaderRefs.
func artifactReaders(ctx context.Context, reader client.Reader, backup *v1beta1.MysqlBackup) ([]string, error) {
	refs, err := artifactReaderRefs(ctx, reader, backup)
	if err != nil {
		return nil, err
	}
	return readerNames(refs), nil
}

func readerNames(refs []artifactReader) []string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.Name)
	}
	return names
}

func readerUIDs(refs []artifactReader) []string {
	uids := make([]string, 0, len(refs))
	for _, ref := range refs {
		uids = append(uids, ref.UID)
	}
	return uids
}

// artifactReaderRefs returns the verifications and the restoring groups
// that may still be reading the backup's artifact, read through the
// uncached reader, verifications first, each sorted by name. Any API error
// is returned so that callers fail closed.
//
// It honours stamped holds and also scans verifications and failover
// groups directly, which covers runs started by an operator that did not
// stamp holds and the window before a new one stamps.
func artifactReaderRefs(ctx context.Context, reader client.Reader, backup *v1beta1.MysqlBackup) ([]artifactReader, error) {
	return NewBackupReadChecker(reader).readers(ctx, backup)
}

// artifactReaderRefsFromList is artifactReaderRefs with the namespace's
// verifications and failover groups already listed, so several backups
// share one List of each.
func artifactReaderRefsFromList(ctx context.Context, reader client.Reader, backup *v1beta1.MysqlBackup, list *v1beta1.MysqlBackupVerificationList, groups *v1beta1.MysqlFailoverGroupList) ([]artifactReader, error) {
	readers := map[string]string{}
	restores := map[string]string{}
	seen := map[types.UID]bool{}
	// An unpinned verification only ever pins a live Succeeded backup
	// (resolveBackup skips Terminating ones and stampVerificationHold
	// refuses them), so it is a prospective reader of nothing else. The
	// same holds for a restore that has no Job yet (holdRestoreBackup).
	pickable := backup.DeletionTimestamp.IsZero() && backup.Status.Phase == v1beta1.BackupPhaseSucceeded
	for key, name := range backup.Annotations {
		if holdID, ok := strings.CutPrefix(key, v1beta1.RestoreHoldAnnotationPrefix); ok {
			// The value is the restoring group's name.
			live, err := restoreHoldLive(ctx, reader, backup, holdID, name)
			if err != nil {
				return nil, err
			}
			if live {
				restores[name] = ""
			}
			continue
		}
		uid, ok := strings.CutPrefix(key, v1beta1.VerificationHoldAnnotationPrefix)
		if !ok {
			continue
		}
		seen[types.UID(uid)] = true
		live, err := holdLive(ctx, reader, backup.Namespace, uid, name)
		if err != nil {
			return nil, err
		}
		if live {
			readers[name] = uid
		}
	}

	for i := range list.Items {
		v := &list.Items[i]
		if _, found := readers[v.Name]; found || seen[v.UID] {
			continue
		}
		switch ref := v.Status.BackupRef; {
		case ref != nil && ref.UID == string(backup.UID):
			reading, err := verificationReading(ctx, reader, v)
			if err != nil {
				return nil, err
			}
			if reading {
				readers[v.Name] = string(v.UID)
			}
		case ref == nil && pickable && v.DeletionTimestamp.IsZero() && !verificationTerminal(v.Status.Phase) &&
			v.Spec.FailoverGroupRef.Name == backup.Spec.FailoverGroupRef.Name &&
			v.Spec.ProfileName == backup.Spec.ProfileName &&
			(v.Spec.BackupRef == nil || v.Spec.BackupRef.Name == "" || v.Spec.BackupRef.Name == backup.Name):
			// Not yet pinned: it may pick this backup.
			readers[v.Name] = string(v.UID)
		}
	}

	// Restores: a group whose initFromBackup or restoreInPlace is not
	// terminal and resolves to this backup (groupRestoreReads). The group
	// need not be the one the backup belongs to.
	for i := range groups.Items {
		fg := &groups.Items[i]
		if _, held := restores[fg.Name]; held || groupRestoreReads(fg, backup, pickable) {
			restores[fg.Name] = string(fg.UID)
		}
	}
	return sortedReaders(readers, restores), nil
}

// deadHoldKeys returns the hold annotations on the backup whose holder can
// no longer read it (for example a verification whose finalizer was
// removed by hand, or a restore of a group that was deleted). They would
// otherwise keep the PITR cutoff pinned. With prefixes, only holds of
// those kinds are looked at.
func deadHoldKeys(ctx context.Context, reader client.Reader, backup *v1beta1.MysqlBackup, prefixes ...string) ([]string, error) {
	var dead []string
	for key, value := range backup.Annotations {
		if len(prefixes) > 0 && !slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(key, p) }) {
			continue
		}
		hold, live, err := readHoldLive(ctx, reader, backup, key, value)
		if err != nil {
			return nil, err
		}
		if hold && !live {
			dead = append(dead, key)
		}
	}
	sort.Strings(dead)
	return dead, nil
}

// stripDeadHolds removes dead holds from a backup being deleted, with an
// optimistic lock so a hold stamped concurrently is never dropped. done is
// false when the patch lost a race and the caller should look again.
func (r *MysqlBackupReconciler) stripDeadHolds(ctx context.Context, backup *v1beta1.MysqlBackup) (done bool, err error) {
	dead, err := deadHoldKeys(ctx, r.apiReader(), backup)
	if err != nil || len(dead) == 0 {
		return err == nil, err
	}
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	for _, key := range dead {
		delete(backup.Annotations, key)
	}
	if err := r.Patch(ctx, backup, patch); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil
		}
		return false, fmt.Errorf("remove dead holds: %w", err)
	}
	// One line per kind: the verification line's fields are a log contract.
	var verifications, restores []string
	for _, key := range dead {
		if strings.HasPrefix(key, v1beta1.RestoreHoldAnnotationPrefix) {
			restores = append(restores, key)
		} else {
			verifications = append(verifications, key)
		}
	}
	if len(verifications) > 0 {
		log.FromContext(ctx).Info("removed dead verification holds", "namespace", backup.Namespace, "backup", backup.Name, "holds", verifications)
	}
	if len(restores) > 0 {
		log.FromContext(ctx).Info("removed dead restore holds", "namespace", backup.Namespace, "backup", backup.Name, "holds", restores)
	}
	return true, nil
}

// BackupReadChecker answers whether verifications or restores may still
// be reading backups, through an (uncached) reader. It lists each
// namespace's verifications and failover groups once (a restore reads a
// backup of its own namespace only: source.backupRef is a local
// reference), so checking many backups costs one List of each plus the
// reads for the holders that reference them. API errors are returned so
// that callers fail closed.
type BackupReadChecker struct {
	reader client.Reader
	lists  map[string]*v1beta1.MysqlBackupVerificationList
	groups map[string]*v1beta1.MysqlFailoverGroupList
}

// NewBackupReadChecker returns a checker for one decision (one request).
func NewBackupReadChecker(reader client.Reader) *BackupReadChecker {
	return &BackupReadChecker{
		reader: reader,
		lists:  map[string]*v1beta1.MysqlBackupVerificationList{},
		groups: map[string]*v1beta1.MysqlFailoverGroupList{},
	}
}

// BeingRead reports whether any verification or restore may still read
// the backup.
func (c *BackupReadChecker) BeingRead(ctx context.Context, backup *v1beta1.MysqlBackup) (bool, error) {
	readers, err := c.readers(ctx, backup)
	return len(readers) > 0, err
}

// readers returns the verifications and the restoring groups that may
// still read the backup.
func (c *BackupReadChecker) readers(ctx context.Context, backup *v1beta1.MysqlBackup) ([]artifactReader, error) {
	list, ok := c.lists[backup.Namespace]
	if !ok {
		list = &v1beta1.MysqlBackupVerificationList{}
		if err := c.reader.List(ctx, list, client.InNamespace(backup.Namespace)); err != nil {
			return nil, fmt.Errorf("list verifications: %w", err)
		}
		c.lists[backup.Namespace] = list
	}
	groups, ok := c.groups[backup.Namespace]
	if !ok {
		groups = &v1beta1.MysqlFailoverGroupList{}
		if err := c.reader.List(ctx, groups, client.InNamespace(backup.Namespace)); err != nil {
			return nil, fmt.Errorf("list failover groups: %w", err)
		}
		c.groups[backup.Namespace] = groups
	}
	return artifactReaderRefsFromList(ctx, c.reader, backup, list, groups)
}

// stampVerificationHold records v's hold on its pinned backup. The patch
// carries the backup's resourceVersion, so it fails with a Conflict if the
// backup changed (including being marked for deletion) since it was read.
// allowTerminating is set for a verification that is already running: its
// hold still defers artifact cleanup and keeps the PITR coverage.
func (r *MysqlBackupVerificationReconciler) stampVerificationHold(ctx context.Context, v *v1beta1.MysqlBackupVerification, allowTerminating bool) error {
	ref := v.Status.BackupRef
	if ref == nil || ref.Name == "" {
		return nil
	}
	var backup v1beta1.MysqlBackup
	if err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: v.Namespace, Name: ref.Name}, &backup); err != nil {
		if apierrors.IsNotFound(err) {
			return errHoldBackupGone
		}
		return fmt.Errorf("get pinned backup: %w", err)
	}
	if ref.UID != "" && string(backup.UID) != ref.UID {
		return errHoldBackupReplaced
	}
	if !allowTerminating && !backup.DeletionTimestamp.IsZero() {
		return errHoldBackupTerminating
	}
	key := verificationHoldKey(v)
	if backup.Annotations[key] == v.Name {
		return nil
	}
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if backup.Annotations == nil {
		backup.Annotations = map[string]string{}
	}
	backup.Annotations[key] = v.Name
	if err := r.Patch(ctx, &backup, patch); err != nil {
		if apierrors.IsNotFound(err) {
			return errHoldBackupGone
		}
		return fmt.Errorf("stamp verification hold: %w", err)
	}
	return nil
}

// launchHoldConfirmed re-reads the pinned backup right before the Job is
// created: it must be the pinned object, not being deleted, and carry v's
// hold. Returns a reason for refusing the launch, or "".
func (r *MysqlBackupVerificationReconciler) launchHoldConfirmed(ctx context.Context, v *v1beta1.MysqlBackupVerification) (string, error) {
	ref := v.Status.BackupRef
	var backup v1beta1.MysqlBackup
	if err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: v.Namespace, Name: ref.Name}, &backup); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("pinned backup %q is gone", ref.Name), nil
		}
		return "", fmt.Errorf("get pinned backup: %w", err)
	}
	switch {
	case string(backup.UID) != ref.UID:
		return fmt.Sprintf("pinned backup %q was replaced", ref.Name), nil
	case !backup.DeletionTimestamp.IsZero():
		return fmt.Sprintf("pinned backup %q is being deleted", ref.Name), nil
	case backup.Annotations[verificationHoldKey(v)] != v.Name:
		return fmt.Sprintf("pinned backup %q does not carry this verification's hold", ref.Name), nil
	}
	return "", nil
}

// releaseVerificationHold removes v's hold from its pinned backup once v's
// execution has stopped. done is false while readers may still run.
func (r *MysqlBackupVerificationReconciler) releaseVerificationHold(ctx context.Context, v *v1beta1.MysqlBackupVerification) (done bool, err error) {
	// The PITR archive key snapshot hold (K9) goes with the backup hold,
	// under the same "execution stopped" rule.
	if done, err := r.releaseKeySnapshotHoldsIfStopped(ctx, v); err != nil || !done {
		return false, err
	}
	ref := v.Status.BackupRef
	if ref == nil || ref.Name == "" {
		return true, nil
	}
	var backup v1beta1.MysqlBackup
	if err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: v.Namespace, Name: ref.Name}, &backup); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("get pinned backup: %w", err)
	}
	key := verificationHoldKey(v)
	if _, held := backup.Annotations[key]; !held {
		return true, nil
	}
	stopped, err := verificationExecutionStopped(ctx, r.apiReader(), v.Namespace, v.Name, !v.DeletionTimestamp.IsZero())
	if err != nil || !stopped {
		return false, err
	}
	patch := client.MergeFromWithOptions(backup.DeepCopy(), client.MergeFromWithOptimisticLock{})
	delete(backup.Annotations, key)
	if err := r.Patch(ctx, &backup, patch); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("release verification hold: %w", err)
	}
	return true, nil
}

func (r *MysqlBackupVerificationReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *MysqlBackupReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// deleteUnreadBackup deletes a retention victim unless a verification or
// a restore may still be reading it. It re-reads the victim uncached,
// refuses to act on a same-name replacement, and deletes with UID and
// resourceVersion preconditions so a hold stamped after the read wins.
// checker is shared across one prune pass so the namespace's verifications
// and failover groups are listed once; a verification or restore that pins
// after that List must stamp a hold (bumping the resourceVersion) before
// it reads, so the precondition still protects it.
func (r *MysqlBackupReconciler) deleteUnreadBackup(ctx context.Context, victim *v1beta1.MysqlBackup, checker *BackupReadChecker) error {
	var fresh v1beta1.MysqlBackup
	if err := r.apiReader().Get(ctx, client.ObjectKeyFromObject(victim), &fresh); err != nil {
		return client.IgnoreNotFound(err)
	}
	// A Keep set after the cached List wins: the precondition below
	// carries the resourceVersion read here.
	if fresh.UID != victim.UID || !fresh.DeletionTimestamp.IsZero() || fresh.Status.Phase != v1beta1.BackupPhaseSucceeded || fresh.KeptByPolicy() {
		return nil
	}
	readers, err := checker.readers(ctx, &fresh)
	if err != nil {
		return fmt.Errorf("check readers of backup %s: %w", fresh.Name, err)
	}
	if len(readers) > 0 {
		// One line per kind: the verification line's fields are a log
		// contract.
		verifications, restores := splitReaders(readers)
		if len(verifications) > 0 {
			log.FromContext(ctx).Info("backup prune held by verification",
				"namespace", fresh.Namespace, "backup", fresh.Name, "backupUID", string(fresh.UID),
				"fg", fresh.Spec.FailoverGroupRef.Name, "profile", fresh.Spec.ProfileName,
				"verifications", readerNames(verifications), "verificationUIDs", readerUIDs(verifications))
		}
		if len(restores) > 0 {
			log.FromContext(ctx).Info("backup prune held by restore",
				"namespace", fresh.Namespace, "backup", fresh.Name, "backupUID", string(fresh.UID),
				"fg", fresh.Spec.FailoverGroupRef.Name, "profile", fresh.Spec.ProfileName,
				"restoreGroups", readerNames(restores))
		}
		r.Recorder.Eventf(&fresh, corev1.EventTypeNormal, v1beta1.EventRetentionDeferred,
			"retention keeps this backup while %s may be reading it", describeReaders(readers))
		return nil
	}
	uid, rv := fresh.UID, fresh.ResourceVersion
	err = r.Delete(ctx, &fresh, client.Preconditions{UID: &uid, ResourceVersion: &rv})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete old succeeded backup %s: %w", fresh.Name, err)
	}
	return nil
}

// errHoldKeySnapshotGone is stampPITRKeySnapshotHold's error when the read
// binding's key snapshot is gone (released, or deleted by hand): the
// verification waits until the binding is ready again (row 28a).
var errHoldKeySnapshotGone = errors.New("PITR archive key snapshot is gone")

// stampPITRKeySnapshotHold records v's hold on the PITR archive key
// snapshot its Job will mount (K9, §4.3), with the same optimistic lock
// stampVerificationHold uses on the backup: a release that read the
// snapshot before this stamp deletes it with a stale resourceVersion and
// fails, and a release that deleted it first makes this stamp fail with
// errHoldKeySnapshotGone. Only an archive key snapshot of v's group is
// stamped.
func (r *MysqlBackupVerificationReconciler) stampPITRKeySnapshotHold(ctx context.Context, v *v1beta1.MysqlBackupVerification, fg *v1beta1.MysqlFailoverGroup, name string) error {
	var snap corev1.Secret
	if err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: v.Namespace, Name: name}, &snap); err != nil {
		if apierrors.IsNotFound(err) {
			return errHoldKeySnapshotGone
		}
		return fmt.Errorf("get PITR key snapshot: %w", err)
	}
	if snap.Labels[labelAppName] != appNamePITRKeySnapshot || snap.Labels[v1beta1.FailoverGroupUIDLabel] != string(fg.UID) {
		return fmt.Errorf("Secret %s is not an archive key snapshot of group %s", name, fg.Name)
	}
	if !snap.DeletionTimestamp.IsZero() {
		return errHoldKeySnapshotGone
	}
	key := verificationHoldKey(v)
	if snap.Annotations[key] == v.Name {
		return nil
	}
	patch := client.MergeFromWithOptions(snap.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if snap.Annotations == nil {
		snap.Annotations = map[string]string{}
	}
	snap.Annotations[key] = v.Name
	if err := r.Patch(ctx, &snap, patch); err != nil {
		if apierrors.IsNotFound(err) {
			return errHoldKeySnapshotGone
		}
		return fmt.Errorf("stamp verification hold on PITR key snapshot: %w", err)
	}
	return nil
}

// pitrKeySnapshotHoldConfirmed re-reads the key snapshot right before the
// Job is created: it must exist and carry v's hold. Returns a reason for
// waiting, or "".
func (r *MysqlBackupVerificationReconciler) pitrKeySnapshotHoldConfirmed(ctx context.Context, v *v1beta1.MysqlBackupVerification, name string) (string, error) {
	var snap corev1.Secret
	if err := r.apiReader().Get(ctx, types.NamespacedName{Namespace: v.Namespace, Name: name}, &snap); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("PITR archive key snapshot %q is gone", name), nil
		}
		return "", fmt.Errorf("get PITR key snapshot: %w", err)
	}
	switch {
	case !snap.DeletionTimestamp.IsZero():
		return fmt.Sprintf("PITR archive key snapshot %q is being deleted", name), nil
	case snap.Annotations[verificationHoldKey(v)] != v.Name:
		return fmt.Sprintf("PITR archive key snapshot %q does not carry this verification's hold", name), nil
	}
	return "", nil
}

// releaseKeySnapshotHoldsIfStopped removes v's hold from every archive key
// snapshot in its namespace that carries it, once v's execution has
// stopped. Listing by label covers a snapshot whose name v's status never
// recorded. done is false while readers may still run.
func (r *MysqlBackupVerificationReconciler) releaseKeySnapshotHoldsIfStopped(ctx context.Context, v *v1beta1.MysqlBackupVerification) (bool, error) {
	var list corev1.SecretList
	if err := r.apiReader().List(ctx, &list, client.InNamespace(v.Namespace),
		client.MatchingLabels{labelAppName: appNamePITRKeySnapshot}); err != nil {
		return false, fmt.Errorf("list PITR key snapshots: %w", err)
	}
	held := false
	for i := range list.Items {
		if _, ok := list.Items[i].Annotations[verificationHoldKey(v)]; ok {
			held = true
			break
		}
	}
	if !held {
		return true, nil
	}
	stopped, err := verificationExecutionStopped(ctx, r.apiReader(), v.Namespace, v.Name, !v.DeletionTimestamp.IsZero())
	if err != nil || !stopped {
		return false, err
	}
	key := verificationHoldKey(v)
	for i := range list.Items {
		snap := &list.Items[i]
		if _, held := snap.Annotations[key]; !held {
			continue
		}
		patch := client.MergeFromWithOptions(snap.DeepCopy(), client.MergeFromWithOptimisticLock{})
		delete(snap.Annotations, key)
		if err := r.Patch(ctx, snap, patch); err != nil && !apierrors.IsNotFound(err) {
			return false, fmt.Errorf("release verification hold on PITR key snapshot %s: %w", snap.Name, err)
		}
	}
	return true, nil
}
