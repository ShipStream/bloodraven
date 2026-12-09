package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// syncKeptPastRetention writes KeptPastRetention on the finished backups
// of one profile (all, already filtered by pruneRetention): on each backup
// whose spec.retentionPolicy is Keep, whether the profile's retention would
// delete it without the Keep; on every other backup, its removal. It
// writes only a condition that changed, so a pass that changes nothing
// writes nothing, and records the KeptPastRetention Event when the
// condition turns True. A write that conflicts is skipped: the write that
// won reconciles the backup, which runs another pass.
func (r *MysqlBackupReconciler) syncKeptPastRetention(ctx context.Context, all []v1beta1.MysqlBackup, policy backupRetentionPolicy, profile string, scheduleLatest map[string]bool) error {
	for i := range all {
		b := &all[i]
		if b.Status.Phase != v1beta1.BackupPhaseSucceeded && b.Status.Phase != v1beta1.BackupPhaseFailed {
			continue
		}
		current := apiMeta.FindStatusCondition(b.Status.Conditions, v1beta1.ConditionKeptPastRetention)
		var want *metav1.Condition
		if b.KeptByPolicy() {
			want = keptPastRetentionCondition(b, all, policy, profile, scheduleLatest)
		}
		if want == nil && current == nil {
			continue
		}
		if want != nil && current != nil && current.Status == want.Status && current.Reason == want.Reason &&
			current.Message == want.Message && current.ObservedGeneration == want.ObservedGeneration {
			continue
		}
		turnedTrue := want != nil && want.Status == metav1.ConditionTrue && (current == nil || current.Status != metav1.ConditionTrue)
		patched := b.DeepCopy()
		patch := client.MergeFromWithOptions(b.DeepCopy(), client.MergeFromWithOptimisticLock{})
		if want == nil {
			apiMeta.RemoveStatusCondition(&patched.Status.Conditions, v1beta1.ConditionKeptPastRetention)
		} else {
			setCondition(&patched.Status.Conditions, *want)
		}
		if err := r.Status().Patch(ctx, patched, patch); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("write %s on backup %s: %w", v1beta1.ConditionKeptPastRetention, b.Name, err)
		}
		if turnedTrue {
			r.Recorder.Event(patched, corev1.EventTypeNormal, v1beta1.EventKeptPastRetention, want.Message)
		}
	}
	return nil
}

// keptPastRetentionCondition is the KeptPastRetention condition of b, a
// finished backup whose retentionPolicy is Keep, among all (the profile's
// backups): True when the rules pruneSuccessful or pruneFailed apply to
// the backups under the profile's retention would delete b if it were one
// of them. It ranks b by its completion time against those backups only,
// as pruneSuccessful and pruneFailed would after a change to Profile.
// terminalRetentionGrace is ignored: it only delays a deletion.
func keptPastRetentionCondition(b *v1beta1.MysqlBackup, all []v1beta1.MysqlBackup, policy backupRetentionPolicy, profile string, scheduleLatest map[string]bool) *metav1.Condition {
	deleted, rules := retentionWouldDelete(b, all, policy, profile, scheduleLatest)
	c := &metav1.Condition{
		Type:               v1beta1.ConditionKeptPastRetention,
		ObservedGeneration: b.Generation,
		LastTransitionTime: metav1.Now(),
	}
	if !deleted {
		c.Status, c.Reason = metav1.ConditionFalse, v1beta1.ReasonWithinRetention
		c.Message = rules + " keeps this backup as well"
		return c
	}
	c.Status, c.Reason = metav1.ConditionTrue, v1beta1.ReasonRetentionPolicyKeep
	c.Message = rules + " would delete this backup; spec.retentionPolicy Keep keeps it. Setting retentionPolicy to Profile deletes it at the next retention pass"
	if b.Status.Phase == v1beta1.BackupPhaseSucceeded && b.Status.PITRArchiveID != "" {
		c.Message += ". The PITR archive keeps no binary logs for this backup: point-in-time recovery from it works only while the archive still holds the binary logs written after it"
	}
	return c
}

// retentionWouldDelete reports whether the profile's retention would
// delete b if its retentionPolicy were Profile, and describes the rules
// that decide it.
func retentionWouldDelete(b *v1beta1.MysqlBackup, all []v1beta1.MysqlBackup, policy backupRetentionPolicy, profile string, scheduleLatest map[string]bool) (bool, string) {
	completed := timeOrZero(b.Status.CompletionTime)
	newer := 0
	for i := range all {
		o := &all[i]
		// b is kept by policy, so this skips b too.
		if o.KeptByPolicy() || o.Status.Phase != b.Status.Phase {
			continue
		}
		if timeOrZero(o.Status.CompletionTime).After(completed) {
			newer++
		}
	}
	if b.Status.Phase == v1beta1.BackupPhaseFailed {
		rules := fmt.Sprintf("the retention of profile %q (keepFailed %d)", profile, policy.keepFailed)
		if scheduleLatest[b.Name] {
			return false, rules + ", which never deletes its schedule's latest backup,"
		}
		return newer >= int(policy.keepFailed), rules
	}
	if !policy.pruneSucceeded {
		return false, fmt.Sprintf("profile %q is not in the failover group, so retention, which deletes no successful backup without it,", profile)
	}
	parts := []string{fmt.Sprintf("keepLast %d", max(policy.keepLast, 1))}
	if policy.keepWithin > 0 {
		parts = append(parts, fmt.Sprintf("keepWithinDays %d", int(policy.keepWithin/(24*time.Hour))))
	}
	rules := fmt.Sprintf("the retention of profile %q (%s)", profile, strings.Join(parts, ", "))
	if newer < int(max(policy.keepLast, 1)) {
		return false, rules
	}
	if policy.keepWithin > 0 && !completed.IsZero() && completed.After(time.Now().Add(-policy.keepWithin)) {
		return false, rules
	}
	return true, rules
}
