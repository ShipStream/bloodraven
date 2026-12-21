package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	dto "github.com/prometheus/client_model/go"
	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	bmetrics "github.com/shipstream/bloodraven/internal/metrics"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	maxCompletionMetadataWait = 10 * time.Minute
)

var (
	errBackupDestinationUnavailable = errors.New("backup completed without a recoverable destination")
	// errBackupDestinationMismatch: the producing Job wrote somewhere other
	// than the destination recorded at launch, so its artifact is not the
	// one status.artifactStorage names and success is never certified.
	errBackupDestinationMismatch = errors.New("the producing Job did not write to the recorded artifact destination")
)

// backupJobMainContainer excludes the encrypted Job's staging init container.
func backupJobMainContainer(job *batchv1.Job) *corev1.Container {
	for i := range job.Spec.Template.Spec.Containers {
		c := &job.Spec.Template.Spec.Containers[i]
		if c.Name == backupEncryptUploadContainerName || c.Name == backupUploadContainerName {
			return c
		}
	}
	for i := range job.Spec.Template.Spec.Containers {
		c := &job.Spec.Template.Spec.Containers[i]
		if c.Name == backupJobContainerName {
			return c
		}
	}
	return nil
}

func completionMetadataRetryable(status *v1beta1.MysqlBackupStatus) bool {
	c := apiMeta.FindStatusCondition(status.Conditions, v1beta1.ConditionMetadataComplete)
	return c != nil && c.Status == metav1.ConditionFalse && c.Reason == v1beta1.ReasonSentinelUnavailable &&
		status.CompletionTime != nil && time.Now().Before(status.CompletionTime.Add(maxCompletionMetadataWait))
}

// collectBackupCompletion always obtains the required destination before
// success is persisted. Optional observations can be repaired independently.
func (r *MysqlBackupReconciler) collectBackupCompletion(ctx context.Context, backup *v1beta1.MysqlBackup, job *batchv1.Job, next *v1beta1.MysqlBackupStatus) (ctrl.Result, error) {
	// The destination is the one recorded when the Job was created, or,
	// when that status write was lost, the one the Job names. The Job's
	// completion log never supplies it: it is cross-checked below. A
	// recorded destination is certified only if this Job wrote to it: a
	// replacement Job built after a profile edit writes elsewhere.
	recovered := false
	if next.ArtifactStorage == nil || next.ArtifactStorage.Location == "" {
		storage, err := artifactStorageFromJob(job)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("%w: %v", errBackupDestinationUnavailable, err)
		}
		next.ArtifactStorage = storage
		recovered = true
	} else if problem := producerStorageProblem(next.ArtifactStorage, job); problem != "" {
		return ctrl.Result{}, fmt.Errorf("%w: %s", errBackupDestinationMismatch, problem)
	}
	location := next.ArtifactStorage.Location
	source := "recorded at launch"
	if recovered {
		source = "recovered from the producing Job"
	}
	completionLog, logErr := r.readJobCompletionLog(ctx, backup, job)
	meta, found := completionLog.complete, completionLog.found
	if found {
		if meta.Size != "" {
			next.Size = meta.Size
		}
		if meta.SizeBytes > 0 {
			next.SizeBytes = meta.SizeBytes
		}
		if meta.GtidExecuted != "" {
			next.GtidExecuted = meta.GtidExecuted
		}
		if meta.BinlogFile != "" {
			next.BinlogPosition = &v1beta1.BinlogCoordinate{File: meta.BinlogFile, Position: meta.BinlogPos}
		}
	}
	if next.Size == "" && next.SizeBytes > 0 {
		next.Size = humanBytes(next.SizeBytes)
	}
	condition := metav1.Condition{
		Type: v1beta1.ConditionMetadataComplete, Status: metav1.ConditionTrue,
		ObservedGeneration: backup.Generation, LastTransitionTime: metav1.Now(),
		Reason: v1beta1.ReasonCollected, Message: "completion metadata collected from Job logs",
	}
	switch {
	case logErr != nil:
		condition.Status = metav1.ConditionFalse
		condition.Reason = v1beta1.ReasonSentinelUnavailable
		condition.Message = "completion logs unavailable; using the artifact destination " + source
	case !found || meta.Location == "":
		condition.Status = metav1.ConditionFalse
		condition.Reason = v1beta1.ReasonSentinelMissing
		condition.Message = "completion sentinel missing or incomplete; using the artifact destination " + source
	case meta.Location != location:
		condition.Status = metav1.ConditionFalse
		condition.Reason = v1beta1.ReasonLocationMismatch
		condition.Message = "completion location differs from the producing Job's destination; using the artifact destination " + source
	}
	setCondition(&next.Conditions, condition)
	var inventory *backupmeta.DumpSchemas
	if condition.Status == metav1.ConditionTrue {
		// Only a sentinel certified for the recorded destination vouches
		// for the inventory line that follows it.
		inventory = completionLog.schemas
	}
	next.Dump = backupDumpStatus(next.Dump, job, inventory, completionLog.schemasNote, condition)
	if r.Clientset != nil && completionMetadataRetryable(next) {
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	return ctrl.Result{}, nil
}

func (r *MysqlBackupReconciler) persistBackupMetadataFailure(ctx context.Context, backup *v1beta1.MysqlBackup, next *v1beta1.MysqlBackupStatus, cause error) error {
	if err := r.persistBackupMetadataStatus(ctx, backup, next, cause); err != nil {
		return err
	}
	return cause
}

func (r *MysqlBackupReconciler) persistBackupMetadataStatus(ctx context.Context, backup *v1beta1.MysqlBackup, next *v1beta1.MysqlBackupStatus, cause error) error {
	for _, kind := range []string{v1beta1.ConditionReady, v1beta1.ConditionMetadataComplete} {
		setCondition(&next.Conditions, metav1.Condition{
			Type: kind, Status: metav1.ConditionFalse, ObservedGeneration: backup.Generation,
			LastTransitionTime: metav1.Now(), Reason: v1beta1.ReasonDestinationUnavailable, Message: cause.Error(),
		})
	}
	if equality.Semantic.DeepEqual(&backup.Status, next) {
		return nil
	}
	previous := backup.Status.DeepCopy()
	patch := client.MergeFrom(backup.DeepCopy())
	backup.Status = *next
	if err := r.Status().Patch(ctx, backup, patch); err != nil {
		return fmt.Errorf("persist incomplete backup metadata: %w", err)
	}
	r.recordIncompleteBackupMetadata(backup, previous)
	return nil
}

func (r *MysqlBackupReconciler) recordIncompleteBackupMetadata(backup *v1beta1.MysqlBackup, previous *v1beta1.MysqlBackupStatus) {
	next := apiMeta.FindStatusCondition(backup.Status.Conditions, v1beta1.ConditionMetadataComplete)
	if next == nil || next.Status != metav1.ConditionFalse {
		return
	}
	old := apiMeta.FindStatusCondition(previous.Conditions, v1beta1.ConditionMetadataComplete)
	if old != nil && old.Status == next.Status && old.Reason == next.Reason && old.Message == next.Message {
		return
	}
	r.Recorder.Event(backup, corev1.EventTypeWarning, v1beta1.EventBackupMetadataIncomplete, next.Message)
}

// Deferred size observations may refresh the size gauge, but must not move
// it behind a more recent success or repeat terminal counters/timestamps.
func updateRecoveredBackupSize(backup *v1beta1.MysqlBackup, previous *v1beta1.MysqlBackupStatus) {
	if previous.SizeBytes != 0 || backup.Status.SizeBytes <= 0 || backup.Status.Phase != v1beta1.BackupPhaseSucceeded || backup.Status.CompletionTime == nil {
		return
	}
	group, profile := backup.Spec.FailoverGroupRef.Name, backup.Spec.ProfileName
	var latest dto.Metric
	if err := bmetrics.BackupLastSuccessTimestamp.WithLabelValues(group, profile).Write(&latest); err != nil {
		return
	}
	if float64(backup.Status.CompletionTime.Unix()) >= latest.GetGauge().GetValue() {
		bmetrics.BackupLastSizeBytes.WithLabelValues(group, profile).Set(float64(backup.Status.SizeBytes))
	}
}

// backupDumpStatus merges what a completion collection observed into
// status.dump (issue #373). The filters are the effective ones of the
// producing Job. The inventory comes only from an inventory line certified
// by its completion sentinel (inventory, nil otherwise; note says what the
// log held when it held no usable line); a known inventory is never
// replaced by an unknown one, so a later collection whose logs are gone
// keeps it, and an Unknown one is upgraded when a retried collection reads
// it.
func backupDumpStatus(prev *v1beta1.BackupDumpStatus, job *batchv1.Job, inventory *backupmeta.DumpSchemas, note string, condition metav1.Condition) *v1beta1.BackupDumpStatus {
	out := &v1beta1.BackupDumpStatus{}
	if prev != nil {
		out = prev.DeepCopy()
	}
	if out.Filters == nil {
		out.Filters = backupJobDumpFilters(job)
	}
	if out.Inventory == v1beta1.BackupSchemaInventoryComplete || out.Inventory == v1beta1.BackupSchemaInventoryTruncated {
		return out
	}
	switch {
	case inventory != nil && inventory.State != backupmeta.InventoryUnknown && inventory.Count >= 0 && inventory.Count <= math.MaxInt32:
		count := int32(inventory.Count)
		out.Inventory = v1beta1.BackupSchemaInventory(inventory.State)
		out.Schemas = append([]string(nil), inventory.Schemas...)
		out.SchemaCount = &count
		out.Consistent = inventory.Consistent
		out.GtidExecutedInconsistent = inventory.GtidExecutedInconsistent
		out.InventoryMessage = ""
		return out
	case inventory != nil && inventory.State != backupmeta.InventoryUnknown:
		out.InventoryMessage = "the backup Job reported a schema count outside the supported range"
	case inventory != nil:
		out.InventoryMessage = "the backup Job could not establish the dump's schema list: " + inventory.Reason
	case condition.Status != metav1.ConditionTrue:
		out.InventoryMessage = "no schema inventory: " + condition.Message
	case note != "":
		out.InventoryMessage = "no schema inventory was read from the backup Job's log: " + note
	default:
		// The absence of a line says only that: an earlier release's
		// Job prints none, and so does a Job whose line was lost.
		out.InventoryMessage = "the backup Job's log holds no schema inventory line after its completion sentinel"
	}
	out.Inventory = v1beta1.BackupSchemaInventoryUnknown
	out.Schemas, out.SchemaCount = nil, nil
	if len(out.InventoryMessage) > 1024 {
		out.InventoryMessage = truncateUTF8(out.InventoryMessage, 1024)
	}
	return out
}

// backupJobDumpFilters is the schema filters the producing Job dumped
// with, or nil when they cannot be established. They are read from the
// stamp template the Job pins (BLOODRAVEN_BACKUP_STAMP), as the container
// receives it: the kubelet expands EnvVar.Value, so the raw value of a Job
// built before the template was escaped can differ from what the stamp and
// mysqlsh got ("a$$b" reached them as "a$b"). Every container that carries
// the template must receive the same one, and it must agree with the
// filters in the options the dump container hands mysqlsh
// (BLOODRAVEN_DUMP_OPTIONS); anything that depends on runtime environment,
// or any disagreement, is unknown.
func backupJobDumpFilters(job *batchv1.Job) *v1beta1.BackupDumpFilters {
	if job == nil {
		return nil
	}
	spec := &job.Spec.Template.Spec
	var stamped, dumped *backupmeta.DumpFilters
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for i := range containers {
			env := make(map[string]backupEnvironmentValue)
			for _, v := range containers[i].Env {
				entry := backupEnvironmentValue{value: v.Value, known: v.ValueFrom == nil}
				if entry.known {
					entry = expandBackupEnvironment(v.Value, env)
				}
				env[v.Name] = entry
			}
			if raw, pinned := env["BLOODRAVEN_BACKUP_STAMP"]; pinned && raw.value != "" {
				var stamp backupmeta.Stamp
				if !raw.known || json.Unmarshal([]byte(raw.value), &stamp) != nil || stamp.Kind != backupmeta.StampKind {
					return nil
				}
				if stamped != nil && !sameDumpFilters(*stamped, stamp.DumpFilters) {
					return nil
				}
				stamped = &stamp.DumpFilters
			}
			if raw, set := env["BLOODRAVEN_DUMP_OPTIONS"]; set {
				var opts backupmeta.DumpFilters
				if !raw.known || raw.value != "" && json.Unmarshal([]byte(raw.value), &opts) != nil {
					return nil
				}
				if dumped != nil && !sameDumpFilters(*dumped, opts) {
					return nil
				}
				dumped = &opts
			}
		}
	}
	if stamped == nil || dumped == nil || !sameDumpFilters(*stamped, *dumped) {
		return nil
	}
	return &v1beta1.BackupDumpFilters{
		IncludeSchemas: slices.Clone(stamped.IncludeSchemas),
		ExcludeSchemas: slices.Clone(stamped.ExcludeSchemas),
	}
}

func sameDumpFilters(a, b backupmeta.DumpFilters) bool {
	return slices.Equal(a.IncludeSchemas, b.IncludeSchemas) && slices.Equal(a.ExcludeSchemas, b.ExcludeSchemas)
}
