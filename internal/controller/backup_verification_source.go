package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// verificationBackupSnapshot pins the backup a verification reads: its
// identity and its recorded artifact destination.
func verificationBackupSnapshot(backup *v1beta1.MysqlBackup) *v1beta1.VerificationBackupRef {
	return &v1beta1.VerificationBackupRef{
		Name: backup.Name, UID: string(backup.UID),
		ArtifactStorage: backup.Status.ArtifactStorage.DeepCopy(),
	}
}

func validateVerificationBackupRef(ref *v1beta1.VerificationBackupRef) error {
	if ref == nil || ref.Name == "" || ref.UID == "" || ref.ArtifactStorage == nil || ref.ArtifactStorage.Location == "" {
		return fmt.Errorf("verification source requires a pinned name, UID and artifact location")
	}
	if t := ref.ArtifactStorage.Type; t != v1beta1.BackupStorageS3 && t != v1beta1.BackupStoragePVC && !nativeObjectStore(t) {
		return fmt.Errorf("verification source has unknown storage type %q", t)
	}
	return nil
}

// resolvePinnedVerificationBackup selects once, then checks the original UID
// and uses its recorded destination when building a not-yet-created Job.
func (r *MysqlBackupVerificationReconciler) resolvePinnedVerificationBackup(ctx context.Context, v *v1beta1.MysqlBackupVerification) (*v1beta1.MysqlBackup, error) {
	if v.Status.BackupRef == nil {
		backup, err := r.resolveBackup(ctx, v)
		if err != nil {
			return nil, err
		}
		ref := verificationBackupSnapshot(backup)
		if err := validateVerificationBackupRef(ref); err != nil {
			return nil, err
		}
		return backup, nil
	}
	ref := v.Status.BackupRef
	if err := validateVerificationBackupRef(ref); err != nil {
		return nil, err
	}
	var backup v1beta1.MysqlBackup
	if err := r.Get(ctx, client.ObjectKey{Namespace: v.Namespace, Name: ref.Name}, &backup); err != nil {
		return nil, fmt.Errorf("get pinned backup %q: %w", ref.Name, err)
	}
	if string(backup.UID) != ref.UID {
		return nil, fmt.Errorf("pinned backup %q UID changed: expected %q, found %q", ref.Name, ref.UID, backup.UID)
	}
	if backup.Status.Phase != v1beta1.BackupPhaseSucceeded || backup.Spec.FailoverGroupRef.Name != v.Spec.FailoverGroupRef.Name || backup.Spec.ProfileName != v.Spec.ProfileName {
		return nil, fmt.Errorf("pinned backup %q is no longer a successful backup for this group/profile", ref.Name)
	}
	if !backup.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("pinned backup %q is being deleted", ref.Name)
	}
	backup.Status.ArtifactStorage = ref.ArtifactStorage.DeepCopy()
	return &backup, nil
}

// Compare effective kubelet values with the literal source snapshot.
func verificationContainerEnv(container corev1.Container) map[string]string {
	env := make(map[string]string)
	previous := make(map[string]backupEnvironmentValue)
	for _, value := range container.Env {
		entry := backupEnvironmentValue{}
		if value.ValueFrom == nil {
			entry = expandBackupEnvironment(value.Value, previous)
		}
		previous[value.Name] = entry
		delete(env, value.Name)
		if entry.known {
			env[value.Name] = entry.value
		}
	}
	return env
}

// verificationJobReadsBackup checks the original source, not a decrypt staging
// path. This also permits safe observation of older Jobs without a snapshot.
func verificationJobReadsBackup(job *batchv1.Job, ref *v1beta1.VerificationBackupRef) bool {
	storage := ref.ArtifactStorage
	for _, container := range job.Spec.Template.Spec.InitContainers {
		if container.Name != "decrypt-download" {
			continue
		}
		env := verificationContainerEnv(container)
		if env["BLOODRAVEN_STORAGE_TYPE"] != string(storage.Type) {
			return false
		}
		switch storage.Type {
		case v1beta1.BackupStorageS3:
			_, prefix := splitS3Location(storage.Location)
			return env["BLOODRAVEN_SOURCE_PREFIX"] == prefix && env["BLOODRAVEN_S3_BUCKET"] == storage.Bucket
		case v1beta1.BackupStoragePVC:
			prefix := strings.TrimSuffix(strings.TrimPrefix(storage.Location, backupPVCMountPath+"/"), "/")
			return env["BLOODRAVEN_SOURCE_PREFIX"] == prefix
		case v1beta1.BackupStorageGCS:
			_, key, err := objectArtifactLocation(storage)
			return err == nil && env["BLOODRAVEN_SOURCE_PREFIX"] == strings.Trim(key, "/") &&
				env["BLOODRAVEN_GCS_BUCKET"] == storage.Bucket && env["BLOODRAVEN_GCS_ENDPOINT_URL"] == storage.EndpointURL
		case v1beta1.BackupStorageAzureBlob:
			account, key, err := objectArtifactLocation(storage)
			return err == nil && env["BLOODRAVEN_SOURCE_PREFIX"] == strings.Trim(key, "/") && env["BLOODRAVEN_AZURE_ACCOUNT"] == account &&
				env["BLOODRAVEN_AZURE_CONTAINER"] == storage.Bucket && env["BLOODRAVEN_AZURE_ENDPOINT_URL"] == storage.EndpointURL
		}
	}
	for _, container := range job.Spec.Template.Spec.Containers {
		if container.Name != backupJobContainerName {
			continue
		}
		env := verificationContainerEnv(container)
		return env["BLOODRAVEN_INPUT_URL"] == mysqlShellDumpInput(storage.Location, storage.Type) &&
			(storage.Type != v1beta1.BackupStorageS3 || env["BLOODRAVEN_S3_BUCKET"] == storage.Bucket)
	}
	return false
}

// verificationSourceSchemaVersion is verificationSourceRecord.SchemaVersion
// (A-80).
const verificationSourceSchemaVersion = 1

// verificationSourceRecord is the verification-backup annotation's payload:
// the pinned source, with its schema version.
type verificationSourceRecord struct {
	SchemaVersion int `json:"schemaVersion"`
	v1beta1.VerificationBackupRef
}

// encodeVerificationSource renders ref as the verification-backup
// annotation value.
func encodeVerificationSource(ref *v1beta1.VerificationBackupRef) ([]byte, error) {
	return json.Marshal(verificationSourceRecord{SchemaVersion: verificationSourceSchemaVersion, VerificationBackupRef: *ref})
}

// errVerificationSourceVersion is a verification-backup record with a
// schemaVersion this operator does not know: it proves no source.
type errVerificationSourceVersion struct{ version int }

func (e errVerificationSourceVersion) Error() string {
	return fmt.Sprintf("the verification Job's %s record has schemaVersion %d, which this operator does not know (it reads %d); "+
		"it proves no source, so the run cannot be certified: create a new verification",
		v1beta1.VerificationBackupAnnotation, e.version, verificationSourceSchemaVersion)
}

func verificationJobSource(v *v1beta1.MysqlBackupVerification, job *batchv1.Job) (*v1beta1.VerificationBackupRef, error) {
	if !metav1.IsControlledBy(job, v) {
		return nil, fmt.Errorf("verification Job is not owned by this verification")
	}
	ref := v.Status.BackupRef
	if encoded, exists := job.Spec.Template.Annotations[v1beta1.VerificationBackupAnnotation]; exists {
		var recorded verificationSourceRecord
		if err := json.Unmarshal([]byte(encoded), &recorded); err != nil {
			return nil, fmt.Errorf("decode verification Job source snapshot: %w", err)
		}
		if recorded.SchemaVersion != verificationSourceSchemaVersion {
			return nil, errVerificationSourceVersion{version: recorded.SchemaVersion}
		}
		ref = &recorded.VerificationBackupRef
	}
	if err := validateVerificationBackupRef(ref); err != nil {
		return nil, err
	}
	if !verificationJobReadsBackup(job, ref) {
		return nil, fmt.Errorf("recorded backup %q does not match the verification Job's source inputs", ref.Name)
	}
	return ref, nil
}

func (r *MysqlBackupVerificationReconciler) pinVerificationJobSource(ctx context.Context, v *v1beta1.MysqlBackupVerification, job *batchv1.Job, ref *v1beta1.VerificationBackupRef) error {
	if equality.Semantic.DeepEqual(v.Status.BackupRef, ref) && v.Status.JobName == job.Name && v.Status.Phase != v1beta1.VerificationPhaseProvisioning && v.Status.Phase != v1beta1.VerificationPhasePending && v.Status.Phase != "" {
		return nil
	}
	patch := client.MergeFrom(v.DeepCopy())
	copy := *ref
	v.Status.BackupRef = &copy
	v.Status.JobName = job.Name
	if v.Status.Phase == "" || v.Status.Phase == v1beta1.VerificationPhasePending || v.Status.Phase == v1beta1.VerificationPhaseProvisioning {
		v.Status.Phase = v1beta1.VerificationPhaseRestoring
	}
	setVerificationReady(&v.Status, v.Generation)
	if err := r.Status().Patch(ctx, v, patch); err != nil {
		return fmt.Errorf("persist verification Job source: %w", err)
	}
	return nil
}
