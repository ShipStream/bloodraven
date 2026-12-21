package controller

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// pitrDumpSource is where a PITR restore's or verification's dump lives and
// what the dump-meta init container must find in its stamp (§4.2).
type pitrDumpSource struct {
	// StorageType is S3, PVC or GCS.
	StorageType v1beta1.BackupStorageType
	// Prefix is the dump location relative to the store: the S3 key prefix
	// (no bucket, no trailing slash) or the path relative to the claim's
	// root. The stamp is backupmeta.StampKey(Prefix).
	Prefix string

	S3Bucket, S3EndpointURL, S3Region, AWSCredsSecret string
	PVCClaim                                          string
	// GCS is the access to a GCS dump (its recorded bucket and endpoint,
	// rendered literally, and the profile's identity).
	GCS *gcsAccess

	// Recorded marks S3Bucket, S3EndpointURL and S3Region as the resolved
	// values a MysqlBackup recorded: they are rendered literally, so
	// kubelet's $(VAR) expansion cannot change them a second time. A
	// direct source's values keep their one expansion.
	Recorded bool

	// Passphrase is the dump key; nil for a plaintext dump.
	Passphrase *v1beta1.PassphraseSecretKeyRef

	// Expected identity, from the referenced MysqlBackup. All empty for a
	// direct S3 or PVC source, whose stamp is still required.
	ExpectedBackupUID    types.UID
	ExpectedSourceUID    types.UID
	ExpectedGtidExecuted string
}

// pitrDumpSourceForBackup describes a MysqlBackup's dump for dump-meta, at
// the destination its status.artifactStorage records. profile supplies the
// storage credentials and must store to the backup's backend (callers
// check this first).
func pitrDumpSourceForBackup(backup *v1beta1.MysqlBackup, profile *v1beta1.BackupProfile, passphrase *v1beta1.PassphraseSecretKeyRef) (pitrDumpSource, error) {
	// §7.1: a backup with no recorded source identity was taken by a
	// release without dump identity (no stamp), so dump-meta would refuse
	// it anyway after scheduling and image pulls. Refuse at reconcile.
	if backup.Status.FailoverGroupUID == "" {
		return pitrDumpSource{}, fmt.Errorf("%s: backup %q records no source failover group UID, so it has no backup stamp (it was taken by a release without dump identity, "+
			"or its status lost the UID and the backup's Job, which the backup reconciler restores it from, is gone); take a new backup",
			pitrarchive.TokenBackupIdentityUnknown, backup.Name)
	}
	storage, err := recordedArtifactStorage(backup)
	if err != nil {
		return pitrDumpSource{}, err
	}
	src := pitrDumpSource{
		StorageType:          storage.Type,
		Recorded:             true,
		Passphrase:           passphrase,
		ExpectedBackupUID:    backup.UID,
		ExpectedSourceUID:    backup.Status.FailoverGroupUID,
		ExpectedGtidExecuted: backup.Status.GtidExecuted,
	}
	// The destination is the one the producing Job recorded; only the
	// credentials come from the profile.
	switch src.StorageType {
	case v1beta1.BackupStorageS3:
		if profile == nil || profile.Storage.S3 == nil {
			return src, fmt.Errorf("backup %q is on S3 but its profile has no s3 storage", backup.Name)
		}
		_, prefix := splitS3Location(storage.Location)
		src.S3Bucket, src.S3EndpointURL, src.S3Region = storage.Bucket, storage.EndpointURL, storage.Region
		src.AWSCredsSecret = profile.Storage.S3.CredentialsSecretName
		src.Prefix = strings.Trim(prefix, "/")
	case v1beta1.BackupStorageGCS:
		access, err := gcsAccessForArtifact(storage, profile)
		if err != nil {
			return src, fmt.Errorf("backup %q: %w", backup.Name, err)
		}
		src.GCS = &access
		_, key, ok := backupmeta.SplitGCSLocation(storage.Location)
		if !ok {
			return src, fmt.Errorf("backup %q records GCS location %q, not gs://<bucket>/<key>/", backup.Name, storage.Location)
		}
		src.Prefix = strings.Trim(key, "/")
	case v1beta1.BackupStoragePVC:
		src.PVCClaim = storage.ClaimName
		// The location is the in-pod path the backup Job wrote under
		// backupPVCMountPath; the stamp is relative to the claim's root.
		src.Prefix = strings.Trim(strings.TrimPrefix(storage.Location, backupPVCMountPath), "/")
	default:
		return src, fmt.Errorf("backup %q has unknown storage type %q", backup.Name, src.StorageType)
	}
	if src.Prefix == "" {
		return src, fmt.Errorf("backup %q has no dump location", backup.Name)
	}
	return src, nil
}

// errDumpAtStoreRoot refuses point-in-time replay of a dump at the root of
// its store. It names no remedy: the restore caller adds the one for its
// block (restoreRemedy).
var errDumpAtStoreRoot = fmt.Errorf("%s: point-in-time replay needs the dump's own directory, where its backup stamp identifies it, but the dump is at the root of its store (no S3 prefix or PVC subPath)",
	pitrarchive.TokenBackupIdentityUnknown)

// buildDumpMetaInitContainer renders the dump-meta init container and the
// volumes only it uses. It reads <prefix>/@.json, <prefix>/@.done.json and
// the stamp, checks them against the expected identity and writes
// /pitr-dump-meta/dump.json (the pitr-dump-meta volume that
// buildRestorePITRFragmentsFor adds). Its volumes are its own, so the
// caller's dump-loading wiring can change without affecting it.
func buildDumpMetaInitContainer(fg *v1beta1.MysqlFailoverGroup, src pitrDumpSource) (corev1.Container, []corev1.Volume, error) {
	if src.Prefix == "" {
		// F037: a dump at the root of its store (a direct source with
		// no S3 prefix or PVC subPath) has no directory a backup stamp
		// could sit beside, so nothing can identify it.
		return corev1.Container{}, nil, errDumpAtStoreRoot
	}
	env := []corev1.EnvVar{
		{Name: "BLOODRAVEN_DUMP_META_OUTPUT_DIR", Value: restorePITRDumpMetaDir},
		{Name: "BLOODRAVEN_STORAGE_TYPE", Value: string(src.StorageType)},
		{Name: "BLOODRAVEN_SOURCE_PREFIX", Value: literalArtifactEnvValue(src.Prefix)},
	}
	mounts := []corev1.VolumeMount{
		{Name: "pitr-dump-meta", MountPath: restorePITRDumpMetaDir},
		{Name: "tmp", MountPath: tmpMountPath},
	}
	var volumes []corev1.Volume
	switch src.StorageType {
	case v1beta1.BackupStorageS3:
		if src.S3Bucket == "" {
			return corev1.Container{}, nil, fmt.Errorf("point-in-time replay: the dump's S3 bucket is unknown")
		}
		value := func(v string) string {
			if src.Recorded {
				return literalArtifactEnvValue(v)
			}
			return v
		}
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_S3_BUCKET", Value: value(src.S3Bucket)})
		if src.S3EndpointURL != "" {
			env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_S3_ENDPOINT_OVERRIDE", Value: value(src.S3EndpointURL)})
		}
		if src.S3Region != "" {
			env = append(env, corev1.EnvVar{Name: "AWS_REGION", Value: value(src.S3Region)})
		}
		if src.AWSCredsSecret != "" {
			volumes = append(volumes, corev1.Volume{
				Name: "pitr-dump-aws-creds",
				VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
					SecretName: src.AWSCredsSecret, DefaultMode: ptr32(0o400),
				}},
			})
			mounts = append(mounts, corev1.VolumeMount{Name: "pitr-dump-aws-creds", MountPath: backupAWSCredsMountPath, ReadOnly: true})
			env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_AWS_CREDS_DIR", Value: backupAWSCredsMountPath})
		}
	case v1beta1.BackupStorageGCS:
		if src.GCS == nil || src.GCS.Bucket == "" {
			return corev1.Container{}, nil, fmt.Errorf("point-in-time replay: the dump's GCS bucket is unknown")
		}
		env = append(env, src.GCS.jobEnv()...)
		if src.GCS.CredentialsSecret != "" {
			volumes = append(volumes, gcsCredsVolume("pitr-dump-gcs-creds", src.GCS.CredentialsSecret))
			mounts = append(mounts, corev1.VolumeMount{Name: "pitr-dump-gcs-creds", MountPath: backupGCSCredsMountPath, ReadOnly: true})
		}
	case v1beta1.BackupStoragePVC:
		if src.PVCClaim == "" {
			return corev1.Container{}, nil, fmt.Errorf("point-in-time replay: the dump's claim is unknown")
		}
		volumes = append(volumes, corev1.Volume{
			Name: "pitr-dump-src",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: src.PVCClaim, ReadOnly: true,
			}},
		})
		mounts = append(mounts, corev1.VolumeMount{Name: "pitr-dump-src", MountPath: restorePITRDumpSourceMountPath, ReadOnly: true})
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_PVC_MOUNT_PATH", Value: restorePITRDumpSourceMountPath})
	default:
		return corev1.Container{}, nil, fmt.Errorf("point-in-time replay: unknown dump storage type %q", src.StorageType)
	}
	if src.Passphrase != nil {
		volumes = append(volumes, corev1.Volume{
			Name: "pitr-dump-key",
			VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
				SecretName:  src.Passphrase.Name,
				DefaultMode: ptr32(0o400),
				Items:       []corev1.KeyToPath{{Key: src.Passphrase.PassphraseSecretKeyOrDefault(), Path: backupPassphraseFileName}},
			}},
		})
		const keyDir = "/run/bloodraven/pitr-dump-key"
		mounts = append(mounts, corev1.VolumeMount{Name: "pitr-dump-key", MountPath: keyDir, ReadOnly: true})
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_BACKUP_PASSPHRASE_FILE", Value: keyDir + "/" + backupPassphraseFileName})
	}
	if src.ExpectedBackupUID != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_DUMP_EXPECTED_BACKUP_UID", Value: string(src.ExpectedBackupUID)})
	}
	if src.ExpectedSourceUID != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_DUMP_EXPECTED_SOURCE_UID", Value: string(src.ExpectedSourceUID)})
	}
	if src.ExpectedGtidExecuted != "" {
		env = append(env, corev1.EnvVar{Name: "BLOODRAVEN_DUMP_EXPECTED_GTID_EXECUTED", Value: src.ExpectedGtidExecuted})
	}

	_, sc := mergeSecurityContexts(false, nil, nil)
	var resourcesSrc *backupResourcesSource
	if fg.Spec.Backup != nil {
		resourcesSrc = &backupResourcesSource{Resources: fg.Spec.Backup.Resources}
	}
	return corev1.Container{
		Name:                     restorePITRDumpMetaContainerName,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		Image:                    pitrOperatorImage(),
		Command:                  operatorCommand("dump-meta"),
		Env:                      env,
		Resources:                effectiveBackupResources(resourcesSrc, defaultInitContainerResources()),
		VolumeMounts:             mounts,
		SecurityContext:          sc,
	}, volumes, nil
}

// pitrLoadFilterRefusal refuses schema-filtered loads with point-in-time
// replay (D-45): the replay applies every archived transaction, including
// those on the skipped schemas, and R6 could not certify the result.
func pitrLoadFilterRefusal(fp string, opts *v1beta1.LoadOptions) error {
	if opts == nil || (len(opts.IncludeSchemas) == 0 && len(opts.ExcludeSchemas) == 0) {
		return nil
	}
	return fmt.Errorf("%s: %s.loadOptions includeSchemas/excludeSchemas cannot be combined with %s.pointInTime: point-in-time replay needs the full dump loaded; %s",
		pitrarchive.TokenBackupFiltered, fp, fp,
		restoreRemedy(fp, "remove the schema filters", fp+".loadOptions without includeSchemas or excludeSchemas"))
}
