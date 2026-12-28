package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/pitrarchive"
	"github.com/shipstream/bloodraven/internal/pitrarchive/pitrprofile"
)

const (
	backupScriptsMountPath  = "/scripts"
	backupPVCMountPath      = "/backups"
	backupJobContainerName  = "mysqlsh"
	backupCredsMountPath    = "/run/bloodraven/mysql-creds"
	backupAWSCredsMountPath = "/run/bloodraven/aws-creds"
	mysqlshHomeMountPath    = "/home/mysqlsh"
	tmpMountPath            = "/tmp"

	// backupPassphraseMountPath is where the encryption passphrase
	// Secret is mounted in the backup / restore / verification Jobs
	// and in the MySQL sidecar (for PITR). The file name is always
	// "passphrase" regardless of the Secret key, because the operator
	// uses SecretVolumeSource.Items to remap the configurable key onto
	// this fixed file path.
	backupPassphraseMountPath = "/run/bloodraven/backup-passphrase"
	backupPassphraseFileName  = "passphrase"

	// backupStagingMountPath is the emptyDir where mysqlsh writes the
	// dump before the bloodraven container encrypts and uploads it.
	// Only used on the encrypted Job layout; the plain layout still
	// has mysqlsh write straight to the final destination.
	backupStagingMountPath = "/staging"

	// backupDumpInitContainerName is the init-container name that runs
	// mysqlsh when encryption is enabled. Kept distinct from the
	// main-container name so `kubectl logs -c mysqlsh-dump` targets
	// the dump phase unambiguously when debugging.
	backupDumpInitContainerName = "mysqlsh-dump"

	// backupEncryptUploadContainerName is the main-container name used
	// when encryption is enabled. When encryption is off, the main
	// container keeps the legacy "mysqlsh" name.
	backupEncryptUploadContainerName = "backup-encrypt-upload"
	// backupUploadContainerName is the main container of a staged backup
	// Job that uploads without encryption: an unencrypted GCS profile,
	// which mysqlsh cannot write to. Its name differs from the encrypted
	// uploader's because the container name is how a Job is recognized
	// as encrypted (backupJobEncryptionChoice).
	backupUploadContainerName = "backup-upload"

	// backupStampInitContainerName writes the dump's identity stamp before
	// the dump starts (design D-8). It is the first init container of
	// every backup Job.
	backupStampInitContainerName = "backup-stamp"
	// backupStampToolMountPath is the emptyDir where the backup-stamp init
	// container installs the bloodraven binary on plaintext Jobs, so the
	// mysqlsh container can add serverClock.end after the dump.
	backupStampToolMountPath = "/run/bloodraven/tools"
)

// BackupJobInputs bundles the resolved inputs for BuildBackupJob. Keeping
// everything in a struct avoids an exploding parameter list as new fields
// (TLS, extra labels, env overrides) get added.
type BackupJobInputs struct {
	FailoverGroup *v1beta1.MysqlFailoverGroup
	Profile       v1beta1.BackupProfile
	Backup        *v1beta1.MysqlBackup
	SourceSite    string
	// CredsSecretName is the name of the derived Secret created by the
	// MysqlBackupReconciler that holds MYSQL_USER / MYSQL_PASSWORD.
	CredsSecretName string
	// ScriptsConfigMapName is the shared per-group ConfigMap holding the
	// embedded dump.py script.
	ScriptsConfigMapName string
	// DumpKeySecretName is the backup's own immutable dump-key snapshot
	// (#203, I-17), required for an encrypted profile: the encrypt-upload
	// container and the backup-stamp init container mount its "passphrase"
	// key under the backup-passphrase volume, so
	// status.artifactStorage.passphraseSecretKeyRef records it (Δ1). The user's
	// Secret is never mounted.
	DumpKeySecretName string
	// PITRArchiveID is the archive ID the group's rendered writers archive
	// to ("" when they archive nothing), stamped into the backup (K5, Δ30).
	PITRArchiveID string
	// LegacyDumpLocation writes the dump at "<prefix>/<name>", the layout
	// before the namespace directory (#270). The reconciler sets it only
	// to re-create the Job of a backup whose status.artifactStorage
	// already records that location; every new backup uses
	// backupmeta.DumpLocation.
	LegacyDumpLocation bool
}

// BuildBackupJob renders a batchv1.Job that executes mysqlsh
// util.dumpInstance() against the selected source site.
//
// Credentials for MySQL (and, when targeting S3, for AWS) are mounted as
// files under /run/bloodraven/{mysql,aws}-creds rather than injected as
// environment variables via envFrom. This keeps plaintext secrets out of
// the pod spec and out of process-level /proc/PID/environ inspection.
// The embedded Python scripts read the files via the
// BLOODRAVEN_MYSQL_CREDS_DIR / BLOODRAVEN_AWS_CREDS_DIR env vars.
//
// Pod- and container-level security contexts are hardened by default
// (RunAsNonRoot, ReadOnlyRootFilesystem, Capabilities.Drop=ALL, seccomp
// RuntimeDefault). Users can override individual fields via
// spec.backup.podSecurityContext / containerSecurityContext; those
// override values are merged on top of the defaults, never the other
// way around.
//
// Encryption (spec.backup.profiles[].encryption) flips the Job shape
// into a two-phase layout:
//
//	initContainers:
//	    mysqlsh-dump   - mysqlsh writes to /staging (emptyDir).
//	containers:
//	    backup-encrypt-upload - bloodraven reads /staging, encrypts
//	                            each artifact with AES-256-GCM, and
//	                            uploads the ciphertext to the final
//	                            destination; emits the usual
//	                            BLOODRAVEN_DUMP_COMPLETE sentinel so
//	                            the reconciler status-parse path works
//	                            identically either way.
//
// The Job is not owner-ref'd here; the caller must attach an owner
// reference to the MysqlBackup CR via controllerutil.SetControllerReference
// before creating it.
func BuildBackupJob(in BackupJobInputs) (*batchv1.Job, error) {
	fg := in.FailoverGroup
	backup := in.Backup

	if in.SourceSite == "" {
		return nil, fmt.Errorf("backup job: source site is empty")
	}
	if in.CredsSecretName == "" {
		return nil, fmt.Errorf("backup job: creds secret name is empty")
	}
	if in.ScriptsConfigMapName == "" {
		return nil, fmt.Errorf("backup job: scripts configmap name is empty")
	}

	bspec := fg.Spec.Backup
	mysqlshImage := backupImage(fg)
	encryption := in.Profile.Encryption
	encrypted := in.Profile.EncryptionEnabled()
	// Treat a non-nil Encryption with a missing passphraseSecretKeyRef.name
	// as a hard misconfiguration. Falling back silently to the
	// unencrypted path would be an unsafe surprise — an operator who
	// set encryption.algorithm but forgot the Secret name would end up
	// with plaintext backups that their dashboard claims are encrypted.
	if encryption != nil && encryption.PassphraseSecretKeyRef.Name == "" {
		return nil, fmt.Errorf("backup job: profile %q encryption requires passphraseSecretKeyRef.name", in.Profile.Name)
	}

	// Job name derived from the backup CR name; capped at 63 chars.
	jobName := backupJobName(backup.Name)

	// Labels applied to both Job and pod so listings/queries work.
	labels := map[string]string{
		labelAppName:               "mysql-backup",
		labelInstance:              fg.Name,
		v1beta1.FailoverGroupLabel: fg.Name,
		v1beta1.SiteLabel:          in.SourceSite,
		v1beta1.MysqlBackupLabel:   backup.Name,
		v1beta1.BackupProfileLabel: in.Profile.Name,
		labelManagedBy:             managerName,
		v1beta1.ResourceLabel:      "backup",
	}
	if encrypted {
		labels[v1beta1.BackupEncryptedLabel] = v1beta1.LabelValueTrue
	}

	// --- Shared base envVars / storage / credentials volumes -----------
	//
	// Start by building the full "dump → storage target" wiring the
	// way the plain path uses it. When encryption is on we redirect the
	// mysqlsh output to a local emptyDir and move the real storage
	// wiring onto the encrypt-upload container; but all of the
	// downstream AWS / PVC plumbing is identical either way, so we
	// compute it once up-front.

	baseEnv := []corev1.EnvVar{
		{Name: "BLOODRAVEN_MYSQL_HOST", Value: backupMySQLHost(fg, in.SourceSite)},
		{Name: "BLOODRAVEN_MYSQL_CREDS_DIR", Value: backupCredsMountPath},
		{Name: "BLOODRAVEN_STORAGE_TYPE", Value: string(in.Profile.Storage.Type)},
	}
	if fg.Spec.TLS != nil {
		baseEnv = append(baseEnv,
			corev1.EnvVar{Name: "BLOODRAVEN_TLS", Value: "1"},
			// The TLS Secret is already mounted at mysqlTLSMountPath; naming
			// the CA lets the session verify the server instead of merely
			// encrypting to it.
			corev1.EnvVar{Name: "BLOODRAVEN_TLS_CA_FILE", Value: mysqlTLSMountPath + "/ca.crt"},
		)
	}

	// resolveBackupStorage returns the user-facing destination — S3
	// prefix / PVC path. In the encrypted flow this is the target the
	// uploader writes to, not the dump destination.
	placement := dumpPlacement{namespace: backup.Namespace, name: backup.Name, legacy: in.LegacyDumpLocation}
	outputURL, storageEnv, storageVolumes, storageMounts, err := resolveBackupStorage(fg, in.Profile, placement)
	if err != nil {
		return nil, err
	}

	// mysql-creds volume is used by both the plain dump and the
	// encrypted dump init container (bloodraven doesn't need mysql
	// creds; the uploader only talks to storage, not to MySQL).
	mysqlCredsVolume := corev1.Volume{
		Name: "mysql-creds",
		VolumeSource: corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  in.CredsSecretName,
				DefaultMode: ptr32(0o400),
			},
		},
	}
	mysqlCredsMount := corev1.VolumeMount{
		Name:      "mysql-creds",
		MountPath: backupCredsMountPath,
		ReadOnly:  true,
	}

	var awsCredsVolume *corev1.Volume
	var awsCredsMount *corev1.VolumeMount
	if in.Profile.Storage.Type == v1beta1.BackupStorageS3 && in.Profile.Storage.S3 != nil {
		awsCredsVolume = &corev1.Volume{
			Name: "aws-creds",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName:  in.Profile.Storage.S3.CredentialsSecretName,
					DefaultMode: ptr32(0o400),
				},
			},
		}
		awsCredsMount = &corev1.VolumeMount{
			Name:      "aws-creds",
			MountPath: backupAWSCredsMountPath,
			ReadOnly:  true,
		}
	}

	// Shared scripts volume (dump.py lives here).
	scriptsVolume := corev1.Volume{
		Name: "scripts",
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: in.ScriptsConfigMapName},
			},
		},
	}
	scriptsMount := corev1.VolumeMount{
		Name:      "scripts",
		MountPath: backupScriptsMountPath,
		ReadOnly:  true,
	}

	// Writable home for mysqlsh state + /tmp (needed because the
	// container-level default sets ReadOnlyRootFilesystem=true).
	mysqlshHomeVolume := corev1.Volume{
		Name:         "mysqlsh-home",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	tmpVolume := corev1.Volume{
		Name:         "tmp",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}

	dumpOptsJSON, err := marshalDumpOptions(in.Profile.Dump)
	if err != nil {
		return nil, err
	}

	activeDeadline := bspec.ActiveDeadlineSeconds
	if activeDeadline <= 0 {
		activeDeadline = 7200
	}
	backoffLimit := int32(2)
	if bspec.BackoffLimit != nil {
		backoffLimit = *bspec.BackoffLimit
	}

	podSC, containerSC := mergeSecurityContexts(fg.Spec.PlatformAssignsIDs(), bspec.PodSecurityContext, bspec.ContainerSecurityContext)

	// --- Backup stamp (D-8) --------------------------------------------
	//
	// The stamp's identity is pinned here, when the Job is built: the
	// backup, the source group, the source group's active PITR archive,
	// the dumped site and its server_id, and the dump's schema filters.
	// The Job's annotations carry the same UID and archive ID, so status
	// is recovered from the Job even when the status patch after create
	// is lost.
	stamp, err := backupStampTemplate(fg, backup, in.Profile, in.SourceSite, in.PITRArchiveID)
	if err != nil {
		return nil, err
	}
	stampJSON, err := json.Marshal(stamp)
	if err != nil {
		return nil, fmt.Errorf("backup job: marshal stamp template: %w", err)
	}
	// Schema names may hold "$": the kubelet expands EnvVar.Value, so the
	// JSON is escaped to reach the stamp, mysqlsh and status.dump.filters
	// as the profile wrote it (backupJobDumpFilters reads it back).
	stampEnv := corev1.EnvVar{Name: "BLOODRAVEN_BACKUP_STAMP", Value: literalArtifactEnvValue(string(stampJSON))}
	dumpOptsEnv := corev1.EnvVar{Name: "BLOODRAVEN_DUMP_OPTIONS", Value: literalArtifactEnvValue(dumpOptsJSON)}
	toolVolume := corev1.Volume{
		Name:         "bloodraven-tools",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	stampImage := operatorImageFromEnv
	if stampImage == "" {
		stampImage = "bloodraven:latest"
	}
	stampContainer := corev1.Container{
		Name:  backupStampInitContainerName,
		Image: stampImage,
		// The init container's own stdout carries the error; the
		// termination message names the refusal.
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		Command:                  operatorCommand("backup-stamp"),
		Resources:                effectiveBackupResources(&backupResourcesSource{Resources: bspec.Resources}, defaultInitContainerResources()),
		SecurityContext:          containerSC,
	}
	stampContainer.Env = append(append([]corev1.EnvVar{}, baseEnv...),
		corev1.EnvVar{Name: "TZ", Value: "UTC"},
		corev1.EnvVar{Name: "BLOODRAVEN_OUTPUT_URL", Value: outputURL},
		stampEnv,
	)
	stampContainer.Env = append(stampContainer.Env, storageEnv...)
	if awsCredsMount != nil {
		stampContainer.Env = append(stampContainer.Env, corev1.EnvVar{Name: "BLOODRAVEN_AWS_CREDS_DIR", Value: backupAWSCredsMountPath})
	}
	stampContainer.VolumeMounts = []corev1.VolumeMount{mysqlCredsMount, {Name: "tmp", MountPath: tmpMountPath}}
	if awsCredsMount != nil {
		stampContainer.VolumeMounts = append(stampContainer.VolumeMounts, *awsCredsMount)
	}
	stampContainer.VolumeMounts = append(stampContainer.VolumeMounts, storageMounts...)
	if fg.Spec.TLS != nil {
		stampContainer.VolumeMounts = append(stampContainer.VolumeMounts, corev1.VolumeMount{
			Name: "tls", MountPath: "/etc/mysql/tls", ReadOnly: true,
		})
	}

	// --- Direct / staged split ----------------------------------------
	//
	// A GCS or Azure Blob profile is always staged: mysqlsh cannot write
	// there with workload identity, so it dumps to the staging volume and
	// the operator image uploads, with encryption only when the profile
	// asks for it.
	staged := encrypted || nativeObjectStore(in.Profile.Storage.Type)

	var initContainers []corev1.Container
	var mainContainer corev1.Container
	var volumes []corev1.Volume

	if !staged {
		// Legacy single-container layout. mysqlsh dumps directly to
		// the final storage target; status.artifactStorage.location reflects that
		// target verbatim.
		envVars := append([]corev1.EnvVar{}, baseEnv...)
		envVars = append(envVars, corev1.EnvVar{Name: "HOME", Value: mysqlshHomeMountPath})
		envVars = append(envVars, corev1.EnvVar{Name: "BLOODRAVEN_OUTPUT_URL", Value: outputURL})
		envVars = append(envVars, storageEnv...)
		envVars = append(envVars, dumpOptsEnv)
		if awsCredsMount != nil {
			envVars = append(envVars, corev1.EnvVar{
				Name: "BLOODRAVEN_AWS_CREDS_DIR", Value: backupAWSCredsMountPath,
			})
		}
		// mysqlsh writes @.done.json's end in the container's time zone;
		// UTC keeps it comparable with a target. The stamp's end step runs
		// the binary the backup-stamp init container installed.
		envVars = append(envVars,
			corev1.EnvVar{Name: "TZ", Value: "UTC"},
			stampEnv,
			corev1.EnvVar{Name: "BLOODRAVEN_STAMP_TOOL", Value: backupStampToolMountPath + "/bloodraven"},
			// The installed tool reports the schema inventory with its
			// end step (issue #373). dump.py is shared with Jobs built
			// by earlier releases, whose tool does not know the flags.
			corev1.EnvVar{Name: "BLOODRAVEN_DUMP_INVENTORY", Value: "1"},
		)
		stampContainer.Env = append(stampContainer.Env, corev1.EnvVar{Name: "BLOODRAVEN_STAMP_TOOL_DIR", Value: backupStampToolMountPath})
		stampContainer.VolumeMounts = append(stampContainer.VolumeMounts, corev1.VolumeMount{Name: "bloodraven-tools", MountPath: backupStampToolMountPath})
		initContainers = append(initContainers, stampContainer)

		mounts := []corev1.VolumeMount{mysqlCredsMount}
		if awsCredsMount != nil {
			mounts = append(mounts, *awsCredsMount)
		}
		mounts = append(mounts, scriptsMount,
			corev1.VolumeMount{Name: "mysqlsh-home", MountPath: mysqlshHomeMountPath},
			corev1.VolumeMount{Name: "tmp", MountPath: tmpMountPath},
		)
		mounts = append(mounts, storageMounts...)
		mounts = append(mounts, corev1.VolumeMount{Name: "bloodraven-tools", MountPath: backupStampToolMountPath, ReadOnly: true})

		volumes = append(volumes, mysqlCredsVolume)
		if awsCredsVolume != nil {
			volumes = append(volumes, *awsCredsVolume)
		}
		volumes = append(volumes, scriptsVolume, mysqlshHomeVolume, tmpVolume)
		volumes = append(volumes, storageVolumes...)
		volumes = append(volumes, toolVolume)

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

		mainContainer = corev1.Container{
			Name:            backupJobContainerName,
			Image:           mysqlshImage,
			Command:         mysqlshScriptCommand("dump.py"),
			Env:             envVars,
			Resources:       bspec.Resources,
			VolumeMounts:    mounts,
			SecurityContext: containerSC,
		}
	} else {
		// Staged layout. The passphrase Secret of an encrypted profile is
		// mounted on the uploader only; the mysqlsh dump container never
		// sees it (defense-in-depth: a mysqlsh exploit that read files in
		// its pod wouldn't surface the passphrase).
		if encrypted && encryption.PassphraseSecretKeyRef.Name == "" {
			return nil, fmt.Errorf("backup job: profile %q encryption requires passphraseSecretKeyRef.name", in.Profile.Name)
		}
		if encrypted && in.DumpKeySecretName == "" {
			return nil, fmt.Errorf("backup job: profile %q is encrypted but no dump-key snapshot was given", in.Profile.Name)
		}
		if operatorImageFromEnv == "" {
			return nil, fmt.Errorf("backup job: operator image is not configured (SetOperatorImageDefaults); required for the upload step of profile %q", in.Profile.Name)
		}

		// -------- Init container: mysqlsh → /staging -------------------
		// Size cap comes from spec.backup.stagingVolumeSizeLimit when
		// set (AUDIT H6). Leaving it unset preserves the previous
		// "bounded only by node ephemeral-storage" behavior.
		stagingVolume := corev1.Volume{
			Name:         "staging",
			VolumeSource: corev1.VolumeSource{EmptyDir: stagingEmptyDirSource(fg.Spec.Backup)},
		}

		dumpEnv := append([]corev1.EnvVar{}, baseEnv...)
		dumpEnv = append(dumpEnv,
			corev1.EnvVar{Name: "HOME", Value: mysqlshHomeMountPath},
			dumpOptsEnv,
			// Override to a local staging path; the uploader reads
			// from here and does the actual storage write.
			corev1.EnvVar{Name: "BLOODRAVEN_STORAGE_TYPE", Value: "PVC"},
			corev1.EnvVar{Name: "BLOODRAVEN_OUTPUT_URL", Value: backupStagingMountPath + "/" + backup.Name},
			// @.done.json's end is written in the container's time zone.
			corev1.EnvVar{Name: "TZ", Value: "UTC"},
		)

		dumpMounts := []corev1.VolumeMount{
			mysqlCredsMount,
			scriptsMount,
			{Name: "mysqlsh-home", MountPath: mysqlshHomeMountPath},
			{Name: "tmp", MountPath: tmpMountPath},
			{Name: "staging", MountPath: backupStagingMountPath},
		}
		if fg.Spec.TLS != nil {
			dumpMounts = append(dumpMounts, corev1.VolumeMount{
				Name: "tls", MountPath: "/etc/mysql/tls", ReadOnly: true,
			})
		}

		initContainers = append(initContainers, corev1.Container{}) // backup-stamp, filled in below
		initContainers = append(initContainers, corev1.Container{
			Name:            backupDumpInitContainerName,
			Image:           mysqlshImage,
			Command:         mysqlshScriptCommand("dump.py"),
			Env:             dumpEnv,
			Resources:       bspec.Resources,
			VolumeMounts:    dumpMounts,
			SecurityContext: containerSC,
		})

		// -------- Main container: bloodraven encrypt-upload -----------
		uploadEnv := []corev1.EnvVar{
			{Name: "BLOODRAVEN_BACKUP_NAME", Value: backup.Name},
			{Name: "BLOODRAVEN_SOURCE_DIR", Value: backupStagingMountPath + "/" + backup.Name},
			{Name: "BLOODRAVEN_STORAGE_TYPE", Value: string(in.Profile.Storage.Type)},
			{Name: "BLOODRAVEN_OUTPUT_URL", Value: outputURL},
		}
		uploadMounts := []corev1.VolumeMount{
			{Name: "staging", MountPath: backupStagingMountPath, ReadOnly: true},
			{Name: "tmp", MountPath: tmpMountPath},
		}
		var passphraseVolume *corev1.Volume
		uploadName := backupUploadContainerName
		if encrypted {
			uploadName = backupEncryptUploadContainerName
			passphraseVolume = &corev1.Volume{
				Name: "backup-passphrase",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName:  in.DumpKeySecretName,
						DefaultMode: ptr32(0o400),
						Items: []corev1.KeyToPath{
							{
								Key:  pitrKeySnapshotDataKey,
								Path: backupPassphraseFileName,
							},
						},
					},
				},
			}
			passphraseMount := corev1.VolumeMount{
				Name:      "backup-passphrase",
				MountPath: backupPassphraseMountPath,
				ReadOnly:  true,
			}
			uploadEnv = append(uploadEnv,
				corev1.EnvVar{
					Name:  "BLOODRAVEN_ENCRYPTION_ALGORITHM",
					Value: string(encryption.AlgorithmOrDefault()),
				},
				corev1.EnvVar{
					Name:  "BLOODRAVEN_BACKUP_PASSPHRASE_FILE",
					Value: backupPassphraseMountPath + "/" + backupPassphraseFileName,
				},
			)
			uploadMounts = append(uploadMounts, passphraseMount)
			// The stamp is BRV1-encrypted with the dump's passphrase, so the
			// stamp init container mounts it too; mysqlsh still never sees it.
			stampContainer.Env = append(stampContainer.Env, corev1.EnvVar{
				Name:  "BLOODRAVEN_BACKUP_PASSPHRASE_FILE",
				Value: backupPassphraseMountPath + "/" + backupPassphraseFileName,
			})
			stampContainer.VolumeMounts = append(stampContainer.VolumeMounts, passphraseMount)
		} else {
			uploadEnv = append(uploadEnv, corev1.EnvVar{Name: "BLOODRAVEN_UPLOAD_PLAINTEXT", Value: "1"})
		}
		initContainers[0] = stampContainer
		uploadEnv = append(uploadEnv, storageEnv...)
		if awsCredsMount != nil {
			uploadEnv = append(uploadEnv, corev1.EnvVar{
				Name: "BLOODRAVEN_AWS_CREDS_DIR", Value: backupAWSCredsMountPath,
			})
		}
		// The uploader is the staged Job's final step: it adds
		// serverClock.end to the stamp once the upload succeeded.
		uploadEnv = append(uploadEnv, stampEnv)

		if awsCredsMount != nil {
			uploadMounts = append(uploadMounts, *awsCredsMount)
		}
		uploadMounts = append(uploadMounts, storageMounts...)

		volumes = append(volumes, mysqlCredsVolume)
		if awsCredsVolume != nil {
			volumes = append(volumes, *awsCredsVolume)
		}
		volumes = append(volumes, scriptsVolume, mysqlshHomeVolume, tmpVolume, stagingVolume)
		if passphraseVolume != nil {
			volumes = append(volumes, *passphraseVolume)
		}
		volumes = append(volumes, storageVolumes...)
		if fg.Spec.TLS != nil {
			volumes = append(volumes, corev1.Volume{
				Name: "tls",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{SecretName: fg.Spec.TLS.SecretName},
				},
			})
		}

		mainContainer = corev1.Container{
			Name:            uploadName,
			Image:           operatorImageFromEnv,
			Command:         operatorCommand("encrypt-upload"),
			Env:             uploadEnv,
			Resources:       bspec.Resources,
			VolumeMounts:    uploadMounts,
			SecurityContext: containerSC,
		}
	}

	annotations := map[string]string{
		v1beta1.BackupJobFailoverGroupUIDAnnotation: string(stamp.Source.UID),
		v1beta1.BackupJobPITRArchiveIDAnnotation:    stamp.PITRArchiveID,
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   fg.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: batchv1.JobSpec{
			ActiveDeadlineSeconds: &activeDeadline,
			BackoffLimit:          &backoffLimit,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: annotations},
				Spec: corev1.PodSpec{
					RestartPolicy:    corev1.RestartPolicyNever,
					ImagePullSecrets: bspec.ImagePullSecrets,
					SecurityContext:  podSC,
					// Backup execution Jobs run mysqlsh/bloodraven and
					// never call the Kubernetes API, so we drop the
					// auto-mounted ServiceAccount token to shrink the
					// blast radius of a container compromise.
					AutomountServiceAccountToken: boolPtr(false),
					// The dump reads the (usually replica) source site over
					// its Service and may mount a node-pinned backup PVC, so
					// it must be schedulable on, and not evicted from, the
					// read-only side by a failover.
					Tolerations:    groupReadOnlyTolerations(fg),
					InitContainers: initContainers,
					Containers:     []corev1.Container{mainContainer},
					Volumes:        volumes,
				},
			},
		},
	}
	if nativeObjectStore(in.Profile.Storage.Type) {
		access, _, err := objectAccessForProfile(&in.Profile)
		if err != nil {
			return nil, err
		}
		access.applyIdentity(&job.Spec.Template)
	}

	return job, nil
}

// backupStampTemplate is the stamp identity a backup Job pins: everything
// but serverClock and createdAt, which the Job adds. ServerID is the
// source site's spec.sites[].serverID (the same resolver the mysqld render
// uses), which the backup-stamp init container checks against the server
// it reaches.
//
// archiveID is the archive the group's rendered writers archive to (K5):
// a backup is a PITR baseline only for the archive the pods actually
// write, which a held render can keep on the previous prefix.
func backupStampTemplate(fg *v1beta1.MysqlFailoverGroup, backup *v1beta1.MysqlBackup, profile v1beta1.BackupProfile, sourceSite, archiveID string) (backupmeta.Stamp, error) {
	site := fg.Spec.SiteByName(sourceSite)
	if site == nil {
		return backupmeta.Stamp{}, fmt.Errorf("backup job: source site %q is not in spec.sites", sourceSite)
	}
	serverID, err := site.MySQLServerID()
	if err != nil {
		return backupmeta.Stamp{}, fmt.Errorf("backup job: %w", err)
	}
	if archiveID != "" && !pitrarchive.ValidArchiveID(archiveID) {
		return backupmeta.Stamp{}, fmt.Errorf("backup job: PITR archive ID %q is not an archive ID", archiveID)
	}
	var filters backupmeta.DumpFilters
	if d := profile.Dump; d != nil {
		filters.IncludeSchemas = append([]string(nil), d.IncludeSchemas...)
		filters.ExcludeSchemas = append([]string(nil), d.ExcludeSchemas...)
	}
	return backupmeta.Stamp{
		Kind:          backupmeta.StampKind,
		Version:       backupmeta.StampVersion,
		Backup:        backupmeta.ObjectRef{Namespace: backup.Namespace, Name: backup.Name, UID: backup.UID},
		Source:        backupmeta.ObjectRef{Namespace: fg.Namespace, Name: fg.Name, UID: fg.UID},
		PITRArchiveID: archiveID,
		Site:          sourceSite,
		ServerID:      serverID,
		DumpFilters:   filters,
	}, nil
}

// backupJobIdentity reads the source group UID and PITR archive ID pinned
// on a backup Job.
func backupJobIdentity(job *batchv1.Job) (types.UID, string) {
	if job == nil {
		return "", ""
	}
	return types.UID(job.Annotations[v1beta1.BackupJobFailoverGroupUIDAnnotation]), job.Annotations[v1beta1.BackupJobPITRArchiveIDAnnotation]
}

// mergeSecurityContexts returns the hardened pod- and container-level
// SecurityContexts used by backup, restore, and cleanup Jobs. User
// overrides from spec.backup.podSecurityContext /
// containerSecurityContext are merged on top of the defaults field by
// field: any unset user field stays at the default, any set user field
// wins.
//
// The defaults match the Restricted Pod Security Standard:
//
//	pod:
//	  RunAsNonRoot:   true
//	  RunAsUser:      27   (mysql)
//	  RunAsGroup:     27
//	  FSGroup:        27
//	  SeccompProfile: RuntimeDefault
//
//	container:
//	  AllowPrivilegeEscalation: false
//	  ReadOnlyRootFilesystem:   true
//	  RunAsNonRoot:             true
//	  Capabilities.Drop:        [ALL]
//	  SeccompProfile:           RuntimeDefault
//
// The `27` UID matches the stock MySQL image and keeps the dump Job
// compatible with PVC volumes written by the main MySQL Deployment.
//
// platformIDs (spec.idAssignment: Platform) drops the three ID defaults:
// the platform assigns them and rejects a pod that asks for 27. The
// container's image then has to run as a non-root uid by itself, or the
// platform has to assign one, for RunAsNonRoot to admit it.
func mergeSecurityContexts(platformIDs bool, userPod *corev1.PodSecurityContext, userContainer *corev1.SecurityContext) (*corev1.PodSecurityContext, *corev1.SecurityContext) {
	t := true
	f := false
	mysqlUID := int64(27)
	mysqlGID := int64(27)

	pod := &corev1.PodSecurityContext{
		RunAsNonRoot: &t,
		RunAsUser:    &mysqlUID,
		RunAsGroup:   &mysqlGID,
		FSGroup:      &mysqlGID,
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
	if platformIDs {
		pod.RunAsUser, pod.RunAsGroup, pod.FSGroup = nil, nil, nil
	}
	if userPod != nil {
		if userPod.RunAsNonRoot != nil {
			pod.RunAsNonRoot = userPod.RunAsNonRoot
		}
		if userPod.RunAsUser != nil {
			pod.RunAsUser = userPod.RunAsUser
		}
		if userPod.RunAsGroup != nil {
			pod.RunAsGroup = userPod.RunAsGroup
		}
		if userPod.FSGroup != nil {
			pod.FSGroup = userPod.FSGroup
		}
		if userPod.FSGroupChangePolicy != nil {
			pod.FSGroupChangePolicy = userPod.FSGroupChangePolicy
		}
		if userPod.SeccompProfile != nil {
			pod.SeccompProfile = userPod.SeccompProfile
		}
		if userPod.SELinuxOptions != nil {
			pod.SELinuxOptions = userPod.SELinuxOptions
		}
		if userPod.WindowsOptions != nil {
			pod.WindowsOptions = userPod.WindowsOptions
		}
		if len(userPod.SupplementalGroups) > 0 {
			pod.SupplementalGroups = userPod.SupplementalGroups
		}
		if len(userPod.Sysctls) > 0 {
			pod.Sysctls = userPod.Sysctls
		}
	}

	c := &corev1.SecurityContext{
		AllowPrivilegeEscalation: &f,
		ReadOnlyRootFilesystem:   &t,
		RunAsNonRoot:             &t,
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
	if userContainer != nil {
		if userContainer.AllowPrivilegeEscalation != nil {
			c.AllowPrivilegeEscalation = userContainer.AllowPrivilegeEscalation
		}
		if userContainer.ReadOnlyRootFilesystem != nil {
			c.ReadOnlyRootFilesystem = userContainer.ReadOnlyRootFilesystem
		}
		if userContainer.RunAsNonRoot != nil {
			c.RunAsNonRoot = userContainer.RunAsNonRoot
		}
		if userContainer.RunAsUser != nil {
			c.RunAsUser = userContainer.RunAsUser
		}
		if userContainer.RunAsGroup != nil {
			c.RunAsGroup = userContainer.RunAsGroup
		}
		if userContainer.Privileged != nil {
			c.Privileged = userContainer.Privileged
		}
		if userContainer.ProcMount != nil {
			c.ProcMount = userContainer.ProcMount
		}
		if userContainer.Capabilities != nil {
			c.Capabilities = userContainer.Capabilities
		}
		if userContainer.SeccompProfile != nil {
			c.SeccompProfile = userContainer.SeccompProfile
		}
		if userContainer.SELinuxOptions != nil {
			c.SELinuxOptions = userContainer.SELinuxOptions
		}
		if userContainer.WindowsOptions != nil {
			c.WindowsOptions = userContainer.WindowsOptions
		}
	}

	return pod, c
}

// backupMySQLHost returns the in-cluster hostname of a site's MySQL service.
func backupMySQLHost(fg *v1beta1.MysqlFailoverGroup, siteName string) string {
	return fmt.Sprintf("%s:%d", internalSiteServiceHost(fg.Name, siteName, fg.Namespace), mysqlPort)
}

// dumpPlacement places one backup's dump under a profile's prefix or
// subPath. Every storage backend resolves its location through it, so the
// layout (backupmeta.DumpLocation) is decided in one place.
type dumpPlacement struct {
	namespace, name string
	// legacy selects the pre-#270 "<prefix>/<name>" layout
	// (BackupJobInputs.LegacyDumpLocation).
	legacy bool
}

// under returns the dump location below prefix. prefix is the backend's
// own spelling and is used as given: S3 passes the prefix with its outer
// slashes trimmed, PVC the subPath exactly as configured, as both did before
// the namespace directory, so a legacy replacement reproduces the recorded
// location byte for byte.
func (p dumpPlacement) under(prefix string) string {
	if p.legacy {
		return backupmeta.LegacyDumpLocation(prefix, p.name)
	}
	return backupmeta.DumpLocation(prefix, p.namespace, p.name)
}

// check refuses a placement that cannot be written. The legacy layout has
// no namespace in its path, but the Job still stamps the backup's
// namespace, so both layouts need one. A prefix ending in a reserved
// namespace-directory segment is refused for new dumps only: a legacy
// replacement writes where its backup already recorded.
func (p dumpPlacement) check(prefix string) error {
	if p.name == "" {
		return fmt.Errorf("the backup has no name")
	}
	if p.namespace == "" {
		return fmt.Errorf("backup %q has no namespace to place its dump under", p.name)
	}
	if !p.legacy {
		return backupmeta.CheckProfilePrefix(prefix)
	}
	return nil
}

// resolveBackupStorage returns (outputURL, extraEnv, volumes, mounts) for
// the selected profile storage. For S3 destinations it also encodes the
// bucket/endpoint as env vars so the static Python script can pick them up
// without templating.
func resolveBackupStorage(fg *v1beta1.MysqlFailoverGroup, profile v1beta1.BackupProfile, placement dumpPlacement) (
	string, []corev1.EnvVar, []corev1.Volume, []corev1.VolumeMount, error) {

	switch profile.Storage.Type {
	case v1beta1.BackupStorageS3:
		s3 := profile.Storage.S3
		if s3 == nil {
			return "", nil, nil, nil, fmt.Errorf("profile %q storage.type=S3 but storage.s3 is nil", profile.Name)
		}
		// The prefix is normalized once, here, so the dump, its backup
		// stamp, status.artifactStorage.location, dump-meta and artifact cleanup all
		// spell the same bucket-relative key: "/prod" and "prod" are the
		// same prefix, as they are for the PITR archive. A leading "/"
		// would make the stamp writer's key differ from the key dump-meta
		// reads.
		//
		// MySQL Shell's S3 dump APIs treat BLOODRAVEN_OUTPUT_URL as a prefix and
		// append their own separators while listing/writing dump objects. Passing a
		// trailing slash yields a double-slash prefix ("name//") that S3-compatible
		// stores such as RustFS reject with InvalidArgument.
		prefix := strings.Trim(s3.Prefix, "/")
		if err := placement.check(prefix); err != nil {
			return "", nil, nil, nil, fmt.Errorf("backup job: profile %q storage.s3: %w", profile.Name, err)
		}
		outputURL := placement.under(prefix)
		env := []corev1.EnvVar{
			{Name: "BLOODRAVEN_S3_BUCKET", Value: s3.Bucket},
		}
		if s3.EndpointURL != "" {
			env = append(env, corev1.EnvVar{
				Name:  "BLOODRAVEN_S3_ENDPOINT_OVERRIDE",
				Value: s3.EndpointURL,
			})
		}
		if s3.Region != "" {
			env = append(env, corev1.EnvVar{Name: "AWS_REGION", Value: s3.Region})
		}
		return outputURL, env, nil, nil, nil

	case v1beta1.BackupStorageGCS, v1beta1.BackupStorageAzureBlob:
		access, prefix, err := objectAccessForProfile(&profile)
		if err != nil {
			return "", nil, nil, nil, err
		}
		// The bucket-relative key prefix, normalized as for S3; the
		// uploader records gs://<bucket>/<key>/ or
		// azblob://<account>/<container>/<key>/.
		prefix = strings.Trim(prefix, "/")
		if err := placement.check(prefix); err != nil {
			return "", nil, nil, nil, fmt.Errorf("backup job: profile %q storage.%s: %w", profile.Name, objectStorageField(profile.Storage.Type), err)
		}
		return placement.under(prefix), access.jobEnv(), access.jobVolumes(), access.jobMounts(), nil

	case v1beta1.BackupStoragePVC:
		pvc := profile.Storage.PVC
		if pvc == nil {
			return "", nil, nil, nil, fmt.Errorf("profile %q storage.type=PVC but storage.pvc is nil", profile.Name)
		}
		claim, _, err := pitrprofile.ClaimFor(fg.Name, profile.Name, pvc)
		if err != nil {
			return "", nil, nil, nil, err
		}
		sub := pvc.SubPath
		if err := checkPVCSubPath(sub); err != nil {
			return "", nil, nil, nil, fmt.Errorf("profile %q storage.pvc: %w", profile.Name, err)
		}
		if err := placement.check(sub); err != nil {
			return "", nil, nil, nil, fmt.Errorf("backup job: profile %q storage.pvc: %w", profile.Name, err)
		}
		outputPath := backupPVCMountPath + "/" + placement.under(sub)
		volumes := []corev1.Volume{{
			Name: "backups",
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: claim,
				},
			},
		}}
		mounts := []corev1.VolumeMount{{
			Name:      "backups",
			MountPath: backupPVCMountPath,
		}}
		env := []corev1.EnvVar{
			{Name: "BLOODRAVEN_PVC_MOUNT_PATH", Value: backupPVCMountPath},
		}
		return outputPath, env, volumes, mounts, nil

	default:
		return "", nil, nil, nil, fmt.Errorf("profile %q has unknown storage type %q", profile.Name, profile.Storage.Type)
	}
}

// marshalDumpOptions serializes the DumpOptions into the shape expected by
// mysqlsh util.dumpInstance(). Nil defaults fall back to the script's own
// defaults (i.e. mysqlsh defaults).
func marshalDumpOptions(d *v1beta1.DumpOptions) (string, error) {
	if d == nil {
		return "{}", nil
	}
	opts := map[string]any{}
	if d.Threads > 0 {
		opts["threads"] = d.Threads
	}
	if d.BytesPerChunk != "" {
		opts["bytesPerChunk"] = d.BytesPerChunk
	}
	if d.Compression != "" {
		opts["compression"] = d.Compression
	}
	if len(d.ExcludeSchemas) > 0 {
		opts["excludeSchemas"] = d.ExcludeSchemas
	}
	if len(d.IncludeSchemas) > 0 {
		opts["includeSchemas"] = d.IncludeSchemas
	}
	if d.Consistent != nil {
		opts["consistent"] = *d.Consistent
	}
	if d.Ocimds != nil {
		opts["ocimds"] = *d.Ocimds
	}
	b, err := json.Marshal(opts)
	if err != nil {
		return "", fmt.Errorf("marshal dump options: %w", err)
	}
	return string(b), nil
}

// errDumpGtidBaselineNeedsSkipBinlog reports LoadOptions that ask for a
// logged load where the dump's GTID baseline must be installed.
var errDumpGtidBaselineNeedsSkipBinlog = errors.New("installing the dump GTID set requires skipBinlog=true")

// marshalDumpGtidBaselineLoadOptions serializes LoadOptions like
// marshalLoadOptions and adds updateGtidSet:"replace", which makes
// util.loadDump() set the target's @@GLOBAL.gtid_purged to the dump's
// recorded gtidExecuted. It is an internal knob, deliberately not on
// v1beta1.LoadOptions.
//
// Use it only for a load into a fresh instance that will then replay
// archived binlogs with their original GTIDs (bootstrap PITR restore,
// backup verification): with the baseline in place, MySQL skips the
// replayed transactions the dump already contains. MySQL Shell documents
// pairing it with skipBinlog:true (it enforces that only on 5.7 targets):
// a logged load would also write the whole dump to the binlog under new
// local GTIDs, which the PITR archiver would then upload. skipBinlog is
// forced on, and an explicit skipBinlog=false is rejected with
// errDumpGtidBaselineNeedsSkipBinlog. Never use it on a live server:
// "replace" requires the dump set to be disjoint from what that server
// already executed.
func marshalDumpGtidBaselineLoadOptions(l *v1beta1.LoadOptions) (string, error) {
	if l != nil && l.SkipBinlog != nil && !*l.SkipBinlog {
		return "", errDumpGtidBaselineNeedsSkipBinlog
	}
	base, err := marshalLoadOptions(l)
	if err != nil {
		return "", err
	}
	opts := map[string]any{}
	if err := json.Unmarshal([]byte(base), &opts); err != nil {
		return "", fmt.Errorf("marshal load options: %w", err)
	}
	opts["updateGtidSet"] = "replace"
	opts["skipBinlog"] = true
	b, err := json.Marshal(opts)
	if err != nil {
		return "", fmt.Errorf("marshal load options: %w", err)
	}
	return string(b), nil
}

// deferIndexesByDefault returns a copy of l, never nil, that builds every
// secondary index after the table data unless l says otherwise. It leaves
// loadIndexes=false alone: util.loadDump() never builds an index it
// deferred there, so All would drop every secondary index. Do not use it
// for a per-schema restore of a live primary, where the late index builds
// would stall replication and the other schemas.
func deferIndexesByDefault(l *v1beta1.LoadOptions) *v1beta1.LoadOptions {
	out := l.DeepCopy()
	if out == nil {
		out = &v1beta1.LoadOptions{}
	}
	if out.DeferTableIndexes == "" && (out.LoadIndexes == nil || *out.LoadIndexes) {
		out.DeferTableIndexes = v1beta1.DeferTableIndexesAll
	}
	return out
}

// marshalLoadOptions serializes LoadOptions into the shape expected by
// mysqlsh util.loadDump().
func marshalLoadOptions(l *v1beta1.LoadOptions) (string, error) {
	if l == nil {
		return "{}", nil
	}
	opts := map[string]any{}
	if l.Threads > 0 {
		opts["threads"] = l.Threads
	}
	if l.SkipBinlog != nil {
		opts["skipBinlog"] = *l.SkipBinlog
	}
	if l.LoadIndexes != nil {
		opts["loadIndexes"] = *l.LoadIndexes
	}
	if l.DeferTableIndexes != "" {
		// util.loadDump() spells the values "all" and "fulltext".
		opts["deferTableIndexes"] = strings.ToLower(string(l.DeferTableIndexes))
	}
	if len(l.IncludeSchemas) > 0 {
		opts["includeSchemas"] = l.IncludeSchemas
	}
	if len(l.ExcludeSchemas) > 0 {
		opts["excludeSchemas"] = l.ExcludeSchemas
	}
	b, err := json.Marshal(opts)
	if err != nil {
		return "", fmt.Errorf("marshal load options: %w", err)
	}
	return string(b), nil
}
