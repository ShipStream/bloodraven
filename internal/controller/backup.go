package controller

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/pitrarchive/pitrprofile"
	"github.com/shipstream/bloodraven/internal/util"
)

//go:embed backup_script.py
var dumpScript string

//go:embed restore_script.py
var restoreScript string

//go:embed cleanup_script.py
var cleanupScript string

// BackupDumpScript returns the embedded Python dump script. Exposed so the
// failover-group reconciler can populate a shared ConfigMap.
func BackupDumpScript() string { return dumpScript }

// BackupRestoreScript returns the embedded Python load script.
func BackupRestoreScript() string { return restoreScript }

// BackupCleanupScript returns the embedded Python cleanup script used by
// the MysqlBackup finalizer to delete the underlying artifact (S3 prefix
// or PVC subdirectory) before the CR is removed.
func BackupCleanupScript() string { return cleanupScript }

// backupScriptsConfigMapName is the name of the shared ConfigMap that holds
// the dump.py / restore.py / cleanup.py scripts for a failover group. One
// per group.
func backupScriptsConfigMapName(fgName string) string {
	return fmt.Sprintf("mysql-%s-backup-scripts", fgName)
}

// backupCredsSecretName is the name of the derived Secret that carries the
// per-backup MYSQL_USER/MYSQL_PASSWORD parsed from the group's DSN secret.
func backupCredsSecretName(backupName string) string {
	return fmt.Sprintf("mysqlbackup-%s-creds", backupName)
}

// restoreCredsSecretName is the name of the derived Secret used by the
// one-shot restore Job.
func restoreCredsSecretName(fgName string) string {
	return fmt.Sprintf("mysql-%s-restore-creds", fgName)
}

// backupJobName returns the Job name for a given MysqlBackup.
func backupJobName(backupName string) string {
	return truncateDNS1123(fmt.Sprintf("mysqlbackup-%s", backupName))
}

// cleanupJobName returns the Job name for the artifact-cleanup Job
// attached to the MysqlBackup finalizer. The prefix differs from
// backupJobName's so that no backup's Job can take the name: the legacy
// "mysqlbackup-<name>-cleanup" was also backupJobName("<name>-cleanup").
func cleanupJobName(backupName string) string {
	return truncateDNS1123(fmt.Sprintf("mysqlcleanup-%s", backupName))
}

// legacyCleanupJobName is the cleanup Job name used by earlier operators.
// It is only trusted when the Job is controlled by the backup.
func legacyCleanupJobName(backupName string) string {
	return truncateDNS1123(fmt.Sprintf("mysqlbackup-%s-cleanup", backupName))
}

// restoreJobName returns the restore Job name for a given failover group
// and target site.
func restoreJobName(fgName, siteName string) string {
	return truncateDNS1123(fmt.Sprintf("mysql-%s-%s-restore", fgName, siteName))
}

// scheduleCronJobName returns the CronJob name for a given schedule entry.
func scheduleCronJobName(fgName, scheduleName string) string {
	return truncateCronJobName(fmt.Sprintf("mysql-%s-backup-%s", fgName, scheduleName))
}

// maxCronJobNameLength is the longest CronJob name the API server accepts.
// The CronJob controller names each Job <cronjob>-<scheduled time in
// minutes>, and the API server reserves 11 characters for that suffix (the
// hyphen plus up to 10 digits; 8 today) so the Job name fits a 63-character
// label: 63 - 11 = 52.
const maxCronJobNameLength = 52

// truncateCronJobName bounds a derived CronJob name to
// maxCronJobNameLength, as truncateDNS1123 does for 63.
func truncateCronJobName(name string) string {
	return truncateDNS1123To(name, maxCronJobNameLength)
}

// ownedBackupPVCName returns the operator-managed PVC name for a PVC-backed
// profile when the user does not set claimName. It delegates to
// pitrprofile so the provisioned PVC and the archive destination agree.
func ownedBackupPVCName(fgName, profileName string) string {
	return pitrprofile.OwnedBackupPVCName(fgName, profileName)
}

// ownedProfileClaim returns the operator-owned claim of a PVC profile with
// pvc.provisioned, resolved by pitrprofile.ClaimFor, and whether there is
// one. A claimName profile, an S3 profile and a profile whose pvc names no
// claim have none.
func ownedProfileClaim(fgName string, profile *v1beta1.BackupProfile) (string, bool) {
	if profile == nil || profile.Storage.Type != v1beta1.BackupStoragePVC {
		return "", false
	}
	claim, owned, err := pitrprofile.ClaimFor(fgName, profile.Name, profile.Storage.PVC)
	if err != nil || !owned {
		return "", false
	}
	return claim, true
}

// checkPVCSubPath rejects a PVC subPath with a ".." segment, which would
// put a dump, or read a restore source, outside the mounted PVC. The CRD
// rejects such values too; this covers objects stored before it did.
func checkPVCSubPath(sub string) error {
	for _, seg := range strings.Split(sub, "/") {
		if seg == ".." {
			return fmt.Errorf("subPath %q must not contain '..' segments", sub)
		}
	}
	return nil
}

// truncateDNS1123 truncates a name to 63 characters to fit the DNS-1123
// label limit and strips trailing non-alphanumeric characters so the
// result is always a valid Kubernetes resource name. When the raw name
// exceeds the limit we append a short hash of the original so truncated
// names that would otherwise collide stay distinct.
func truncateDNS1123(name string) string {
	return truncateDNS1123To(name, 63)
}

// truncateDNS1123To is truncateDNS1123 for a limit other than 63.
func truncateDNS1123To(name string, limit int) string {
	if len(name) <= limit {
		return trimDNS1123Tail(name)
	}
	// Reserve 9 chars for "-" + 8-char hex hash so the truncated body
	// plus the suffix stay within the limit.
	const reserve = 9
	sum := sha256.Sum256([]byte(name))
	suffix := "-" + hex.EncodeToString(sum[:])[:8]
	body := name[:limit-reserve]
	return trimDNS1123Tail(body) + suffix
}

// trimDNS1123Tail drops any trailing character that isn't a DNS-1123
// alphanumeric. This keeps names like "mysql-lion-backup-daily-" (with
// a trailing dash from truncation) valid.
func trimDNS1123Tail(s string) string {
	for len(s) > 0 {
		c := s[len(s)-1]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			return s
		}
		s = s[:len(s)-1]
	}
	return s
}

// findProfile locates a named BackupProfile on a MysqlFailoverGroup.
// Returns nil if the group has no backup spec or no matching profile.
func findProfile(fg *v1beta1.MysqlFailoverGroup, name string) *v1beta1.BackupProfile {
	if fg.Spec.Backup == nil {
		return nil
	}
	for i := range fg.Spec.Backup.Profiles {
		if fg.Spec.Backup.Profiles[i].Name == name {
			return &fg.Spec.Backup.Profiles[i]
		}
	}
	return nil
}

// backupImage returns the resolved backup image for a failover group.
func backupImage(fg *v1beta1.MysqlFailoverGroup) string {
	if fg.Spec.Backup != nil && fg.Spec.Backup.Image != "" {
		return fg.Spec.Backup.Image
	}
	return v1beta1.DefaultBackupImage
}

// backupPullSecrets returns spec.backup.imagePullSecrets, or nil when the
// group has no backup block.
func backupPullSecrets(fg *v1beta1.MysqlFailoverGroup) []corev1.LocalObjectReference {
	if fg.Spec.Backup == nil {
		return nil
	}
	return fg.Spec.Backup.ImagePullSecrets
}

// mysqlshScriptCommand is the command that runs one of the mounted Python
// scripts with mysqlsh. --no-defaults (accepted only as the first
// argument) keeps mysqlsh from reading option files: the Docker Official
// Image's /etc/my.cnf has a [client] socket, and mysqlsh, which reads the
// [mysqlsh] and [client] groups, then connects to that socket at start and
// exits before the script runs. The scripts pass every connection option
// explicitly. verify_script.sh runs restore.py the same way.
func mysqlshScriptCommand(script string) []string {
	return []string{"mysqlsh", "--no-defaults", "--no-wizard", "--py", "-f", backupScriptsMountPath + "/" + script}
}

// mysqlImageFor returns the resolved MySQL server image for a failover
// group. Mirrors the resolution used by the Deployment syncer in
// reconciler.go. Exposed here so backup CRs can stamp the tag in use at
// dump time onto MysqlBackup.status.mysqlImage.
func mysqlImageFor(fg *v1beta1.MysqlFailoverGroup) string {
	if fg.Spec.Image != "" {
		return fg.Spec.Image
	}
	return defaultMySQLImage
}

// ensureBackupLabels stamps the three canonical labels on a MysqlBackup
// based on its spec. Returns true when it actually changed anything so
// the caller can decide whether to issue an Update. Idempotent.
//
// The three labels are:
//
//	bloodraven.shipstream.io/failover-group   -> spec.failoverGroupRef.name
//	bloodraven.shipstream.io/backup-profile   -> spec.profileName
//	app.kubernetes.io/managed-by   -> bloodraven
//
// Stamping them for every MysqlBackup (including ad-hoc CRs created by
// `kubectl create`) means retention, finalizers, and the failover-group
// rollup can all use label-selector lookups without having to list and
// filter the whole namespace.
func ensureBackupLabels(backup *v1beta1.MysqlBackup) bool {
	desired := map[string]string{
		v1beta1.FailoverGroupLabel: backup.Spec.FailoverGroupRef.Name,
		v1beta1.BackupProfileLabel: backup.Spec.ProfileName,
		labelManagedBy:             managerName,
	}
	changed := false
	if backup.Labels == nil {
		backup.Labels = map[string]string{}
	}
	for k, v := range desired {
		if v == "" {
			continue
		}
		if backup.Labels[k] != v {
			backup.Labels[k] = v
			changed = true
		}
	}
	return changed
}

// humanBytes wraps util.HumanBytes so existing call sites keep the
// unexported, package-local name while a single definition lives in
// internal/util/bytefmt.go (AUDIT L8).
func humanBytes(n int64) string { return util.HumanBytes(n) }

// stagingEmptyDirSource produces the EmptyDirVolumeSource used for
// backup / restore / verify staging paths, applying the optional
// BackupSpec.StagingVolumeSizeLimit. Leaving the cap unset preserves
// the pre-AUDIT-H6 behavior where emptyDir size is bounded only by
// node ephemeral-storage — intended for dedicated-node deployments.
// Set the cap on any shared cluster to prevent a large dump from
// triggering DiskPressure on unrelated pods.
func stagingEmptyDirSource(backup *v1beta1.BackupSpec) *corev1.EmptyDirVolumeSource {
	src := &corev1.EmptyDirVolumeSource{}
	if backup != nil && backup.StagingVolumeSizeLimit != nil {
		lim := backup.StagingVolumeSizeLimit.DeepCopy()
		src.SizeLimit = &lim
	}
	return src
}

// ptr32 returns a pointer to the given int32. Used for Secret.DefaultMode
// in the backup / restore / cleanup Jobs.
func ptr32(v int32) *int32 { return &v }
