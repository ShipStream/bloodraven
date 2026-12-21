package backupmeta

import (
	"fmt"
	"path"
	"strconv"
	"strings"
)

// Artifact-cleanup exit codes shared by `bloodraven artifact-cleanup` and the
// MysqlBackup finalizer.
//
// The values avoid 1 and 2, which the Go runtime uses for os.Exit(1) paths
// and unrecovered panics, so a crash is never read as a refusal.
const (
	// CleanupExitRejected is a permanent refusal or configuration error
	// (EX_USAGE).
	CleanupExitRejected = 64
	// CleanupExitTransient is a storage error worth retrying (EX_TEMPFAIL).
	CleanupExitTransient = 75
)

const (
	cleanupCompletePrefix = "BLOODRAVEN_CLEANUP_COMPLETE"
	// CleanupFailedPrefix starts the termination message of a failed run.
	CleanupFailedPrefix = "BLOODRAVEN_CLEANUP_FAILED:"
	// CleanupSkippedPrefix starts the termination message of an abandoned
	// cleanup that deleted nothing because it could not prove the objects
	// at the location are the backup's (exit 0): the artifacts may remain,
	// so the key that decrypts them must remain too.
	CleanupSkippedPrefix = "BLOODRAVEN_CLEANUP_SKIPPED:"
)

// FormatCleanupSkipped is the skipped verdict with its reason.
func FormatCleanupSkipped(reason string) string {
	return CleanupSkippedPrefix + " " + reason
}

// ParseCleanupSkipped returns the reason of a skipped verdict; ok is false
// for any other text.
func ParseCleanupSkipped(message string) (reason string, ok bool) {
	for _, line := range strings.Split(message, "\n") {
		if rest, found := strings.CutPrefix(strings.TrimSpace(line), CleanupSkippedPrefix); found {
			return strings.TrimSpace(rest), true
		}
	}
	return "", false
}

// FormatCleanupComplete is the success verdict: the number of objects (S3) or
// files (PVC) that were deleted.
func FormatCleanupComplete(objects int) string {
	return fmt.Sprintf("%s objects=%d", cleanupCompletePrefix, objects)
}

// ParseCleanupComplete returns the deleted-object count from a success
// verdict. ok is false for any other text, including the verdict-less output
// of the legacy cleanup.py.
func ParseCleanupComplete(message string) (objects int, ok bool) {
	for _, line := range strings.Split(message, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[0] != cleanupCompletePrefix || !strings.HasPrefix(fields[1], "objects=") {
			continue
		}
		n, err := strconv.Atoi(strings.TrimPrefix(fields[1], "objects="))
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

// CleanupArtifactName returns the last path segment of an artifact location,
// which for every producer is the MysqlBackup name.
func CleanupArtifactName(location string) string {
	trimmed := strings.TrimRight(location, "/")
	if trimmed == "" {
		return ""
	}
	return path.Base(trimmed)
}

// SplitS3Location splits an S3 status.artifactStorage.location into its bucket and object
// key. Plain dumps record a bucket-relative key (inBucket is false and key is
// the location); encrypted dumps record s3://<bucket>/<key>/.
func SplitS3Location(location string) (bucket, key string, inBucket bool) {
	rest, ok := strings.CutPrefix(location, "s3://")
	if !ok {
		return "", location, false
	}
	bucket, key, _ = strings.Cut(rest, "/")
	return bucket, key, true
}

// SplitGCSLocation splits a GCS status.artifactStorage.location,
// gs://<bucket>/<key>/, into its bucket and object key. ok is false for any
// other form: every GCS dump records the full URL.
func SplitGCSLocation(location string) (bucket, key string, ok bool) {
	rest, ok := strings.CutPrefix(location, "gs://")
	if !ok {
		return "", "", false
	}
	bucket, key, _ = strings.Cut(rest, "/")
	if bucket == "" {
		return "", "", false
	}
	return bucket, key, true
}

// SplitAzureLocation splits an Azure Blob status.artifactStorage.location,
// azblob://<account>/<container>/<key>/, into its parts. ok is false for
// any other form.
func SplitAzureLocation(location string) (account, container, key string, ok bool) {
	rest, ok := strings.CutPrefix(location, "azblob://")
	if !ok {
		return "", "", "", false
	}
	account, rest, _ = strings.Cut(rest, "/")
	container, key, _ = strings.Cut(rest, "/")
	if account == "" || container == "" {
		return "", "", "", false
	}
	return account, container, key, true
}
