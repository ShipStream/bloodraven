package backupmeta

import (
	"fmt"
	"strings"
)

// DisplayLocation preserves the destination convention used by each producer.
func DisplayLocation(storageType, bucket, output string, encrypted bool) (string, error) {
	if output == "" {
		return "", fmt.Errorf("backup Job has no output destination")
	}
	switch storageType {
	case "PVC":
		return output, nil
	case "S3":
		if !encrypted {
			return output, nil
		}
		if bucket == "" {
			return "", fmt.Errorf("encrypted S3 backup Job has no bucket")
		}
		return fmt.Sprintf("s3://%s/%s/", bucket, strings.TrimSuffix(output, "/")), nil
	case "GCS":
		// Every GCS backup is uploaded by the operator, never by mysqlsh,
		// so its location is always the full URL.
		if bucket == "" {
			return "", fmt.Errorf("GCS backup Job has no bucket")
		}
		return fmt.Sprintf("gs://%s/%s/", bucket, strings.Trim(output, "/")), nil
	case "AzureBlob":
		// bucket is "<account>/<container>": every Azure Blob backup is
		// uploaded by the operator, and its location names the account.
		if strings.Count(bucket, "/") != 1 || strings.HasPrefix(bucket, "/") || strings.HasSuffix(bucket, "/") {
			return "", fmt.Errorf("Azure Blob backup Job has no storage account and container")
		}
		return fmt.Sprintf("azblob://%s/%s/", bucket, strings.Trim(output, "/")), nil
	default:
		return "", fmt.Errorf("backup Job has unknown storage type %q", storageType)
	}
}
