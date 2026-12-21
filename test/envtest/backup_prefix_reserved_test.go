//go:build envtest

package envtest

import (
	"fmt"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
)

// #270: a profile's prefix (S3, GCS or Azure Blob) or subPath must not end in a segment spelled like
// a namespace directory ("ns_<namespace>"). Other segments, and restore
// sources (whose prefix is a dump directory), are not affected.
func TestBackupProfilePrefixReservesNamespaceDirectories(t *testing.T) {
	ns := createNamespace(t, "prefix-reserved")
	for i, tc := range []struct {
		name, field string
		set         func(*v1beta1.MysqlFailoverGroup)
		ok          bool
	}{
		{name: "s3 ns_ inside", set: func(fg *v1beta1.MysqlFailoverGroup) { pitrProfile(fg, "b").Storage.S3.Prefix = "ns_prod/dumps" }, ok: true},
		{name: "s3 ns_ last", field: "s3.prefix", set: func(fg *v1beta1.MysqlFailoverGroup) { pitrProfile(fg, "b").Storage.S3.Prefix = "prod/ns_orders" }},
		{name: "s3 ns_ last with slash", field: "s3.prefix", set: func(fg *v1beta1.MysqlFailoverGroup) { pitrProfile(fg, "b").Storage.S3.Prefix = "/ns_orders/" }},
		{name: "pvc ns_ inside", set: func(fg *v1beta1.MysqlFailoverGroup) { setPVC(fg, "ns_prod/dumps") }, ok: true},
		{name: "pvc ns_ last", field: "pvc.subPath", set: func(fg *v1beta1.MysqlFailoverGroup) { setPVC(fg, "prod/ns_orders") }},
		{name: "pvc ns_ last then dot", field: "pvc.subPath", set: func(fg *v1beta1.MysqlFailoverGroup) { setPVC(fg, "prod/ns_orders/./") }},
		{name: "restore source dump directory", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{S3: &v1beta1.S3Storage{
				Bucket: "archive", Prefix: "prod/ns_orders/nightly-1", CredentialsSecretName: "s3-creds"}}}
		}, ok: true},
		{name: "gcs ns_ inside", set: func(fg *v1beta1.MysqlFailoverGroup) { setGCS(fg, "ns_prod/dumps") }, ok: true},
		{name: "gcs ns_ last", field: "gcs.prefix", set: func(fg *v1beta1.MysqlFailoverGroup) { setGCS(fg, "prod/ns_orders") }},
		{name: "gcs ns_ last with slash", field: "gcs.prefix", set: func(fg *v1beta1.MysqlFailoverGroup) { setGCS(fg, "/ns_orders/") }},
		{name: "azureBlob ns_ inside", set: func(fg *v1beta1.MysqlFailoverGroup) { setAzureBlob(fg, "ns_prod/dumps") }, ok: true},
		{name: "azureBlob ns_ last", field: "azureBlob.prefix", set: func(fg *v1beta1.MysqlFailoverGroup) { setAzureBlob(fg, "prod/ns_orders") }},
		{name: "azureBlob ns_ last with slash", field: "azureBlob.prefix", set: func(fg *v1beta1.MysqlFailoverGroup) { setAzureBlob(fg, "/ns_orders/") }},
		{name: "azureBlob restore source dump directory", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{AzureBlob: &v1beta1.AzureBlobStorage{
				StorageAccount: "lionbackups", Container: "mysql", Prefix: "prod/ns_orders/nightly-1"}}}
		}, ok: true},
		{name: "gcs restore source dump directory", set: func(fg *v1beta1.MysqlFailoverGroup) {
			fg.Spec.InitFromBackup = &v1beta1.InitFromBackupSpec{Source: v1beta1.RestoreSource{GCS: &v1beta1.GCSStorage{
				Bucket: "archive", Prefix: "prod/ns_orders/nightly-1"}}}
		}, ok: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newPITRBindingFG(ns, fmt.Sprintf("reserved-%d", i))
			tc.set(fg)
			err := k8sClient.Create(ctx, fg)
			if tc.ok {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			if err == nil || !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "the last segment of "+tc.field+" must not start with ns_") {
				t.Fatalf("want a refusal of %s, got %v", tc.field, err)
			}
		})
	}
}

func setPVC(fg *v1beta1.MysqlFailoverGroup, subPath string) {
	pitrProfile(fg, "b").Storage = v1beta1.BackupStorage{Type: v1beta1.BackupStoragePVC, PVC: &v1beta1.PVCStorage{ClaimName: "c", SubPath: subPath}}
}

func setGCS(fg *v1beta1.MysqlFailoverGroup, prefix string) {
	pitrProfile(fg, "b").Storage = v1beta1.BackupStorage{Type: v1beta1.BackupStorageGCS, GCS: &v1beta1.GCSStorage{Bucket: "lion-backups", Prefix: prefix}}
}

func setAzureBlob(fg *v1beta1.MysqlFailoverGroup, prefix string) {
	pitrProfile(fg, "b").Storage = v1beta1.BackupStorage{Type: v1beta1.BackupStorageAzureBlob, AzureBlob: &v1beta1.AzureBlobStorage{
		StorageAccount: "lionbackups", Container: "mysql", Prefix: prefix}}
}
