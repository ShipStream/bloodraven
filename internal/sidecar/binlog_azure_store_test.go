package sidecar

import (
	"context"
	"crypto/md5" //nolint:gosec // the test checks Azure's Content-MD5
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

func TestAzureServiceURL(t *testing.T) {
	for _, c := range []struct{ account, endpoint, want string }{
		{"orders", "", "https://orders.blob.core.windows.net"},
		{"orders", "https://orders.blob.core.chinacloudapi.cn/", "https://orders.blob.core.chinacloudapi.cn"},
		{"devstoreaccount1", "http://azurite:10000/devstoreaccount1/", "http://azurite:10000/devstoreaccount1"},
	} {
		if got, err := AzureServiceURL(c.account, c.endpoint); err != nil || got != c.want {
			t.Errorf("AzureServiceURL(%q, %q) = %q, %v; want %q", c.account, c.endpoint, got, err, c.want)
		}
	}
	for _, bad := range []string{"azurite:10000", "ftp://h", "https://u:p@h", "https://h?sv=1", "https://h#f"} {
		if _, err := AzureServiceURL("a", bad); err == nil {
			t.Errorf("AzureServiceURL(%q) accepted", bad)
		}
	}
	if _, err := AzureServiceURL("", ""); err == nil {
		t.Error("no account and no endpoint accepted")
	}
}

// A mounted credentials Secret names exactly one of the account key and a
// SAS token, and is never replaced by ambient credentials.
func TestAzureCredentialsSecret(t *testing.T) {
	write := func(t *testing.T, files map[string]string) string {
		dir := t.TempDir()
		for k, v := range files {
			if err := os.WriteFile(filepath.Join(dir, k), []byte(v), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	cfg := func(dir string) *PITRAzureConfig {
		return &PITRAzureConfig{Account: "orders", Container: "mysql", CredsDir: dir}
	}
	ctx := context.Background()
	if _, err := newAzureStore(ctx, cfg(write(t, nil))); err == nil || !strings.Contains(err.Error(), "neither") {
		t.Errorf("empty Secret = %v, want a refusal", err)
	}
	both := write(t, map[string]string{AzureStorageKeyFileName: "a2V5", AzureStorageSASTokenFileName: "sv=x"})
	if _, err := newAzureStore(ctx, cfg(both)); err == nil || !strings.Contains(err.Error(), "both") {
		t.Errorf("key and SAS = %v, want a refusal", err)
	}
	if _, err := newAzureStore(ctx, cfg(write(t, map[string]string{AzureStorageKeyFileName: "not base64!"}))); err == nil {
		t.Error("an undecodable account key was accepted")
	}
	if _, err := newAzureStore(ctx, cfg(write(t, map[string]string{AzureStorageSASTokenFileName: "?sv=2024-01-01&sig=x"}))); err != nil {
		t.Errorf("SAS token: %v", err)
	}
	if _, err := newAzureStore(ctx, &PITRAzureConfig{Account: "orders"}); err == nil {
		t.Error("a config without a container was accepted")
	}
}

func TestAzureReaderChecksLengthAndMD5(t *testing.T) {
	data := []byte("binlog bytes")
	sum := md5.Sum(data) //nolint:gosec // see the import
	read := func(r *azureReader) error {
		_, err := io.ReadAll(r)
		return err
	}
	ok := &azureReader{key: "k", body: io.NopCloser(strings.NewReader(string(data))), size: int64(len(data)), want: sum[:], sum: md5.New()} //nolint:gosec // see the import
	if err := read(ok); err != nil {
		t.Fatalf("a matching read failed: %v", err)
	}
	bad := &azureReader{key: "k", body: io.NopCloser(strings.NewReader("other bytes!")), size: 12, want: sum[:], sum: md5.New()} //nolint:gosec // see the import
	if err := read(bad); err == nil || !strings.Contains(err.Error(), "MD5") {
		t.Fatalf("a read with the wrong MD5 = %v", err)
	}
	short := &azureReader{key: "k", body: io.NopCloser(strings.NewReader("bin")), size: int64(len(data)), sum: md5.New()} //nolint:gosec // see the import
	if err := read(short); err == nil {
		t.Fatal("a short read passed")
	}
}

func TestAzureErrorsClassify(t *testing.T) {
	notFound := azureError("open", "k", &azcore.ResponseError{StatusCode: http.StatusNotFound, ErrorCode: "BlobNotFound"})
	if !IsArchiveObjectMissing(notFound) || !errors.Is(notFound, os.ErrNotExist) {
		t.Errorf("404 = %v, want a missing object", notFound)
	}
	denied := azureError("list", "p", &azcore.ResponseError{StatusCode: http.StatusForbidden, ErrorCode: "AuthorizationPermissionMismatch"})
	if !isAccessDenied(denied) {
		t.Errorf("403 = %v, want access denied", denied)
	}
}
