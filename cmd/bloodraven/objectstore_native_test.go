package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// TestGCSBackupStepsNative is opt-in (BLOODRAVEN_OBJECTSTORE_NATIVE_TEST=1,
// docker). It runs the backup Job's GCS steps against fake-gcs-server
// through the production store: the plaintext upload of a staged dump and
// its manifest, the restore's checked download, and artifact cleanup of
// exactly that backup at its namespace-directory location (the stamp
// included; siblings, the same name in another namespace and a legacy
// "<prefix>/<name>" dump kept).
func TestGCSBackupStepsNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_OBJECTSTORE_NATIVE_TEST") != "1" {
		t.Skip("opt-in object store emulator test (BLOODRAVEN_OBJECTSTORE_NATIVE_TEST=1, docker)")
	}
	root := startFakeGCSForCmd(t, "lion-backups")
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := func() *sidecar.PITRConfig {
		return &sidecar.PITRConfig{StorageType: "GCS", GCS: &sidecar.PITRGCSConfig{Bucket: "lion-backups", EndpointURL: root, WithoutAuthentication: true}}
	}
	store, err := sidecar.NewArchiveStore(ctx, cfg())
	if err != nil {
		t.Fatal(err)
	}
	// The backup to clean up, a sibling whose name it prefixes, the same
	// name in another namespace's directory, and the same name at the
	// legacy "<prefix>/<name>" location: only the first may go.
	target := backupmeta.DumpLocation("prod", "orders", "lion-1")
	keys := []string{
		target,
		backupmeta.DumpLocation("prod", "orders", "lion-10"),
		backupmeta.DumpLocation("prod", "billing", "lion-1"),
		backupmeta.LegacyDumpLocation("prod", "lion-1"),
	}
	for _, key := range keys {
		if _, _, err := uploadPlaintext(ctx, store, key, stageDump(t), logger); err != nil {
			t.Fatalf("upload %s: %v", key, err)
		}
		if err := store.Put(ctx, backupmeta.StampKey(key), strings.NewReader("{}"), 2); err != nil {
			t.Fatal(err)
		}
	}
	if n, _, err := downloadPlaintext(ctx, store, target, t.TempDir(), false, logger); err != nil || n != 4 {
		t.Fatalf("download = %d files, %v", n, err)
	}

	req := artifactCleanupRequest{Name: "lion-1", StorageType: "GCS", Location: "gs://lion-backups/" + target + "/", Bucket: "lion-backups", Endpoint: root}
	n, cerr := runCleanupRequest(ctx, req, func(ctx context.Context, c *sidecar.PITRConfig) (cleanupStore, error) {
		c.GCS.WithoutAuthentication = true
		return sidecar.NewArchiveStore(ctx, c)
	})
	if cerr != nil {
		t.Fatalf("cleanup: %v", cerr)
	}
	if n != 5 {
		t.Errorf("cleanup deleted %d objects, want the 4 files and the manifest", n)
	}
	left, err := store.List(ctx, "prod/")
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range left {
		if strings.HasPrefix(k, target+"/") || k == backupmeta.StampKey(target) {
			t.Errorf("cleanup left %s", k)
		}
	}
	// Each other backup keeps its 4 files, manifest and stamp.
	if want := 6 * (len(keys) - 1); len(left) != want {
		t.Errorf("cleanup touched another backup: %d objects left, want %d: %q", len(left), want, left)
	}
}

func startFakeGCSForCmd(t *testing.T, bucket string) string {
	t.Helper()
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_FAKE_GCS_IMAGE")
	if image == "" {
		image = "fsouza/fake-gcs-server:1.52.2"
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	root := "http://127.0.0.1:" + port
	name := "br-gcs-cmd-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if out, err := exec.Command(docker, "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1:"+port+":4443", image,
		"-scheme", "http", "-port", "4443", "-backend", "memory", "-external-url", root).CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(docker, "rm", "-f", name).Run() })
	var lastErr error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		resp, err := http.Post(root+"/storage/v1/b?project=test", "application/json", strings.NewReader(`{"name":"`+bucket+`"}`))
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return root
			}
			lastErr = err
			continue
		}
		lastErr = err
	}
	t.Fatalf("fake-gcs-server did not start: %v", lastErr)
	return ""
}

// TestAzureBlobBackupStepsNative is TestGCSBackupStepsNative against
// Azurite, through the account-key credential.
func TestAzureBlobBackupStepsNative(t *testing.T) {
	if os.Getenv("BLOODRAVEN_OBJECTSTORE_NATIVE_TEST") != "1" {
		t.Skip("opt-in object store emulator test (BLOODRAVEN_OBJECTSTORE_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	image := os.Getenv("BLOODRAVEN_AZURITE_IMAGE")
	if image == "" {
		image = "mcr.microsoft.com/azure-storage/azurite:3.35.0"
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	name := "br-azure-cmd-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if out, err := exec.Command(docker, "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1:"+port+":10000", image,
		"azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck", "--loose").CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(docker, "rm", "-f", name).Run() })
	creds := t.TempDir()
	if err := os.WriteFile(creds+"/"+sidecar.AzureStorageKeyFileName,
		[]byte("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="), 0o600); err != nil {
		t.Fatal(err)
	}
	endpoint := "http://127.0.0.1:" + port + "/devstoreaccount1"
	ctx := context.Background()
	if err := createAzuriteContainer(ctx, endpoint, creds, "lion"); err != nil {
		t.Fatal(err)
	}
	cfg := &sidecar.PITRConfig{StorageType: "AzureBlob", Azure: &sidecar.PITRAzureConfig{
		Account: "devstoreaccount1", Container: "lion", EndpointURL: endpoint, CredsDir: creds,
	}}
	store, err := sidecar.NewArchiveStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// As for GCS: only the target goes, not a sibling whose name it
	// prefixes, the same name in another namespace's directory, or the same
	// name at the legacy "<prefix>/<name>" location.
	target := backupmeta.DumpLocation("prod", "orders", "lion-1")
	keys := []string{
		target,
		backupmeta.DumpLocation("prod", "orders", "lion-10"),
		backupmeta.DumpLocation("prod", "billing", "lion-1"),
		backupmeta.LegacyDumpLocation("prod", "lion-1"),
	}
	for _, key := range keys {
		if _, _, err := uploadPlaintext(ctx, store, key, stageDump(t), logger); err != nil {
			t.Fatalf("upload %s: %v", key, err)
		}
		if err := store.Put(ctx, backupmeta.StampKey(key), strings.NewReader("{}"), 2); err != nil {
			t.Fatal(err)
		}
	}
	if n, _, err := downloadPlaintext(ctx, store, target, t.TempDir(), false, logger); err != nil || n != 4 {
		t.Fatalf("download = %d files, %v", n, err)
	}
	req := artifactCleanupRequest{Name: "lion-1", StorageType: "AzureBlob", Location: "azblob://devstoreaccount1/lion/" + target + "/",
		Account: "devstoreaccount1", Bucket: "lion", Endpoint: endpoint, Creds: creds}
	n, cerr := runCleanupRequest(ctx, req, newCleanupStore)
	if cerr != nil {
		t.Fatalf("cleanup: %v", cerr)
	}
	if n != 5 {
		t.Errorf("cleanup deleted %d objects, want 5", n)
	}
	left, err := store.List(ctx, "prod/")
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range left {
		if strings.HasPrefix(k, target+"/") || k == backupmeta.StampKey(target) {
			t.Errorf("cleanup left %s", k)
		}
	}
	if want := 6 * (len(keys) - 1); len(left) != want {
		t.Errorf("cleanup touched another backup: %d objects left, want %d: %q", len(left), want, left)
	}
}

// createAzuriteContainer creates a container with the account key,
// retrying until Azurite answers.
func createAzuriteContainer(ctx context.Context, endpoint, credsDir, name string) error {
	var lastErr error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if lastErr = sidecar.CreateAzureContainerForTest(ctx, &sidecar.PITRAzureConfig{
			Account: "devstoreaccount1", Container: name, EndpointURL: endpoint, CredsDir: credsDir,
		}); lastErr == nil {
			return nil
		}
	}
	return lastErr
}
