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
// exactly that backup (the stamp included, a sibling backup kept).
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
	for _, name := range []string{"lion-1", "lion-10"} {
		if _, _, err := uploadPlaintext(ctx, store, "prod/"+name, stageDump(t), logger); err != nil {
			t.Fatalf("upload %s: %v", name, err)
		}
		stamp := backupmeta.StampKey("prod/" + name)
		if err := store.Put(ctx, stamp, strings.NewReader("{}"), 2); err != nil {
			t.Fatal(err)
		}
	}
	if n, _, err := downloadPlaintext(ctx, store, "prod/lion-1", t.TempDir(), false, logger); err != nil || n != 4 {
		t.Fatalf("download = %d files, %v", n, err)
	}

	req := artifactCleanupRequest{Name: "lion-1", StorageType: "GCS", Location: "gs://lion-backups/prod/lion-1/", Bucket: "lion-backups", Endpoint: root}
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
		if strings.HasPrefix(k, "prod/lion-1/") || k == backupmeta.StampKey("prod/lion-1") {
			t.Errorf("cleanup left %s", k)
		}
	}
	if len(left) != 6 {
		t.Errorf("cleanup touched the sibling backup: %q", left)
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
	for _, n := range []string{"lion-1", "lion-10"} {
		if _, _, err := uploadPlaintext(ctx, store, "prod/"+n, stageDump(t), logger); err != nil {
			t.Fatalf("upload %s: %v", n, err)
		}
		if err := store.Put(ctx, backupmeta.StampKey("prod/"+n), strings.NewReader("{}"), 2); err != nil {
			t.Fatal(err)
		}
	}
	if n, _, err := downloadPlaintext(ctx, store, "prod/lion-1", t.TempDir(), false, logger); err != nil || n != 4 {
		t.Fatalf("download = %d files, %v", n, err)
	}
	req := artifactCleanupRequest{Name: "lion-1", StorageType: "AzureBlob", Location: "azblob://devstoreaccount1/lion/prod/lion-1/",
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
	if len(left) != 6 {
		t.Errorf("cleanup left %q, want only the sibling backup", left)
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
