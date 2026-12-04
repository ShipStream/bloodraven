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
