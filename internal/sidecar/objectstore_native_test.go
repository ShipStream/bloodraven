package sidecar

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The object store emulator tests are opt-in
// (BLOODRAVEN_OBJECTSTORE_NATIVE_TEST=1, docker; under a minute). They run
// the native backends against the emulators their vendors' tools test
// with: fake-gcs-server for GCS and Azurite for Azure Blob. The images are
// overridable (BLOODRAVEN_FAKE_GCS_IMAGE, BLOODRAVEN_AZURITE_IMAGE) so a new
// emulator release can be tried without a code change.

func objectStoreNativeTest(t *testing.T) string {
	t.Helper()
	if os.Getenv("BLOODRAVEN_OBJECTSTORE_NATIVE_TEST") != "1" {
		t.Skip("opt-in object store emulator test (BLOODRAVEN_OBJECTSTORE_NATIVE_TEST=1, docker)")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker is required")
	}
	return docker
}

// freeLocalPort returns a loopback port nothing listens on now. The
// emulator must know its published address before it starts (it writes it
// into resumable upload session URIs), so docker cannot pick the port.
func freeLocalPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func runEmulator(t *testing.T, docker string, args ...string) string {
	t.Helper()
	name := "br-objstore-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	out, err := exec.Command(docker, append([]string{"run", "-d", "--rm", "--name", name}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			logs, _ := exec.Command(docker, "logs", "--tail", "50", name).CombinedOutput()
			t.Logf("emulator logs:\n%s", logs)
		}
		_ = exec.Command(docker, "rm", "-f", name).Run()
	})
	return name
}

func waitHTTP(t *testing.T, url string) {
	t.Helper()
	var lastErr error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			return
		}
		lastErr = err
	}
	t.Fatalf("emulator at %s did not answer: %v", url, lastErr)
}

// startFakeGCS starts fake-gcs-server with an empty bucket and returns its
// service root.
func startFakeGCS(t *testing.T, bucket string) string {
	t.Helper()
	docker := objectStoreNativeTest(t)
	image := os.Getenv("BLOODRAVEN_FAKE_GCS_IMAGE")
	if image == "" {
		image = "fsouza/fake-gcs-server:1.52.2"
	}
	port := freeLocalPort(t)
	root := "http://127.0.0.1:" + strconv.Itoa(port)
	runEmulator(t, docker, "-p", "127.0.0.1:"+strconv.Itoa(port)+":4443", image,
		"-scheme", "http", "-port", "4443", "-backend", "memory", "-external-url", root)
	waitHTTP(t, root+"/storage/v1/b")
	body := `{"name":"` + bucket + `"}`
	resp, err := http.Post(root+"/storage/v1/b?project=test", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("create bucket %s: HTTP %d", bucket, resp.StatusCode)
	}
	return root
}

// TestGCSStoreNative runs the ArchiveStore conformance suite against
// fake-gcs-server through the production client: multipart and resumable
// uploads (a 20 MiB object spans three chunks), ranged and generation-
// pinned reads with their CRC32C check, ifGenerationMatch=0 creates and
// listing past one page's worth of keys.
func TestGCSStoreNative(t *testing.T) {
	root := startFakeGCS(t, "bloodraven-test")
	ctx := context.Background()
	store, err := NewArchiveStore(ctx, &PITRConfig{StorageType: "GCS", GCS: &PITRGCSConfig{
		Bucket: "bloodraven-test", EndpointURL: root, WithoutAuthentication: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	archiveStoreConformance(t, store, "conformance", 20<<20+12345)

	t.Run("pagination", func(t *testing.T) {
		const n = gcsListPageSize + 3
		for i := range n {
			k := "paged/" + strconv.Itoa(100000+i)
			if err := store.Put(ctx, k, bytes.NewReader([]byte("x")), 1); err != nil {
				t.Fatal(err)
			}
		}
		// fake-gcs-server answers in one page; the page token path is
		// covered against a scripted server (TestGCSClientListFollowsPageTokens).
		all, err := store.List(ctx, "paged/")
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != n {
			t.Fatalf("listed %d keys, want %d", len(all), n)
		}
	})
}

// TestGCSArchiveNative establishes a PITR archive on fake-gcs-server and
// archives a real binlog through it, plaintext and encrypted: the
// descriptor's atomic create (with its probe), a sealed file's upload and
// manifest, and a second writer's verification of the descriptor.
func TestGCSArchiveNative(t *testing.T) {
	root := startFakeGCS(t, "bloodraven-archive")
	ctx := context.Background()
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "plaintext", true: "encrypted"}[encrypted], func(t *testing.T) {
			var store ArchiveStore
			store, err := newGCSStore(ctx, &PITRGCSConfig{Bucket: "bloodraven-archive", EndpointURL: root, WithoutAuthentication: true})
			if err != nil {
				t.Fatal(err)
			}
			prefix := "plain/binlogs"
			if encrypted {
				store = WrapWithEncryption(store, []byte("archive key"))
				prefix = "enc/binlogs"
			}
			s, err := OpenArchiveForWrite(ctx, store, prefix, testArchiveIdentity(store), "iad", nil)
			if !errors.Is(err, ErrDescriptorAbsent) {
				t.Fatalf("open on an empty prefix = %v, want ErrDescriptorAbsent", err)
			}
			if err := s.EnsureCreated(ctx); err != nil {
				t.Fatalf("establish the archive: %v", err)
			}
			if again, err := OpenArchiveForWrite(ctx, store, prefix, testArchiveIdentity(store), "pdx", nil); err != nil || again.ArchiveID() != testArchiveID {
				t.Fatalf("second writer = %v, %q", err, again.ArchiveID())
			}

			a := newTestArchiver(&PITRConfig{ManifestPrefix: prefix, BinlogDir: t.TempDir()}, "iad", &stubRoleChecker{}, store, slog.Default())
			source := "testdata/incarnation-a.bin"
			id, err := a.localBinlogID(source)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.archiveOne(ctx, source, "mysql-bin.000001", id); err != nil {
				t.Fatalf("archive a binlog: %v", err)
			}
			keys, err := store.List(ctx, prefix+"/")
			if err != nil {
				t.Fatal(err)
			}
			if len(keys) < 3 {
				t.Fatalf("archive holds %q, want the descriptor, a manifest and the binlog", keys)
			}
		})
	}
}

// azuriteAccountKey is the well-known key of Azurite's devstoreaccount1.
const azuriteAccountKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

// startAzurite starts Azurite's blob service with containerName created,
// and returns the store config that reaches it with the account key.
func startAzurite(t *testing.T, containerName string) *PITRAzureConfig {
	t.Helper()
	docker := objectStoreNativeTest(t)
	image := os.Getenv("BLOODRAVEN_AZURITE_IMAGE")
	if image == "" {
		image = "mcr.microsoft.com/azure-storage/azurite:3.35.0"
	}
	port := freeLocalPort(t)
	runEmulator(t, docker, "-p", "127.0.0.1:"+strconv.Itoa(port)+":10000", image,
		"azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck", "--loose")
	creds := t.TempDir()
	if err := os.WriteFile(creds+"/"+AzureStorageKeyFileName, []byte(azuriteAccountKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &PITRAzureConfig{
		Account: "devstoreaccount1", Container: containerName,
		EndpointURL: "http://127.0.0.1:" + strconv.Itoa(port) + "/devstoreaccount1", CredsDir: creds,
	}
	store, err := newAzureStore(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	var lastErr error
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if _, lastErr = store.c.Create(context.Background(), nil); lastErr == nil {
			return cfg
		}
	}
	t.Fatalf("create container %s on Azurite: %v", containerName, lastErr)
	return nil
}

// TestAzureBlobStoreNative runs the ArchiveStore conformance suite against
// Azurite through the production client and the account-key credential:
// Put Blob and staged-block uploads with their MD5s (a 20 MiB object spans
// three blocks), ETag-pinned reads checked against Content-MD5,
// If-None-Match: * creates and listing.
func TestAzureBlobStoreNative(t *testing.T) {
	cfg := startAzurite(t, "bloodraven-test")
	store, err := NewArchiveStore(context.Background(), &PITRConfig{StorageType: "AzureBlob", Azure: cfg})
	if err != nil {
		t.Fatal(err)
	}
	archiveStoreConformance(t, store, "conformance", 20<<20+12345)

	t.Run("pagination", func(t *testing.T) {
		ctx := context.Background()
		const n = 5003
		for i := range n {
			if err := store.Put(ctx, "paged/"+strconv.Itoa(100000+i), bytes.NewReader([]byte("x")), 1); err != nil {
				t.Fatal(err)
			}
		}
		pages := 0
		var all []string
		if err := store.(*azureStore).ListPages(ctx, "paged/", func(keys []string) error {
			pages++
			all = append(all, keys...)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(all) != n || pages < 2 {
			t.Fatalf("listed %d keys in %d pages, want %d keys in at least 2", len(all), pages, n)
		}
	})
}

// TestAzureBlobArchiveNative is TestGCSArchiveNative on Azurite.
func TestAzureBlobArchiveNative(t *testing.T) {
	cfg := startAzurite(t, "bloodraven-archive")
	ctx := context.Background()
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "plaintext", true: "encrypted"}[encrypted], func(t *testing.T) {
			var store ArchiveStore
			store, err := newAzureStore(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			prefix := "plain/binlogs"
			if encrypted {
				store = WrapWithEncryption(store, []byte("archive key"))
				prefix = "enc/binlogs"
			}
			s, err := OpenArchiveForWrite(ctx, store, prefix, testArchiveIdentity(store), "iad", nil)
			if !errors.Is(err, ErrDescriptorAbsent) {
				t.Fatalf("open on an empty prefix = %v, want ErrDescriptorAbsent", err)
			}
			if err := s.EnsureCreated(ctx); err != nil {
				t.Fatalf("establish the archive: %v", err)
			}
			a := newTestArchiver(&PITRConfig{ManifestPrefix: prefix, BinlogDir: t.TempDir()}, "iad", &stubRoleChecker{}, store, slog.Default())
			source := "testdata/incarnation-a.bin"
			id, err := a.localBinlogID(source)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.archiveOne(ctx, source, "mysql-bin.000001", id); err != nil {
				t.Fatalf("archive a binlog: %v", err)
			}
		})
	}
}
