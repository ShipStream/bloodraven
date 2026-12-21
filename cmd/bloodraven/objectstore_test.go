package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/backupcrypto"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

func TestStorageConfigFromEnv_GCS(t *testing.T) {
	t.Setenv("BLOODRAVEN_GCS_BUCKET", "lion-backups")
	t.Setenv("BLOODRAVEN_GCS_ENDPOINT_URL", "https://storage-psc.p.googleapis.com")
	t.Setenv("BLOODRAVEN_GCS_CREDS_DIR", "/run/bloodraven/gcs-creds")
	cfg, prefix, display, err := storageConfigFromEnv("GCS", "prod/lion-1")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GCS == nil || cfg.GCS.Bucket != "lion-backups" || cfg.GCS.EndpointURL != "https://storage-psc.p.googleapis.com" || cfg.GCS.CredsDir != "/run/bloodraven/gcs-creds" {
		t.Fatalf("cfg %+v", cfg.GCS)
	}
	if prefix != "prod/lion-1" || display != "gs://lion-backups/prod/lion-1/" {
		t.Fatalf("prefix %q display %q", prefix, display)
	}
	t.Setenv("BLOODRAVEN_GCS_BUCKET", "")
	if _, _, _, err := storageConfigFromEnv("GCS", "prod/lion-1"); err == nil {
		t.Fatal("a GCS config without a bucket was accepted")
	}
}

func TestCleanupGCSPrefix(t *testing.T) {
	// The namespace-directory layout and a legacy "<prefix>/<name>" location.
	for loc, want := range map[string]string{
		"gs://b/prod/ns_orders/lion-1/": "prod/ns_orders/lion-1/",
		"gs://b/prod/lion-1/":           "prod/lion-1/",
	} {
		if got, cerr := cleanupGCSPrefix(loc, "b", "lion-1"); cerr != nil || got != want {
			t.Fatalf("cleanupGCSPrefix(%q) = %q, %v; want %q", loc, got, cerr, want)
		}
	}
	for _, c := range []struct{ loc, bucket, name string }{
		{"gs://other/prod/lion-1/", "b", "lion-1"}, // cross-bucket
		{"prod/lion-1", "b", "lion-1"},             // not a URL
		{"gs://b/prod/lion-10/", "b", "lion-1"},    // another backup
		{"gs://b/prod/ns_orders/", "b", "lion-1"},  // a whole namespace directory
		{"gs://b/prod/../lion-1/", "b", "lion-1"},  // dot-dot
		{"gs://b/lion-1/", "", "lion-1"},           // no bucket
	} {
		if _, cerr := cleanupGCSPrefix(c.loc, c.bucket, c.name); cerr == nil {
			t.Errorf("cleanupGCSPrefix(%q, %q, %q) accepted", c.loc, c.bucket, c.name)
		}
	}
	req := artifactCleanupRequestFromEnv(func(k string) string {
		return map[string]string{
			"BLOODRAVEN_STORAGE_TYPE": "GCS", "BLOODRAVEN_BACKUP_NAME": "lion-1", "BLOODRAVEN_OUTPUT_URL": "gs://b/prod/lion-1/",
			"BLOODRAVEN_GCS_BUCKET": "b", "BLOODRAVEN_GCS_ENDPOINT_URL": "http://fake:4443", "BLOODRAVEN_GCS_CREDS_DIR": "/c",
			"BLOODRAVEN_S3_BUCKET": "ignored",
		}[k]
	})
	prefix, cfg, cerr := objectCleanupTarget(req)
	if cerr != nil || prefix != "prod/lion-1/" || cfg.GCS == nil || cfg.GCS.Bucket != "b" || cfg.GCS.EndpointURL != "http://fake:4443" || cfg.GCS.CredsDir != "/c" {
		t.Fatalf("objectCleanupTarget = %q, %+v, %v", prefix, cfg, cerr)
	}
}

func testPVCStore(t *testing.T) (sidecar.ArchiveStore, string) {
	t.Helper()
	root := t.TempDir()
	store, err := sidecar.NewArchiveStore(context.Background(), &sidecar.PITRConfig{StorageType: "PVC", PVC: &sidecar.PITRPVCConfig{
		MountPath: root, MountVerifier: sidecar.TempDirMountVerifierForTest,
	}})
	if err != nil {
		t.Fatal(err)
	}
	return store, root
}

func stageDump(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"@.json": `{"gtidExecuted":"x"}`, "@.done.json": `{"end":"2026-12-01 00:00:00"}`,
		"shop@orders@@0.tsv.zst": strings.Repeat("row\n", 1000), "sub/dir/file": "nested",
		dumpMetaFileName: `{"gtidExecuted":"x"}`,
	}
	for rel, body := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// A plaintext upload and its download round-trip the staged dump, and the
// download checks every file against the upload manifest.
func TestPlaintextUploadDownloadRoundTrip(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	store, _ := testPVCStore(t)
	src := stageDump(t)
	digests, total, err := uploadPlaintext(ctx, store, "prod/lion-1", src, logger)
	if err != nil {
		t.Fatal(err)
	}
	files := len(digests)
	if files != 4 || total == 0 {
		t.Fatalf("uploaded %d files, %d bytes; want the 4 dump files", files, total)
	}
	if _, ok, _ := store.Get(ctx, "prod/lion-1/"+dumpMetaFileName); ok {
		t.Fatal("the dump metadata sidecar file was uploaded")
	}
	target := t.TempDir()
	n, got, err := downloadPlaintext(ctx, store, "prod/lion-1", target, false, logger)
	if err != nil {
		t.Fatal(err)
	}
	if n != files || got != total {
		t.Fatalf("downloaded %d files, %d bytes; want %d, %d", n, got, files, total)
	}
	b, err := os.ReadFile(filepath.Join(target, "sub", "dir", "file"))
	if err != nil || string(b) != "nested" {
		t.Fatalf("nested file = %q, %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(target, uploadManifestFileName)); err == nil {
		t.Fatal("the upload manifest was handed to mysqlsh")
	}
}

func TestPlaintextDownloadRefusals(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	upload := func(t *testing.T) sidecar.ArchiveStore {
		store, _ := testPVCStore(t)
		if _, _, err := uploadPlaintext(ctx, store, "p/b", stageDump(t), logger); err != nil {
			t.Fatal(err)
		}
		return store
	}
	put := func(t *testing.T, store sidecar.ArchiveStore, key string, body []byte) {
		if err := store.Put(ctx, key, bytes.NewReader(body), int64(len(body))); err != nil {
			t.Fatal(err)
		}
	}
	cases := map[string]func(t *testing.T, store sidecar.ArchiveStore){
		"no manifest": func(t *testing.T, store sidecar.ArchiveStore) {
			if err := store.Delete(ctx, path.Join("p/b", uploadManifestFileName)); err != nil {
				t.Fatal(err)
			}
		},
		"changed file": func(t *testing.T, store sidecar.ArchiveStore) { put(t, store, "p/b/@.json", []byte("tampered")) },
		"missing file": func(t *testing.T, store sidecar.ArchiveStore) {
			if err := store.Delete(ctx, "p/b/@.done.json"); err != nil {
				t.Fatal(err)
			}
		},
		"unlisted file": func(t *testing.T, store sidecar.ArchiveStore) { put(t, store, "p/b/extra.tsv", []byte("x")) },
		"encrypted dump": func(t *testing.T, store sidecar.ArchiveStore) {
			put(t, store, path.Join("p/b", encryptionManifestFileName), []byte("{}"))
		},
		"ciphertext listed as plaintext": func(t *testing.T, store sidecar.ArchiveStore) {
			var ct bytes.Buffer
			if _, err := backupcrypto.Encrypt(&ct, strings.NewReader("secret"), []byte("pass-0123456789abcdef")); err != nil {
				t.Fatal(err)
			}
			put(t, store, "p/b/@.json", ct.Bytes())
			raw, _, _ := store.Get(ctx, path.Join("p/b", uploadManifestFileName))
			var m EncryptionManifest
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			sum, err := sha256File(writeTemp(t, ct.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			m.Files["@.json"] = sum
			b, _ := json.Marshal(m)
			put(t, store, path.Join("p/b", uploadManifestFileName), b)
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			store := upload(t)
			mutate(t, store)
			if _, _, err := downloadPlaintext(ctx, store, "p/b", t.TempDir(), false, logger); err == nil {
				t.Fatal("download accepted the altered dump")
			}
		})
	}
}

func writeTemp(t *testing.T, b []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// A direct restore source may hold a dump Bloodraven did not upload: with
// the manifest optional it is downloaded as it is, still never ciphertext.
func TestPlaintextDownloadWithoutManifest(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	store, _ := testPVCStore(t)
	for _, k := range []string{"d/@.json", "d/@.done.json", "d/t@0.tsv"} {
		if err := store.Put(ctx, k, strings.NewReader(k), int64(len(k))); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := downloadPlaintext(ctx, store, "d", t.TempDir(), false, logger); err == nil {
		t.Fatal("a prefix without a manifest was downloaded with the manifest required")
	}
	if n, _, err := downloadPlaintext(ctx, store, "d", t.TempDir(), true, logger); err != nil || n != 3 {
		t.Fatalf("optional manifest: %d files, %v", n, err)
	}
	var ct bytes.Buffer
	if _, err := backupcrypto.Encrypt(&ct, strings.NewReader("x"), []byte("pass-0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, "d/enc", bytes.NewReader(ct.Bytes()), int64(ct.Len())); err != nil {
		t.Fatal(err)
	}
	if _, _, err := downloadPlaintext(ctx, store, "d", t.TempDir(), true, logger); err == nil {
		t.Fatal("ciphertext was handed to mysqlsh as a plaintext dump")
	}
	if _, _, err := downloadPlaintext(ctx, store, "empty", t.TempDir(), true, logger); err == nil {
		t.Fatal("an empty prefix was downloaded as a dump")
	}
}

func TestStorageConfigFromEnv_AzureBlob(t *testing.T) {
	t.Setenv("BLOODRAVEN_AZURE_ACCOUNT", "lionbackups")
	t.Setenv("BLOODRAVEN_AZURE_CONTAINER", "mysql")
	t.Setenv("BLOODRAVEN_AZURE_CREDS_DIR", "/run/bloodraven/azure-creds")
	cfg, prefix, display, err := storageConfigFromEnv("AzureBlob", "prod/lion-1")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Azure == nil || cfg.Azure.Account != "lionbackups" || cfg.Azure.Container != "mysql" || cfg.Azure.CredsDir != "/run/bloodraven/azure-creds" {
		t.Fatalf("cfg %+v", cfg.Azure)
	}
	if prefix != "prod/lion-1" || display != "azblob://lionbackups/mysql/prod/lion-1/" {
		t.Fatalf("prefix %q display %q", prefix, display)
	}
	t.Setenv("BLOODRAVEN_AZURE_CONTAINER", "")
	if _, _, _, err := storageConfigFromEnv("AzureBlob", "prod/lion-1"); err == nil {
		t.Fatal("an Azure Blob config without a container was accepted")
	}
}

func TestCleanupAzurePrefix(t *testing.T) {
	// The namespace-directory layout and a legacy "<prefix>/<name>" location.
	for loc, want := range map[string]string{
		"azblob://acct/c/prod/ns_orders/lion-1/": "prod/ns_orders/lion-1/",
		"azblob://acct/c/prod/lion-1/":           "prod/lion-1/",
	} {
		if got, cerr := cleanupAzurePrefix(loc, "acct", "c", "lion-1"); cerr != nil || got != want {
			t.Fatalf("cleanupAzurePrefix(%q) = %q, %v; want %q", loc, got, cerr, want)
		}
	}
	for _, c := range []struct{ loc, account, container, name string }{
		{"azblob://other/c/prod/lion-1/", "acct", "c", "lion-1"},   // another account
		{"azblob://acct/d/prod/lion-1/", "acct", "c", "lion-1"},    // another container
		{"gs://c/prod/lion-1/", "acct", "c", "lion-1"},             // not azblob
		{"azblob://acct/c/prod/lion-10/", "acct", "c", "lion-1"},   // another backup
		{"azblob://acct/c/prod/ns_orders/", "acct", "c", "lion-1"}, // a whole namespace directory
		{"azblob://acct/c/lion-1/", "", "c", "lion-1"},             // no account
	} {
		if _, cerr := cleanupAzurePrefix(c.loc, c.account, c.container, c.name); cerr == nil {
			t.Errorf("cleanupAzurePrefix(%+v) accepted", c)
		}
	}
}
