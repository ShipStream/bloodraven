package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/shipstream/bloodraven/internal/backupcrypto"
	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/util"
)

// runEncryptUpload is the entry point for `bloodraven encrypt-upload`.
// It is the main container of a backup Job whose profile has
// spec.backup.profiles[].encryption set: mysqlsh first dumps to a
// staging emptyDir (see the `mysqlsh-dump` init container), then this
// subcommand walks the staged directory, encrypts every file with
// AES-256-GCM, and uploads the ciphertext to the profile's storage
// backend (S3, PVC, GCS or Azure Blob).
//
// The terminal BLOODRAVEN_DUMP_COMPLETE sentinel is identical to what
// the unencrypted dump script emits, so the operator's log-tail
// reconcile path works unchanged. Version 2 percent-encodes token values.
// The "location" field points at the encrypted ciphertext prefix, where
// the artifact actually lives on disk.
//
// With BLOODRAVEN_UPLOAD_PLAINTEXT=1 (and no passphrase) the same Job
// shape uploads the staged dump unencrypted, as the main container
// "backup-upload": GCS profiles always run this way, because mysqlsh
// cannot write to GCS. The files are uploaded verbatim with an upload
// manifest of their SHA-256 digests (BLOODRAVEN_UPLOAD.json), which the
// download side requires and checks.
//
// Env contract (inputs):
//
//	BLOODRAVEN_BACKUP_NAME             logical backup name (for logs)
//	BLOODRAVEN_SOURCE_DIR              local staging directory
//	BLOODRAVEN_STORAGE_TYPE            S3 | PVC | GCS | AzureBlob
//	BLOODRAVEN_OUTPUT_URL              S3, GCS or Azure Blob key prefix, or PVC mount-relative path
//	BLOODRAVEN_ENCRYPTION_ALGORITHM    algorithm identifier (AES-256-GCM)
//	BLOODRAVEN_BACKUP_PASSPHRASE_FILE  path to a file containing the passphrase
//	BLOODRAVEN_UPLOAD_PLAINTEXT        "1" instead of a passphrase: upload unencrypted
//	BLOODRAVEN_GCS_BUCKET              GCS bucket (GCS storage only)
//	BLOODRAVEN_GCS_ENDPOINT_URL        GCS endpoint override (optional)
//	BLOODRAVEN_GCS_CREDS_DIR           mounted credentials Secret (GCS, optional)
//	BLOODRAVEN_AZURE_ACCOUNT           storage account (Azure Blob only)
//	BLOODRAVEN_AZURE_CONTAINER         container (Azure Blob only)
//	BLOODRAVEN_AZURE_ENDPOINT_URL      blob service URL override (optional)
//	BLOODRAVEN_AZURE_CREDS_DIR         mounted key or SAS Secret (Azure Blob, optional)
//	BLOODRAVEN_S3_BUCKET               S3 bucket name (S3 storage only)
//	BLOODRAVEN_S3_ENDPOINT_OVERRIDE    S3 endpoint override (optional)
//	BLOODRAVEN_AWS_CREDS_DIR           directory with AWS_* files (S3 storage only)
//	BLOODRAVEN_PVC_MOUNT_PATH          PVC mount path (PVC storage only)
//	AWS_REGION                         AWS region (S3 storage only, optional)
//
// Env contract (outputs to stdout):
//
//	BLOODRAVEN_DUMP_COMPLETE v=2 location=<url> sizeBytes=<int> size=<human> \
//	                         gtidExecuted=... binlogFile=... binlogPos=...
//	BLOODRAVEN_DUMP_SCHEMAS v=2 location=<url> state=Complete|Truncated|Unknown ...
//
// Exit codes:
//
//	0  on success
//	2  on any hard failure (bad config, upload/encrypt error)
func runEncryptUpload(args []string) {
	baseLogger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	name := os.Getenv("BLOODRAVEN_BACKUP_NAME")
	srcDir := os.Getenv("BLOODRAVEN_SOURCE_DIR")
	storageType := os.Getenv("BLOODRAVEN_STORAGE_TYPE")
	outputURL := os.Getenv("BLOODRAVEN_OUTPUT_URL")
	passphraseFile := os.Getenv("BLOODRAVEN_BACKUP_PASSPHRASE_FILE")
	plaintext := os.Getenv(uploadPlaintextEnv) == "1"
	algorithm := os.Getenv("BLOODRAVEN_ENCRYPTION_ALGORITHM")
	if algorithm == "" && !plaintext {
		algorithm = backupcrypto.AlgorithmAESGCMName
	}

	// Plaintext is an explicit choice: a Job that lost its passphrase
	// env must fail, not upload a dump its profile says is encrypted.
	if name == "" || srcDir == "" || storageType == "" || outputURL == "" || (passphraseFile == "") != plaintext {
		baseLogger.Error("missing required env",
			"name", name != "", "src", srcDir != "",
			"storageType", storageType != "", "outputURL", outputURL != "",
			"passphrase", passphraseFile != "", "plaintext", plaintext)
		os.Exit(2)
	}

	// Bind the backup identity into every structured log line so an
	// on-call engineer correlating Job logs against a specific backup
	// has one field to grep on (see AUDIT H7).
	logger := baseLogger.With(
		"subcommand", "encrypt-upload",
		"backup", name,
		"storage_type", storageType,
		"output", outputURL,
		"algorithm", algorithm,
	)

	var passphrase []byte
	if !plaintext {
		var err error
		passphrase, err = backupcrypto.ReadPassphraseFile(passphraseFile)
		if err != nil {
			logger.Error("read passphrase", "error", err)
			os.Exit(2)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		cancel()
	}()

	cfg, keyPrefix, locationDisplay, err := encryptUploadStoreConfig(storageType, outputURL)
	if err != nil {
		logger.Error("resolve storage config", "error", err)
		os.Exit(2)
	}

	store, err := newArchiveStore(ctx, cfg)
	if err != nil {
		logger.Error("init archive store", "error", err)
		os.Exit(2)
	}

	// Parse the dump's completion sentinel (written by backup_script.py
	// into a sidecar file) so we can forward the GTID/binlog coords.
	// The sentinel lives as BLOODRAVEN_DUMP_META.json alongside the
	// mysqlsh dump artifacts — backup_script.py writes it when it sees
	// BLOODRAVEN_STORAGE_TYPE=PVC-with-staging-path, which is what the
	// init container runs with in the encrypted flow.
	meta := readDumpMeta(filepath.Join(srcDir, dumpMetaFileName))

	// The stamp is finished after the upload, but its end is known now:
	// refuse before uploading a dump whose stamp could not be finished,
	// which would leave a complete-looking artifact that every PITR
	// refuses (review B1).
	stamped := os.Getenv(backupStampTemplateEnv) != ""
	if stamped {
		if _, err := parseStampEnd(meta.ServerClockEnd); err != nil {
			logger.Error("finish backup stamp", "error", err)
			_ = os.WriteFile("/dev/termination-log", []byte(compactTerminationMessage("backup stamp: "+err.Error())), 0644)
			os.Exit(2)
		}
		// The location must still hold this backup's stamp before any
		// object is uploaded there: the end step's identity check comes
		// too late to keep this upload from overwriting another backup's
		// objects (review F016).
		if err := checkBackupStampOwnerFromEnv(ctx); err != nil {
			logger.Error("check backup stamp", "error", err)
			_ = os.WriteFile("/dev/termination-log", []byte(compactTerminationMessage("backup stamp: "+err.Error())), 0644)
			os.Exit(2)
		}
	}

	if plaintext {
		digests, total, err := uploadPlaintext(ctx, store, keyPrefix, srcDir, logger)
		if err != nil {
			logger.Error("upload", "error", err)
			os.Exit(2)
		}
		finishUploadedBackup(ctx, logger, stamped, meta, stagedDumpInventory(srcDir, digests, locationDisplay), backupmeta.DumpComplete{
			Location: locationDisplay, SizeBytes: total, Size: humanBytes(total),
			GtidExecuted: meta.GTIDExecuted, BinlogFile: meta.BinlogFile, BinlogPos: meta.BinlogPos,
			Files: len(digests),
		})
		return
	}

	printlnf("BLOODRAVEN_ENCRYPT_UPLOAD_START src=%s output=%s algorithm=%s",
		srcDir, outputURL, algorithm)

	runStart := time.Now()
	totalPlaintext, totalCiphertext, files, digests, err := encryptAndUpload(ctx, store, keyPrefix, srcDir, passphrase)
	if err != nil {
		logger.Error("encrypt-upload", "error", err)
		// Emit a sentinel the reconciler can parse into
		// bloodraven_backup_encrypt_failures_total (AUDIT M5).
		printlnf("BLOODRAVEN_ENCRYPT_METRICS stage=encrypt result=failure duration=%.3f bytes=%d files=%d",
			time.Since(runStart).Seconds(), totalPlaintext, files)
		os.Exit(2)
	}
	printlnf("BLOODRAVEN_ENCRYPT_METRICS stage=encrypt result=success duration=%.3f bytes=%d ciphertext=%d files=%d",
		time.Since(runStart).Seconds(), totalPlaintext, totalCiphertext, files)

	// Write the encryption manifest next to the objects so a reader
	// can discover that the prefix holds ciphertext even without the
	// MysqlBackup CR. The restore side falls back to this file when
	// the CR has been garbage-collected.
	manifestKey := path.Join(keyPrefix, encryptionManifestFileName)
	manifestBytes, err := json.MarshalIndent(EncryptionManifest{
		Version:   1,
		Algorithm: algorithm,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
		FileCount: files,
		Files:     digests,
	}, "", "  ")
	if err != nil {
		logger.Error("marshal encryption manifest", "error", err)
		os.Exit(2)
	}
	if err := store.Put(ctx, manifestKey, newBytesReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		logger.Error("upload encryption manifest", "error", err)
		os.Exit(2)
	}

	finishUploadedBackup(ctx, logger, stamped, meta, stagedDumpInventory(srcDir, digests, locationDisplay), backupmeta.DumpComplete{
		Location: locationDisplay, SizeBytes: totalPlaintext, Size: humanBytes(totalPlaintext),
		GtidExecuted: meta.GTIDExecuted, BinlogFile: meta.BinlogFile, BinlogPos: meta.BinlogPos,
		CiphertextBytes: totalCiphertext, Files: files, Encrypted: true, EncryptionAlgorithm: algorithm,
	})
}

// finishUploadedBackup ends an upload Job: the upload is its final step,
// so only now has the dump finished, and serverClock.end, which the dump
// captured on the source right after mysqlsh succeeded, goes into the
// stamp (D-8, D-52). Both upload modes build the inventory from this
// attempt's staged files and digests before finishing the stamp (#373).
// Keep the completion and inventory sentinels adjacent.
func finishUploadedBackup(ctx context.Context, logger *slog.Logger, stamped bool, meta dumpMeta, inv backupmeta.DumpSchemas, done backupmeta.DumpComplete) {
	logger.Info("dump schema inventory", "state", string(inv.State), "count", inv.Count, "listed", len(inv.Schemas), "reason", inv.Reason)
	if stamped {
		stamp, err := finishBackupStampFromEnv(ctx, meta.ServerClockEnd)
		if err != nil {
			logger.Error("finish backup stamp", "error", err)
			_ = os.WriteFile("/dev/termination-log", []byte(compactTerminationMessage("backup stamp: "+err.Error())), 0644)
			os.Exit(2)
		}
		logger.Info("backup stamp finished", "serverClockStart", stamp.ServerClock.Start.String(), "serverClockEnd", stamp.ServerClock.End.String())
	}
	printlnf("%s", backupmeta.FormatDumpComplete(done))
	printlnf("%s", backupmeta.FormatDumpSchemas(inv))
}

// uploadPlaintextEnv selects the plaintext upload (encrypt-upload) and
// download (decrypt-download) of a staged dump: "1", with no passphrase.
const uploadPlaintextEnv = "BLOODRAVEN_UPLOAD_PLAINTEXT"

// uploadManifestFileName is the manifest a plaintext upload writes last,
// beside the dump files: their SHA-256 digests. Its presence marks a
// complete upload, and the download refuses a prefix without it or with
// any file it does not list.
const uploadManifestFileName = "BLOODRAVEN_UPLOAD.json"

// uploadPlaintext uploads every staged file of srcDir verbatim under
// keyPrefix, then the upload manifest. It returns the file digests and the
// bytes uploaded.
func uploadPlaintext(ctx context.Context, store sidecar.ArchiveStore, keyPrefix, srcDir string, logger *slog.Logger) (map[string]string, int64, error) {
	relFiles, err := stagedDumpFiles(srcDir)
	if err != nil {
		return nil, 0, err
	}
	printlnf("BLOODRAVEN_UPLOAD_START src=%s files=%d", srcDir, len(relFiles))
	digests := make(map[string]string, len(relFiles))
	var total int64
	for _, rel := range relFiles {
		srcPath := filepath.Join(srcDir, filepath.FromSlash(rel))
		sha, err := sha256File(srcPath)
		if err != nil {
			return nil, 0, err
		}
		info, err := os.Stat(srcPath)
		if err != nil {
			return nil, 0, err
		}
		fileStart := time.Now()
		if err := util.RetryWithBackoff(ctx, nil, 2, 500*time.Millisecond, func() error {
			return store.PutFile(ctx, path.Join(keyPrefix, rel), srcPath)
		}); err != nil {
			return nil, 0, fmt.Errorf("upload %s: %w", rel, err)
		}
		// The staging volume is read-only to this container, so the file
		// cannot change under the upload; the digest above is the bytes
		// sent, and the store checks its own transfer.
		digests[rel] = sha
		total += info.Size()
		logger.Info("file uploaded", "rel", rel, "bytes", info.Size(), "sha256", sha, "duration_ms", time.Since(fileStart).Milliseconds())
	}
	manifest, err := json.MarshalIndent(EncryptionManifest{
		Version:   1,
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
		FileCount: len(relFiles),
		Files:     digests,
	}, "", "  ")
	if err != nil {
		return nil, 0, err
	}
	if err := store.Put(ctx, path.Join(keyPrefix, uploadManifestFileName), newBytesReader(manifest), int64(len(manifest))); err != nil {
		return nil, 0, fmt.Errorf("upload manifest: %w", err)
	}
	return digests, total, nil
}

// encryptUploadStoreConfig is the store config for encrypt-upload, which
// writes the backup under keyPrefix.
func encryptUploadStoreConfig(storageType, outputURL string) (*sidecar.PITRConfig, string, string, error) {
	cfg, keyPrefix, display, err := storageConfigFromEnv(storageType, outputURL)
	if err == nil && cfg.PVC != nil {
		cfg.PVC.Writable = true
		cfg.PVC.WritePrefix = keyPrefix
	}
	return cfg, keyPrefix, display, err
}

// decryptDownloadStoreConfig is the store config for decrypt-download.
// It only reads (the source PVC is mounted read-only), so the PVC store
// verifies the mount but does not probe write access.
//
// For PVC the operator passes BLOODRAVEN_SOURCE_PREFIX relative to the
// mount (backup.status.artifactStorage.location minus the mount path), while
// storageConfigFromEnv expects an absolute path under the mount, so a
// relative prefix is anchored at BLOODRAVEN_PVC_MOUNT_PATH first.
func decryptDownloadStoreConfig(storageType, sourcePrefix string) (*sidecar.PITRConfig, string, string, error) {
	if storageType == "PVC" && !filepath.IsAbs(sourcePrefix) {
		if mount := os.Getenv("BLOODRAVEN_PVC_MOUNT_PATH"); mount != "" {
			sourcePrefix = filepath.Join(mount, sourcePrefix)
		}
	}
	return storageConfigFromEnv(storageType, sourcePrefix)
}

// storageConfigFromEnv translates the BLOODRAVEN_STORAGE_* env vars into
// a sidecar.PITRConfig suitable for sidecar.NewArchiveStore, and
// returns the storage-relative key prefix to write under and the
// user-facing location string recorded on MysqlBackup.status.artifactStorage.location.
//
// Re-using PITRConfig for dumps is fine — the struct is just the
// storage plumbing (bucket/endpoint/creds or mount path), not
// anything PITR-specific. Keeping one store interface for both paths
// is the whole reason ArchiveStore exists in `internal/sidecar`.
func storageConfigFromEnv(storageType, outputURL string) (*sidecar.PITRConfig, string, string, error) {
	cfg := &sidecar.PITRConfig{StorageType: storageType}
	switch storageType {
	case "S3":
		bucket := os.Getenv("BLOODRAVEN_S3_BUCKET")
		if bucket == "" {
			return nil, "", "", fmt.Errorf("BLOODRAVEN_S3_BUCKET is required for S3 storage")
		}
		cfg.S3 = &sidecar.PITRS3Config{
			Bucket:      bucket,
			Region:      os.Getenv("AWS_REGION"),
			EndpointURL: os.Getenv("BLOODRAVEN_S3_ENDPOINT_OVERRIDE"),
			AWSCredsDir: os.Getenv("BLOODRAVEN_AWS_CREDS_DIR"),
		}
		// outputURL is already the relative key prefix (e.g.
		// "orders/<backup>/"). Strip trailing slashes when
		// resolving the per-file key.
		prefix := strings.TrimSuffix(outputURL, "/")
		display, err := backupmeta.DisplayLocation(storageType, bucket, outputURL, true)
		return cfg, prefix, display, err
	case "GCS":
		bucket := os.Getenv("BLOODRAVEN_GCS_BUCKET")
		if bucket == "" {
			return nil, "", "", fmt.Errorf("BLOODRAVEN_GCS_BUCKET is required for GCS storage")
		}
		cfg.GCS = &sidecar.PITRGCSConfig{
			Bucket:      bucket,
			EndpointURL: os.Getenv("BLOODRAVEN_GCS_ENDPOINT_URL"),
			CredsDir:    os.Getenv("BLOODRAVEN_GCS_CREDS_DIR"),
		}
		// outputURL is the bucket-relative key prefix, as for S3.
		prefix := strings.Trim(outputURL, "/")
		display, err := backupmeta.DisplayLocation(storageType, bucket, outputURL, true)
		return cfg, prefix, display, err
	case "AzureBlob":
		account, container := os.Getenv("BLOODRAVEN_AZURE_ACCOUNT"), os.Getenv("BLOODRAVEN_AZURE_CONTAINER")
		if account == "" || container == "" {
			return nil, "", "", fmt.Errorf("BLOODRAVEN_AZURE_ACCOUNT and BLOODRAVEN_AZURE_CONTAINER are required for Azure Blob storage")
		}
		cfg.Azure = &sidecar.PITRAzureConfig{
			Account:     account,
			Container:   container,
			EndpointURL: os.Getenv("BLOODRAVEN_AZURE_ENDPOINT_URL"),
			CredsDir:    os.Getenv("BLOODRAVEN_AZURE_CREDS_DIR"),
		}
		prefix := strings.Trim(outputURL, "/")
		display, err := backupmeta.DisplayLocation(storageType, account+"/"+container, outputURL, true)
		return cfg, prefix, display, err
	case "PVC":
		mount := os.Getenv("BLOODRAVEN_PVC_MOUNT_PATH")
		if mount == "" {
			return nil, "", "", fmt.Errorf("BLOODRAVEN_PVC_MOUNT_PATH is required for PVC storage")
		}
		cfg.PVC = &sidecar.PITRPVCConfig{MountPath: mount}
		// outputURL is the absolute per-pod path of the target
		// directory — but the archive store API takes storage-
		// relative keys, so peel off the mount prefix.
		rel, err := filepath.Rel(mount, outputURL)
		if err != nil || strings.HasPrefix(rel, "..") {
			return nil, "", "", fmt.Errorf("outputURL %q is not under PVC mount %q", outputURL, mount)
		}
		prefix := strings.TrimSuffix(filepath.ToSlash(rel), "/")
		display, displayErr := backupmeta.DisplayLocation(storageType, "", outputURL, true)
		return cfg, prefix, display, displayErr
	default:
		return nil, "", "", fmt.Errorf("unknown storage type %q", storageType)
	}
}

// encryptAndUpload walks srcDir recursively, encrypts every file with
// AES-256-GCM, and uploads the ciphertext to store at keyPrefix/<rel>.
// Returns (plaintext bytes, ciphertext bytes, file count, per-file
// plaintext sha256 map keyed by relative path). Symlinks are
// intentionally not followed — the staging emptyDir under mysqlsh's
// control shouldn't have any, and silently following them would widen
// the trust boundary.
func encryptAndUpload(ctx context.Context, store sidecar.ArchiveStore, keyPrefix, srcDir string, passphrase []byte) (int64, int64, int, map[string]string, error) {
	relFiles, err := stagedDumpFiles(srcDir)
	if err != nil {
		return 0, 0, 0, nil, err
	}
	var totalPT, totalCT int64
	digests := make(map[string]string, len(relFiles))
	for _, rel := range relFiles {
		if err := ctx.Err(); err != nil {
			return totalPT, totalCT, 0, nil, err
		}
		srcPath := filepath.Join(srcDir, filepath.FromSlash(rel))
		fileStart := time.Now()
		var ct, pt int64
		var sha string
		// Per-file bounded retry with exponential backoff: transient
		// PVC disk-pressure or S3 hiccups shouldn't force a full
		// re-dump when the Job's backoffLimit kicks in. 3 attempts
		// total, starting at 500ms (AUDIT L6).
		retryErr := util.RetryWithBackoff(ctx, nil, 2, 500*time.Millisecond, func() error {
			var innerErr error
			ct, pt, sha, innerErr = encryptOneAndUpload(ctx, store, path.Join(keyPrefix, rel), srcPath, passphrase)
			return innerErr
		})
		if retryErr != nil {
			return totalPT, totalCT, 0, nil, fmt.Errorf("upload %s: %w", rel, retryErr)
		}
		totalPT += pt
		totalCT += ct
		digests[rel] = sha
		logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
		logger.Info("encrypted file uploaded",
			"rel", rel,
			"plaintext_bytes", pt,
			"ciphertext_bytes", ct,
			"sha256", sha,
			"duration_ms", time.Since(fileStart).Milliseconds(),
		)
	}
	return totalPT, totalCT, len(relFiles), digests, nil
}

// stagedDumpFiles lists the regular files of the staged dump in srcDir,
// relative and slash-separated, in lexical order (a stable count, and a
// deterministic upload order for debugging). The dump metadata sidecar
// file is left out: the uploader carries its fields forward on the
// DUMP_COMPLETE sentinel instead.
func stagedDumpFiles(srcDir string) ([]string, error) {
	var relFiles []string
	err := filepath.Walk(srcDir, func(p string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		// Reject non-regular entries (symlinks, devices, FIFOs,
		// sockets). filepath.Walk uses lstat, so a symlink here is
		// visible as ModeSymlink — but the downstream os.Open would
		// follow it, letting a crafted link under the staging emptyDir
		// exfiltrate arbitrary container-reachable files. The staging
		// dir is operator-controlled; a non-regular entry is always a
		// bug or an attack.
		if !info.Mode().IsRegular() {
			return fmt.Errorf("reject non-regular file %q in staging dir (mode=%s)", p, info.Mode())
		}
		// Skip the dump metadata sidecar; encrypt-upload carries those
		// fields forward via the DUMP_COMPLETE sentinel instead.
		if info.Name() == dumpMetaFileName {
			return nil
		}
		rel, relErr := filepath.Rel(srcDir, p)
		if relErr != nil {
			return relErr
		}
		relFiles = append(relFiles, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", srcDir, err)
	}
	sort.Strings(relFiles)
	return relFiles, nil
}

// encryptOneAndUpload encrypts one file into a temp file under
// $TMPDIR, then Put-uploads the temp file to the archive store.
// Returns (ciphertext bytes, plaintext bytes, hex sha256 of plaintext).
// The temp file is always removed on exit. We do NOT encrypt into
// memory because dump chunks can be hundreds of megabytes and the Job
// pod typically runs with modest memory limits.
func encryptOneAndUpload(ctx context.Context, store sidecar.ArchiveStore, key, srcPath string, passphrase []byte) (int64, int64, string, error) {
	tmpFile, err := os.CreateTemp("", "bloodraven-enc-*")
	if err != nil {
		return 0, 0, "", fmt.Errorf("create temp: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)

	in, err := os.Open(srcPath)
	if err != nil {
		_ = tmpFile.Close()
		return 0, 0, "", fmt.Errorf("open %s: %w", srcPath, err)
	}
	defer in.Close()

	// Tee the plaintext through a sha256 hasher while encrypting, so
	// the manifest can carry a digest the restore side verifies
	// (AUDIT L1 — defence-in-depth for B1).
	hasher := sha256.New()
	tee := io.TeeReader(in, hasher)
	pt, err := backupcrypto.Encrypt(tmpFile, tee, passphrase)
	if err != nil {
		_ = tmpFile.Close()
		return 0, 0, "", fmt.Errorf("encrypt: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return 0, 0, "", fmt.Errorf("sync: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return 0, 0, "", fmt.Errorf("close: %w", err)
	}

	info, err := os.Stat(tmpPath)
	if err != nil {
		return 0, 0, "", fmt.Errorf("stat: %w", err)
	}
	ct := info.Size()
	sha := hex.EncodeToString(hasher.Sum(nil))

	if err := store.PutFile(ctx, key, tmpPath); err != nil {
		return ct, pt, sha, fmt.Errorf("put: %w", err)
	}
	return ct, pt, sha, nil
}

// runDecryptDownload is the entry point for `bloodraven decrypt-download`.
// It is used as an init container by encrypted-source restore Jobs:
// it downloads every object under the source prefix from storage,
// decrypts with the supplied passphrase, and writes the plaintext into
// a shared emptyDir (/staging) for the mysqlsh loadDump container to
// read. The restore main container then runs util.loadDump() against
// the local /staging path instead of talking to S3.
//
// Env contract (inputs):
//
//	BLOODRAVEN_TARGET_DIR              local directory to drop plaintext into
//	BLOODRAVEN_STORAGE_TYPE            S3 | PVC | GCS | AzureBlob
//	BLOODRAVEN_SOURCE_PREFIX           S3, GCS or Azure Blob key prefix, or PVC-relative path to source objects
//	BLOODRAVEN_BACKUP_PASSPHRASE_FILE  path to a file containing the passphrase
//	BLOODRAVEN_UPLOAD_PLAINTEXT        "1" instead of a passphrase: a plaintext upload
//	                                   (downloadPlaintext)
//	BLOODRAVEN_GCS_*, BLOODRAVEN_AZURE_* as for encrypt-upload
//	BLOODRAVEN_S3_BUCKET               S3 bucket (S3 only)
//	BLOODRAVEN_S3_ENDPOINT_OVERRIDE    S3 endpoint override (optional)
//	BLOODRAVEN_AWS_CREDS_DIR           AWS_* directory (S3 only)
//	BLOODRAVEN_PVC_MOUNT_PATH          PVC mount path (PVC only)
//	AWS_REGION                         AWS region (S3 only, optional)
func runDecryptDownload(args []string) {
	baseLogger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	targetDir := os.Getenv("BLOODRAVEN_TARGET_DIR")
	storageType := os.Getenv("BLOODRAVEN_STORAGE_TYPE")
	sourcePrefix := os.Getenv("BLOODRAVEN_SOURCE_PREFIX")
	passphraseFile := os.Getenv("BLOODRAVEN_BACKUP_PASSPHRASE_FILE")
	// Default strict: an object whose first bytes don't match the BRV1
	// magic is rejected as tampering, not passed through as plaintext.
	// Set BLOODRAVEN_ALLOW_PLAINTEXT_FALLBACK=1 to opt back into the
	// legacy mixed-encryption behavior (see AUDIT B1).
	allowPlaintext := false
	if v := os.Getenv("BLOODRAVEN_ALLOW_PLAINTEXT_FALLBACK"); v == "1" || v == "true" {
		allowPlaintext = true
	}

	plaintext := os.Getenv(uploadPlaintextEnv) == "1"
	if targetDir == "" || storageType == "" || sourcePrefix == "" || (passphraseFile == "") != plaintext {
		baseLogger.Error("missing required env",
			"target", targetDir != "", "storageType", storageType != "",
			"prefix", sourcePrefix != "", "passphrase", passphraseFile != "", "plaintext", plaintext)
		os.Exit(2)
	}

	logger := baseLogger.With(
		"subcommand", "decrypt-download",
		"storage_type", storageType,
		"prefix", sourcePrefix,
		"target", targetDir,
		"allow_plaintext_fallback", allowPlaintext,
	)

	var passphrase []byte
	if !plaintext {
		var err error
		passphrase, err = backupcrypto.ReadPassphraseFile(passphraseFile)
		if err != nil {
			logger.Error("read passphrase", "error", err)
			os.Exit(2)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		cancel()
	}()

	cfg, keyPrefix, _, err := decryptDownloadStoreConfig(storageType, sourcePrefix)
	if err != nil {
		logger.Error("resolve storage config", "error", err)
		os.Exit(2)
	}
	store, err := newArchiveStore(ctx, cfg)
	if err != nil {
		logger.Error("init archive store", "error", err)
		os.Exit(2)
	}

	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		logger.Error("mkdir target", "target", targetDir, "error", err)
		os.Exit(2)
	}

	if plaintext {
		absTarget, err := filepath.Abs(targetDir)
		if err != nil {
			logger.Error("abs target", "error", err)
			os.Exit(2)
		}
		manifestOptional := os.Getenv("BLOODRAVEN_DOWNLOAD_MANIFEST_OPTIONAL") == "1"
		files, total, err := downloadPlaintext(ctx, store, keyPrefix, absTarget, manifestOptional, logger)
		if err != nil {
			logger.Error("download", "error", err)
			_ = os.WriteFile("/dev/termination-log", []byte(compactTerminationMessage("download: "+err.Error())), 0644)
			os.Exit(2)
		}
		printlnf("BLOODRAVEN_DOWNLOAD_COMPLETE files=%d bytes=%d", files, total)
		return
	}

	printlnf("BLOODRAVEN_DECRYPT_DOWNLOAD_START prefix=%s target=%s", sourcePrefix, targetDir)

	runStart := time.Now()
	// Load the encryption manifest up front so we can verify each
	// plaintext's sha256 after decryption (AUDIT L1). Manifest is
	// optional — older artifacts without it skip verification.
	manifest := loadEncryptionManifest(ctx, store, keyPrefix, logger)
	keys, err := store.List(ctx, keyPrefix+"/")
	if err != nil {
		// Some PVC backends stringify the prefix without trailing slash
		// when the entry is a directory. Retry bare.
		keys, err = store.List(ctx, keyPrefix)
		if err != nil {
			logger.Error("list source", "error", err)
			os.Exit(2)
		}
	}
	// Resolve the absolute staging directory once so we can verify
	// every descendant path stays under it (defence against crafted
	// storage keys with "../" segments; see AUDIT H1).
	absTarget, err := filepath.Abs(targetDir)
	if err != nil {
		logger.Error("abs target", "error", err)
		os.Exit(2)
	}

	downloaded := 0
	totalBytes := int64(0)
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			logger.Error("context cancelled", "error", err)
			os.Exit(2)
		}
		rel := strings.TrimPrefix(key, keyPrefix)
		rel = strings.TrimPrefix(rel, "/")
		if rel == "" || strings.HasSuffix(key, "/") {
			// Directory placeholder on some S3-compat stores.
			continue
		}
		if rel == encryptionManifestFileName {
			// Skip the encryption marker; it's metadata about the
			// ciphertext set, not one of the dump files themselves.
			continue
		}
		dst, err := safeJoinUnderRoot(absTarget, rel)
		if err != nil {
			logger.Error("reject unsafe storage key", "key", key, "error", err)
			os.Exit(2)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			logger.Error("mkdir", "dir", filepath.Dir(dst), "error", err)
			os.Exit(2)
		}
		n, err := downloadAndDecrypt(ctx, store, key, dst, passphrase, allowPlaintext)
		if err != nil {
			logger.Error("decrypt", "key", key, "error", err)
			os.Exit(2)
		}
		// Verify plaintext sha256 against manifest (AUDIT L1). Missing
		// entries are skipped silently so artifacts written by older
		// encrypt-upload releases still restore.
		if manifest != nil {
			if expected, ok := manifest.Files[rel]; ok && expected != "" {
				actual, err := sha256File(dst)
				if err != nil {
					logger.Error("sha256", "key", key, "error", err)
					os.Exit(2)
				}
				if actual != expected {
					logger.Error("manifest sha256 mismatch", "key", key, "expected", expected, "actual", actual)
					_ = os.Remove(dst)
					os.Exit(2)
				}
			}
		}
		downloaded++
		totalBytes += n
		logger.Info("decrypted", "key", key, "bytes", n)
	}

	printlnf("BLOODRAVEN_DECRYPT_DOWNLOAD_COMPLETE files=%d bytes=%d", downloaded, totalBytes)
	printlnf("BLOODRAVEN_ENCRYPT_METRICS stage=decrypt result=success duration=%.3f bytes=%d files=%d",
		time.Since(runStart).Seconds(), totalBytes, downloaded)
}

// downloadPlaintext downloads a plaintext upload (uploadPlaintext) under
// keyPrefix into target and checks it against its upload manifest: the
// manifest must exist, every file it lists must be there with its SHA-256,
// and nothing else may be under the prefix. A prefix holding an
// encryption manifest is an encrypted dump and is refused, as is any
// object that carries the BRV1 header: plaintext mode never passes
// ciphertext to mysqlsh.
//
// manifestOptional (a direct restore source, which may hold a dump
// Bloodraven did not upload) downloads a prefix without a manifest as it
// is, with no digest check; a prefix with one is still checked against it.
func downloadPlaintext(ctx context.Context, store sidecar.ArchiveStore, keyPrefix, target string, manifestOptional bool, logger *slog.Logger) (int, int64, error) {
	if _, found, err := store.Get(ctx, path.Join(keyPrefix, encryptionManifestFileName)); err != nil {
		return 0, 0, fmt.Errorf("check for an encryption manifest: %w", err)
	} else if found {
		return 0, 0, fmt.Errorf("%s holds an encrypted dump (%s); a passphrase is required", keyPrefix, encryptionManifestFileName)
	}
	raw, found, err := store.Get(ctx, path.Join(keyPrefix, uploadManifestFileName))
	if err != nil {
		return 0, 0, fmt.Errorf("read upload manifest: %w", err)
	}
	var manifest *EncryptionManifest
	switch {
	case found:
		manifest = &EncryptionManifest{}
		if err := json.Unmarshal(raw, manifest); err != nil {
			return 0, 0, fmt.Errorf("parse upload manifest: %w", err)
		}
		if manifest.FileCount != len(manifest.Files) {
			return 0, 0, fmt.Errorf("upload manifest lists %d files but counts %d", len(manifest.Files), manifest.FileCount)
		}
	case manifestOptional:
		logger.Warn("no upload manifest; downloading the prefix as it is, without digest checks", "prefix", keyPrefix)
	default:
		return 0, 0, fmt.Errorf("%s has no upload manifest (%s): the upload did not complete, or the prefix holds no dump", keyPrefix, uploadManifestFileName)
	}
	keys, err := store.List(ctx, keyPrefix+"/")
	if err != nil {
		return 0, 0, fmt.Errorf("list %s: %w", keyPrefix, err)
	}
	if err := os.MkdirAll(target, 0o755); err != nil {
		return 0, 0, err
	}
	seen := make(map[string]bool, len(keys))
	var total int64
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		rel := strings.TrimPrefix(strings.TrimPrefix(key, keyPrefix), "/")
		if rel == "" || strings.HasSuffix(key, "/") || rel == uploadManifestFileName {
			continue
		}
		var want string
		if manifest != nil {
			var listed bool
			if want, listed = manifest.Files[rel]; !listed {
				return 0, 0, fmt.Errorf("object %s is not in the upload manifest", key)
			}
		}
		dst, err := safeJoinUnderRoot(target, rel)
		if err != nil {
			return 0, 0, fmt.Errorf("reject unsafe storage key %s: %w", key, err)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return 0, 0, err
		}
		if err := store.GetFile(ctx, key, dst); err != nil {
			return 0, 0, fmt.Errorf("download %s: %w", key, err)
		}
		if manifest != nil {
			got, err := sha256File(dst)
			if err != nil {
				return 0, 0, err
			}
			if got != want {
				_ = os.Remove(dst)
				return 0, 0, fmt.Errorf("object %s has sha256 %s, the upload manifest says %s", key, got, want)
			}
		}
		if head, err := readFileHead(dst, 8); err != nil {
			return 0, 0, err
		} else if backupcrypto.LooksEncrypted(head) {
			_ = os.Remove(dst)
			return 0, 0, fmt.Errorf("object %s is BRV1 ciphertext in a plaintext dump", key)
		}
		info, err := os.Stat(dst)
		if err != nil {
			return 0, 0, err
		}
		total += info.Size()
		seen[rel] = true
		logger.Info("downloaded", "key", key, "bytes", info.Size())
	}
	if manifest != nil {
		for rel := range manifest.Files {
			if !seen[rel] {
				return 0, 0, fmt.Errorf("%s/%s, listed in the upload manifest, is missing", keyPrefix, rel)
			}
		}
	}
	if len(seen) == 0 {
		return 0, 0, fmt.Errorf("%s holds no dump files", keyPrefix)
	}
	return len(seen), total, nil
}

func readFileHead(p string, n int) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, n)
	m, err := io.ReadFull(f, buf)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return nil, err
	}
	return buf[:m], nil
}

// downloadAndDecrypt streams an encrypted object out of the archive
// store, decrypts it, and writes the plaintext to dst. Returns the
// plaintext byte count. When allowPlaintext is false and the object
// lacks the BRV1 magic header, the call fails with a tamper/downgrade
// error rather than silently passing bytes through.
func downloadAndDecrypt(ctx context.Context, store sidecar.ArchiveStore, key, dst string, passphrase []byte, allowPlaintext bool) (int64, error) {
	// Use a temp path in the same directory so the final rename is
	// atomic and the mysqlsh container never sees a half-written file.
	tmp := dst + ".part"
	if err := store.GetFile(ctx, key, tmp); err != nil {
		return 0, fmt.Errorf("get: %w", err)
	}
	defer os.Remove(tmp)

	in, err := os.Open(tmp)
	if err != nil {
		return 0, fmt.Errorf("open: %w", err)
	}
	defer in.Close()

	// Write plaintext to a sibling temp and rename-on-success so a
	// mid-decrypt SIGKILL / eviction can't leave a partial plaintext
	// file at dst for the mysqlsh loadDump container to consume.
	tmpOut := dst + ".decpart"
	out, err := os.OpenFile(tmpOut, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, fmt.Errorf("create: %w", err)
	}
	n, decErr := backupcrypto.Decrypt(out, in, passphrase)
	if decErr != nil {
		_ = out.Close()
		_ = os.Remove(tmpOut)
		if errors.Is(decErr, backupcrypto.ErrMagicMismatch) {
			if !allowPlaintext {
				return 0, fmt.Errorf("ciphertext tamper/downgrade detected: object %q missing BRV1 magic (set BLOODRAVEN_ALLOW_PLAINTEXT_FALLBACK=1 to opt into legacy mixed-encryption)", key)
			}
			// Legacy upgrade window: object was never encrypted. Copy
			// plaintext verbatim through the same tmp + rename dance so
			// the atomicity invariant holds for this branch too. Only
			// reached when the operator explicitly opted in.
			if _, err := in.Seek(0, io.SeekStart); err != nil {
				return 0, fmt.Errorf("rewind for plaintext passthrough: %w", err)
			}
			ptOut, err := os.OpenFile(tmpOut, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
			if err != nil {
				return 0, fmt.Errorf("create plaintext dst: %w", err)
			}
			n, copyErr := io.Copy(ptOut, in)
			if copyErr != nil {
				_ = ptOut.Close()
				_ = os.Remove(tmpOut)
				return 0, fmt.Errorf("copy plaintext: %w", copyErr)
			}
			if err := ptOut.Sync(); err != nil {
				_ = ptOut.Close()
				_ = os.Remove(tmpOut)
				return 0, fmt.Errorf("sync plaintext: %w", err)
			}
			if err := ptOut.Close(); err != nil {
				_ = os.Remove(tmpOut)
				return 0, fmt.Errorf("close plaintext: %w", err)
			}
			if err := os.Rename(tmpOut, dst); err != nil {
				_ = os.Remove(tmpOut)
				return 0, fmt.Errorf("rename plaintext: %w", err)
			}
			return n, nil
		}
		return 0, fmt.Errorf("decrypt: %w", decErr)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(tmpOut)
		return 0, fmt.Errorf("sync: %w", err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmpOut)
		return 0, fmt.Errorf("close: %w", err)
	}
	if err := os.Rename(tmpOut, dst); err != nil {
		_ = os.Remove(tmpOut)
		return 0, fmt.Errorf("rename: %w", err)
	}
	return n, nil
}

// safeJoinUnderRoot validates that rel, when joined under the absolute
// directory root, stays lexically inside root. Rejects absolute paths,
// parent-directory escapes, and NUL / control bytes that can confuse
// downstream tools. Used by the decrypt-download and pitr-download
// paths to defend against crafted storage keys (S3 object names may
// legally contain "../" segments; see AUDIT H1).
func safeJoinUnderRoot(root, rel string) (string, error) {
	if strings.ContainsRune(rel, 0x00) {
		return "", fmt.Errorf("path contains NUL byte: %q", rel)
	}
	for _, r := range rel {
		if r < 0x20 && r != '\t' {
			return "", fmt.Errorf("path contains control byte %U: %q", r, rel)
		}
	}
	// Normalize the storage-supplied path to OS separators and clean
	// it. Clean collapses "a/../b" into "b" so a trailing Rel check
	// catches any attempt to escape root even after normalization.
	cleaned := filepath.Clean(filepath.FromSlash(rel))
	if filepath.IsAbs(cleaned) {
		return "", fmt.Errorf("absolute path not allowed: %q", rel)
	}
	dst := filepath.Join(root, cleaned)
	resolved, err := filepath.Abs(dst)
	if err != nil {
		return "", fmt.Errorf("abs %q: %w", dst, err)
	}
	relBack, err := filepath.Rel(root, resolved)
	if err != nil {
		return "", fmt.Errorf("rel %q under %q: %w", resolved, root, err)
	}
	if relBack == ".." || strings.HasPrefix(relBack, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes root %q: %q", root, rel)
	}
	return resolved, nil
}

// -----------------------------------------------------------------------
// Encryption manifest & dump-meta sidecar file
// -----------------------------------------------------------------------

// encryptionManifestFileName is the JSON marker file dropped alongside
// every encrypted object set. It lets the restore side confirm the
// encryption was intentional (not a wire protocol bug) and records the
// algorithm tag so future releases can reject incompatible artifacts
// ahead of reading the first object header.
const encryptionManifestFileName = "BLOODRAVEN_ENCRYPTION.json"

// EncryptionManifest is the on-disk JSON written to
// <prefix>/BLOODRAVEN_ENCRYPTION.json by runEncryptUpload. Its shape
// mirrors the relevant fields on MysqlBackup.status so the restore
// reconciler can re-derive them when the MysqlBackup CR has been
// garbage-collected.
type EncryptionManifest struct {
	Version   int    `json:"version"`
	Algorithm string `json:"algorithm"`
	CreatedAt string `json:"createdAt"`
	FileCount int    `json:"fileCount"`

	// Files carries a per-file plaintext sha256 digest map keyed by
	// the relative path inside the backup prefix. The restore side
	// verifies each plaintext after decryption against this map so
	// that even a ciphertext replacement that preserved valid BRV1
	// framing is caught (AUDIT L1 — defence-in-depth for B1).
	Files map[string]string `json:"files,omitempty"`
}

// dumpMetaFileName is written by backup_script.py in the encrypted
// flow. It carries the GTID/binlog coordinates captured during the
// mysqlsh dump so the uploader can forward them on the
// BLOODRAVEN_DUMP_COMPLETE sentinel (whose parser has lived in the
// reconciler forever).
const dumpMetaFileName = "BLOODRAVEN_DUMP_META.json"

// dumpMeta is the JSON shape backup_script.py writes into the
// staging directory when BLOODRAVEN_DUMP_META_FILE is set.
type dumpMeta struct {
	GTIDExecuted string `json:"gtidExecuted,omitempty"`
	BinlogFile   string `json:"binlogFile,omitempty"`
	BinlogPos    int64  `json:"binlogPos,omitempty"`
	// ServerClockEnd is the dumped server's UTC clock read right after
	// mysqlsh's dump succeeded (backupmeta.MicroTimeLayout).
	ServerClockEnd string `json:"serverClockEnd,omitempty"`
}

// loadEncryptionManifest best-effort fetches the
// BLOODRAVEN_ENCRYPTION.json manifest from the source prefix. Returns
// nil if the object doesn't exist or can't be parsed — L1 verification
// is strictly additive and an old artifact without the Files map is
// still a valid restore source (AUDIT L1).
func loadEncryptionManifest(ctx context.Context, store sidecar.ArchiveStore, keyPrefix string, logger *slog.Logger) *EncryptionManifest {
	key := path.Join(keyPrefix, encryptionManifestFileName)
	data, ok, err := store.Get(ctx, key)
	if err != nil || !ok {
		if err != nil {
			logger.Warn("could not fetch encryption manifest", "key", key, "error", err)
		}
		return nil
	}
	var m EncryptionManifest
	if err := json.Unmarshal(data, &m); err != nil {
		logger.Warn("could not parse encryption manifest", "key", key, "error", err)
		return nil
	}
	return &m
}

// sha256File hex-encodes the sha256 of the given file. Used by
// decrypt-download to verify plaintext against the manifest digest.
func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func readDumpMeta(path string) dumpMeta {
	var m dumpMeta
	data, err := os.ReadFile(path)
	if err != nil {
		return m
	}
	_ = json.Unmarshal(data, &m)
	return m
}

// -----------------------------------------------------------------------
// Small helpers
// -----------------------------------------------------------------------

// humanBytes proxies to util.HumanBytes so the reconciler's .status.size
// and the encrypt-upload sentinel agree (AUDIT L8).
func humanBytes(n int64) string { return util.HumanBytes(n) }

// printlnf is a tiny stdout-flushing wrapper for the sentinel-style
// lines. We don't use slog for these: the operator's log-tail parser
// looks for literal BLOODRAVEN_* prefixes.
func printlnf(format string, args ...any) {
	fmt.Println(fmt.Sprintf(format, args...))
	_ = os.Stdout.Sync()
}

// newBytesReader wraps bytes in an io.Reader that returns a known
// length. Avoids a dependency on bytes.NewReader's specific type from
// the call site.
func newBytesReader(b []byte) io.Reader {
	return &byteSliceReader{b: b}
}

type byteSliceReader struct {
	b []byte
	i int
}

func (r *byteSliceReader) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}
