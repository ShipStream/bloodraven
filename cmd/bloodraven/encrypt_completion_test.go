package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

func TestEncryptUploadCompletionSentinel(t *testing.T) {
	if os.Getenv("BLOODRAVEN_TEST_ENCRYPT_SENTINEL") == "1" {
		useTempDirMountVerifier(t)
		runEncryptUpload(nil)
		return
	}
	meta := dumpMeta{GTIDExecuted: "uuid:my_tag:1-3,uuid2:1-5", BinlogFile: "mysql_bin.000001", BinlogPos: 42}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	// The dump's own metadata, as mysqlsh staged it: the inventory line
	// (issue #373) is built from these staged files.
	dumpJSON := []byte(`{"schemas":["orders","備份"],"consistent":true,"gtidExecutedInconsistent":false,"begin":"2026-11-04 20:00:00"}`)
	doneJSON := []byte(`{"end":"2026-11-04 20:01:30"}`)
	const passphrase = "test-encryption-passphrase"
	for _, tc := range []struct {
		name            string
		plaintextUpload bool
		// staleDone leaves @.done.json out of the staging directory and
		// puts an earlier attempt's ciphertext at its key in the
		// destination (review P1-2).
		staleDone  bool
		wantState  backupmeta.InventoryState
		wantReason string
	}{
		{name: "staged metadata", wantState: backupmeta.InventoryComplete},
		{name: "plaintext staged metadata", plaintextUpload: true, wantState: backupmeta.InventoryComplete},
		{name: "a done marker only an earlier attempt left at the prefix", staleDone: true,
			wantState: backupmeta.InventoryUnknown, wantReason: "this upload held no @.done.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, mount := t.TempDir(), t.TempDir()
			staged := map[string][]byte{dumpMetaFileName: data, "chunk.json": []byte("dump data"), "@.json": dumpJSON, "@.done.json": doneJSON}
			const rel = "prod_backups/db dumps/備份%+="
			location := filepath.Join(mount, rel)
			if tc.staleDone {
				delete(staged, "@.done.json")
				putObject(t, sidecar.WrapWithEncryption(stampTestStoreAt(t, mount), []byte(passphrase)), rel+"/@.done.json", doneJSON)
			}
			var plaintext int64
			for name, contents := range staged {
				if err := os.WriteFile(filepath.Join(src, name), contents, 0o600); err != nil {
					t.Fatal(err)
				}
				if name != dumpMetaFileName {
					plaintext += int64(len(contents))
				}
			}
			passphraseFile := filepath.Join(t.TempDir(), "passphrase")
			if err := os.WriteFile(passphraseFile, []byte(passphrase), 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestEncryptUploadCompletionSentinel$")
			cmd.Env = append(os.Environ(),
				"BLOODRAVEN_TEST_ENCRYPT_SENTINEL=1", "BLOODRAVEN_BACKUP_NAME=encoding-test",
				"BLOODRAVEN_SOURCE_DIR="+src, "BLOODRAVEN_STORAGE_TYPE=PVC",
				"BLOODRAVEN_PVC_MOUNT_PATH="+mount, "BLOODRAVEN_OUTPUT_URL="+location,
			)
			if tc.plaintextUpload {
				cmd.Env = append(cmd.Env, uploadPlaintextEnv+"=1", "BLOODRAVEN_BACKUP_PASSPHRASE_FILE=")
			} else {
				cmd.Env = append(cmd.Env, "BLOODRAVEN_BACKUP_PASSPHRASE_FILE="+passphraseFile, "BLOODRAVEN_ENCRYPTION_ALGORITHM=AES-256-GCM")
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("encrypt-upload subprocess: %v: %s", err, out)
			}
			lines := strings.Split(string(out), "\n")
			for i, line := range lines {
				got, ok := backupmeta.ParseDumpComplete(line)
				if !ok {
					continue
				}
				if got.Location != location || got.GtidExecuted != meta.GTIDExecuted || got.BinlogFile != meta.BinlogFile || got.BinlogPos != 42 || got.SizeBytes != plaintext {
					t.Fatalf("producer corrupted metadata: %+v", got)
				}
				if tc.plaintextUpload {
					if got.Encrypted || got.EncryptionAlgorithm != "" || got.CiphertextBytes != 0 {
						t.Fatalf("plaintext producer reported encryption: %+v", got)
					}
				} else if !got.Encrypted || got.EncryptionAlgorithm != "AES-256-GCM" || got.Files != len(staged)-1 || got.CiphertextBytes <= plaintext {
					t.Fatalf("encrypted producer corrupted metadata: %+v", got)
				}
				if _, err := os.Stat(filepath.Join(location, "chunk.json")); err != nil {
					t.Fatalf("sentinel does not identify the actual artifact: %v", err)
				}
				// The inventory is the very next line: nothing is logged
				// between the two sentinels.
				inv, ok := backupmeta.ParseDumpSchemas(lines[i+1])
				if !ok {
					t.Fatalf("the line after the completion sentinel is %q, not an inventory: %s", lines[i+1], out)
				}
				if inv.Location != location || inv.State != tc.wantState || !strings.Contains(inv.Reason, tc.wantReason) {
					t.Fatalf("inventory %+v, want %s with %q", inv, tc.wantState, tc.wantReason)
				}
				if tc.wantState == backupmeta.InventoryComplete && (inv.Count != 2 || strings.Join(inv.Schemas, ",") != "orders,備份" ||
					inv.Consistent == nil || !*inv.Consistent || inv.GtidExecutedInconsistent == nil || *inv.GtidExecutedInconsistent) {
					t.Fatalf("inventory %+v", inv)
				}
				return
			}
			t.Fatalf("producer emitted no valid completion sentinel: %s", out)
		})
	}
}
