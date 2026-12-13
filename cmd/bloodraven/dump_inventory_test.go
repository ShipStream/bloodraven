package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/backupmeta"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

const inventoryLoc = "s3://dumps/orders/nightly-1/"

// An attempt that started its dump at 20:00:10.5 and read the metadata at
// 20:02:00, and the metadata that attempt's mysqlsh wrote.
var (
	inventoryBegan  = time.Date(2026, 11, 4, 20, 0, 10, 500_000_000, time.UTC)
	inventoryWindow = attemptWindow{began: inventoryBegan, now: time.Date(2026, 11, 4, 20, 2, 0, 0, time.UTC)}
)

const (
	inventoryDump = `{"version":"2.0.1","schemas":["orders","we ird"],"consistent":true,"gtidExecutedInconsistent":true,"gtidExecuted":"","begin":"2026-11-04 20:00:10"}`
	inventoryDone = `{"end":"2026-11-04 20:01:30"}`
)

// Issue #373, review P1-2: an inventory is reported only from metadata that
// shows a finished dump and belongs to this attempt. A done marker that is
// present but empty or damaged proves nothing, a file an earlier attempt
// left at the same key is refused by its times, and everything refused is
// Unknown with the reason, never a wrong list.
func TestInventoryFromDumpMetadata(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dump, done string
		window     *attemptWindow
		wantReason string // "" = Complete
	}{
		{name: "this attempt's metadata", dump: inventoryDump, done: inventoryDone, window: &inventoryWindow},
		{name: "staged metadata needs no window", dump: inventoryDump, done: inventoryDone},
		{name: "staged metadata without a begin", dump: `{"schemas":["orders","we ird"],"consistent":true,"gtidExecutedInconsistent":true}`, done: inventoryDone},
		{name: "empty done marker", dump: inventoryDump, done: ``, window: &inventoryWindow, wantReason: "@.done.json is unreadable"},
		{name: "damaged done marker", dump: inventoryDump, done: `{"end":`, window: &inventoryWindow, wantReason: "@.done.json is unreadable"},
		{name: "done marker without an end", dump: inventoryDump, done: `{}`, window: &inventoryWindow, wantReason: "no valid end"},
		{name: "done marker with a bad end", dump: inventoryDump, done: `{"end":"soon"}`, wantReason: "no valid end"},
		{name: "an earlier attempt's @.json at the key", dump: strings.Replace(inventoryDump, "20:00:10", "19:40:00", 1), done: inventoryDone,
			window: &inventoryWindow, wantReason: "an earlier attempt's file"},
		{name: "an earlier attempt's @.done.json at the key", dump: inventoryDump, done: `{"end":"2026-11-04 19:45:00"}`,
			window: &inventoryWindow, wantReason: "not from one dump"},
		{name: "staged files of two dumps", dump: inventoryDump, done: `{"end":"2026-11-04 19:45:00"}`, wantReason: "not from one dump"},
		{name: "both files from an earlier attempt", dump: strings.Replace(inventoryDump, "20:00:10", "19:40:00", 1), done: `{"end":"2026-11-04 19:45:00"}`,
			window: &inventoryWindow, wantReason: "an earlier attempt's file"},
		{name: "metadata later than this attempt's clock", dump: inventoryDump, done: `{"end":"2026-11-04 20:02:01"}`,
			window: &inventoryWindow, wantReason: "later than this attempt's clock"},
		{name: "no begin to tie it to the attempt", dump: `{"schemas":["orders"]}`, done: inventoryDone, window: &inventoryWindow, wantReason: "has no begin"},
		{name: "unreadable begin", dump: `{"schemas":["orders"],"begin":"yesterday"}`, done: inventoryDone, wantReason: "@.json begin"},
		{name: "unknown dump format", dump: `{"version":"9"}`, done: inventoryDone, wantReason: "no schemas key"},
		{name: "damaged @.json", dump: `{"schemas":`, done: inventoryDone, wantReason: "decode @.json"},
		{name: "malformed UTF-8 in a schema name", dump: "{\"schemas\":[\"ten\xffant\"],\"begin\":\"2026-11-04 20:00:10\"}", done: inventoryDone,
			window: &inventoryWindow, wantReason: "not valid UTF-8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := inventoryFromDumpMetadata(inventoryLoc, []byte(tc.dump), []byte(tc.done), tc.window)
			if got.Location != inventoryLoc {
				t.Fatalf("location %q", got.Location)
			}
			if _, ok := backupmeta.ParseDumpSchemas(backupmeta.FormatDumpSchemas(got)); !ok {
				t.Fatalf("the operator would refuse %+v", got)
			}
			if tc.wantReason != "" {
				if got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, tc.wantReason) || len(got.Schemas) != 0 {
					t.Fatalf("inventory %+v, want Unknown with %q", got, tc.wantReason)
				}
				return
			}
			if got.State != backupmeta.InventoryComplete || !slices.Equal(got.Schemas, []string{"orders", "we ird"}) || got.Count != 2 ||
				got.Consistent == nil || !*got.Consistent {
				t.Fatalf("inventory %+v", got)
			}
			// consistent is the mode mysqlsh reports; its separate GTID
			// observation is kept beside it.
			if got.GtidExecutedInconsistent == nil || !*got.GtidExecutedInconsistent {
				t.Fatalf("gtidExecutedInconsistent lost: %+v", got)
			}
		})
	}
}

// The plaintext read goes through the store the dump was written to, and
// any read problem is an Unknown inventory.
func TestReadDumpInventory(t *testing.T) {
	old := dumpMetaBackoff
	dumpMetaBackoff = []time.Duration{0, 0}
	defer func() { dumpMetaBackoff = old }()
	// The window's end is the real clock here, so the metadata is written
	// for an attempt that began a minute ago.
	began := time.Now().UTC().Add(-time.Minute)
	stamp := func(t time.Time) string { return t.Format("2006-01-02 15:04:05") }
	goodDump := `{"schemas":["orders","we ird"],"consistent":true,"begin":"` + stamp(began.Add(time.Second)) + `"}`
	goodDone := `{"end":"` + stamp(began.Add(30*time.Second)) + `"}`
	for _, tc := range []struct {
		name       string
		objs       dumpObjects
		wantState  backupmeta.InventoryState
		wantReason string
	}{
		{name: "complete", objs: dumpObjects{dump: goodDump, done: goodDone}, wantState: backupmeta.InventoryComplete},
		{name: "unfinished dump", objs: dumpObjects{dump: goodDump}, wantState: backupmeta.InventoryUnknown, wantReason: "did not finish"},
		{name: "no @.json", objs: dumpObjects{done: goodDone}, wantState: backupmeta.InventoryUnknown, wantReason: "no @.json"},
		{name: "stale @.json beside a fresh done marker", objs: dumpObjects{dump: strings.Replace(goodDump, stamp(began.Add(time.Second)), stamp(began.Add(-time.Hour)), 1), done: goodDone},
			wantState: backupmeta.InventoryUnknown, wantReason: "an earlier attempt's file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := stampTestStore(t)
			putDump(t, store, tc.objs)
			got := readDumpInventory(context.Background(), store, dumpPrefix+"/", inventoryLoc, began)
			if got.Location != inventoryLoc || got.State != tc.wantState || !strings.Contains(got.Reason, tc.wantReason) {
				t.Fatalf("inventory %+v, want %s with %q", got, tc.wantState, tc.wantReason)
			}
			if tc.wantState == backupmeta.InventoryComplete && (!slices.Equal(got.Schemas, []string{"orders", "we ird"}) || got.Count != 2) {
				t.Fatalf("inventory %+v", got)
			}
		})
	}

	// Transient store errors are retried; a persistent one is Unknown.
	plain := stampTestStore(t)
	putDump(t, plain, dumpObjects{dump: goodDump, done: goodDone})
	flaky := newFlakyStore(plain)
	flaky.open[dumpPrefix+"/@.json"] = 2
	if got := readDumpInventory(context.Background(), flaky, dumpPrefix, inventoryLoc, began); got.State != backupmeta.InventoryComplete {
		t.Fatalf("after two transient failures: %+v", got)
	}
	flaky.open[dumpPrefix+"/@.json"] = -1
	if got := readDumpInventory(context.Background(), flaky, dumpPrefix, inventoryLoc, began); got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, "@.json") {
		t.Fatalf("persistent failure: %+v", got)
	}
	if got := readDumpInventory(context.Background(), plain, "/", inventoryLoc, began); got.State != backupmeta.InventoryUnknown {
		t.Fatalf("empty key: %+v", got)
	}
}

// blockedMetadataStore never answers a read of the dump's metadata: Open
// of a key under the dump blocks until its context ends. The stamp, read
// with Get, is served.
type blockedMetadataStore struct {
	sidecar.ArchiveStore
	opened   chan string
	released chan struct{}
}

func (s *blockedMetadataStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	s.opened <- key
	<-ctx.Done()
	s.released <- struct{}{}
	return nil, ctx.Err()
}

// Review P1-1: the inventory is read beside the stamp's end step and never
// waited for. A store that never answers the metadata read still lets the
// end step finish the stamp at once; the inventory is Unknown, and the
// abandoned read is cancelled. With the earlier code this read ran after
// the stamp was finished and held the finished Job open until its
// deadline.
func TestFinishBackupStampDoesNotWaitForBlockedInventory(t *testing.T) {
	oldWait := localInventoryWait
	localInventoryWait = 50 * time.Millisecond
	defer func() { localInventoryWait = oldWait }()
	for _, local := range []bool{false, true} {
		t.Run(map[bool]string{false: "remote store", true: "mounted volume"}[local], func(t *testing.T) {
			ctx := context.Background()
			inner := stampTestStore(t)
			if _, _, err := writeBackupStamp(ctx, inner, inner, stampKey, startedStamp(stampStart)); err != nil {
				t.Fatal(err)
			}
			store := &blockedMetadataStore{ArchiveStore: inner, opened: make(chan string, 4), released: make(chan struct{}, 4)}
			end := backupmeta.NewMicroTime(stampStart.Add(time.Minute))
			type result struct {
				stamp backupmeta.Stamp
				inv   *backupmeta.DumpSchemas
				err   error
			}
			done := make(chan result, 1)
			go func() {
				s, inv, err := finishBackupStampWithInventory(ctx, store, stampKey, stampTemplate(), end,
					&dumpInventoryRequest{location: inventoryLoc, began: backupmeta.NewMicroTime(time.Now()).String(), local: local})
				done <- result{s, inv, err}
			}()
			var got result
			select {
			case got = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the end step waited for the blocked inventory read")
			}
			if got.err != nil || !got.stamp.Complete() {
				t.Fatalf("end step: %+v, %v", got.stamp, got.err)
			}
			if stored, err := backupmeta.ParseStamp(stampBytes(t, inner, stampKey)); err != nil || !stored.Complete() {
				t.Fatalf("stored stamp %+v, %v", stored, err)
			}
			if got.inv == nil || got.inv.State != backupmeta.InventoryUnknown || !strings.Contains(got.inv.Reason, "had not finished") ||
				got.inv.Location != inventoryLoc {
				t.Fatalf("inventory %+v", got.inv)
			}
			// Both reads had started, and both are released by the
			// harvest's cancel.
			for range 2 {
				select {
				case <-store.released:
				case <-time.After(10 * time.Second):
					t.Fatal("the abandoned metadata read was not cancelled")
				}
			}
		})
	}
}

// The end step reports this attempt's inventory when the metadata is there,
// none without a request, and none when the end step fails: a failed end
// step is a failed backup whatever the inventory read saw.
func TestFinishBackupStampWithInventory(t *testing.T) {
	ctx := context.Background()
	began := time.Now().UTC().Add(-time.Minute)
	stamp := func(t time.Time) string { return t.Format("2006-01-02 15:04:05") }
	dumpKey := strings.TrimSuffix(stampKey, backupmeta.StampSuffix)
	seed := func(t *testing.T) sidecar.ArchiveStore {
		store := stampTestStore(t)
		if _, _, err := writeBackupStamp(ctx, store, store, stampKey, startedStamp(stampStart)); err != nil {
			t.Fatal(err)
		}
		putObject(t, store, dumpKey+"/@.json", []byte(`{"schemas":["b","a"],"consistent":true,"begin":"`+stamp(began.Add(time.Second))+`"}`))
		putObject(t, store, dumpKey+"/@.done.json", []byte(`{"end":"`+stamp(began.Add(20*time.Second))+`"}`))
		return store
	}
	end := backupmeta.NewMicroTime(stampStart.Add(time.Minute))
	request := func(began string) *dumpInventoryRequest {
		return &dumpInventoryRequest{location: inventoryLoc, began: began, local: true}
	}

	store := seed(t)
	s, inv, err := finishBackupStampWithInventory(ctx, store, stampKey, stampTemplate(), end, request(backupmeta.NewMicroTime(began).String()))
	if err != nil || !s.Complete() || inv == nil || inv.State != backupmeta.InventoryComplete || !slices.Equal(inv.Schemas, []string{"a", "b"}) {
		t.Fatalf("stamp %+v inventory %+v err %v", s, inv, err)
	}

	// Without --dump-began nothing ties the files to this attempt.
	store = seed(t)
	if s, inv, err = finishBackupStampWithInventory(ctx, store, stampKey, stampTemplate(), end, request("")); err != nil || !s.Complete() ||
		inv == nil || inv.State != backupmeta.InventoryUnknown || !strings.Contains(inv.Reason, "--dump-began") {
		t.Fatalf("no --dump-began: stamp %+v inventory %+v err %v", s, inv, err)
	}

	// An attempt that began after the files were written: they are an
	// earlier attempt's, whatever stamp the location holds now.
	store = seed(t)
	if _, inv, err = finishBackupStampWithInventory(ctx, store, stampKey, stampTemplate(), end, request(backupmeta.NewMicroTime(began.Add(10*time.Minute)).String())); err != nil ||
		inv == nil || inv.State != backupmeta.InventoryUnknown {
		t.Fatalf("stale metadata: inventory %+v err %v", inv, err)
	}

	store = seed(t)
	if _, inv, err = finishBackupStampWithInventory(ctx, store, stampKey, stampTemplate(), end, nil); err != nil || inv != nil {
		t.Fatalf("no request: inventory %+v err %v", inv, err)
	}

	// Another backup's stamp at the key: the end step fails and no
	// inventory is reported.
	store = seed(t)
	other := stampTemplate()
	other.Backup.UID = "another-backup"
	if _, inv, err = finishBackupStampWithInventory(ctx, store, stampKey, other, end, request(backupmeta.NewMicroTime(began).String())); err == nil || inv != nil {
		t.Fatalf("foreign stamp: inventory %+v err %v", inv, err)
	}
}

// An encrypted Job's inventory comes from the staged files of this upload,
// checked against the upload's digests: a metadata file this upload did not
// hold, or one that is not the bytes it uploaded, is Unknown.
func TestStagedDumpInventory(t *testing.T) {
	stage := func(t *testing.T, files map[string]string) (string, map[string]string) {
		dir := t.TempDir()
		digests := map[string]string{}
		for name, body := range files {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256([]byte(body))
			digests[name] = hex.EncodeToString(sum[:])
		}
		return dir, digests
	}
	both := map[string]string{"@.json": inventoryDump, "@.done.json": inventoryDone}

	dir, digests := stage(t, both)
	if got := stagedDumpInventory(dir, digests, inventoryLoc); got.State != backupmeta.InventoryComplete || !slices.Equal(got.Schemas, []string{"orders", "we ird"}) ||
		got.GtidExecutedInconsistent == nil || !*got.GtidExecutedInconsistent {
		t.Fatalf("inventory %+v", got)
	}

	for name, reason := range map[string]string{"@.json": "held no @.json", "@.done.json": "held no @.done.json"} {
		// The file is on disk but was not part of this upload.
		dir, digests = stage(t, both)
		delete(digests, name)
		if got := stagedDumpInventory(dir, digests, inventoryLoc); got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, reason) {
			t.Fatalf("%s not uploaded: %+v", name, got)
		}
		// The file changed after it was uploaded.
		dir, digests = stage(t, both)
		if err := os.WriteFile(filepath.Join(dir, name), []byte(`{"schemas":["other"],"end":"2026-11-04 20:01:31"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := stagedDumpInventory(dir, digests, inventoryLoc); got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, "changed after it was uploaded") {
			t.Fatalf("%s changed: %+v", name, got)
		}
		// Uploaded, then gone.
		dir, digests = stage(t, both)
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
		if got := stagedDumpInventory(dir, digests, inventoryLoc); got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, "read staged "+name) {
			t.Fatalf("%s gone: %+v", name, got)
		}
	}

	// A corrupt done marker, uploaded as it is, shows no finished dump.
	dir, digests = stage(t, map[string]string{"@.json": inventoryDump, "@.done.json": ""})
	if got := stagedDumpInventory(dir, digests, inventoryLoc); got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, "@.done.json is unreadable") {
		t.Fatalf("corrupt done marker: %+v", got)
	}

	// A symlink in place of the file is not read.
	dir, digests = stage(t, both)
	if err := os.Remove(filepath.Join(dir, "@.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "@.done.json"), filepath.Join(dir, "@.json")); err != nil {
		t.Fatal(err)
	}
	if got := stagedDumpInventory(dir, digests, inventoryLoc); got.State != backupmeta.InventoryUnknown || !strings.Contains(got.Reason, "not a regular file") {
		t.Fatalf("symlink: %+v", got)
	}
}
