package sidecar

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// archiveStoreConformance checks the ArchiveStore contract the archiver,
// the backup and restore Job steps and pitr-download rely on, against one
// backend. Every backend must pass it; it runs against the PVC store in
// every go test (so the suite itself is checked) and against the native
// object stores in the opt-in emulator tests. prefix isolates a run; the
// store must start empty under it. largeBytes is the size of the large
// object round trip, past any single-request upload limit of the backend.
func archiveStoreConformance(t *testing.T, store ArchiveStore, prefix string, largeBytes int) {
	t.Helper()
	ctx := context.Background()
	key := func(rel string) string { return prefix + "/" + rel }

	t.Run("missing", func(t *testing.T) {
		if _, ok, err := store.Get(ctx, key("missing")); err != nil || ok {
			t.Fatalf("Get(missing) = ok %v, err %v; want not found and no error", ok, err)
		}
		if _, err := store.Open(ctx, key("missing")); !IsArchiveObjectMissing(err) {
			t.Fatalf("Open(missing) err = %v; want an archive-object-missing error", err)
		}
		if err := store.GetFile(ctx, key("missing"), filepath.Join(t.TempDir(), "x")); !IsArchiveObjectMissing(err) {
			t.Fatalf("GetFile(missing) err = %v; want an archive-object-missing error", err)
		}
		if err := store.Delete(ctx, key("missing")); err != nil {
			t.Fatalf("Delete(missing) = %v; want nil", err)
		}
		if lg, ok := store.(limitedGetter); ok {
			if _, found, err := lg.getLimited(ctx, key("missing"), 16); err != nil || found {
				t.Fatalf("getLimited(missing) = found %v, err %v", found, err)
			}
		}
	})

	t.Run("put get overwrite delete", func(t *testing.T) {
		k := key("obj/a.json")
		if err := store.Put(ctx, k, strings.NewReader("one"), 3); err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, k, strings.NewReader("second"), 6); err != nil {
			t.Fatalf("overwrite: %v", err)
		}
		got, ok, err := store.Get(ctx, k)
		if err != nil || !ok || string(got) != "second" {
			t.Fatalf("Get = %q, %v, %v; want the overwrite", got, ok, err)
		}
		if err := store.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := store.Get(ctx, k); err != nil || ok {
			t.Fatalf("Get after Delete = ok %v, err %v", ok, err)
		}
	})

	t.Run("empty object", func(t *testing.T) {
		k := key("empty")
		if err := store.Put(ctx, k, bytes.NewReader(nil), 0); err != nil {
			t.Fatal(err)
		}
		got, ok, err := store.Get(ctx, k)
		if err != nil || !ok || len(got) != 0 {
			t.Fatalf("Get(empty) = %q, %v, %v", got, ok, err)
		}
		if lg, ok := store.(limitedGetter); ok {
			b, found, err := lg.getLimited(ctx, k, 16)
			if err != nil || !found || len(b) != 0 {
				t.Fatalf("getLimited(empty) = %q, %v, %v", b, found, err)
			}
		}
	})

	t.Run("getLimited", func(t *testing.T) {
		lg, ok := store.(limitedGetter)
		if !ok {
			t.Skip("store has no limited reads")
		}
		k := key("limited")
		if err := store.Put(ctx, k, strings.NewReader("0123456789"), 10); err != nil {
			t.Fatal(err)
		}
		b, found, err := lg.getLimited(ctx, k, 4)
		if err != nil || !found || string(b) != "0123" {
			t.Fatalf("getLimited(4) = %q, %v, %v", b, found, err)
		}
		b, found, err = lg.getLimited(ctx, k, 64)
		if err != nil || !found || string(b) != "0123456789" {
			t.Fatalf("getLimited(64) = %q, %v, %v", b, found, err)
		}
	})

	t.Run("large round trip", func(t *testing.T) {
		data := make([]byte, largeBytes)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		src := filepath.Join(t.TempDir(), "large")
		if err := os.WriteFile(src, data, 0o600); err != nil {
			t.Fatal(err)
		}
		k := key("large/mysql-bin.000001")
		if err := store.PutFile(ctx, k, src); err != nil {
			t.Fatalf("PutFile: %v", err)
		}
		rc, err := store.Open(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("Open read %d bytes (err %v), want the %d written", len(got), err, len(data))
		}
		dst := filepath.Join(t.TempDir(), "out", "large")
		if err := store.GetFile(ctx, k, dst); err != nil {
			t.Fatalf("GetFile: %v", err)
		}
		onDisk, err := os.ReadFile(dst)
		if err != nil || !bytes.Equal(onDisk, data) {
			t.Fatalf("GetFile wrote %d bytes (err %v), want %d", len(onDisk), err, len(data))
		}
		if _, err := os.Stat(dst + ".part"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("GetFile left %s.part behind: %v", dst, err)
		}
		// Streaming Put of the same bytes from a reader of unknown size.
		k2 := key("large/stream")
		if err := store.Put(ctx, k2, io.MultiReader(bytes.NewReader(data[:len(data)/3]), bytes.NewReader(data[len(data)/3:])), -1); err != nil {
			t.Fatalf("streaming Put: %v", err)
		}
		got, ok, err := store.Get(ctx, k2)
		if err != nil || !ok || !bytes.Equal(got, data) {
			t.Fatalf("Get(streamed) = %d bytes, %v, %v", len(got), ok, err)
		}
	})

	t.Run("failed put publishes nothing", func(t *testing.T) {
		k := key("failed/obj")
		boom := errors.New("source broke")
		r := io.MultiReader(bytes.NewReader(make([]byte, largeBytes/2)), &failingReader{err: boom})
		if err := store.Put(ctx, k, r, -1); err == nil {
			t.Fatal("Put from a failing reader succeeded")
		}
		if _, ok, err := store.Get(ctx, k); err != nil || ok {
			t.Fatalf("a failed Put published an object: ok %v, err %v", ok, err)
		}
	})

	t.Run("list order and prefixes", func(t *testing.T) {
		names := []string{"list/b/2", "list/a", "list/b/1", "list/ab", "list/c.json", "listing/x"}
		for _, n := range names {
			if err := store.Put(ctx, key(n), strings.NewReader(n), int64(len(n))); err != nil {
				t.Fatal(err)
			}
		}
		got, err := store.List(ctx, key("list/"))
		if err != nil {
			t.Fatal(err)
		}
		want := []string{key("list/a"), key("list/ab"), key("list/b/1"), key("list/b/2"), key("list/c.json")}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("List(list/) = %q, want %q", got, want)
		}
		partial, err := store.List(ctx, key("list/a"))
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(partial)
		if want := []string{key("list/a"), key("list/ab")}; !slices.Equal(partial, want) {
			t.Fatalf("List(list/a) = %q, want %q (prefixes match partial names)", partial, want)
		}
		if pl, ok := store.(archivePageLister); ok {
			var paged []string
			if err := pl.ListPages(ctx, key("list/"), func(keys []string) error {
				paged = append(paged, keys...)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !slices.IsSorted(paged) {
				t.Fatalf("ListPages returned %q, not in lexicographic order", paged)
			}
			if !slices.Equal(paged, want) {
				t.Fatalf("ListPages = %q, want %q", paged, want)
			}
			stop := errors.New("stop")
			if err := pl.ListPages(ctx, key("list/"), func([]string) error { return stop }); !errors.Is(err, stop) {
				t.Fatalf("ListPages did not return the callback's error: %v", err)
			}
		}
	})

	t.Run("atomic create", func(t *testing.T) {
		k := key("cas/descriptor.json")
		if err := PutIfAbsent(ctx, store, k, strings.NewReader("first"), 5); err != nil {
			t.Fatalf("first create: %v", err)
		}
		if err := PutIfAbsent(ctx, store, k, strings.NewReader("second"), 6); !errors.Is(err, ErrObjectExists) {
			t.Fatalf("second create = %v, want ErrObjectExists", err)
		}
		if got, _, _ := store.Get(ctx, k); string(got) != "first" {
			t.Fatalf("second create changed the object to %q", got)
		}
		if err := ProbeAtomicCreate(ctx, store, key("cas")); err != nil {
			t.Fatalf("ProbeAtomicCreate = %v, want certified", err)
		}
		left, err := store.List(ctx, key("cas/"))
		if err != nil {
			t.Fatal(err)
		}
		if len(left) != 1 {
			t.Fatalf("ProbeAtomicCreate left %q behind", left)
		}
	})

	t.Run("racing creates have one winner", func(t *testing.T) {
		k := key("race/stamp.json")
		const n = 8
		var wg sync.WaitGroup
		errs := make([]error, n)
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = PutIfAbsent(ctx, store, k, strings.NewReader(fmt.Sprintf("writer-%d", i)), -1)
			}()
		}
		wg.Wait()
		winners := 0
		for i, err := range errs {
			switch {
			case err == nil:
				winners++
			case errors.Is(err, ErrObjectExists), errors.Is(err, ErrConditionalConflict):
			default:
				t.Errorf("writer %d: %v", i, err)
			}
		}
		if winners != 1 {
			t.Fatalf("%d racing creates succeeded, want exactly 1", winners)
		}
	})

	t.Run("encrypted store over backend", func(t *testing.T) {
		enc := WrapWithEncryptionOptions(store, []byte("conformance-passphrase"), false)
		k := key("enc/mysql-bin.000002")
		data := bytes.Repeat([]byte("binlog event "), 1<<16)
		if err := enc.Put(ctx, k, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
		raw, ok, err := store.Get(ctx, k)
		if err != nil || !ok || bytes.Contains(raw, []byte("binlog event")) {
			t.Fatalf("backend holds plaintext or nothing: ok %v, err %v", ok, err)
		}
		rc, err := enc.Open(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("decrypted read = %d bytes, err %v", len(got), err)
		}
	})
}

type failingReader struct{ err error }

func (f *failingReader) Read([]byte) (int, error) { return 0, f.err }

func TestPVCStoreConformance(t *testing.T) {
	root := t.TempDir()
	store, err := newPVCStore(&PITRPVCConfig{MountPath: root, MountVerifier: TempDirMountVerifierForTest}, "")
	if err != nil {
		t.Fatal(err)
	}
	archiveStoreConformance(t, store, "conformance", 3<<20)
}
