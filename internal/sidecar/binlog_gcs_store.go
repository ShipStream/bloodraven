package sidecar

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
)

// gcsStore is the native Google Cloud Storage backend (gcs_client.go). It
// authenticates with a service account key or with Application Default
// Credentials (GKE Workload Identity), and creates objects atomically with
// the ifGenerationMatch=0 precondition.
type gcsStore struct {
	c *gcsClient
}

var (
	_ ArchiveStore  = (*gcsStore)(nil)
	_ AtomicCreator = (*gcsStore)(nil)
	_ limitedGetter = (*gcsStore)(nil)
)

func newGCSStore(ctx context.Context, cfg *PITRGCSConfig) (*gcsStore, error) {
	c, err := newGCSClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &gcsStore{c: c}, nil
}

// gcsError wraps a client error with its HTTP status, so callers classify
// a missing object, a refusal and a transient failure as for S3.
func gcsError(op, key string, err error) error {
	if err == nil {
		return nil
	}
	return &objectStoreError{backend: "gcs", op: op, key: key, status: gcsStatusOf(err), err: err}
}

func (g *gcsStore) BinlogContentID(digest string) string { return digest }

// Put writes r under key, replacing what is there. The archiver treats a
// write as idempotent by key, so a write that failed after it landed is
// simply retried.
func (g *gcsStore) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	return gcsError("put", key, g.c.upload(ctx, key, r, gcsOverwrite))
}

func (g *gcsStore) PutFile(ctx context.Context, key, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	return g.Put(ctx, key, f, -1)
}

// PutIfAbsent creates key with the ifGenerationMatch=0 precondition, which
// GCS evaluates atomically: a second create of the same key answers 412.
// A create retried after its reply was lost can answer ErrObjectExists for
// its own object, as an S3 create the SDK retried can; callers that care
// compare the stored bytes.
func (g *gcsStore) PutIfAbsent(ctx context.Context, key string, r io.Reader, _ int64) error {
	body, err := readAtomicBody(r)
	if err != nil {
		return fmt.Errorf("gcs create %s: %w", key, err)
	}
	err = g.c.upload(ctx, key, bytes.NewReader(body), gcsCreateAbsent)
	switch gcsStatusOf(err) {
	case 0:
		if err == nil {
			return nil
		}
	case http.StatusPreconditionFailed:
		return fmt.Errorf("gcs create %s: %w", key, ErrObjectExists)
	case http.StatusConflict:
		return fmt.Errorf("gcs create %s: %w: %v", key, ErrConditionalConflict, err)
	}
	return gcsError("create", key, err)
}

// Open streams one generation of key, verified against its length and
// CRC32C at the end (gcsMediaReader).
func (g *gcsStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	r, err := g.c.open(ctx, key)
	if err != nil {
		return nil, gcsError("open", key, err)
	}
	return &gcsReader{r: r, key: key}, nil
}

// gcsReader classifies read errors like the open that produced it.
type gcsReader struct {
	r   *gcsMediaReader
	key string
}

func (r *gcsReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && err != io.EOF {
		err = gcsError("read", r.key, err)
	}
	return n, err
}

func (r *gcsReader) Close() error { return r.r.Close() }

func (g *gcsStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	rc, err := g.Open(ctx, key)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

// getLimited reads at most limit bytes of key with one ranged read.
func (g *gcsStore) getLimited(ctx context.Context, key string, limit int64) ([]byte, bool, error) {
	b, err := g.c.readRange(ctx, key, limit)
	if err != nil {
		err = gcsError("get", key, err)
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return b, true, nil
}

// GetFile streams key into dst through a ".part" file and a rename, so a
// reader of dst never sees a partial download.
func (g *gcsStore) GetFile(ctx context.Context, key, dst string) error {
	rc, err := g.Open(ctx, key)
	if err != nil {
		return err
	}
	defer rc.Close()
	if err := writeArchiveFile(rc, dst); err != nil {
		return fmt.Errorf("download %s: %w", key, err)
	}
	return nil
}

// Delete removes key. A missing key is not an error, so a retried delete
// that already landed succeeds.
func (g *gcsStore) Delete(ctx context.Context, key string) error {
	err := g.c.delete(ctx, key)
	if err == nil || gcsStatusOf(err) == http.StatusNotFound {
		return nil
	}
	return gcsError("delete", key, err)
}

func (g *gcsStore) List(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	err := g.ListPages(ctx, prefix, func(keys []string) error {
		out = append(out, keys...)
		return nil
	})
	return out, err
}

// ListPages calls fn with each page of keys under prefix, in the
// lexicographic order GCS lists in (the order S3 lists in too).
func (g *gcsStore) ListPages(ctx context.Context, prefix string, fn func(keys []string) error) error {
	var fnErr error
	err := g.c.list(ctx, prefix, func(keys []string) error {
		fnErr = fn(keys)
		return fnErr
	})
	if err != nil && err == fnErr {
		return err
	}
	return gcsError("list", prefix, err)
}
