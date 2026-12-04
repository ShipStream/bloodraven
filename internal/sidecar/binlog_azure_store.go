package sidecar

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // Content-MD5 is Azure's transfer and storage checksum, not a security control.
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
)

// Azure credentials Secret keys, mounted as files under
// PITRAzureConfig.CredsDir. Exactly one must be non-empty.
const (
	AzureStorageKeyFileName      = "AZURE_STORAGE_KEY"
	AzureStorageSASTokenFileName = "AZURE_STORAGE_SAS_TOKEN"
)

// azureBlockSize is the size of each staged block of a large upload and
// the largest blob written in one request. Each upload in flight holds one
// block in memory.
const azureBlockSize = 8 << 20

// azureReadRetries is how many times a broken download is resumed.
const azureReadRetries = 5

// AzureServiceURL is the blob service URL of account: endpointURL when set
// (a sovereign cloud, a private endpoint, an emulator), else the public
// https://<account>.blob.core.windows.net.
func AzureServiceURL(account, endpointURL string) (string, error) {
	if endpointURL == "" {
		if account == "" {
			return "", fmt.Errorf("azure blob: no storage account")
		}
		return "https://" + account + ".blob.core.windows.net", nil
	}
	u, err := url.Parse(endpointURL)
	if err != nil {
		return "", fmt.Errorf("azure blob endpoint URL %q: %w", endpointURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("azure blob endpoint URL %q must be an absolute http:// or https:// URL without credentials, a query or a fragment", endpointURL)
	}
	return u.Scheme + "://" + u.Host + strings.TrimSuffix(u.Path, "/"), nil
}

// azureStore is the native Azure Blob Storage backend. It authenticates
// with the account key or a SAS token from a Secret, or with
// DefaultAzureCredential (Azure Workload Identity, a managed identity),
// and creates blobs atomically with If-None-Match: *.
type azureStore struct {
	c *container.Client
}

var (
	_ ArchiveStore  = (*azureStore)(nil)
	_ AtomicCreator = (*azureStore)(nil)
	_ limitedGetter = (*azureStore)(nil)
)

func newAzureStore(_ context.Context, cfg *PITRAzureConfig) (*azureStore, error) {
	if cfg.Account == "" || cfg.Container == "" {
		return nil, fmt.Errorf("azure blob archive store: storage account and container are required")
	}
	service, err := AzureServiceURL(cfg.Account, cfg.EndpointURL)
	if err != nil {
		return nil, err
	}
	containerURL := service + "/" + url.PathEscape(cfg.Container)
	opts := &container.ClientOptions{ClientOptions: policy.ClientOptions{
		Retry: policy.RetryOptions{MaxRetries: 6},
	}}
	var c *container.Client
	switch {
	case cfg.CredsDir != "":
		// A mounted Secret is the caller's choice of identity: an unusable
		// one is a configuration error, never a reason to fall back to the
		// pod's ambient (Workload Identity) credentials.
		key, err := readOptionalTrimFile(filepath.Join(cfg.CredsDir, AzureStorageKeyFileName))
		if err != nil {
			return nil, fmt.Errorf("azure credentials: read %s: %w", AzureStorageKeyFileName, err)
		}
		sas, err := readOptionalTrimFile(filepath.Join(cfg.CredsDir, AzureStorageSASTokenFileName))
		if err != nil {
			return nil, fmt.Errorf("azure credentials: read %s: %w", AzureStorageSASTokenFileName, err)
		}
		switch {
		case key != "" && sas != "":
			return nil, fmt.Errorf("azure credentials: %s sets both %s and %s; keep one", cfg.CredsDir, AzureStorageKeyFileName, AzureStorageSASTokenFileName)
		case key != "":
			cred, err := container.NewSharedKeyCredential(cfg.Account, key)
			if err != nil {
				return nil, fmt.Errorf("azure credentials: %s: %w", AzureStorageKeyFileName, err)
			}
			c, err = container.NewClientWithSharedKeyCredential(containerURL, cred, opts)
			if err != nil {
				return nil, fmt.Errorf("azure blob client: %w", err)
			}
		case sas != "":
			c, err = container.NewClientWithNoCredential(containerURL+"?"+strings.TrimPrefix(sas, "?"), opts)
			if err != nil {
				return nil, fmt.Errorf("azure blob client: %w", err)
			}
		default:
			return nil, fmt.Errorf("azure credentials: %s has neither %s nor %s", cfg.CredsDir, AzureStorageKeyFileName, AzureStorageSASTokenFileName)
		}
	default:
		// Azure Workload Identity (the webhook's AZURE_FEDERATED_TOKEN_FILE),
		// or a managed identity.
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, fmt.Errorf("azure credentials: no credentials Secret and no default Azure credential: %w", err)
		}
		c, err = container.NewClient(containerURL, cred, opts)
		if err != nil {
			return nil, fmt.Errorf("azure blob client: %w", err)
		}
	}
	return &azureStore{c: c}, nil
}

// azureError wraps a client error with its HTTP status, so callers classify
// a missing object, a refusal and a transient failure as for S3.
func azureError(op, key string, err error) error {
	if err == nil {
		return nil
	}
	return &objectStoreError{backend: "azure blob", op: op, key: key, status: azureStatus(err), err: err}
}

func azureStatus(err error) int {
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		return respErr.StatusCode
	}
	var withStatus interface{ HTTPStatusCode() int }
	if errors.As(err, &withStatus) {
		return withStatus.HTTPStatusCode()
	}
	return 0
}

func (a *azureStore) BinlogContentID(digest string) string { return digest }

func (a *azureStore) Put(ctx context.Context, key string, r io.Reader, _ int64) error {
	return azureError("put", key, a.upload(ctx, key, r, nil))
}

func (a *azureStore) PutFile(ctx context.Context, key, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()
	return a.Put(ctx, key, f, -1)
}

// upload writes r to key. A body that fits one block is sent with Put Blob;
// a larger one is staged block by block and published by Put Block List,
// so a failure part-way publishes nothing (the staged blocks expire). Every
// request carries the MD5 of its body, which the service checks, and the
// blob is committed with the MD5 of the whole stream as its Content-MD5,
// which reads check.
func (a *azureStore) upload(ctx context.Context, key string, r io.Reader, cond *blob.AccessConditions) error {
	bb := a.c.NewBlockBlobClient(key)
	first := make([]byte, azureBlockSize)
	n, err := io.ReadFull(r, first)
	switch {
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		data := first[:n]
		sum := md5.Sum(data) //nolint:gosec // see the import
		_, err := bb.Upload(ctx, nopSeekCloser(data), &blockblob.UploadOptions{
			TransactionalValidation: blob.TransferValidationTypeMD5(sum[:]),
			HTTPHeaders:             &blob.HTTPHeaders{BlobContentType: ptr("application/octet-stream"), BlobContentMD5: sum[:]},
			AccessConditions:        cond,
		})
		return err
	case err != nil:
		return err
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	// Block IDs are unique per upload, so two writers staging blocks for
	// one key never commit each other's.
	blockID := func(i int) string {
		return base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("%s-%08d", hex.EncodeToString(nonce[:]), i)))
	}
	whole := md5.New() //nolint:gosec // see the import
	var ids []string
	stage := func(data []byte) error {
		_, _ = whole.Write(data)
		sum := md5.Sum(data) //nolint:gosec // see the import
		id := blockID(len(ids))
		if _, err := bb.StageBlock(ctx, id, nopSeekCloser(data), &blockblob.StageBlockOptions{
			TransactionalValidation: blob.TransferValidationTypeMD5(sum[:]),
		}); err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	}
	if err := stage(first); err != nil {
		return err
	}
	buf := make([]byte, azureBlockSize)
	for {
		n, err := io.ReadFull(r, buf)
		if n > 0 {
			if err := stage(buf[:n]); err != nil {
				return err
			}
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
	}
	_, err = bb.CommitBlockList(ctx, ids, &blockblob.CommitBlockListOptions{
		HTTPHeaders:      &blob.HTTPHeaders{BlobContentType: ptr("application/octet-stream"), BlobContentMD5: whole.Sum(nil)},
		AccessConditions: cond,
	})
	return err
}

// PutIfAbsent creates key with If-None-Match: *, which the service
// evaluates atomically: a second create of the same key answers 409
// BlobAlreadyExists (or 412). The client retries the request on a
// transient failure, so a create whose first reply was lost can answer
// ErrObjectExists for its own blob, as an S3 create the SDK retried can;
// callers that care compare the stored bytes.
func (a *azureStore) PutIfAbsent(ctx context.Context, key string, r io.Reader, _ int64) error {
	body, err := readAtomicBody(r)
	if err != nil {
		return fmt.Errorf("azure blob create %s: %w", key, err)
	}
	etagAny := azcore.ETagAny
	err = a.upload(ctx, key, bytes.NewReader(body), &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &etagAny}})
	switch {
	case err == nil:
		return nil
	case bloberror.HasCode(err, bloberror.BlobAlreadyExists, bloberror.ConditionNotMet) || azureStatus(err) == http.StatusPreconditionFailed:
		return fmt.Errorf("azure blob create %s: %w", key, ErrObjectExists)
	default:
		return azureError("create", key, err)
	}
}

// Open streams the blob. A broken transfer is resumed with a ranged read
// pinned to the ETag first read, so a blob replaced mid-read fails
// instead of splicing two versions, and a complete read is checked against
// the blob's Content-MD5 when it has one.
func (a *azureStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	resp, err := a.c.NewBlobClient(key).DownloadStream(ctx, nil)
	if err != nil {
		return nil, azureError("open", key, err)
	}
	r := &azureReader{key: key, want: resp.ContentMD5, sum: md5.New()} //nolint:gosec // see the import
	if resp.ContentLength != nil {
		r.size = *resp.ContentLength
	} else {
		r.size = -1
	}
	r.body = resp.NewRetryReader(ctx, &blob.RetryReaderOptions{MaxRetries: azureReadRetries})
	return r, nil
}

type azureReader struct {
	key  string
	body io.ReadCloser
	size int64
	read int64
	want []byte
	sum  hash.Hash
}

func (r *azureReader) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	r.read += int64(n)
	_, _ = r.sum.Write(p[:n])
	switch {
	case err == io.EOF:
		if r.size >= 0 && r.read != r.size {
			return n, azureError("read", r.key, fmt.Errorf("read %d of %d bytes", r.read, r.size))
		}
		if len(r.want) > 0 && !bytes.Equal(r.sum.Sum(nil), r.want) {
			return n, azureError("read", r.key, fmt.Errorf("content MD5 %x, blob's is %x", r.sum.Sum(nil), r.want))
		}
		return n, io.EOF
	case err != nil:
		return n, azureError("read", r.key, err)
	}
	return n, nil
}

func (r *azureReader) Close() error { return r.body.Close() }

func (a *azureStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	rc, err := a.Open(ctx, key)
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

// getLimited reads at most limit bytes of key with one ranged read. An
// empty blob answers a range with 416 InvalidRange and reads as empty.
func (a *azureStore) getLimited(ctx context.Context, key string, limit int64) ([]byte, bool, error) {
	resp, err := a.c.NewBlobClient(key).DownloadStream(ctx, &blob.DownloadStreamOptions{Range: blob.HTTPRange{Offset: 0, Count: limit}})
	if err != nil {
		switch {
		case bloberror.HasCode(err, bloberror.InvalidRange) || azureStatus(err) == http.StatusRequestedRangeNotSatisfiable:
			return []byte{}, true, nil
		case azureStatus(err) == http.StatusNotFound:
			return nil, false, nil
		}
		return nil, false, azureError("get", key, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		return nil, false, azureError("read", key, err)
	}
	return b, true, nil
}

// GetFile streams key into dst through a ".part" file and a rename.
func (a *azureStore) GetFile(ctx context.Context, key, dst string) error {
	rc, err := a.Open(ctx, key)
	if err != nil {
		return err
	}
	defer rc.Close()
	if err := writeArchiveFile(rc, dst); err != nil {
		return fmt.Errorf("download %s: %w", key, err)
	}
	return nil
}

// Delete removes key and its snapshots. A missing key is not an error, so
// a retried delete that already landed succeeds.
func (a *azureStore) Delete(ctx context.Context, key string) error {
	include := blob.DeleteSnapshotsOptionTypeInclude
	_, err := a.c.NewBlobClient(key).Delete(ctx, &blob.DeleteOptions{DeleteSnapshots: &include})
	if err == nil || azureStatus(err) == http.StatusNotFound {
		return nil
	}
	return azureError("delete", key, err)
}

func (a *azureStore) List(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	err := a.ListPages(ctx, prefix, func(keys []string) error {
		out = append(out, keys...)
		return nil
	})
	return out, err
}

// ListPages calls fn with each page of blob names under prefix, in the
// lexicographic order the service lists in (the order S3 lists in too).
func (a *azureStore) ListPages(ctx context.Context, prefix string, fn func(keys []string) error) error {
	pager := a.c.NewListBlobsFlatPager(&container.ListBlobsFlatOptions{Prefix: &prefix})
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return azureError("list", prefix, err)
		}
		keys := make([]string, 0, len(page.Segment.BlobItems))
		for _, item := range page.Segment.BlobItems {
			if item.Name != nil {
				keys = append(keys, *item.Name)
			}
		}
		if len(keys) > 0 {
			if err := fn(keys); err != nil {
				return err
			}
		}
	}
	return nil
}

type bytesSeekCloser struct{ *bytes.Reader }

func (bytesSeekCloser) Close() error { return nil }

func nopSeekCloser(b []byte) io.ReadSeekCloser { return bytesSeekCloser{bytes.NewReader(b)} }

func ptr[T any](v T) *T { return &v }

// CreateAzureContainerForTest creates cfg's container, for the emulator
// tests of other packages; production never creates a container.
func CreateAzureContainerForTest(ctx context.Context, cfg *PITRAzureConfig) error {
	s, err := newAzureStore(ctx, cfg)
	if err != nil {
		return err
	}
	_, err = s.c.Create(ctx, nil)
	return err
}
