package sidecar

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"html"
	"io"
	"math/rand/v2"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

// This file is a small client for the Google Cloud Storage JSON API: the
// requests gcsStore needs (object metadata, ranged media reads, multipart
// and resumable uploads with preconditions, listing, delete), with the
// retry rules Google documents for them. It is written against the API
// instead of linking cloud.google.com/go/storage because that library
// links gRPC, OpenTelemetry and Cloud Monitoring exporters into every
// binary that imports this package: about 30 MB more in the sidecar of
// every MySQL pod, and their package-level state in its memory, whether or
// not the group uses GCS. Authentication uses golang.org/x/oauth2/google,
// which the binaries already link.

// gcsScope is the OAuth scope of every request: read and write objects.
const gcsScope = "https://www.googleapis.com/auth/devstorage.read_write"

// GoogleStorageEndpoint is the public GCS service root.
const GoogleStorageEndpoint = "https://storage.googleapis.com"

// GCSCredentialsFileName is the key of a GCS credentials Secret, mounted as
// a file under PITRGCSConfig.CredsDir: a service account key in JSON.
const GCSCredentialsFileName = "credentials.json"

// gcsUploadChunkSize is the size of each resumable upload request and the
// largest object written in one request. It is a multiple of 256 KiB, as
// the API requires of every chunk but the last. Each upload in flight holds
// one chunk in memory.
const gcsUploadChunkSize = 8 << 20

// gcsListPageSize is the number of keys GCS returns per list page when the
// request names no maxResults (its default and maximum). The client does
// not send maxResults: fake-gcs-server truncates to it without a
// nextPageToken, which would hide keys from the emulator tests.
const gcsListPageSize = 1000

// gcsRetryBackoff is the delay before each retry of a request that failed
// transiently; its length bounds the attempts. Each delay is jittered by up
// to half. A variable for tests.
var gcsRetryBackoff = []time.Duration{
	250 * time.Millisecond, 500 * time.Millisecond, time.Second,
	2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second,
}

// gcsReadResumes is how many times a broken media read is resumed.
const gcsReadResumes = 5

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

type gcsClient struct {
	http   *http.Client
	root   string // service root, no trailing "/"
	bucket string
}

// gcsServiceRoot turns a profile's endpointURL into the service root the
// JSON API paths ("/storage/v1/...", "/upload/storage/v1/...") are joined
// to. "" is the public endpoint.
func gcsServiceRoot(endpoint string) (string, error) {
	if endpoint == "" {
		return GoogleStorageEndpoint, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("gcs endpoint URL %q: %w", endpoint, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("gcs endpoint URL %q must be an absolute http:// or https:// URL without credentials, a query or a fragment", endpoint)
	}
	return u.Scheme + "://" + u.Host + strings.TrimSuffix(u.Path, "/"), nil
}

// gcsServiceAccountCredentials parses a credentials Secret's key. Only a
// service account key is accepted: a credentials file of another type (an
// external account configuration) can make the client run a command or
// fetch a URL the file names, and a user's credentials (authorized_user)
// are not the identity a profile names.
func gcsServiceAccountCredentials(ctx context.Context, key []byte) (*google.Credentials, error) {
	if len(bytes.TrimSpace(key)) == 0 {
		return nil, errors.New("empty")
	}
	return google.CredentialsFromJSONWithTypeAndParams(ctx, key, google.ServiceAccount, google.CredentialsParams{Scopes: []string{gcsScope}})
}

// CheckGCSServiceAccountKey reports why a GCS credentials Secret's
// credentials.json would be refused by every Job step and archiver that
// reads it (nil when it is a service account key they accept). It makes no
// request.
func CheckGCSServiceAccountKey(key []byte) error {
	_, err := gcsServiceAccountCredentials(context.Background(), key)
	return err
}

func newGCSClient(ctx context.Context, cfg *PITRGCSConfig) (*gcsClient, error) {
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("gcs archive store: empty bucket")
	}
	root, err := gcsServiceRoot(cfg.EndpointURL)
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The bytes read must be the bytes stored: a transport that asked
	// for gzip and decompressed would change sizes and checksums.
	transport.DisableCompression = true
	transport.ResponseHeaderTimeout = time.Minute
	base := &http.Client{Transport: transport}

	var ts oauth2.TokenSource
	switch {
	case cfg.WithoutAuthentication:
	case cfg.CredsDir != "":
		// A mounted Secret is the caller's choice of identity: a missing
		// or unreadable key file is a configuration error, never a reason
		// to fall back to the pod's ambient (Workload Identity)
		// credentials, which may reach more than the caller meant.
		file := filepath.Join(cfg.CredsDir, GCSCredentialsFileName)
		key, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("gcs credentials: read %s: %w", file, err)
		}
		creds, err := gcsServiceAccountCredentials(ctx, key)
		if err != nil {
			return nil, fmt.Errorf("gcs credentials: %s: %w", file, err)
		}
		ts = creds.TokenSource
	default:
		// Application Default Credentials: on GKE the metadata server
		// answers for the pod's ServiceAccount (Workload Identity).
		creds, err := google.FindDefaultCredentials(ctx, gcsScope)
		if err != nil {
			return nil, fmt.Errorf("gcs credentials: no credentials Secret and no application default credentials: %w", err)
		}
		ts = creds.TokenSource
	}
	client := base
	if ts != nil {
		client = &http.Client{Transport: &oauth2.Transport{Source: oauth2.ReuseTokenSource(nil, ts), Base: transport}}
	}
	return &gcsClient{http: client, root: root, bucket: cfg.Bucket}, nil
}

// gcsEscape percent-encodes every byte of a bucket or object name but the
// RFC 3986 unreserved characters, as the JSON API asks of path segments
// ("/" included: an object name is one segment).
func gcsEscape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~' {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return b.String()
}

func (c *gcsClient) objectURL(key string, query url.Values) string {
	u := c.root + "/storage/v1/b/" + gcsEscape(c.bucket) + "/o/" + gcsEscape(key)
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	return u
}

func (c *gcsClient) uploadURL(query url.Values) string {
	return c.root + "/upload/storage/v1/b/" + gcsEscape(c.bucket) + "/o?" + query.Encode()
}

// gcsObject is the part of an object resource gcsStore reads.
type gcsObject struct {
	Name       string `json:"name"`
	Generation string `json:"generation"`
	Size       string `json:"size"`
	CRC32C     string `json:"crc32c"`
}

func (o gcsObject) size() (int64, error) {
	n, err := strconv.ParseInt(o.Size, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("object %s has size %q", o.Name, o.Size)
	}
	return n, nil
}

// gcsAPIError is a non-2xx answer.
type gcsAPIError struct {
	status  int
	message string
}

func (e *gcsAPIError) Error() string {
	if e.message == "" {
		return fmt.Sprintf("HTTP %d", e.status)
	}
	return fmt.Sprintf("HTTP %d: %s", e.status, e.message)
}

// readGCSError builds the error of a non-2xx response and closes its body.
func readGCSError(resp *http.Response) *gcsAPIError {
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var parsed struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	msg := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &parsed) == nil && parsed.Error.Message != "" {
		msg = parsed.Error.Message
	}
	// GCS HTML-escapes its messages ("Permission &#39;storage.objects.get&#39;
	// denied"); logs and conditions show them as text.
	msg = html.UnescapeString(msg)
	if len(msg) > 512 {
		msg = strings.ToValidUTF8(msg[:512], "")
	}
	return &gcsAPIError{status: resp.StatusCode, message: msg}
}

func gcsStatusOf(err error) int {
	var apiErr *gcsAPIError
	if errors.As(err, &apiErr) {
		return apiErr.status
	}
	return 0
}

// gcsRetryable reports a failure Google's retry guidance retries: no
// response at all, 408, 429 and 5xx. A cancelled or expired context is
// never retried.
func gcsRetryable(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	switch status := gcsStatusOf(err); {
	case status == 0:
		return true
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests, status >= 500:
		return true
	}
	return false
}

// gcsRetry runs attempt until it succeeds, fails permanently, or the
// backoff is used up.
func gcsRetry(ctx context.Context, attempt func() error) error {
	for i := 0; ; i++ {
		err := attempt()
		if !gcsRetryable(ctx, err) || i >= len(gcsRetryBackoff) {
			return err
		}
		delay := gcsRetryBackoff[i]
		delay += time.Duration(rand.Int64N(int64(delay)/2 + 1))
		if !waitOrDone(ctx, delay) {
			return ctx.Err()
		}
	}
}

// do sends one request and returns a 2xx response with its body open, or
// an error (a *gcsAPIError for any other status).
func (c *gcsClient) do(ctx context.Context, method, rawURL string, header http.Header, body io.Reader, okStatus ...int) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	if b, ok := body.(*bytes.Reader); ok {
		req.ContentLength = int64(b.Len())
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 == 2 {
		return resp, nil
	}
	for _, s := range okStatus {
		if resp.StatusCode == s {
			return resp, nil
		}
	}
	return nil, readGCSError(resp)
}

// stat returns key's metadata.
func (c *gcsClient) stat(ctx context.Context, key string) (gcsObject, error) {
	var obj gcsObject
	err := gcsRetry(ctx, func() error {
		resp, err := c.do(ctx, http.MethodGet, c.objectURL(key, url.Values{"fields": {"name,generation,size,crc32c"}}), nil, nil)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&obj)
	})
	return obj, err
}

// media opens key's bytes from offset (to length bytes, or the rest when
// length < 0) of exactly generation, so a reader never splices two
// versions of an object. Accept-Encoding asks for the stored bytes.
func (c *gcsClient) media(ctx context.Context, key, generation string, offset, length int64) (*http.Response, error) {
	q := url.Values{"alt": {"media"}}
	if generation != "" {
		q.Set("generation", generation)
	}
	header := http.Header{"Accept-Encoding": {"gzip"}}
	ranged := offset > 0 || length >= 0
	switch {
	case length >= 0:
		header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	case offset > 0:
		header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	var resp *http.Response
	err := gcsRetry(ctx, func() error {
		var err error
		resp, err = c.do(ctx, http.MethodGet, c.objectURL(key, q), header, nil)
		if err != nil {
			return err
		}
		if enc := resp.Header.Get("Content-Encoding"); enc != "" && enc != "identity" && !strings.EqualFold(resp.Header.Get("X-Goog-Stored-Content-Encoding"), enc) {
			resp.Body.Close()
			return fmt.Errorf("object %s served with Content-Encoding %q that is not its stored encoding", key, enc)
		}
		if ranged && offset > 0 && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			return fmt.Errorf("range read of %s at byte %d answered %d, not 206", key, offset, resp.StatusCode)
		}
		return nil
	})
	return resp, err
}

// gcsMediaReader streams one generation of an object. A broken transfer is
// resumed with a ranged read of the same generation; at the end the byte
// count and the CRC32C must match the object's metadata.
type gcsMediaReader struct {
	ctx        context.Context
	c          *gcsClient
	key        string
	generation string
	size       int64
	wantCRC    string
	offset     int64
	crc        hash.Hash32
	body       io.ReadCloser
	resumes    int
	err        error
}

func (c *gcsClient) open(ctx context.Context, key string) (*gcsMediaReader, error) {
	obj, err := c.stat(ctx, key)
	if err != nil {
		return nil, err
	}
	size, err := obj.size()
	if err != nil {
		return nil, err
	}
	r := &gcsMediaReader{ctx: ctx, c: c, key: key, generation: obj.Generation, size: size, wantCRC: obj.CRC32C, crc: crc32.New(crc32cTable)}
	if size == 0 {
		r.body = io.NopCloser(strings.NewReader(""))
		return r, nil
	}
	resp, err := c.media(ctx, key, obj.Generation, 0, -1)
	if err != nil {
		return nil, err
	}
	r.body = resp.Body
	return r, nil
}

func (r *gcsMediaReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if r.offset >= r.size {
			r.err = r.finish()
			return 0, r.err
		}
		if int64(len(p)) > r.size-r.offset {
			p = p[:r.size-r.offset]
		}
		n, err := r.body.Read(p)
		r.offset += int64(n)
		_, _ = r.crc.Write(p[:n])
		if n > 0 {
			return n, nil
		}
		if err == nil {
			continue
		}
		if ctxErr := r.ctx.Err(); ctxErr != nil {
			r.err = ctxErr
			return 0, ctxErr
		}
		// EOF before size, or a transport error: resume at offset.
		if r.resumes >= gcsReadResumes {
			r.err = fmt.Errorf("read of %s broke at byte %d of %d after %d resumes: %w", r.key, r.offset, r.size, r.resumes, err)
			return 0, r.err
		}
		r.resumes++
		_ = r.body.Close()
		resp, openErr := r.c.media(r.ctx, r.key, r.generation, r.offset, -1)
		if openErr != nil {
			// A 404 here means the generation read is gone: the object
			// was replaced or deleted mid-read.
			r.err = fmt.Errorf("resume read of %s at byte %d: %w", r.key, r.offset, openErr)
			return 0, r.err
		}
		r.body = resp.Body
	}
}

// finish checks the CRC32C of a complete read. An object without one (an
// emulator may omit it) is accepted on its length alone.
func (r *gcsMediaReader) finish() error {
	if r.wantCRC == "" {
		return io.EOF
	}
	if got := crc32cBase64(r.crc.Sum32()); got != r.wantCRC {
		return fmt.Errorf("read of %s: crc32c %s, object's is %s", r.key, got, r.wantCRC)
	}
	return io.EOF
}

func (r *gcsMediaReader) Close() error {
	if r.body == nil {
		return nil
	}
	return r.body.Close()
}

func crc32cBase64(sum uint32) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], sum)
	return base64.StdEncoding.EncodeToString(b[:])
}

// readRange reads up to limit bytes from the start of key in one request.
// An empty object answers a range with 416 and reads as empty.
func (c *gcsClient) readRange(ctx context.Context, key string, limit int64) ([]byte, error) {
	resp, err := c.media(ctx, key, "", 0, limit)
	if err != nil {
		if gcsStatusOf(err) == http.StatusRequestedRangeNotSatisfiable {
			return []byte{}, nil
		}
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(io.LimitReader(resp.Body, limit))
}

// gcsPrecondition is the generation precondition of an upload: "" for
// none, "0" to create only when the key is absent.
type gcsPrecondition string

const (
	gcsOverwrite    gcsPrecondition = ""
	gcsCreateAbsent gcsPrecondition = "0"
)

func (p gcsPrecondition) query(q url.Values) url.Values {
	if p != gcsOverwrite {
		q.Set("ifGenerationMatch", string(p))
	}
	return q
}

// upload writes r to key. A body that fits one chunk is sent in one
// multipart request carrying its CRC32C, which GCS checks before it
// publishes the object; a larger one goes through a resumable session,
// whose final object's CRC32C is compared with the bytes sent. Either way a
// failure part-way publishes nothing.
func (c *gcsClient) upload(ctx context.Context, key string, r io.Reader, pre gcsPrecondition) error {
	first := make([]byte, gcsUploadChunkSize)
	n, err := io.ReadFull(r, first)
	switch {
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		return c.uploadSmall(ctx, key, first[:n], pre)
	case err != nil:
		return err
	}
	return c.uploadResumable(ctx, key, first, r, pre)
}

func (c *gcsClient) uploadSmall(ctx context.Context, key string, data []byte, pre gcsPrecondition) error {
	meta, err := json.Marshal(map[string]string{
		"name":        key,
		"contentType": "application/octet-stream",
		"crc32c":      crc32cBase64(crc32.Checksum(data, crc32cTable)),
	})
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	part, err := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json; charset=UTF-8"}})
	if err != nil {
		return err
	}
	_, _ = part.Write(meta)
	part, err = mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/octet-stream"}})
	if err != nil {
		return err
	}
	_, _ = part.Write(data)
	if err := mw.Close(); err != nil {
		return err
	}
	body := buf.Bytes()
	target := c.uploadURL(pre.query(url.Values{"uploadType": {"multipart"}, "fields": {"name"}}))
	header := http.Header{"Content-Type": {"multipart/related; boundary=" + mw.Boundary()}}
	return gcsRetry(ctx, func() error {
		resp, err := c.do(ctx, http.MethodPost, target, header, bytes.NewReader(body))
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.Body.Close()
	})
}

func (c *gcsClient) uploadResumable(ctx context.Context, key string, first []byte, rest io.Reader, pre gcsPrecondition) error {
	meta, err := json.Marshal(map[string]string{"name": key, "contentType": "application/octet-stream"})
	if err != nil {
		return err
	}
	var session string
	err = gcsRetry(ctx, func() error {
		resp, err := c.do(ctx, http.MethodPost, c.uploadURL(pre.query(url.Values{"uploadType": {"resumable"}})),
			http.Header{"Content-Type": {"application/json; charset=UTF-8"}, "X-Upload-Content-Type": {"application/octet-stream"}},
			bytes.NewReader(meta))
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		session = resp.Header.Get("Location")
		if session == "" {
			return fmt.Errorf("resumable upload of %s: no session URI", key)
		}
		return nil
	})
	if err != nil {
		return err
	}
	// Abandoning a session (a failure below) publishes nothing; GCS drops
	// it after a week. Cancel it anyway so the bytes do not linger.
	done := false
	defer func() {
		if !done {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if resp, err := c.do(cctx, http.MethodDelete, session, nil, nil, 499); err == nil {
				resp.Body.Close()
			}
		}
	}()

	sum := crc32.New(crc32cTable)
	var sent int64
	send := func(data []byte) error {
		_, _ = sum.Write(data)
		if _, err := c.sendChunk(ctx, session, key, data, sent, -1); err != nil {
			return err
		}
		sent += int64(len(data))
		return nil
	}
	finish := func(data []byte) error {
		_, _ = sum.Write(data)
		total := sent + int64(len(data))
		obj, err := c.sendChunk(ctx, session, key, data, sent, total)
		if err != nil {
			return err
		}
		done = true
		if want := crc32cBase64(sum.Sum32()); obj.CRC32C != "" && obj.CRC32C != want {
			return fmt.Errorf("upload of %s: stored crc32c %s, sent %s", key, obj.CRC32C, want)
		}
		if obj.Size != "" && obj.Size != strconv.FormatInt(total, 10) {
			return fmt.Errorf("upload of %s: stored %s bytes, sent %d", key, obj.Size, total)
		}
		return nil
	}
	// Read one chunk ahead, so the last chunk is known to be the last and
	// is sent with the total size.
	chunk, next := first, make([]byte, gcsUploadChunkSize)
	for {
		n, readErr := io.ReadFull(rest, next)
		switch {
		case readErr == io.EOF:
			return finish(chunk)
		case readErr == io.ErrUnexpectedEOF:
			if err := send(chunk); err != nil {
				return err
			}
			return finish(next[:n])
		case readErr != nil:
			return readErr
		}
		if err := send(chunk); err != nil {
			return err
		}
		chunk, next = next, chunk
	}
}

// sendChunk sends data at offset of a resumable session: a middle chunk
// when total < 0, else the last one, whose answer is the stored object.
// After a failure it asks the session how much it persisted and resends
// only the rest of data.
func (c *gcsClient) sendChunk(ctx context.Context, session, key string, data []byte, offset, total int64) (gcsObject, error) {
	var obj gcsObject
	end := offset + int64(len(data))
	from := offset
	err := gcsRetry(ctx, func() error {
		totalText := "*"
		if total >= 0 {
			totalText = strconv.FormatInt(total, 10)
		}
		rng := fmt.Sprintf("bytes %d-%d/%s", from, end-1, totalText)
		if from == end {
			// Nothing left to send of this chunk: only possible for the
			// final request of an empty remainder.
			rng = "bytes */" + totalText
		}
		resp, err := c.do(ctx, http.MethodPut, session, http.Header{"Content-Range": {rng}}, bytes.NewReader(data[from-offset:]), http.StatusPermanentRedirect)
		if err != nil {
			if gcsRetryable(ctx, err) {
				// Learn what the session kept before the retry.
				if persisted, qerr := c.persisted(ctx, session, totalText); qerr == nil && persisted >= offset && persisted <= end {
					from = persisted
				}
			}
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusPermanentRedirect {
			persisted, err := persistedFromRange(resp.Header.Get("Range"))
			if err != nil {
				return err
			}
			if persisted < end {
				if total >= 0 || persisted < offset {
					return fmt.Errorf("resumable upload of %s: session kept %d of %d bytes", key, persisted, end)
				}
				// The service kept less than sent: send the rest.
				from = persisted
				return &gcsAPIError{status: http.StatusServiceUnavailable, message: "short chunk"}
			}
			if total >= 0 {
				return fmt.Errorf("resumable upload of %s: final chunk answered 308", key)
			}
			return nil
		}
		if total < 0 {
			return fmt.Errorf("resumable upload of %s: session finished before the last chunk", key)
		}
		return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&obj)
	})
	return obj, err
}

// persisted asks a resumable session how many bytes it holds.
func (c *gcsClient) persisted(ctx context.Context, session, totalText string) (int64, error) {
	resp, err := c.do(ctx, http.MethodPut, session, http.Header{"Content-Range": {"bytes */" + totalText}}, bytes.NewReader(nil), http.StatusPermanentRedirect)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPermanentRedirect {
		return 0, fmt.Errorf("session status answered %d", resp.StatusCode)
	}
	return persistedFromRange(resp.Header.Get("Range"))
}

// persistedFromRange parses a 308's Range header ("bytes=0-N"): N+1 bytes
// are persisted. No header means none.
func persistedFromRange(h string) (int64, error) {
	if h == "" {
		return 0, nil
	}
	rest, ok := strings.CutPrefix(h, "bytes=0-")
	if !ok {
		return 0, fmt.Errorf("resumable upload: unexpected Range %q", h)
	}
	n, err := strconv.ParseInt(rest, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("resumable upload: unexpected Range %q", h)
	}
	return n + 1, nil
}

// list calls fn with each page of keys under prefix.
func (c *gcsClient) list(ctx context.Context, prefix string, fn func([]string) error) error {
	token := ""
	for {
		q := url.Values{
			"prefix": {prefix},
			"fields": {"items(name),nextPageToken"},
		}
		if token != "" {
			q.Set("pageToken", token)
		}
		target := c.root + "/storage/v1/b/" + gcsEscape(c.bucket) + "/o?" + q.Encode()
		var page struct {
			Items         []gcsObject `json:"items"`
			NextPageToken string      `json:"nextPageToken"`
		}
		err := gcsRetry(ctx, func() error {
			page.Items, page.NextPageToken = nil, ""
			resp, err := c.do(ctx, http.MethodGet, target, nil, nil)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			return json.NewDecoder(resp.Body).Decode(&page)
		})
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(page.Items))
		for _, it := range page.Items {
			keys = append(keys, it.Name)
		}
		if len(keys) > 0 {
			if err := fn(keys); err != nil {
				return err
			}
		}
		if page.NextPageToken == "" {
			return nil
		}
		token = page.NextPageToken
	}
}

// delete removes key; a missing key is reported as 404.
func (c *gcsClient) delete(ctx context.Context, key string) error {
	return gcsRetry(ctx, func() error {
		resp, err := c.do(ctx, http.MethodDelete, c.objectURL(key, nil), nil, nil)
		if err != nil {
			return err
		}
		return resp.Body.Close()
	})
}
