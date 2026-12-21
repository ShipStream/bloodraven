package sidecar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

// scriptedGCS is an in-memory GCS JSON API with fault injection, for the
// client paths an emulator cannot be made to exercise: page tokens,
// broken transfers, resumed uploads and a generation replaced mid-read.
type scriptedGCS struct {
	t        *testing.T
	mu       sync.Mutex
	objects  map[string]scriptedObject
	gen      int64
	pageSize int
	sessions map[string]*scriptedSession

	// failNext answers the next request whose "METHOD path?query" contains
	// the key with the status (and removes the entry).
	failNext map[string]int
	// breakMediaAt cuts the first media download of an object after this
	// many bytes (0: never).
	breakMediaAt int
	// replaceOnBreak replaces the object (new generation) when a media
	// download is cut.
	replaceOnBreak bool
	// persistShort makes the next resumable chunk keep only this many bytes
	// and then answer 503.
	persistShort int
	// corruptCRC stores a wrong crc32c for objects finished by a resumable
	// upload.
	corruptCRC bool
	requests   []string
}

type scriptedObject struct {
	data []byte
	gen  int64
	crc  string
}

type scriptedSession struct {
	name string
	pre  string
	data []byte
}

func newScriptedGCS(t *testing.T) (*scriptedGCS, *gcsClient) {
	s := &scriptedGCS{t: t, objects: map[string]scriptedObject{}, sessions: map[string]*scriptedSession{}, pageSize: 1000, failNext: map[string]int{}}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	old := gcsRetryBackoff
	gcsRetryBackoff = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { gcsRetryBackoff = old })
	c, err := newGCSClient(context.Background(), &PITRGCSConfig{Bucket: "bkt", EndpointURL: srv.URL, WithoutAuthentication: true})
	if err != nil {
		t.Fatal(err)
	}
	return s, c
}

func (s *scriptedGCS) fail(w http.ResponseWriter, r *http.Request) bool {
	line := r.Method + " " + r.URL.RequestURI()
	for k, status := range s.failNext {
		if strings.Contains(line, k) {
			delete(s.failNext, k)
			http.Error(w, `{"error":{"message":"injected"}}`, status)
			return true
		}
	}
	return false
}

func (s *scriptedGCS) put(name string, data []byte) scriptedObject {
	s.gen++
	o := scriptedObject{data: append([]byte(nil), data...), gen: s.gen, crc: crc32cBase64(crc32.Checksum(data, crc32cTable))}
	s.objects[name] = o
	return o
}

func (s *scriptedGCS) objectJSON(w http.ResponseWriter, name string, o scriptedObject) {
	_ = json.NewEncoder(w).Encode(map[string]string{
		"name": name, "generation": strconv.FormatInt(o.gen, 10), "size": strconv.Itoa(len(o.data)), "crc32c": o.crc,
	})
}

func (s *scriptedGCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, r.Method+" "+r.URL.RequestURI())
	if s.fail(w, r) {
		return
	}
	q := r.URL.Query()
	switch {
	case strings.HasPrefix(r.URL.Path, "/session/"):
		s.serveSession(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/bkt/o"):
		s.serveUpload(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b/bkt/o":
		s.serveList(w, q)
	case strings.HasPrefix(r.URL.Path, "/storage/v1/b/bkt/o/"):
		name := strings.TrimPrefix(r.URL.Path, "/storage/v1/b/bkt/o/")
		o, ok := s.objects[name]
		if r.Method == http.MethodDelete {
			if !ok {
				http.Error(w, "", http.StatusNotFound)
				return
			}
			delete(s.objects, name)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !ok || (q.Get("generation") != "" && q.Get("generation") != strconv.FormatInt(o.gen, 10)) {
			http.Error(w, `{"error":{"message":"No such object"}}`, http.StatusNotFound)
			return
		}
		if q.Get("alt") != "media" {
			s.objectJSON(w, name, o)
			return
		}
		s.serveMedia(w, r, name, o)
	default:
		http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusBadRequest)
	}
}

func (s *scriptedGCS) serveMedia(w http.ResponseWriter, r *http.Request, name string, o scriptedObject) {
	data := o.data
	start, end := 0, len(data)-1
	if rng := r.Header.Get("Range"); rng != "" {
		spec := strings.TrimPrefix(rng, "bytes=")
		a, b, _ := strings.Cut(spec, "-")
		start, _ = strconv.Atoi(a)
		if b != "" {
			end, _ = strconv.Atoi(b)
		}
		if start >= len(data) {
			http.Error(w, "", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if end >= len(data) {
			end = len(data) - 1
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
	}
	body := data[start : end+1]
	if s.breakMediaAt > 0 && s.breakMediaAt < len(body) {
		cut := s.breakMediaAt
		s.breakMediaAt = 0
		_, _ = w.Write(body[:cut])
		if s.replaceOnBreak {
			s.put(name, bytes.Repeat([]byte("Z"), len(o.data)))
		}
		// Abort the connection: the client sees an unexpected EOF.
		panic(http.ErrAbortHandler)
	}
	_, _ = w.Write(body)
}

func (s *scriptedGCS) serveList(w http.ResponseWriter, q map[string][]string) {
	prefix := first(q["prefix"])
	var names []string
	for n := range s.objects {
		if strings.HasPrefix(n, prefix) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	startAt := 0
	if tok := first(q["pageToken"]); tok != "" {
		startAt, _ = strconv.Atoi(tok)
	}
	end := min(startAt+s.pageSize, len(names))
	out := map[string]any{}
	var items []map[string]string
	for _, n := range names[startAt:end] {
		items = append(items, map[string]string{"name": n})
	}
	out["items"] = items
	if end < len(names) {
		out["nextPageToken"] = strconv.Itoa(end)
	}
	_ = json.NewEncoder(w).Encode(out)
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func (s *scriptedGCS) precondition(pre, name string) bool {
	if pre == "0" {
		_, exists := s.objects[name]
		return !exists
	}
	return true
}

func (s *scriptedGCS) serveUpload(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	pre := q.Get("ifGenerationMatch")
	switch q.Get("uploadType") {
	case "multipart":
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		metaPart, _ := mr.NextPart()
		var meta map[string]string
		_ = json.NewDecoder(metaPart).Decode(&meta)
		dataPart, _ := mr.NextPart()
		data, _ := io.ReadAll(dataPart)
		if want := meta["crc32c"]; want != "" && want != crc32cBase64(crc32.Checksum(data, crc32cTable)) {
			http.Error(w, `{"error":{"message":"crc32c mismatch"}}`, http.StatusBadRequest)
			return
		}
		if !s.precondition(pre, meta["name"]) {
			http.Error(w, `{"error":{"message":"precondition"}}`, http.StatusPreconditionFailed)
			return
		}
		s.objectJSON(w, meta["name"], s.put(meta["name"], data))
	case "resumable":
		var meta map[string]string
		_ = json.NewDecoder(r.Body).Decode(&meta)
		if !s.precondition(pre, meta["name"]) {
			http.Error(w, `{"error":{"message":"precondition"}}`, http.StatusPreconditionFailed)
			return
		}
		id := strconv.Itoa(len(s.sessions) + 1)
		s.sessions[id] = &scriptedSession{name: meta["name"], pre: pre}
		w.Header().Set("Location", "http://"+r.Host+"/session/"+id)
		w.WriteHeader(http.StatusOK)
	default:
		http.Error(w, "uploadType", http.StatusBadRequest)
	}
}

func (s *scriptedGCS) serveSession(w http.ResponseWriter, r *http.Request) {
	sess := s.sessions[strings.TrimPrefix(r.URL.Path, "/session/")]
	if sess == nil {
		http.Error(w, "", http.StatusNotFound)
		return
	}
	if r.Method == http.MethodDelete {
		delete(s.sessions, strings.TrimPrefix(r.URL.Path, "/session/"))
		w.WriteHeader(499)
		return
	}
	cr := strings.TrimPrefix(r.Header.Get("Content-Range"), "bytes ")
	span, total, _ := strings.Cut(cr, "/")
	body, _ := io.ReadAll(r.Body)
	answer308 := func() {
		if len(sess.data) > 0 {
			w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", len(sess.data)-1))
		}
		w.WriteHeader(http.StatusPermanentRedirect)
	}
	if span != "*" {
		a, _, _ := strings.Cut(span, "-")
		start, _ := strconv.Atoi(a)
		if start != len(sess.data) {
			http.Error(w, fmt.Sprintf("chunk at %d, session has %d", start, len(sess.data)), http.StatusBadRequest)
			return
		}
		if s.persistShort > 0 {
			keep := s.persistShort
			s.persistShort = 0
			sess.data = append(sess.data, body[:keep]...)
			http.Error(w, "", http.StatusServiceUnavailable)
			return
		}
		sess.data = append(sess.data, body...)
	}
	if total == "*" || strconv.Itoa(len(sess.data)) != total {
		answer308()
		return
	}
	if !s.precondition(sess.pre, sess.name) {
		http.Error(w, "", http.StatusPreconditionFailed)
		return
	}
	o := s.put(sess.name, sess.data)
	if s.corruptCRC {
		o.crc = "AAAAAA=="
		s.objects[sess.name] = o
	}
	s.objectJSON(w, sess.name, o)
}

func TestGCSServiceRoot(t *testing.T) {
	for in, want := range map[string]string{
		"":                       GoogleStorageEndpoint,
		"http://fake-gcs:4443":   "http://fake-gcs:4443",
		"http://fake-gcs:4443/":  "http://fake-gcs:4443",
		"https://proxy/gcs/":     "https://proxy/gcs",
		"https://h.example.com":  "https://h.example.com",
		"https://h.example.com/": "https://h.example.com",
	} {
		if got, err := gcsServiceRoot(in); err != nil || got != want {
			t.Errorf("gcsServiceRoot(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"fake-gcs:4443", "ftp://h", "https://u:p@h", "https://h?x=1", "https://h#f", "http://"} {
		if _, err := gcsServiceRoot(bad); err == nil {
			t.Errorf("gcsServiceRoot(%q) = nil error", bad)
		}
	}
}

func TestPersistedFromRange(t *testing.T) {
	for h, want := range map[string]int64{"": 0, "bytes=0-0": 1, "bytes=0-8388607": 8 << 20} {
		if got, err := persistedFromRange(h); err != nil || got != want {
			t.Errorf("persistedFromRange(%q) = %d, %v; want %d", h, got, err, want)
		}
	}
	for _, bad := range []string{"bytes=5-9", "0-9", "bytes=0-x"} {
		if _, err := persistedFromRange(bad); err == nil {
			t.Errorf("persistedFromRange(%q) = nil error", bad)
		}
	}
}

func TestGCSClientListFollowsPageTokens(t *testing.T) {
	s, c := newScriptedGCS(t)
	s.pageSize = 2
	for _, n := range []string{"p/e", "p/a", "p/c", "p/b", "p/d", "q/x"} {
		s.put(n, []byte(n))
	}
	var pages [][]string
	if err := c.list(context.Background(), "p/", func(keys []string) error {
		pages = append(pages, keys)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprint(pages)
	if want := "[[p/a p/b] [p/c p/d] [p/e]]"; got != want {
		t.Fatalf("pages = %s, want %s", got, want)
	}
}

func TestGCSClientRetriesTransientFailures(t *testing.T) {
	s, c := newScriptedGCS(t)
	store := &gcsStore{c: c}
	ctx := context.Background()
	s.failNext["uploadType=multipart"] = http.StatusServiceUnavailable
	if err := store.Put(ctx, "a", strings.NewReader("data"), 4); err != nil {
		t.Fatalf("Put after one 503: %v", err)
	}
	s.failNext["/o/a?fields"] = http.StatusTooManyRequests
	if got, ok, err := store.Get(ctx, "a"); err != nil || !ok || string(got) != "data" {
		t.Fatalf("Get after one 429 = %q, %v, %v", got, ok, err)
	}
	s.failNext["/o/a?fields"] = http.StatusBadRequest
	if _, _, err := store.Get(ctx, "a"); gcsStatusOf(err) != http.StatusBadRequest {
		t.Fatalf("a 400 must not be retried: %v", err)
	}
}

func TestGCSStoreClassifiesErrors(t *testing.T) {
	s, c := newScriptedGCS(t)
	store := &gcsStore{c: c}
	ctx := context.Background()
	if _, err := store.Open(ctx, "missing"); !IsArchiveObjectMissing(err) || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open(missing) = %v, want a missing-object error", err)
	}
	s.failNext["/o/denied"] = http.StatusForbidden
	_, err := store.Open(ctx, "denied")
	if !isAccessDenied(err) || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("a 403 = %v, want access denied", err)
	}
	if err := store.PutIfAbsent(ctx, "k", strings.NewReader("1"), 1); err != nil {
		t.Fatal(err)
	}
	if err := store.PutIfAbsent(ctx, "k", strings.NewReader("2"), 1); !errors.Is(err, ErrObjectExists) {
		t.Fatalf("second create = %v, want ErrObjectExists", err)
	}
}

func TestGCSResumableUploadResumesAfterAPartialChunk(t *testing.T) {
	s, c := newScriptedGCS(t)
	store := &gcsStore{c: c}
	data := bytes.Repeat([]byte("0123456789abcdef"), (2*gcsUploadChunkSize+777)/16)
	// The first chunk keeps 1 MiB and answers 503; the client asks the
	// session what it kept and sends the rest.
	s.persistShort = 1 << 20
	if err := store.Put(context.Background(), "big", bytes.NewReader(data), -1); err != nil {
		t.Fatal(err)
	}
	if got := s.objects["big"].data; !bytes.Equal(got, data) {
		t.Fatalf("stored %d bytes, want the %d sent", len(got), len(data))
	}
}

func TestGCSResumableUploadRefusesAWrongStoredChecksum(t *testing.T) {
	s, c := newScriptedGCS(t)
	s.corruptCRC = true
	data := bytes.Repeat([]byte{7}, gcsUploadChunkSize+1)
	err := (&gcsStore{c: c}).Put(context.Background(), "big", bytes.NewReader(data), -1)
	if err == nil || !strings.Contains(err.Error(), "crc32c") {
		t.Fatalf("Put = %v, want a crc32c mismatch", err)
	}
}

func TestGCSResumableUploadSessionCancelledOnFailure(t *testing.T) {
	s, c := newScriptedGCS(t)
	r := io.MultiReader(bytes.NewReader(make([]byte, 2*gcsUploadChunkSize)), &failingReader{err: errors.New("broke")})
	if err := (&gcsStore{c: c}).Put(context.Background(), "big", r, -1); err == nil {
		t.Fatal("Put from a failing reader succeeded")
	}
	if _, ok := s.objects["big"]; ok {
		t.Fatal("a failed upload published an object")
	}
	if len(s.sessions) != 0 {
		t.Fatalf("the failed upload's session was not cancelled: %d left", len(s.sessions))
	}
}

func TestGCSReadResumesAtTheSameGeneration(t *testing.T) {
	s, c := newScriptedGCS(t)
	data := bytes.Repeat([]byte("binlog"), 100000)
	s.put("b", data)
	s.breakMediaAt = 4096
	rc, err := (&gcsStore{c: c}).Open(context.Background(), "b")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("resumed read = %d bytes, err %v; want %d", len(got), err, len(data))
	}
	resumed := false
	for _, r := range s.requests {
		if strings.Contains(r, "alt=media") && strings.Contains(r, "generation=") {
			resumed = true
		}
	}
	if !resumed {
		t.Fatalf("no generation-pinned read in %q", s.requests)
	}
}

func TestGCSReadRefusesAnObjectReplacedMidRead(t *testing.T) {
	s, c := newScriptedGCS(t)
	s.put("b", bytes.Repeat([]byte("A"), 300000))
	s.breakMediaAt = 4096
	s.replaceOnBreak = true
	rc, err := (&gcsStore{c: c}).Open(context.Background(), "b")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err == nil {
		t.Fatalf("read across a replacement succeeded with %d bytes", len(got))
	}
	if bytes.Contains(got, []byte("Z")) {
		t.Fatal("the read spliced bytes of the new generation")
	}
}

func TestGCSReadChecksCRC32C(t *testing.T) {
	s, c := newScriptedGCS(t)
	o := s.put("b", []byte("payload"))
	o.crc = "AAAAAA=="
	s.objects["b"] = o
	rc, err := (&gcsStore{c: c}).Open(context.Background(), "b")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if _, err := io.ReadAll(rc); err == nil || !strings.Contains(err.Error(), "crc32c") {
		t.Fatalf("read of a corrupted object = %v, want a crc32c error", err)
	}
}

func TestGCSCredentialsRefuseFallback(t *testing.T) {
	dir := t.TempDir()
	_, err := newGCSClient(context.Background(), &PITRGCSConfig{Bucket: "b", CredsDir: dir})
	if err == nil || !strings.Contains(err.Error(), GCSCredentialsFileName) {
		t.Fatalf("missing key file = %v, want an error naming it", err)
	}
	// An external account configuration is not a service account key.
	external := `{"type":"external_account","audience":"x","subject_token_type":"x","token_url":"https://sts.googleapis.com/v1/token","credential_source":{"file":"/etc/hostname"}}`
	if err := os.WriteFile(filepath.Join(dir, GCSCredentialsFileName), []byte(external), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := newGCSClient(context.Background(), &PITRGCSConfig{Bucket: "b", CredsDir: dir}); err == nil {
		t.Fatal("an external_account credentials file was accepted")
	}
}

func TestGCSEscape(t *testing.T) {
	for in, want := range map[string]string{
		"binlogs/iad/mysql-bin.000001": "binlogs%2Fiad%2Fmysql-bin.000001",
		"p/shop@orders@@0.tsv.zst":     "p%2Fshop%40orders%40%400.tsv.zst",
		"a b+c?d#e%f~":                 "a%20b%2Bc%3Fd%23e%25f~",
		"ünï":                          "%C3%BCn%C3%AF",
	} {
		if got := gcsEscape(in); got != want {
			t.Errorf("gcsEscape(%q) = %q, want %q", in, got, want)
		}
	}
}

// GCS HTML-escapes its error messages; the error reads as text, and a
// long message is cut without splitting a UTF-8 character.
func TestReadGCSErrorUnescapesTheMessage(t *testing.T) {
	answer := func(body string) *http.Response {
		return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader(body))}
	}
	err := readGCSError(answer(`{"error":{"code":403,"message":"br@p.iam.gserviceaccount.com does not have storage.objects.get access to the Google Cloud Storage object. Permission &#39;storage.objects.get&#39; denied on resource (or it may not exist)."}}`))
	if want := "HTTP 403: br@p.iam.gserviceaccount.com does not have storage.objects.get access to the Google Cloud Storage object. Permission 'storage.objects.get' denied on resource (or it may not exist)."; err.Error() != want {
		t.Errorf("error = %q, want %q", err.Error(), want)
	}
	err = readGCSError(answer(`<Error><Message>Access &amp; denied</Message></Error>`))
	if !strings.Contains(err.Error(), "Access & denied") {
		t.Errorf("a non-JSON body = %q, want it unescaped", err.Error())
	}
	long := strings.Repeat("a", 511) + "é" + strings.Repeat("b", 100)
	if msg := readGCSError(answer(long)).message; !utf8.ValidString(msg) || len(msg) > 512 || !strings.HasPrefix(msg, strings.Repeat("a", 511)) {
		t.Errorf("truncated message %q (%d bytes) is not the valid UTF-8 prefix", msg, len(msg))
	}
}
