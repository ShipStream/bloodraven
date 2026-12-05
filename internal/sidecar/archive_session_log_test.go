package sidecar

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// storeInitLogRecorder is a slog.Handler that keeps the archive store init
// records ("failed to init archive store", "archive store initialized after
// retries") with every attribute, the logger's own included.
type storeInitLogRecorder struct {
	mu      *sync.Mutex
	records *[]storeInitLogRecord
	attrs   []slog.Attr
}

type storeInitLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

func newStoreInitLogRecorder() *storeInitLogRecorder {
	return &storeInitLogRecorder{mu: &sync.Mutex{}, records: &[]storeInitLogRecord{}}
}

func (h *storeInitLogRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (h *storeInitLogRecorder) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "failed to init archive store" && r.Message != "archive store initialized after retries" {
		return nil
	}
	rec := storeInitLogRecord{level: r.Level, msg: r.Message, attrs: map[string]any{}}
	for _, a := range h.attrs {
		rec.attrs[a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, rec)
	h.mu.Unlock()
	return nil
}

func (h *storeInitLogRecorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &storeInitLogRecorder{mu: h.mu, records: h.records, attrs: append(append([]slog.Attr{}, h.attrs...), attrs...)}
}

func (h *storeInitLogRecorder) WithGroup(string) slog.Handler { return h }

// take returns the records since the last take.
func (h *storeInitLogRecorder) take() []storeInitLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := *h.records
	*h.records = nil
	return out
}

// unreachableStore fails every call with a connection error while down,
// like an S3 endpoint with no server behind it.
type unreachableStore struct {
	ArchiveStore
	down  atomic.Bool
	cause atomic.Value // string
}

func (s *unreachableStore) err() error {
	if !s.down.Load() {
		return nil
	}
	cause, _ := s.cause.Load().(string)
	return fmt.Errorf("dial tcp 10.0.0.1:9000: %s", cause)
}

func (s *unreachableStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := s.err(); err != nil {
		return nil, err
	}
	return s.ArchiveStore.Open(ctx, key)
}

func (s *unreachableStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.err(); err != nil {
		return nil, false, err
	}
	return s.ArchiveStore.Get(ctx, key)
}

func (s *unreachableStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := s.err(); err != nil {
		return nil, err
	}
	return s.ArchiveStore.List(ctx, prefix)
}

func (s *unreachableStore) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := s.err(); err != nil {
		return err
	}
	return s.ArchiveStore.Put(ctx, key, r, size)
}

// An archive session that cannot reach the store logs the documented
// "failed to init archive store" at WARN, at once and then at most once per
// archiveSessionLogEvery however often it is retried or its error changes,
// and "archive store initialized after retries" once when the store answers
// again (#293).
func TestArchiveSessionInitFailureLog(t *testing.T) {
	for _, tt := range []struct {
		name     string
		readOnly bool
	}{
		{name: "writable site establishes the archive", readOnly: false},
		{name: "read-only site opens it", readOnly: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := &unreachableStore{ArchiveStore: newMemStore()}
			store.cause.Store("connect: connection refused")
			store.down.Store(true)
			logs := newStoreInitLogRecorder()
			cfg := withTestArchive(&PITRConfig{ManifestPrefix: "binlogs", BinlogDir: t.TempDir(), BinlogIndex: "mysql-bin.index", PollInterval: 5 * time.Second}, store)
			a := NewBinlogArchiver(cfg, "iad", &stubRoleChecker{readOnly: tt.readOnly}, store, slog.New(logs))
			t0 := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
			now := t0
			a.now = func() time.Time { return now }
			scanAt := func(d time.Duration) []storeInitLogRecord {
				t.Helper()
				now = t0.Add(d)
				a.scanAndArchive(ctx)
				return logs.take()
			}
			wantFailure := func(recs []storeInitLogRecord, attempt int, cause string) {
				t.Helper()
				if len(recs) != 1 {
					t.Fatalf("records = %+v, want one failure line", recs)
				}
				r := recs[0]
				if r.level != slog.LevelWarn || r.msg != "failed to init archive store" {
					t.Fatalf("record = %s %q, want WARN failed to init archive store", r.level, r.msg)
				}
				errText := fmt.Sprint(r.attrs["error"])
				if !strings.HasPrefix(errText, "archive store init: ") || !strings.Contains(errText, cause) {
					t.Fatalf("error = %q, want the session's store init error with %q", errText, cause)
				}
				if r.attrs["attempt"] != int64(attempt) || r.attrs["retryIn"] != 5*time.Second ||
					r.attrs["stage"] != archiveStoreStageOpen || r.attrs["site"] != "iad" {
					t.Fatalf("attrs = %v, want attempt=%d retryIn=5s stage=open site=iad", r.attrs, attempt)
				}
			}

			wantFailure(scanAt(0), 1, "connection refused")
			if st := a.Snapshot(ctx); st.StoreReady == nil || *st.StoreReady {
				t.Fatalf("storeReady = %v while the store is down", st.StoreReady)
			}
			for _, d := range []time.Duration{5 * time.Second, 30 * time.Second, 55 * time.Second} {
				if recs := scanAt(d); len(recs) != 0 {
					t.Fatalf("scan at %s logged %+v inside the rate limit", d, recs)
				}
			}
			// A changed cause waits for the next slot too: an S3 error
			// carries a request ID, so its text changes on every attempt.
			store.cause.Store("i/o timeout")
			if recs := scanAt(59 * time.Second); len(recs) != 0 {
				t.Fatalf("changed cause logged %+v inside the rate limit", recs)
			}
			wantFailure(scanAt(60*time.Second), 6, "i/o timeout")
			if recs := scanAt(65 * time.Second); len(recs) != 0 {
				t.Fatalf("scan at 65s logged %+v", recs)
			}

			store.down.Store(false)
			recs := scanAt(90 * time.Second)
			if len(recs) != 1 || recs[0].level != slog.LevelInfo || recs[0].msg != "archive store initialized after retries" {
				t.Fatalf("records on recovery = %+v, want one INFO archive store initialized after retries", recs)
			}
			if r := recs[0]; r.attrs["attempts"] != int64(8) || r.attrs["failingFor"] != 90*time.Second ||
				r.attrs["stage"] != archiveStoreStageOpen || r.attrs["site"] != "iad" {
				t.Fatalf("recovery attrs = %v, want attempts=8 failingFor=1m30s stage=open site=iad", r.attrs)
			}
			if st := a.Snapshot(ctx); st.StoreReady != nil {
				t.Fatalf("storeReady = %v after recovery, want absent (ready)", *st.StoreReady)
			}
			if recs := scanAt(95 * time.Second); len(recs) != 0 {
				t.Fatalf("scan after recovery logged %+v", recs)
			}
		})
	}
}

// A new episode starts counting again and logs its first failure at once;
// a session that is already verified does not reopen and logs nothing.
func TestArchiveSessionInitFailureLogEpisodes(t *testing.T) {
	ctx := context.Background()
	store := &unreachableStore{ArchiveStore: newMemStore()}
	store.cause.Store("connect: connection refused")
	logs := newStoreInitLogRecorder()
	cfg := withTestArchive(&PITRConfig{ManifestPrefix: "binlogs", BinlogDir: t.TempDir(), BinlogIndex: "mysql-bin.index", PollInterval: time.Minute}, store)
	// Read-only with no descriptor: the session stays unverified and is
	// opened on every scan.
	a := NewBinlogArchiver(cfg, "pdx", &stubRoleChecker{readOnly: true}, store, slog.New(logs))
	now := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return now }

	a.scanAndArchive(ctx)
	if recs := logs.take(); len(recs) != 0 {
		t.Fatalf("a reachable store logged %+v", recs)
	}
	for episode := 1; episode <= 2; episode++ {
		store.down.Store(true)
		now = now.Add(10 * time.Second)
		a.scanAndArchive(ctx)
		recs := logs.take()
		if len(recs) != 1 || recs[0].level != slog.LevelWarn || recs[0].attrs["attempt"] != int64(1) {
			t.Fatalf("episode %d: records = %+v, want WARN attempt=1 at once", episode, recs)
		}
		store.down.Store(false)
		now = now.Add(10 * time.Second)
		a.scanAndArchive(ctx)
		recs = logs.take()
		if len(recs) != 1 || recs[0].msg != "archive store initialized after retries" || recs[0].attrs["attempts"] != int64(2) ||
			recs[0].attrs["failingFor"] != 10*time.Second {
			t.Fatalf("episode %d: records = %+v, want recovery attempts=2 failingFor=10s", episode, recs)
		}
	}
}

// An archive identity that is unusable reports storeReady=false like an
// unreachable store, so it is logged the same way.
func TestArchiveSessionInitFailureLogUnusableIdentity(t *testing.T) {
	logs := newStoreInitLogRecorder()
	a := NewBinlogArchiver(&PITRConfig{ManifestPrefix: "binlogs", BinlogDir: t.TempDir(), BinlogIndex: "mysql-bin.index", PollInterval: time.Minute},
		"iad", &stubRoleChecker{}, newMemStore(), slog.New(logs))
	a.scanAndArchive(context.Background())
	recs := logs.take()
	if len(recs) != 1 || recs[0].level != slog.LevelWarn || !strings.Contains(fmt.Sprint(recs[0].attrs["error"]), "archive identity") {
		t.Fatalf("records = %+v, want one WARN naming the archive identity", recs)
	}
}

// The supervisor's construction retry logs the same messages with
// stage=build: ERROR for a new cause, WARN while it repeats, and the
// recovery once.
func TestArchiverSupervisorStoreInitLog(t *testing.T) {
	cfg := storeInitPITRConfig(t)
	causes := []string{"read passphrase: permission denied", "read passphrase: permission denied", "endpoint: no such host"}
	var n atomic.Int32
	calls := make(chan int, 8)
	factory := func(context.Context, *PITRConfig) (ArchiveStore, error) {
		i := int(n.Add(1))
		calls <- i
		if i <= len(causes) {
			return nil, errors.New(causes[i-1])
		}
		return newMemStore(), nil
	}
	logs := newStoreInitLogRecorder()
	sup := NewArchiverSupervisor(cfg, "iad", &stubRoleChecker{readOnly: true}, factory, slog.New(logs))
	sup.wait = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }
	sup.jitter = func(d time.Duration) time.Duration { return d }
	archivers := newStoreInitArchivers()
	sup.runArchiver = archivers.run
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sup.Run(ctx)
	}()
	recvWithin(t, archivers.started, "archiver start")
	cancel()
	recvWithin(t, done, "supervisor exit")

	recs := logs.take()
	want := []struct {
		level   slog.Level
		msg     string
		attempt int64
	}{
		{slog.LevelError, "failed to init archive store", 1},
		{slog.LevelWarn, "failed to init archive store", 2},
		{slog.LevelError, "failed to init archive store", 3},
		{slog.LevelInfo, "archive store initialized after retries", 4},
	}
	if len(recs) != len(want) {
		t.Fatalf("records = %+v, want %d", recs, len(want))
	}
	for i, w := range want {
		r := recs[i]
		key := "attempt"
		if w.level == slog.LevelInfo {
			key = "attempts"
		}
		if r.level != w.level || r.msg != w.msg || r.attrs[key] != w.attempt || r.attrs["stage"] != archiveStoreStageBuild {
			t.Fatalf("record %d = %s %q %v, want %s %q %s=%d stage=build", i, r.level, r.msg, r.attrs, w.level, w.msg, key, w.attempt)
		}
		if w.level != slog.LevelInfo {
			if r.attrs["retryIn"] == nil || fmt.Sprint(r.attrs["error"]) != causes[i] {
				t.Fatalf("record %d attrs = %v, want retryIn and error %q", i, r.attrs, causes[i])
			}
		}
	}
}
