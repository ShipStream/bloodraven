package sidecar

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shipstream/bloodraven/internal/pitrarchive"
)

// epStore is a memStore wrapper that can fail descriptor and manifest
// reads, for the episode tests.
type epStore struct {
	*memStore
	mu       sync.Mutex
	failGets bool
	failKey  string // when set, only this key fails
}

func (s *epStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	fail := s.failGets && (s.failKey == "" || s.failKey == key)
	s.mu.Unlock()
	if fail {
		return nil, false, errors.New("503 SlowDown")
	}
	return s.memStore.Get(ctx, key)
}

func (s *epStore) PutIfAbsent(ctx context.Context, key string, r io.Reader, size int64) error {
	return s.memStore.PutIfAbsent(ctx, key, r, size)
}

func (s *epStore) setFailGets(v bool) {
	s.mu.Lock()
	s.failGets = v
	s.mu.Unlock()
}

func epPromotions(t *testing.T, store ArchiveStore) []PromotionRecord {
	t.Helper()
	m, err := loadManifest(context.Background(), store, "binlogs", "iad")
	if err != nil {
		t.Fatal(err)
	}
	return m.Promotions
}

const epSIDB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"

// A writable observation of another server incarnation starts a new
// episode with its own record even though the episode was recorded and no
// read-only observation came in between (N4, F011).
func TestPromotionRecordNewIncarnationWhileRecorded(t *testing.T) {
	recorded := hintSIDA + ":1," + epSIDB + ":1"
	tests := []struct {
		name       string
		uuid       string
		serverID   uint32
		gtids      string
		newEpisode bool
	}{
		{"history grew", hintSIDA, 102, hintSIDA + ":1-5," + epSIDB + ":1", false},
		{"same history", hintSIDA, 102, recorded, false},
		{"history shrank (reseed)", hintSIDA, 102, hintSIDA + ":1", true},
		{"server_uuid changed", epSIDB, 102, recorded, true},
		{"server_id changed", hintSIDA, 103, recorded, true},
		{"unparsable gtid_executed", hintSIDA, 102, "not-a-gtid-set", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			store := newMemStore()
			role := &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: recorded}
			a := newTestArchiver(promotionFixture(t), "iad", role, store, slog.Default())
			clock := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
			a.now = func() time.Time { return clock }
			a.scanAndArchive(ctx)
			if got := epPromotions(t, store); len(got) != 1 || got[0].GTIDExecuted != recorded {
				t.Fatalf("first episode records = %+v", got)
			}

			role.mu.Lock()
			role.serverUUID, role.serverID, role.gtidExecuted = tt.uuid, tt.serverID, tt.gtids
			role.mu.Unlock()
			clock = clock.Add(time.Minute)
			a.roleTick(ctx)
			a.scanAndArchive(ctx)
			got := epPromotions(t, store)
			if !tt.newEpisode {
				if len(got) != 1 {
					t.Fatalf("one incarnation wrote %d records", len(got))
				}
				return
			}
			if len(got) != 2 {
				t.Fatalf("new incarnation wrote %d records in total, want 2", len(got))
			}
			// The change happened after the previous probe a minute
			// earlier; the record is its fence, with no reset record.
			want := PromotionRecord{ServerUUID: tt.uuid, ServerID: tt.serverID, GTIDExecuted: tt.gtids, ObservedAt: clock,
				ProbeInterval: pitrarchive.Duration(time.Minute)}
			if got[1] != want {
				t.Fatalf("new record = %+v, want %+v", got[1], want)
			}
			if st := a.Snapshot(ctx); !st.PromotionRecordedAt.Equal(clock) {
				t.Fatalf("promotionRecordedAt = %v, want %v", st.PromotionRecordedAt, clock)
			}
		})
	}
}

// epSlowIntegrity advances the archiver clock inside the D-34 probe, as
// slow manifest and integrity I/O would.
type epSlowIntegrity struct {
	*stubRoleChecker
	clock *time.Time
	probe time.Duration // added inside ProbeRole
	slow  time.Duration // added inside HistoryIntegrityViolation
}

func (s *epSlowIntegrity) ProbeRole(ctx context.Context) (RoleObservation, error) {
	*s.clock = s.clock.Add(s.probe)
	return s.stubRoleChecker.ProbeRole(ctx)
}

func (s *epSlowIntegrity) HistoryIntegrityViolation(ctx context.Context) (pitrarchive.HistoryViolation, string, error) {
	*s.clock = s.clock.Add(s.slow)
	return s.stubRoleChecker.HistoryIntegrityViolation(ctx)
}

// The record's time is when the role probe that read its GTID set
// returned, not when the scan got round to writing it (F089).
func TestPromotionRecordTimeIsProbeTime(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	clock := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
	role := &epSlowIntegrity{stubRoleChecker: &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-3"}, clock: &clock, slow: time.Minute}
	a := newTestArchiver(promotionFixture(t), "iad", role, store, slog.Default())
	a.now = func() time.Time { return clock }
	probedAt := clock
	a.scanAndArchive(ctx)
	got := epPromotions(t, store)
	if len(got) != 1 || !got[0].ObservedAt.Equal(probedAt) {
		t.Fatalf("records = %+v, want one observed at %v (the probe), clock now %v", got, probedAt, clock)
	}
}

// A role probe slower than maxRoleProbeSpread cannot open a record: its
// GTID snapshot could be that much older than its time. Uploads wait for a
// prompt probe of the same episode.
func TestPromotionRecordWaitsForPromptProbe(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	clock := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
	role := &epSlowIntegrity{stubRoleChecker: &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-3"}, clock: &clock, probe: 2 * maxRoleProbeSpread}
	a := newTestArchiver(promotionFixture(t), "iad", role, store, slog.Default())
	a.now = func() time.Time { return clock }
	a.scanAndArchive(ctx)
	st := a.Snapshot(ctx)
	if !strings.Contains(st.LastError, "no role probe of this writable episode returned within") || st.FilesArchived != 0 {
		t.Fatalf("status = %+v", st)
	}
	if got := epPromotions(t, store); len(got) != 0 {
		t.Fatalf("a slow probe opened a record: %+v", got)
	}
	role.probe = 0
	a.scanAndArchive(ctx)
	if st := a.Snapshot(ctx); st.LastError != "" || st.FilesArchived != 1 {
		t.Fatalf("after a prompt probe: %+v", st)
	}
	if got := epPromotions(t, store); len(got) != 1 || !got[0].ObservedAt.Equal(clock) {
		t.Fatalf("records = %+v", got)
	}
}

// A read-only observation ends a recorded episode even when the scan then
// stops at session setup (F075): the next writable observation writes a
// new record before any upload.
func TestReadOnlyObservationEndsEpisodeBeforeSessionSetup(t *testing.T) {
	ctx := context.Background()
	inner := newMemStore()
	store := &epStore{memStore: inner}
	role := &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-3"}
	a := newTestArchiver(promotionFixture(t), "iad", role, store, slog.Default())
	clock := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return clock }
	// A recorded writable episode on an unverified session.
	a.roles.observe(RoleObservation{ServerUUID: hintSIDA, ServerID: 102, GTIDExecuted: hintSIDA + ":1-3", ObservedAt: clock}, true, nil)
	a.syncEpisode()
	a.episode.recorded = true

	role.mu.Lock()
	role.readOnly = true
	role.mu.Unlock()
	store.setFailGets(true) // opening the session fails
	a.scanAndArchive(ctx)
	if st := a.Snapshot(ctx); st.LastError == "" {
		t.Fatalf("session setup did not fail: %+v", st)
	}
	if a.episode.recorded || !a.Snapshot(ctx).PromotionRecordedAt.IsZero() {
		t.Fatal("a read-only observation left the episode recorded")
	}

	store.setFailGets(false)
	role.mu.Lock()
	role.readOnly = false
	role.mu.Unlock()
	clock = clock.Add(time.Minute)
	a.scanAndArchive(ctx)
	got := epPromotions(t, inner)
	if len(got) != 1 || !got[0].ObservedAt.Equal(clock) {
		t.Fatalf("records = %+v, want the new episode's record", got)
	}
	if st := a.Snapshot(ctx); st.FilesArchived != 1 {
		t.Fatalf("status = %+v", st)
	}
}

// The role sampler sees a demotion and re-promotion while a scan is busy
// (F074): the busy scan's manifest writes are refused, and the new
// episode's record carries the sampler's observation time.
func TestRoleSamplerEndsEpisodeDuringBusyScan(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	role := &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-3"}
	a := newTestArchiver(promotionFixture(t), "iad", role, store, slog.Default())
	clock := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return clock }
	a.scanAndArchive(ctx)
	if len(epPromotions(t, store)) != 1 {
		t.Fatal("no first record")
	}
	m, err := a.loadManifest(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// While the scan goroutine is busy, the sampler sees read-only, then
	// writable again.
	role.mu.Lock()
	role.readOnly = true
	role.mu.Unlock()
	clock = clock.Add(5 * time.Second)
	a.sampleRole(ctx)
	role.mu.Lock()
	role.readOnly, role.gtidExecuted = false, hintSIDA+":1-9"
	role.mu.Unlock()
	clock = clock.Add(5 * time.Second)
	promotedAt := clock
	a.sampleRole(ctx)

	if err := a.saveManifest(ctx, m); !errors.Is(err, errEpisodeEnded) {
		t.Fatalf("busy scan's save = %v, want errEpisodeEnded", err)
	}
	clock = clock.Add(10 * time.Minute) // the busy scan ends much later
	a.recordTick(ctx)
	got := epPromotions(t, store)
	if len(got) != 2 || !got[1].ObservedAt.Equal(promotedAt) || got[1].GTIDExecuted != hintSIDA+":1-9" {
		t.Fatalf("records = %+v, want a second observed at %v", got, promotedAt)
	}
	if err := a.saveManifest(ctx, m); err != nil {
		t.Fatalf("save in the new recorded episode: %v", err)
	}
}

// runRoleSampler probes on its own ticker, apart from the scan goroutine.
func TestRunRoleSamplerFeedsTimeline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	role := &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-3"}
	cfg := promotionFixture(t)
	cfg.RoleProbeInterval = 5 * time.Millisecond
	a := newTestArchiver(cfg, "iad", role, newMemStore(), slog.Default())
	done := make(chan struct{})
	go func() { defer close(done); a.runRoleSampler(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for a.roles.snapshot().state != roleWritable {
		if time.Now().After(deadline) {
			t.Fatal("sampler never observed the role")
		}
		time.Sleep(time.Millisecond)
	}
	epoch := a.roles.snapshot().epoch
	role.mu.Lock()
	role.readOnly = true
	role.mu.Unlock()
	for a.roles.snapshot().state != roleReadOnly {
		if time.Now().After(deadline) {
			t.Fatal("sampler never observed the demotion")
		}
		time.Sleep(time.Millisecond)
	}
	role.mu.Lock()
	role.readOnly = false
	role.mu.Unlock()
	for s := a.roles.snapshot(); s.state != roleWritable || s.epoch == epoch; s = a.roles.snapshot() {
		if time.Now().After(deadline) {
			t.Fatal("sampler never started a new epoch")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
}

// An observation that finished before the latest one fed is stale.
func TestRoleTimelineDropsStaleObservation(t *testing.T) {
	var tl roleTimeline
	at := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
	tl.observe(RoleObservation{ReadOnly: true, ObservedAt: at}, true, nil)
	tl.observe(RoleObservation{ServerUUID: hintSIDA, ServerID: 1, ObservedAt: at.Add(-time.Second)}, true, nil)
	if s := tl.snapshot(); s.state != roleReadOnly {
		t.Fatalf("stale writable observation applied: %+v", s)
	}
}

// heldProber is stubRoleChecker whose next probe, once armed, either
// reads the server and then waits for release before it returns (hold: a
// probe the scheduler or the network delays after MySQL answered), or
// never gets an answer and returns only when its context ends (hang: a
// server that stops answering). Either closes read when it is under way.
type heldProber struct {
	*stubRoleChecker
	armMu   sync.Mutex
	hold    bool
	hang    bool
	read    chan struct{}
	release chan struct{}
}

func newHeldProber(readOnly bool) *heldProber {
	return &heldProber{
		stubRoleChecker: &stubRoleChecker{readOnly: readOnly, serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-5"},
		read:            make(chan struct{}), release: make(chan struct{}),
	}
}

func (p *heldProber) arm(hold, hang bool) {
	p.armMu.Lock()
	defer p.armMu.Unlock()
	p.hold, p.hang = hold, hang
}

func (p *heldProber) setReadOnly(readOnly bool) {
	p.stubRoleChecker.mu.Lock()
	defer p.stubRoleChecker.mu.Unlock()
	p.readOnly = readOnly
}

func (p *heldProber) ProbeRole(ctx context.Context) (RoleObservation, error) {
	if err := ctx.Err(); err != nil {
		return RoleObservation{}, err
	}
	p.armMu.Lock()
	hold, hang := p.hold, p.hang
	p.hold, p.hang = false, false
	p.armMu.Unlock()
	if hang {
		close(p.read)
		<-ctx.Done()
		return RoleObservation{}, ctx.Err()
	}
	obs, err := p.stubRoleChecker.ProbeRole(ctx)
	if hold {
		close(p.read)
		<-p.release
	}
	return obs, err
}

// probeAsync runs probe on a goroutine of its own and returns a channel
// that yields its error once it returned.
func probeAsync(probe func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- probe() }()
	return done
}

// The tests below run in a synctest bubble: synctest.Wait returns once
// every other goroutine of the test is blocked, so "the second probe
// waits for the slot" is established, not given time to happen, and the
// probe timeouts run on the bubble's clock.

// Role probes from different goroutines are fed in the order they read
// the server. A probe that read the server read-only and returned after a
// later probe saw it writable once ended the episode that probe had begun:
// the next writable observation then began another one, with a second
// promotion record, and an older writable state fed after a newer one
// passed for an incarnation change.
func TestRoleProbesFeedInReadOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		role := newHeldProber(true)
		role.arm(true, false)
		a := newTestArchiver(promotionFixture(t), "iad", role, newMemStore(), slog.Default())

		older := probeAsync(func() error { _, _, err := a.sampleRole(ctx); return err })
		<-role.read // it read the server read-only
		role.setReadOnly(false)
		newer := probeAsync(func() error { _, _, err := a.sampleRole(ctx); return err })
		synctest.Wait()
		select {
		case <-newer:
			close(role.release)
			t.Fatal("a probe ran while another one had not returned")
		default:
		}
		close(role.release)
		if err := <-older; err != nil {
			t.Fatalf("older probe: %v", err)
		}
		if err := <-newer; err != nil {
			t.Fatalf("newer probe: %v", err)
		}
		s := a.roles.snapshot()
		if s.state != roleWritable || s.epoch != 1 || !s.readOnlyObserved || s.readOnlyBefore != hintSIDA+":1-5" {
			t.Fatalf("timeline after a read-only and a later writable read: %+v, want writable in epoch 1 after the read-only observation", s)
		}
	})
}

// A probe that waits for the slot and whose context ends first feeds
// nothing; a probe's own timeout starts once it holds the slot.
func TestRoleProbeWaitsForTheSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		role := newHeldProber(true)
		role.arm(true, false)
		a := newTestArchiver(promotionFixture(t), "iad", role, newMemStore(), slog.Default())
		held := probeAsync(func() error { _, _, err := a.sampleRole(ctx); return err })
		<-role.read
		released := false
		defer func() {
			if !released {
				close(role.release)
				<-held
			}
		}()

		waitCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		waiting := probeAsync(func() error { _, _, err := a.sampleRole(waitCtx); return err })
		synctest.Wait() // it waits for the slot
		time.Sleep(time.Second)
		if err := <-waiting; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("probe that never got the slot: %v, want its context's error", err)
		}
		if s := a.roles.snapshot(); s.state != roleUnknown {
			t.Fatalf("a probe that did not run was fed: %+v", s)
		}

		timeout := time.Second
		timed := probeAsync(func() error { _, _, err := a.sampleRoleWithin(ctx, 0, timeout); return err })
		synctest.Wait()
		time.Sleep(10 * timeout) // spent waiting for the slot
		close(role.release)
		released = true
		if err := <-held; err != nil {
			t.Fatalf("held probe: %v", err)
		}
		if err := <-timed; err != nil {
			t.Fatalf("probe that waited past its timeout for the slot: %v", err)
		}
		if s := a.roles.snapshot(); s.state != roleReadOnly {
			t.Fatalf("timeline: %+v, want read-only", s)
		}
	})
}

// Every probe that holds the slot is bounded, the scan's included (whose
// context has no deadline): a server that stops answering the scan's
// probe delays the sampler's by one probe interval, and the hung probe is
// fed as a failure, which ends the episode, as when probes ran in
// parallel.
func TestHungRoleProbeReleasesTheSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		role := newHeldProber(false)
		cfg := promotionFixture(t)
		cfg.RoleProbeInterval = 5 * time.Second
		a := newTestArchiver(cfg, "iad", role, newMemStore(), slog.Default())
		if _, _, err := a.sampleRole(ctx); err != nil {
			t.Fatal(err)
		}
		if s := a.roles.snapshot(); s.state != roleWritable || s.epoch != 1 {
			t.Fatalf("setup: %+v, want writable in epoch 1", s)
		}

		role.arm(false, true)
		start := time.Now()
		scan := probeAsync(func() error { _, _, err := a.sampleRole(ctx); return err }) // the scan's: no deadline
		<-role.read
		sampler := probeAsync(func() error { _, _, err := a.sampleRole(ctx); return err })
		synctest.Wait()
		if err := <-scan; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("hung probe: %v, want its timeout", err)
		}
		if took := time.Since(start); took != cfg.RoleProbeInterval {
			t.Fatalf("hung probe held the slot for %s, want the probe interval %s", took, cfg.RoleProbeInterval)
		}
		if err := <-sampler; err != nil {
			t.Fatalf("probe behind the hung one: %v", err)
		}
		if s := a.roles.snapshot(); s.state != roleWritable || s.epoch != 2 {
			t.Fatalf("timeline after a hung probe and a writable one: %+v, want a new episode (epoch 2)", s)
		}
	})
}

// The promotion-set derivation's probe bounds its wait for the slot as
// well: one that does not get it in time runs nothing, feeds nothing
// (the episode goes on), and the record goes without a set instead of
// waiting.
func TestPromotionSetProbeBoundsItsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		role := newHeldProber(false)
		cfg := promotionFixture(t)
		cfg.RoleProbeInterval = 10 * maxRoleProbeSpread
		a := newTestArchiver(cfg, "iad", role, newMemStore(), slog.Default())
		if _, _, err := a.sampleRole(ctx); err != nil {
			t.Fatal(err)
		}
		role.arm(false, true)
		hung := probeAsync(func() error { _, _, err := a.sampleRole(ctx); return err })
		<-role.read
		start := time.Now()
		_, _, err := a.sampleRoleWithin(ctx, maxRoleProbeSpread, maxRoleProbeSpread)
		if !errors.Is(err, errRoleProbeSlotBusy) {
			t.Fatalf("derivation probe behind a hung one: %v, want %v", err, errRoleProbeSlotBusy)
		}
		if took := time.Since(start); took != maxRoleProbeSpread {
			t.Fatalf("derivation probe waited %s, want %s", took, maxRoleProbeSpread)
		}
		if s := a.roles.snapshot(); s.state != roleWritable || s.epoch != 1 {
			t.Fatalf("timeline after a probe that did not run: %+v, want the episode unchanged", s)
		}
		<-hung
	})
}

// The record holds the gtid_executed of the read-only observation of the
// same server directly before the episode (N5), and nothing otherwise.
func TestPromotionRecordReadOnlyGTIDExecuted(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	role := &stubRoleChecker{readOnly: true, serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-5"}
	cfg := promotionFixture(t)
	a := newTestArchiver(cfg, "iad", role, store, slog.Default())
	clock := time.Date(2026, 11, 4, 10, 0, 0, 0, time.UTC)
	a.now = func() time.Time { return clock }
	a.scanAndArchive(ctx)
	role.mu.Lock()
	role.readOnly, role.gtidExecuted = false, hintSIDA+":1-6"
	role.mu.Unlock()
	clock = clock.Add(time.Second)
	a.scanAndArchive(ctx)
	got := epPromotions(t, store)
	if len(got) != 1 || got[0].ReadOnlyGTIDExecuted != hintSIDA+":1-5" {
		t.Fatalf("records = %+v, want readOnlyGtidExecuted %s:1-5", got, hintSIDA)
	}

	// A failed probe between the read-only and the writable observation
	// breaks adjacency.
	role.mu.Lock()
	role.readOnly = true
	role.mu.Unlock()
	clock = clock.Add(time.Second)
	a.roleTick(ctx)
	role.mu.Lock()
	role.isReadOnlyErr = errors.New("connection refused")
	role.mu.Unlock()
	clock = clock.Add(time.Second)
	a.roleTick(ctx)
	role.mu.Lock()
	role.isReadOnlyErr, role.readOnly = nil, false
	role.mu.Unlock()
	clock = clock.Add(time.Second)
	a.scanAndArchive(ctx)
	got = epPromotions(t, store)
	if len(got) != 2 || got[1].ReadOnlyGTIDExecuted != "" {
		t.Fatalf("records = %+v, want no readOnlyGtidExecuted after a failed probe", got)
	}

	// A sidecar start while writable has no read-only observation.
	restarted := newTestArchiver(cfg, "iad", role, store, slog.Default())
	restarted.now = fixedClock(clock.Add(time.Minute))
	restarted.scanAndArchive(ctx)
	got = epPromotions(t, store)
	if len(got) != 3 || got[2].ReadOnlyGTIDExecuted != "" {
		t.Fatalf("records = %+v", got)
	}
}

// The PEER_CHECK_INTERVAL tick records only on a verified session; on an
// unverified one it neither records nor touches the archive (F216).
func TestRecordTickNeedsVerifiedSession(t *testing.T) {
	ctx := context.Background()
	inner := newMemStore()
	store := &epStore{memStore: inner}
	role := &stubRoleChecker{serverUUID: hintSIDA, serverID: 102, gtidExecuted: hintSIDA + ":1-3"}
	a := newTestArchiver(promotionFixture(t), "iad", role, store, slog.Default())
	store.setFailGets(true) // any archive read would fail the test below
	a.roleTick(ctx)
	if a.episode.recorded || a.episode.pending != nil {
		t.Fatalf("tick on an unverified session started a record: %+v", a.episode)
	}
	if a.session.Verified() {
		t.Fatal("tick opened the session")
	}
	store.setFailGets(false)
	if err := a.openSession(ctx); err != nil {
		t.Fatal(err)
	}
	a.roleTick(ctx)
	if !a.episode.recorded || len(epPromotions(t, inner)) != 1 {
		t.Fatalf("tick on a verified session did not record: %+v", a.episode)
	}
}
