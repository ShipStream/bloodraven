package component

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/controller"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// confirmBreakMySQL is a candidate whose promotion connection breaks right
// after the server acknowledged both clears: the first identity read on a
// pinned session after its SET read_only=OFF fails at the connection, as a
// read cancelled at its timeout or a killed session does. The server itself
// took the clears.
type confirmBreakMySQL struct {
	*mockMySQL
	mu    sync.Mutex
	armed bool
	broke bool
}

func (m *confirmBreakMySQL) PinSession(ctx context.Context) (mysql.Session, error) {
	s, err := m.mockMySQL.PinSession(ctx)
	if err != nil {
		return nil, err
	}
	return &confirmBreakSession{mockSession: s.(*mockSession), parent: m}, nil
}

type confirmBreakSession struct {
	*mockSession
	parent  *confirmBreakMySQL
	cleared bool
}

func (s *confirmBreakSession) SetReadOnly(ctx context.Context, on bool) error {
	err := s.mockSession.SetReadOnly(ctx, on)
	if err == nil && !on {
		s.cleared = true
	}
	return err
}

func (s *confirmBreakSession) ProbeIdentity(ctx context.Context) (mysql.IdentityProbe, error) {
	s.parent.mu.Lock()
	breakNow := s.cleared && s.parent.armed && !s.parent.broke
	if breakNow {
		s.parent.broke = true
	}
	s.parent.mu.Unlock()
	if breakNow {
		s.closed = true
		return mysql.IdentityProbe{}, errors.New("invalid connection")
	}
	return s.mockSession.ProbeIdentity(ctx)
}

// DST finding (fix round 1, breakPinnedSession; GenerateTrial seeds 17561,
// 38152, 47322 and 61110): an emergency promotion whose server acknowledged
// both clears on the promotion's pinned connection, and whose writable
// confirmation read then failed at the connection, recorded nothing. The
// candidate was the primary, taking writes, while the failover record still
// named the old primary: an operator restart rehydrated that record
// (AntiFlapStateLost: no cooldown for the promotion), and once the new
// primary was lost too the re-assert chose the stale target, which lacks the
// new primary's writes, and refused (WedgedNoPrimary: a human needed). The
// same stale target would also win a split brain against the new primary.
//
// The clears were acknowledged by the server the promotion identified and
// gated, so the promotion is recorded; only a confirmation read that answers
// read-only, or names another pod, leaves it unrecorded and retried.
func TestDSTRegression_UnconfirmedPromotionWhoseClearsLandedIsRecorded(t *testing.T) {
	var mu sync.Mutex
	var recorded []controller.FailoverRecord
	rec := recorderFunc(func(_ context.Context, r controller.FailoverRecord) error {
		mu.Lock()
		defer mu.Unlock()
		recorded = append(recorded, r)
		return nil
	})

	dc1 := &mockMySQL{readOnly: false, gtidExecuted: "uuid1:1-10"}
	dc2 := &mockMySQL{readOnly: true, gtidExecuted: "uuid1:1-10"}
	cand := &confirmBreakMySQL{mockMySQL: dc2}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	clk := clock.NewFakeClock(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	cfg := controller.TopologyConfig{
		Name:              "lion",
		Sites:             defaultTwoSiteConfig(),
		PollInterval:      int64(50 * time.Millisecond),
		FailureThreshold:  3,
		RecoveryThreshold: 2,
		FailoverCooldown:  int64(5 * time.Minute),
	}
	tm := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, cand}, controller.NewFailoverController(logger),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	tm.SetFailoverStateRecorder(rec)
	ctx := context.Background()
	poll := func(n int) {
		for i := 0; i < n; i++ {
			tm.Poll(ctx)
		}
	}

	poll(2) // dc1 is the primary
	cand.mu.Lock()
	cand.armed = true
	cand.mu.Unlock()
	dc1.setError(errDown)
	for i := 0; i < 10 && dc2.isReadOnly(); i++ {
		poll(1)
	}
	if dc2.isReadOnly() {
		t.Fatal("setup: dc2 was not promoted")
	}
	cand.mu.Lock()
	broke := cand.broke
	cand.mu.Unlock()
	if !broke {
		t.Fatal("setup: the promotion's confirmation read did not break; the test does not reach the finding")
	}

	mu.Lock()
	var last controller.FailoverRecord
	if len(recorded) > 0 {
		last = recorded[len(recorded)-1]
	}
	mu.Unlock()
	if last.LastFailoverTarget != "dc2" || last.LastFailover.IsZero() {
		t.Fatalf("dc2 is writable, promoted by this failover, but the failover record names %q (at %v): a restart restores the old target and no cooldown",
			last.LastFailoverTarget, last.LastFailover)
	}

	// The replacement process restores the record: with dc2 lost too and
	// dc1 back fenced, the cooldown forbids failing back at once.
	fresh := controller.NewTopologyManagerWithClock(cfg, []mysql.Checker{dc1, dc2}, controller.NewFailoverController(logger),
		nil, nil, controller.BootstrapConfig{}, newMockTainter(), platform.NewHub(logger), &mockDNS{}, logger, clk)
	fresh.SetLastFailover(last.LastFailover)
	fresh.SetLastFailoverTarget(last.LastFailoverTarget)
	dc1.respawn(true)
	dc2.setError(errDown)
	for i := 0; i < 10; i++ {
		fresh.Poll(ctx)
	}
	if !dc1.isReadOnly() {
		t.Error("a restarted operator failed back to dc1 inside the cooldown of dc2's promotion")
	}
}
