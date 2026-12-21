package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/platform"
)

// onceStuckReadOnly is stuckReadOnlyMySQL for its first read_only=OFF only:
// the first promotion's clears appear to succeed but leave it read-only,
// later ones work.
type onceStuckReadOnly struct {
	*mockMySQL
	stuck atomic.Int32
}

func (s *onceStuckReadOnly) SetReadOnly(ctx context.Context, on bool) error {
	if !on && s.stuck.Add(-1) >= 0 {
		return nil
	}
	return s.mockMySQL.SetReadOnly(ctx, on)
}

func (s *onceStuckReadOnly) PinSession(context.Context) (mysql.Session, error) {
	return mysql.CheckerSession(s), nil
}

// V15: a promotion whose writable confirmation failed records nothing and
// flips no DNS. With the old primary still unreachable and the candidate
// read-only, no state transition follows and the re-assert refuses, so
// without a retry the group stays at NO PRIMARY for good. The failure arms
// the failover retry, which promotes the candidate.
func TestPromotionUnconfirmed_RetriesWhileTheOldPrimaryStaysUnreachable(t *testing.T) {
	site0 := &mockMySQL{readOnly: false}
	site1 := &mockMySQL{readOnly: true}
	stuck := &onceStuckReadOnly{mockMySQL: site1}
	stuck.stuck.Store(1)
	clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	dns := &mockDNS{}
	tm := NewTopologyManagerWithClock(testTopologyConfig(), []mysql.Checker{site0, stuck}, NewFailoverControllerWithClock(testLogger(), clk),
		nil, nil, BootstrapConfig{}, newMockTainter(), platform.NewHub(testLogger()), dns, testLogger(), clk)
	tm.failoverCooldown = 0
	pollN(tm, 2)
	site0.setError(errors.New("connection refused"))
	for i := 0; i < 10 && stuck.stuck.Load() > 0; i++ {
		clk.Advance(tm.cfg.PollIntervalDuration())
		pollN(tm, 1)
	}
	if stuck.stuck.Load() > 0 {
		t.Fatal("setup: no promotion was attempted")
	}
	tm.mu.RLock()
	target := tm.lastFailoverTarget
	tm.mu.RUnlock()
	if target != "" {
		t.Fatalf("setup: the unconfirmed promotion was recorded (%q)", target)
	}
	for i := 0; i < 30 && target == ""; i++ {
		clk.Advance(time.Second)
		pollN(tm, 1)
		tm.mu.RLock()
		target = tm.lastFailoverTarget
		tm.mu.RUnlock()
	}
	if target != "dc2" {
		t.Fatalf("failover target %q 30s after an unconfirmed promotion with dc1 still unreachable, want dc2 promoted on retry", target)
	}
	if mockWritable(site1) == false {
		t.Fatal("dc2 is not writable")
	}
}
