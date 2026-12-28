package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

const (
	freshSiteClusterGTID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-12"
	freshSiteSetupGTID   = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-3"
)

// flakyReads fails the first reads of the GTID set and of the schema list.
type flakyReads struct {
	*mockMySQL
	failGTID    int
	failSchemas int
}

func (f *flakyReads) GetGtidExecuted(ctx context.Context) (string, error) {
	if f.failGTID > 0 {
		f.failGTID--
		return "", errors.New("read timed out")
	}
	return f.mockMySQL.GetGtidExecuted(ctx)
}

func (f *flakyReads) HasUserSchemas(ctx context.Context) (bool, error) {
	if f.failSchemas > 0 {
		f.failSchemas--
		return false, errors.New("read timed out")
	}
	return f.mockMySQL.HasUserSchemas(ctx)
}

// A site with a new data directory holds its own setup transactions, which
// the primary lacks. A read that fails while recovery decides whether the
// site is fresh must not turn that into a recorded divergence: auto-clone
// skips a blocked site, and nothing clears the block again (#424).
func TestCheckRecovery_FailedReadNeverBlocksAFreshSite(t *testing.T) {
	for _, tt := range []struct {
		name        string
		failGTID    int // reads of the primary's GTID set
		failSchemas int // reads of the site's schema list
	}{
		{name: "the primary's GTID set cannot be read once", failGTID: 1},
		{name: "the site's schemas cannot be read once", failSchemas: 1},
		{name: "the site's schemas cannot be read twice", failSchemas: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dc1 := &flakyReads{mockMySQL: &mockMySQL{gtidExecuted: freshSiteClusterGTID}, failGTID: tt.failGTID}
			dc2 := &flakyReads{mockMySQL: &mockMySQL{readOnly: true, gtidExecuted: freshSiteSetupGTID, hasUserSchemas: testBoolPtr(false)},
				failSchemas: tt.failSchemas}
			clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
			tm, _, _ := newTestTopologyManagerWithBootstrapClock(dc1.mockMySQL, dc2.mockMySQL, clk)
			tm.sites[0].mysql, tm.sites[1].mysql = dc1, dc2
			setRecoveredTopology(tm)

			for range 3 {
				tm.checkRecovery(ctx, []*mysql.ReplicaStatus{nil, nil})
				tm.mu.RLock()
				rec := tm.recovery["dc2"]
				blocked := rec != nil && rec.state == v1beta1.RecoveryStateBlocked
				tm.mu.RUnlock()
				if blocked {
					t.Fatalf("a fresh site was marked %s", v1beta1.RecoveryStateBlocked)
				}
				clk.Advance(recoveryRetryDelay + time.Second)
			}
			if donor, empty := tm.detectEmptySite(ctx); donor != "dc1" || empty != "dc2" {
				t.Fatalf("auto-clone sees donor %q and empty site %q, want dc1 and dc2", donor, empty)
			}
			if dc2.startReplicaCallCount() != 0 {
				t.Fatal("replication was started on a fresh site")
			}
		})
	}
}

// The same failed reads never hide a real divergence, nor open a clone over
// data: a site with user schemas, or one that shares the primary's history,
// is blocked as soon as the comparison can be made.
func TestCheckRecovery_FailedReadStillBlocksADivergedSite(t *testing.T) {
	for _, tt := range []struct {
		name        string
		gtid        string
		schemas     bool
		failGTID    int
		failSchemas int
	}{
		{name: "foreign history with user schemas", gtid: freshSiteSetupGTID, schemas: true, failGTID: 1},
		{name: "foreign history with user schemas, schemas unread at first", gtid: freshSiteSetupGTID, schemas: true, failSchemas: 2},
		{name: "shared history without user schemas", gtid: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-15", failGTID: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dc1 := &flakyReads{mockMySQL: &mockMySQL{gtidExecuted: freshSiteClusterGTID}, failGTID: tt.failGTID}
			dc2 := &flakyReads{mockMySQL: &mockMySQL{readOnly: true, gtidExecuted: tt.gtid, hasUserSchemas: testBoolPtr(tt.schemas)},
				failSchemas: tt.failSchemas}
			clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
			tm, _, _ := newTestTopologyManagerWithBootstrapClock(dc1.mockMySQL, dc2.mockMySQL, clk)
			tm.sites[0].mysql, tm.sites[1].mysql = dc1, dc2
			setRecoveredTopology(tm)

			for i := range 3 {
				tm.checkRecovery(ctx, []*mysql.ReplicaStatus{nil, nil})
				tm.mu.RLock()
				rec := tm.recovery["dc2"]
				if i == 0 && tt.failSchemas > 1 && rec != nil && rec.state != "" {
					t.Errorf("recorded %s before the site's schemas could be read", rec.state)
				}
				tm.mu.RUnlock()
				clk.Advance(recoveryRetryDelay + time.Second)
			}
			tm.mu.RLock()
			rec := tm.recovery["dc2"]
			tm.mu.RUnlock()
			if rec == nil || rec.state != v1beta1.RecoveryStateBlocked {
				t.Fatalf("recovery state = %+v, want %s", rec, v1beta1.RecoveryStateBlocked)
			}
			if _, empty := tm.detectEmptySite(ctx); empty != "" {
				t.Fatalf("auto-clone would clone over %s, which diverged", empty)
			}
		})
	}
}

// A site already under recovery whose volume is lost comes back empty. What
// recovery recorded about the old data must not keep auto-clone away from it,
// unless the site still holds user schemas.
func TestCheckRecovery_FreshSiteEndsAStandingRecovery(t *testing.T) {
	for _, tt := range []struct {
		name    string
		state   v1beta1.SiteRecoveryState
		gtid    string
		schemas bool
		want    v1beta1.SiteRecoveryState
	}{
		{name: "blocked, new data directory", state: v1beta1.RecoveryStateBlocked, gtid: freshSiteSetupGTID},
		{name: "in progress, new data directory", state: v1beta1.RecoveryStateInProgress, gtid: freshSiteSetupGTID},
		{name: "blocked, no transactions at all", state: v1beta1.RecoveryStateBlocked, gtid: ""},
		{name: "blocked, GTID set reset over kept data", state: v1beta1.RecoveryStateBlocked, gtid: "", schemas: true,
			want: v1beta1.RecoveryStateBlocked},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dc1 := &mockMySQL{gtidExecuted: freshSiteClusterGTID}
			dc2 := &mockMySQL{readOnly: true, gtidExecuted: tt.gtid, hasUserSchemas: testBoolPtr(tt.schemas)}
			clk := clock.NewFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
			tm, _, _ := newTestTopologyManagerWithBootstrapClock(dc1, dc2, clk)
			setRecoveredTopology(tm)
			tm.mu.Lock()
			tm.recovery["dc2"] = &siteRecovery{state: tt.state, divergentGtid: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:13", divergentCount: 1, drainComplete: true}
			tm.mu.Unlock()

			changed := tm.checkRecovery(ctx, []*mysql.ReplicaStatus{nil, nil})
			tm.mu.RLock()
			rec := *tm.recovery["dc2"]
			tm.mu.RUnlock()
			if rec.state != tt.want {
				t.Fatalf("recovery state = %q, want %q", rec.state, tt.want)
			}
			if tt.want != "" {
				return
			}
			if !changed {
				t.Error("the ended recovery is not reported as a status change")
			}
			if rec.drainComplete {
				t.Error("the drain marker of the old data survives: the site would not be drained as an old primary again")
			}
			if donor, empty := tm.detectEmptySite(ctx); donor != "dc1" || empty != "dc2" {
				t.Fatalf("auto-clone sees donor %q and empty site %q, want dc1 and dc2", donor, empty)
			}
		})
	}
}
