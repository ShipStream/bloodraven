package controller

import (
	"context"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// A primary that hangs in the own-loss lag proof's binary log position read
// is silent for the empty-site check of the same poll, and no failed probe.
// One that drops connections, or has no position to report, is not silent.
func TestPollSilence_OwnLossPositionRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		took time.Duration
		want bool
	}{
		{"hangs", nil, 4 * time.Second, true},
		{"connection lost", nil, 0, false},
		{"no position to report", mysql.ErrBinlogPositionUnavailable, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLagFixture(t, lagPrimarySet, lagSiteSet, 3000)
			f.poll(5 * time.Second)
			f.primary.pmu.Lock()
			f.primary.posErr = tc.err
			f.primary.pmu.Unlock()
			f.tm.mu.Lock()
			clear(f.tm.ownLossProof)
			clear(f.tm.gtidAudit)
			f.tm.mu.Unlock()
			if tc.err == nil {
				primary := &lostReads{posServer: f.primary, clk: f.clk, takes: tc.took}
				primary.arm("ReadBinlogPosition", 1, 99)
				f.tm.sites[0].mysql = primary
			}
			f.tm.Poll(context.Background())
			if got := f.tm.silentThisPoll(&f.tm.sites[0]); got != tc.want {
				t.Fatalf("primary silent = %v, want %v", got, tc.want)
			}
			if f.tm.sites[0].state != state.StateWritable || f.tm.sites[0].failCount != 0 {
				t.Fatalf("primary = %s with %d failures, want Writable with none", f.tm.sites[0].state, f.tm.sites[0].failCount)
			}
		})
	}
}

// A reclone's donor checks take a read of their own, also of a site that
// hung in this poll: refusing the primary for that would send an attempt's exit to another donor, drop a finished
// archive-tail step, or use up an administrator's request in the detached
// clone. The poll's optional steps do skip the site.
func TestPollSilence_RecloneDonorIsReadAnyway(t *testing.T) {
	tm, primary, _ := heldTopologyManager(t)
	ctx := context.Background()
	primary.err = nil
	tm.sites[0].readTimedOut = true
	if _, err := tm.answeringActivePrimary(ctx); err == nil {
		t.Fatal("an optional step read the primary again in the poll that found it silent")
	}
	for _, exit := range []bool{false, true} {
		donor, err := tm.recloneDonor(ctx, "dc2", exit)
		if err != nil || donor.name != "dc1" {
			t.Fatalf("exit=%v: donor = %v, err = %v; want dc1", exit, donor, err)
		}
	}
	if _, err := tm.recloneExitAnswering(ctx, "dc1", "donor"); err != nil {
		t.Fatalf("recloneExitAnswering: %v", err)
	}
}

// The follower fence audit repairs a follower without reading the primary,
// so a primary that hangs in the poll does not hold it back.
func TestPollSilence_FenceAuditStillRepairs(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	tm.Poll(context.Background())
	dc2.setSRO(false)
	tm.mu.Lock()
	tm.sites[0].readTimedOut = true
	tm.sites[1].superReadOnly, tm.sites[1].superReadOnlyKnown = false, true
	tm.mu.Unlock()
	tm.auditFollowerFences(context.Background(), state.CrossSiteAction{Reason: state.ReasonHealthy}, false)
	if _, sro := dc2.flags(); !sro {
		t.Fatal("the unfenced follower was not repaired")
	}
}

// A restore's peer hold that lands between the admission of a convergence
// and its replication start ends the admitted section too: left open, it
// would block every later handoff.
func TestSourceConvergence_HoldAfterAdmissionReleasesTheMutation(t *testing.T) {
	tm, _, peer := heldTopologyManager(t)
	tm.simYield = func(point string) {
		if point == YieldFollowerMutationForSim {
			tm.SetRestorePeerHold([]string{"dc2"}, nil, true)
		}
	}
	tm.checkSourceConvergence(context.Background(), []*mysql.ReplicaStatus{nil, peer.replicaStatusVal})
	if tm.sites[1].sourceConvergenceReason != sourceReasonRestoreHold {
		t.Fatalf("reason = %q, want %s", tm.sites[1].sourceConvergenceReason, sourceReasonRestoreHold)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := tm.admitTopologyHandoff(ctx, func() {}); err != nil {
		t.Fatalf("handoff after a held convergence: %v", err)
	}
}

// A follower is compared with the primary in source convergence although the
// comparison of the one before it timed out: it finds what the follower lost
// before its channel starts again.
func TestPollSilence_EveryFollowerIsCompared(t *testing.T) {
	f := newWitnessFixture(t, witnessPrimarySet, witnessPrimarySet, witnessPrimarySet)
	f.poll(t, 6)
	primary := &lostReads{posServer: &posServer{lossServer: f.dc1}, clk: f.clk, takes: 4 * time.Second}
	primary.arm("GetGtidExecuted", 1, 1)
	f.tm.sites[0].mysql = primary
	stopped := func(m *mockMySQL) *mysql.ReplicaStatus {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.replicaStatusVal.SQLRunning = false
		return m.replicaStatusVal
	}
	siteRepl := []*mysql.ReplicaStatus{nil, stopped(f.dc2.mockMySQL), stopped(f.dc3.mockMySQL)}
	f.tm.checkSourceConvergence(context.Background(), siteRepl)
	if reads, lost := primary.seen("GetGtidExecuted"); lost != 1 || reads < 2 {
		t.Fatalf("the primary's set was read %d times (%d timed out), want again after the one timeout", reads, lost)
	}
}

// lostReads is a primary that leaves reads unanswered when told to: from the
// nth call of a method since the last arm, that many reads of any kind, each
// after takes on clk.
type lostReads struct {
	*posServer
	clk   *clock.FakeClock
	takes time.Duration

	rmu   sync.Mutex
	calls map[string]int
	from  string
	nth   int
	lose  int
	left  int
	// losses counts the reads left unanswered since the last arm.
	losses int
}

func (s *lostReads) arm(method string, nth, lose int) {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	s.calls, s.from, s.nth, s.lose, s.left, s.losses = map[string]int{}, method, nth, lose, 0, 0
}

// seen returns how often method was called, and how many reads of any kind
// were lost, since the last arm.
func (s *lostReads) seen(method string) (calls, losses int) {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	return s.calls[method], s.losses
}

func (s *lostReads) lost(method string) bool {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if s.calls == nil {
		return false
	}
	s.calls[method]++
	if method == s.from && s.calls[method] == s.nth {
		s.left = s.lose
	}
	if s.left == 0 {
		return false
	}
	s.left--
	s.losses++
	s.clk.Advance(s.takes)
	return true
}

func (s *lostReads) ReadBinlogPosition(ctx context.Context) (mysql.BinlogPosition, error) {
	if s.lost("ReadBinlogPosition") {
		return mysql.BinlogPosition{}, mysqldriver.ErrInvalidConn
	}
	return s.posServer.ReadBinlogPosition(ctx)
}

func (s *lostReads) CheckReadOnly(ctx context.Context) (bool, error) {
	if s.lost("CheckReadOnly") {
		return false, mysqldriver.ErrInvalidConn
	}
	return s.posServer.CheckReadOnly(ctx)
}

func (s *lostReads) GetGtidExecuted(ctx context.Context) (string, error) {
	if s.lost("GetGtidExecuted") {
		return "", mysqldriver.ErrInvalidConn
	}
	return s.posServer.GetGtidExecuted(ctx)
}

// A primary that let source convergence's read run into its timeout and then
// answers again is audited in that very poll: the audit finds the hole that
// keeps a standby from being promoted, by a failover or by the ordered update
// the same poll may start.
func TestPollSilence_AuditRunsInTheSamePoll(t *testing.T) {
	run := func(lossPoll int) (foundAt int) {
		f := newLagFixture(t, lagPrimarySet, lagSiteSet, 5000)
		f.tm.SetKeyringGate(&testKeyringGate{}) // holds the clone
		primary := &lostReads{posServer: f.primary, clk: f.clk, takes: 4 * time.Second}
		f.tm.sites[0].mysql = primary
		for i := 1; i <= 20; i++ {
			if i == lossPoll {
				// The first read is the probe, the second convergence's.
				primary.arm("CheckReadOnly", 2, 1)
			}
			f.poll(time.Second)
			if _, lost := primary.seen(""); i == lossPoll && lost == 0 {
				t.Fatal("setup: no read of the poll ran into its timeout")
			}
			if ownLossOf(f.tm, "dc2") != nil {
				return i
			}
		}
		return 0
	}
	first := run(0)
	if first == 0 {
		t.Fatal("setup: the audit never found the hole")
	}
	if got := run(first); got != first {
		t.Errorf("hole found at poll %d, want poll %d although a read timed out in it", got, first)
	}
}

// The same for old-primary recovery's comparison, after convergence and the
// audit both ran into a timeout: after a repair, that comparison is what
// makes the site promotable again.
func TestPollSilence_RecoveryComparesInTheSamePoll(t *testing.T) {
	// 101-105 never reached dc1; 91-100 were lost on dc2.
	f := newLossFixture(t, lossPrimaryGTID, lossUUIDOld+":1-90:101-105", true)
	primary := &lostReads{posServer: &posServer{lossServer: f.primary}, clk: f.clk, takes: 4 * time.Second}
	f.tm.sites[0].mysql = primary
	poll := func() {
		f.tm.Poll(context.Background())
		f.waitBootstrapEnd(t)
	}
	for i := 0; i < 8; i++ {
		poll()
	}
	if rec := recoveryOf(f.tm, "dc2"); rec.state != v1beta1.RecoveryStateBlocked {
		t.Fatalf("setup: recovery = %+v, want RecoveryBlocked", rec)
	}
	f.site.mockMySQL.mu.Lock()
	f.site.mockMySQL.gtidExecuted = lossPrimaryGTID
	f.site.mockMySQL.mu.Unlock()
	f.clk.Advance(2 * recoveryRetryDelay)
	primary.arm("CheckReadOnly", 2, 1)
	poll()
	if _, lost := primary.seen(""); lost == 0 {
		t.Fatal("setup: no read of the poll ran into its timeout")
	}
	if rec := recoveryOf(f.tm, "dc2"); rec.state == v1beta1.RecoveryStateBlocked {
		t.Fatalf("recovery = %+v after a poll in which a read timed out, want the repaired site compared in it", rec)
	}
}

// Only a read that ran into its timeout marks a site: not a connection lost
// sooner, nor an answer, a SQL error included, however slow.
func TestPollSilence_OnlyATimeoutMarks(t *testing.T) {
	for _, tc := range []struct {
		name string
		took time.Duration
		err  error
		want bool
	}{
		{"timeout", 4 * time.Second, mysqldriver.ErrInvalidConn, true},
		{"connection lost at once", 0, mysqldriver.ErrInvalidConn, false},
		{"connection lost after 1.5s", 1500 * time.Millisecond, mysqldriver.ErrInvalidConn, false},
		{"slow answer", 3900 * time.Millisecond, nil, false},
		{"slow SQL error", 3900 * time.Millisecond, &mysqldriver.MySQLError{Number: 1227, Message: "access denied"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFakeClock(time.Now())
			tm := &TopologyManager{clock: clk, sites: []siteTracker{{name: "dc1"}}}
			start := clk.Now()
			clk.Advance(tc.took)
			tm.notePollRead(&tm.sites[0], start, tc.err)
			if got := tm.silentThisPoll(&tm.sites[0]); got != tc.want {
				t.Errorf("silent = %v, want %v", got, tc.want)
			}
		})
	}
}

// freshDC3 gives the fixture's dc3 a new data volume: no channel, no user
// schemas, setup transactions of its own.
func freshDC3(f *witnessFixture) {
	none := false
	f.dc3.mu.Lock()
	defer f.dc3.mu.Unlock()
	f.dc3.replicaStatusVal, f.dc3.gtidExecuted, f.dc3.hasUserSchemas = nil, lossUUIDThird+":1-3", &none
}

// A primary that lets one read of every poll run into its timeout and
// answers the later ones is still cloned from, in the first such poll.
func TestPollSilence_AnAnswerTakesTheMarkOff(t *testing.T) {
	f := newWitnessFixture(t, witnessPrimarySet, witnessPrimarySet, witnessPrimarySet)
	primary := &lostReads{posServer: &posServer{lossServer: f.dc1}, clk: f.clk, takes: 4 * time.Second}
	f.tm.sites[0].mysql = primary
	f.poll(t, 6)
	freshDC3(f)
	primary.arm("CheckReadOnly", 2, 1)
	f.poll(t, 1)
	if calls, lost := primary.seen("CheckReadOnly"); lost != 1 || calls < 3 {
		t.Fatalf("setup: the primary was asked %d times (%d timed out), want again after the one timeout", calls, lost)
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, _, clones, _ := f.dc3.counts(); clones > 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatal("dc3 was not cloned in the poll whose later reads the primary answered")
		}
	}
}

// The empty-site check is put off once, not for as long as some read of every
// poll times out, and a poll whose probe failed does not count as the look
// it owes.
func TestPollSilence_IsNeverPutOffTwiceInARow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		polls []string // what the poll's reads before the check ran into
		want  []string // the site it found
	}{
		{"a timeout in every poll", []string{"timeout", "timeout", "timeout", "timeout"}, []string{"", "dc3", "", "dc3"}},
		{"failed probes in between", []string{"timeout", "probe", "timeout", "probe", "timeout", "timeout"}, []string{"", "", "dc3", "", "", "dc3"}},
		{"one timeout", []string{"timeout", "", "timeout"}, []string{"", "dc3", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newWitnessFixture(t, witnessPrimarySet, witnessPrimarySet, witnessPrimarySet)
			f.poll(t, 6)
			freshDC3(f)
			for poll, before := range tc.polls {
				f.tm.mu.Lock()
				f.tm.sites[0].readTimedOut, f.tm.sites[0].probeFailed = before == "timeout", before == "probe"
				f.tm.mu.Unlock()
				if _, empty := f.tm.detectEmptySite(context.Background()); empty != tc.want[poll] {
					t.Errorf("poll %d (%s): empty site = %q, want %q", poll, before, empty, tc.want[poll])
				}
			}
		})
	}
}

// The same in whole polls: recovery's confirmation times out, the next probe
// fails, and recovery's confirmation times out again. The primary stays
// writable, and the third poll clones dc3 from it.
func TestPollSilence_ClonesFromAFlappingPrimary(t *testing.T) {
	f := newWitnessFixture(t, witnessPrimarySet, witnessPrimarySet, witnessPrimarySet)
	primary := &lostReads{posServer: &posServer{lossServer: f.dc1}, clk: f.clk, takes: 4 * time.Second}
	f.tm.sites[0].mysql = primary
	f.poll(t, 6)
	freshDC3(f)
	// The first CheckReadOnly of a poll is its probe, the second is source
	// convergence's, the third recovery's.
	for poll, nth := range []int{3, 1, 3} {
		primary.arm("CheckReadOnly", nth, 1)
		f.poll(t, 1)
		if _, lost := primary.seen(""); lost != 1 || f.tm.sites[0].state != state.StateWritable {
			t.Fatalf("setup: poll %d lost %d reads and left dc1 %s, want one and Writable", poll, lost, f.tm.sites[0].state)
		}
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, _, clones, _ := f.dc3.counts(); clones > 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatal("dc3 was not cloned")
		}
	}
}
