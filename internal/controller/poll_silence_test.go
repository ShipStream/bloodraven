package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/state"
)

// The own-loss lag proof reads the primary's binary log position on its own:
// a read that runs into its timeout marks the primary, so the empty-site
// check of the same poll does not wait for it again. "No position" is an
// answer.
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
				primary.arm("ReadBinlogPosition", 1, 1)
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

// hangingIdentity is a clone recipient whose server_uuid reads after the
// clone each run into their timeout.
type hangingIdentity struct {
	*identityMockMySQL
	clk *clock.FakeClock
}

func (m *hangingIdentity) ReadGTIDSnapshot(ctx context.Context) (mysql.GTIDSnapshot, error) {
	snap, err := m.identityMockMySQL.ReadGTIDSnapshot(ctx)
	if err != nil {
		m.clk.Advance(4 * time.Second)
	}
	return snap, err
}

// The poll loop's look at an interrupted clone's record asks for the
// recipient's server_uuid three times, but only once of one that hangs: the
// recipient may be the primary by then. Outside the poll loop it is always
// asked three times.
func TestPollSilence_PendingCloneIdentity(t *testing.T) {
	begin := ""
	completed := &mysql.CloneStatus{State: mysql.CloneStateCompleted, BeginTime: "2026-11-10 11:00:00.000"}
	for _, tc := range []struct {
		name        string
		hangs, poll bool
		want        int
	}{
		{"poll loop, connections lost", false, true, cloneServerUUIDProbeAttempts},
		{"poll loop, hangs", true, true, 1},
		{"bootstrap, hangs", true, false, cloneServerUUIDProbeAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemCloneIdentityStore()
			store.records["dc2"] = CloneIdentity{ServerUUID: cloneTestUUID0, PreviousCloneBegin: &begin}
			f := newCloneIdentityFixture(cloneTestUUID0, cloneTestUUID1).withStore(store)
			f.replica.mockMySQL.cloneCalls, f.replica.mockMySQL.cloneStatusVal = 1, completed
			f.replica.afterErr = mysqldriver.ErrInvalidConn
			clk := clock.NewFakeClock(time.Now())
			f.tm.clock = clk
			if tc.hangs {
				f.tm.sites[1].mysql = &hangingIdentity{identityMockMySQL: f.replica, clk: clk}
			}
			if tc.poll {
				f.tm.settlePendingCloneIdentities(context.Background())
			} else {
				f.tm.settleCloneIdentity(context.Background(), f.tm.sites[1].mysql, "dc2")
			}
			if f.replica.afterReads != tc.want {
				t.Fatalf("server_uuid read %d times, want %d", f.replica.afterReads, tc.want)
			}
			if got := f.tm.silentThisPoll(&f.tm.sites[1]); got != (tc.hangs && tc.poll) {
				t.Fatalf("recipient silent = %v", got)
			}
		})
	}
}

// A record whose outcome is known is only removed, which reads no server: it
// is removed while the recipient is down.
func TestPollSilence_DecidedCloneRecordRemovedWhileTheRecipientIsDown(t *testing.T) {
	first, store := interruptedClone(t, cloneTestUUID0, cloneTestUUID0)
	next := first.successor(store)
	store.set(func(s *memCloneIdentityStore) { s.resolveErr = errors.New("api unavailable") })
	next.tm.settlePendingCloneIdentities(context.Background())
	if _, ok := store.get("dc2"); !ok || len(next.reported) != 1 {
		t.Fatalf("setup: record kept = %v, reported = %v, want it kept with one report", ok, next.reported)
	}
	store.set(func(s *memCloneIdentityStore) { s.resolveErr = nil })
	next.tm.mu.Lock()
	next.tm.sites[1].probeFailed = true
	next.tm.mu.Unlock()
	next.tm.cloneIdentity.nextLook = time.Time{}
	next.tm.settlePendingCloneIdentities(context.Background())
	if _, ok := store.get("dc2"); ok {
		t.Fatal("the record was not removed while the recipient was down")
	}
}

// A lost read does not put off a due review of an own-loss report: the report
// keeps the only standby out of a failover, and the primary may be gone, and
// with it the proof that ends the report, by the next poll.
func TestPollSilence_OwnLossReviewRunsAfterALostRead(t *testing.T) {
	f := newWitnessFixture(t, witnessPrimarySet, witnessPrimarySet, witnessHolderSet)
	f.poll(t, 6)
	if rec := ownLossOf(f.tm, "dc2"); rec == nil || !rec.witness {
		t.Fatalf("setup: dc2 own-loss record = %+v, want a witness report", rec)
	}
	setGTID(f.dc3, witnessPrimarySet)
	f.clk.Advance(gtidAuditInterval)
	f.dc2.mockMySQL.mu.Lock()
	f.dc2.mockMySQL.replicaStatusErr = mysqldriver.ErrInvalidConn
	f.dc2.mockMySQL.mu.Unlock()
	f.poll(t, 1)
	if rec := ownLossOf(f.tm, "dc2"); rec != nil {
		t.Fatalf("dc2 own-loss record = %+v after the poll that lost a read, want it reviewed and ended", rec)
	}
}

// lostReads is a primary that leaves reads unanswered when told to: from the
// nth call of a method since the last arm, that many reads of any kind, each
// after takes on clk.
type lostReads struct {
	*posServer
	clk   *clock.FakeClock
	takes time.Duration
	calls map[string]int
	from  string
	nth   int
	lose  int
	left  int
}

func (s *lostReads) arm(method string, nth, lose int) {
	s.calls, s.from, s.nth, s.lose, s.left = map[string]int{}, method, nth, lose, 0
}

func (s *lostReads) lost(method string) bool {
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
			if i == lossPoll && !f.tm.sites[0].readTimedOut {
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
	if !f.tm.sites[0].readTimedOut {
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
