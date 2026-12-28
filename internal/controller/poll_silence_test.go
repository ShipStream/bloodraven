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
// a read without an answer marks the primary, so recovery and the empty-site
// check of the same poll do not wait for it again. "No position" is an
// answer.
func TestReadFailed_OwnLossPositionRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		lose int
		want bool
	}{
		{"no answer", nil, 9, true},
		{"one lost read", nil, 1, false},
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
			if tc.lose > 0 {
				primary := &lostReads{posServer: f.primary, clk: f.clk}
				primary.arm("ReadBinlogPosition", 1, tc.lose)
				f.tm.sites[0].mysql = primary
			}
			f.tm.Poll(context.Background())
			if got := f.tm.silentThisPoll(context.Background(), &f.tm.sites[0]); got != tc.want {
				t.Fatalf("primary marked silent = %v, want %v", got, tc.want)
			}
			if f.tm.sites[0].state != state.StateWritable || f.tm.sites[0].failCount != 0 {
				t.Fatalf("primary = %s with %d failures, want Writable with none", f.tm.sites[0].state, f.tm.sites[0].failCount)
			}
		})
	}
}

// A reclone's donor checks take a read of their own, also of a site that
// left an optional read of this poll unanswered: refusing the primary for the
// mark would send an attempt's exit to another donor, drop a finished
// archive-tail step, or use up an administrator's request in the detached
// clone. The poll's optional steps do skip the site.
func TestReadFailed_RecloneDonorIsReadAnyway(t *testing.T) {
	tm, primary, _ := heldTopologyManager(t)
	ctx := context.Background()
	primary.err = mysqldriver.ErrInvalidConn
	if _, err := tm.answeringActivePrimary(ctx); err == nil {
		t.Fatal("setup: the primary's lost read confirmed it")
	}
	tm.sites[0].silenceConfirmed = true
	primary.err = nil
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
// so a primary that left an optional read unanswered does not hold it back.
func TestReadFailed_FenceAuditStillRepairs(t *testing.T) {
	tm, dc2 := rotationTopology(t)
	tm.SetFollowerKeyRequests(nil)
	tm.Poll(context.Background())
	dc2.setSRO(false)
	tm.mu.Lock()
	tm.sites[0].readFailed, tm.sites[0].silenceConfirmed = true, true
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

// The poll loop's look at an interrupted clone's record costs a recipient
// that stopped answering one read, and marks it: the recipient may be the
// primary by then. Outside the poll loop the read is retried.
func TestReadFailed_PendingCloneIdentityReadOnce(t *testing.T) {
	begin := ""
	rec := CloneIdentity{ServerUUID: cloneTestUUID0, PreviousCloneBegin: &begin}
	completed := &mysql.CloneStatus{State: mysql.CloneStateCompleted, BeginTime: "2026-11-10 11:00:00.000"}
	setup := func() *cloneIdentityFixture {
		store := newMemCloneIdentityStore()
		store.records["dc2"] = rec
		f := newCloneIdentityFixture(cloneTestUUID0, cloneTestUUID1).withStore(store)
		f.replica.mockMySQL.cloneCalls, f.replica.mockMySQL.cloneStatusVal = 1, completed
		return f
	}

	t.Run("server_uuid", func(t *testing.T) {
		f := setup()
		f.replica.afterErr = mysqldriver.ErrInvalidConn
		f.tm.settlePendingCloneIdentities(context.Background())
		if f.replica.afterReads != 1 || !f.tm.sites[1].readFailed {
			t.Fatalf("reads = %d, marked = %v, want one read and the mark", f.replica.afterReads, f.tm.sites[1].readFailed)
		}
	})
	t.Run("server_uuid, clone status before the clone unknown", func(t *testing.T) {
		f := setup()
		f.tm.cloneIdentity.store.(*memCloneIdentityStore).records["dc2"] = CloneIdentity{ServerUUID: cloneTestUUID0}
		f.replica.afterErr = mysqldriver.ErrInvalidConn
		f.tm.settlePendingCloneIdentities(context.Background())
		if f.replica.afterReads != 1 || !f.tm.sites[1].readFailed {
			t.Fatalf("reads = %d, marked = %v, want one read and the mark", f.replica.afterReads, f.tm.sites[1].readFailed)
		}
	})
	t.Run("clone_status", func(t *testing.T) {
		f := setup()
		f.tm.sites[1].mysql = &cloneStatusReplica{identityMockMySQL: f.replica, err: mysqldriver.ErrInvalidConn}
		f.tm.settlePendingCloneIdentities(context.Background())
		if f.replica.afterReads != 0 || !f.tm.sites[1].readFailed {
			t.Fatalf("reads = %d, marked = %v, want no further read and the mark", f.replica.afterReads, f.tm.sites[1].readFailed)
		}
	})
	t.Run("bootstrap retries", func(t *testing.T) {
		f := setup()
		f.replica.afterErr = mysqldriver.ErrInvalidConn
		f.tm.settleCloneIdentity(context.Background(), f.replica, "dc2")
		if f.replica.afterReads != cloneServerUUIDProbeAttempts || f.tm.sites[1].readFailed {
			t.Fatalf("reads = %d, marked = %v, want %d reads and no mark", f.replica.afterReads, f.tm.sites[1].readFailed, cloneServerUUIDProbeAttempts)
		}
	})
}

// A record whose outcome is known is only removed, which reads no server: it
// is removed while the recipient is down.
func TestReadFailed_DecidedCloneRecordRemovedWhileTheRecipientIsDown(t *testing.T) {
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

// One lost read does not put off a due review of an own-loss report: the
// report keeps the only standby out of a failover, and the primary may be
// gone, and with it the proof that ends the report, by the next poll.
func TestReadFailed_OwnLossReviewRunsAfterOneLostRead(t *testing.T) {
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

// recheckedMySQL notes how long a read_only read may take.
type recheckedMySQL struct {
	mockMySQL
	allowed time.Duration
}

func (m *recheckedMySQL) CheckReadOnly(ctx context.Context) (bool, error) {
	if deadline, ok := ctx.Deadline(); ok {
		m.allowed = time.Until(deadline)
	}
	return m.mockMySQL.CheckReadOnly(ctx)
}

// The recheck waits as long as the reads of the steps it speaks for: a
// server that needs 2.5s for an answer is slow, and its audit or review
// would have run without the mark.
func TestReadFailed_RecheckWaitsAsLongAsTheStep(t *testing.T) {
	m := &recheckedMySQL{}
	tm := &TopologyManager{clock: clock.RealClock{}, sites: []siteTracker{{name: "dc1", mysql: m, readFailed: true}}}
	if tm.silentThisPoll(context.Background(), &tm.sites[0]) || tm.sites[0].readFailed {
		t.Fatal("a server that answered the recheck is still taken for silent")
	}
	if m.allowed < mysqlSafetyProbeTimeout-time.Second {
		t.Fatalf("the recheck may take %s, want %s", m.allowed, mysqlSafetyProbeTimeout)
	}
}

// lostReads is a primary that leaves reads unanswered when told to: from the
// nth call of a method since the last arm, that many reads of any kind. Each
// takes the driver's read timeout on clk; without clk the connection is lost
// at once.
type lostReads struct {
	*posServer
	clk   *clock.FakeClock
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
	if s.clk != nil {
		s.clk.Advance(4 * time.Second)
	}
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

// One read of the primary that timed out in source convergence, or two
// connections lost in a row, do not put off the audit of that poll: it finds
// the hole that keeps a standby from being promoted, by a failover or by the
// ordered update the same poll may start. A primary that lets the recheck
// run out as well is audited at the next poll, not an interval later.
func TestReadFailed_SkippedAuditStaysDue(t *testing.T) {
	run := func(lossPoll, lose int, hang bool) (foundAt int) {
		f := newLagFixture(t, lagPrimarySet, lagSiteSet, 5000)
		f.tm.SetKeyringGate(&testKeyringGate{}) // holds the clone
		primary := &lostReads{posServer: f.primary}
		if hang {
			primary.clk = f.clk
		}
		f.tm.sites[0].mysql = primary
		for i := 1; i <= 20; i++ {
			if i == lossPoll {
				// The first read is the probe, the second convergence's.
				primary.arm("CheckReadOnly", 2, lose)
			}
			f.poll(time.Second)
			if i == lossPoll && primary.calls["CheckReadOnly"] < 2 {
				t.Fatal("setup: convergence did not confirm the primary")
			}
			if ownLossOf(f.tm, "dc2") != nil {
				return i
			}
		}
		return 0
	}
	first := run(0, 0, false)
	if first == 0 {
		t.Fatal("setup: the audit never found the hole")
	}
	for _, lost := range []struct {
		name string
		n    int
		hang bool
		want int
	}{
		{"one read timed out", 1, true, first},
		{"two connections lost", 2, false, first},
		{"read and recheck timed out", 2, true, first + 1},
	} {
		if got := run(first, lost.n, lost.hang); got != lost.want {
			t.Errorf("%s at poll %d: hole found at poll %d, want %d", lost.name, first, got, lost.want)
		}
	}
}

// Old-primary recovery that finds the primary silent compares
// again at the next poll: after a repair, that comparison is what makes the
// site promotable again.
func TestReadFailed_RecoveryComparisonStaysDue(t *testing.T) {
	// 101-105 never reached dc1; 91-100 were lost on dc2.
	f := newLossFixture(t, lossPrimaryGTID, lossUUIDOld+":1-90:101-105", true)
	primary := &lostReads{posServer: &posServer{lossServer: f.primary}, clk: f.clk}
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
	primary.arm("GetGtidExecuted", 1, 2)
	poll()
	if primary.calls["GetGtidExecuted"] != 1 {
		t.Fatalf("the primary's set was read %d times in the poll that lost a read, want 1", primary.calls["GetGtidExecuted"])
	}
	if rec := recoveryOf(f.tm, "dc2"); rec.state != v1beta1.RecoveryStateBlocked {
		t.Fatalf("setup: recovery = %+v right after the lost read, want it unchanged", rec)
	}
	poll()
	if rec := recoveryOf(f.tm, "dc2"); rec.state == v1beta1.RecoveryStateBlocked {
		t.Fatalf("recovery = %+v at the poll after the lost read, want the repaired site compared", rec)
	}
}

// No ordered update starts in a poll that skipped steps for a hanging site:
// one of them may report the standby its handoff would promote.
func TestReadFailed_NoOrderedUpdateInAPollThatSkippedSteps(t *testing.T) {
	primary := &mockMySQL{gtidExecuted: peerGTID("1-10")}
	replica := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: peerGTID("1-10"),
		replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}}
	tm, _, _ := newTestTopologyManager(primary, replica)
	tm.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	tm.updater.tickInterval = time.Millisecond
	tm.ApplyUpdate = func(context.Context, string) error { return errors.New("refused") }
	pollN(tm, 3)
	tm.SetSpecDriftSites([]string{"dc2"})
	tm.sites[0].silenceConfirmed = true
	if tm.checkUpdate(context.Background()) {
		t.Fatal("an ordered update started in a poll that skipped steps")
	}
	tm.sites[0].silenceConfirmed = false
	if !tm.checkUpdate(context.Background()) {
		t.Fatal("setup: no ordered update started without the skipped steps")
	}
	tm.Stop()
}
