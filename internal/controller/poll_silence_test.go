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
// a read that runs into its timeout counts, so recovery and the empty-site
// check of the same poll do not wait for a hung primary again. "No position"
// is an answer.
func TestPollSilence_OwnLossPositionRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		lose int
		want bool
	}{
		{"hangs", nil, 9, true},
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
	tm.sites[0].readsTimedOut = hungReads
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
	tm.sites[0].readsTimedOut = hungReads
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
// clone each run out their timeout.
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
// recipient's server_uuid three times, but only twice of one that hangs: the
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
		{"poll loop, hangs", true, true, hungReads},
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

// A lost read does not put off a due review of an own-loss report: the
// report keeps the only standby out of a failover, and the primary may be
// gone, and with it the proof that ends the report, by the next poll.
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
// nth call of a method since the last arm, that many reads of any kind. The
// i-th takes takes[i] on clk (the last one also every later one), the
// driver's read timeout when it is empty.
type lostReads struct {
	*posServer
	clk   *clock.FakeClock
	calls map[string]int
	from  string
	nth   int
	lose  int
	left  int
	takes []time.Duration
	// onLost runs with every lost read.
	onLost func()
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
	took := 4 * time.Second
	if n := len(s.takes); n > 0 {
		took = s.takes[min(s.lose-s.left, n-1)]
	}
	s.left--
	s.clk.Advance(took)
	if s.onLost != nil {
		s.onLost()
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

// One read of the primary that timed out, or any number of reads that failed
// sooner, do not put off the audit's look at the followers: it finds the hole
// that keeps a standby from being promoted. A primary that lets two reads run
// out is audited at the next poll, not an interval later.
func TestPollSilence_SkippedAuditStaysDue(t *testing.T) {
	run := func(lossPoll int, takes []time.Duration, hungBefore bool) (foundAt int) {
		f := newLagFixture(t, lagPrimarySet, lagSiteSet, 5000)
		f.tm.SetKeyringGate(&testKeyringGate{}) // holds the clone
		primary := &lostReads{posServer: f.primary, clk: f.clk, takes: takes}
		if hungBefore {
			primary.onLost = func() {
				f.tm.mu.Lock()
				f.tm.sites[0].readsTimedOut = hungReads
				f.tm.mu.Unlock()
			}
		}
		f.tm.sites[0].mysql = primary
		for i := 1; i <= 20; i++ {
			if i == lossPoll {
				// The poll's probe answers; what is lost follows it.
				primary.arm("CheckReadOnly", 2, len(takes))
			}
			f.poll(time.Second)
			if ownLossOf(f.tm, "dc2") != nil {
				return i
			}
		}
		return 0
	}
	first := run(0, nil, false)
	if first == 0 {
		t.Fatal("setup: the audit never found the hole")
	}
	one := []time.Duration{4 * time.Second}
	if got := run(first, one, false); got != first {
		t.Errorf("one read timed out at poll %d: hole found at poll %d, want the same", first, got)
	}
	if got := run(first, one, true); got != first+1 {
		t.Errorf("primary hung before the audit of poll %d: hole found at poll %d, want the next", first, got)
	}
}

// Only two reads that ran into their timeout make the steps left in a poll
// skip a site: not one, not reads that failed sooner, not a SQL error or
// another answer however slow, and not two reads at the same time.
func TestPollSilence_OnlyTwoTimeoutsCount(t *testing.T) {
	sqlErr := &mysqldriver.MySQLError{Number: 1227, Message: "access denied"}
	type read struct {
		took time.Duration
		err  error
	}
	for _, tc := range []struct {
		name  string
		reads []read
		want  bool
	}{
		{"one timeout", []read{{4 * time.Second, mysqldriver.ErrInvalidConn}}, false},
		{"two timeouts", []read{{4 * time.Second, mysqldriver.ErrInvalidConn}, {4 * time.Second, mysqldriver.ErrInvalidConn}}, true},
		{"two timeouts around an answer", []read{{4 * time.Second, mysqldriver.ErrInvalidConn}, {time.Second, nil}, {4 * time.Second, mysqldriver.ErrInvalidConn}}, true},
		{"connections lost at once", []read{{0, mysqldriver.ErrInvalidConn}, {0, mysqldriver.ErrInvalidConn}, {0, mysqldriver.ErrInvalidConn}}, false},
		{"lost at once, then after 1.5s", []read{{0, mysqldriver.ErrInvalidConn}, {1500 * time.Millisecond, mysqldriver.ErrInvalidConn}}, false},
		{"timeout, then lost after 1.5s", []read{{4 * time.Second, mysqldriver.ErrInvalidConn}, {1500 * time.Millisecond, mysqldriver.ErrInvalidConn}}, false},
		{"slow answers", []read{{3900 * time.Millisecond, nil}, {3900 * time.Millisecond, sqlErr}, {3900 * time.Millisecond, errStillReadOnly}}, false},
		{"operator stopping", []read{{4 * time.Second, context.Canceled}, {4 * time.Second, context.Canceled}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := clock.NewFakeClock(time.Now())
			tm := &TopologyManager{clock: clk, sites: []siteTracker{{name: "dc1"}}}
			for _, r := range tc.reads {
				start := clk.Now()
				clk.Advance(r.took)
				tm.notePollRead(&tm.sites[0], start, r.err)
			}
			if got := tm.silentThisPoll(&tm.sites[0]); got != tc.want {
				t.Errorf("silent = %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("two at the same time", func(t *testing.T) {
		clk := clock.NewFakeClock(time.Now())
		tm := &TopologyManager{clock: clk, sites: []siteTracker{{name: "dc1"}}}
		start := clk.Now()
		clk.Advance(4 * time.Second)
		tm.notePollRead(&tm.sites[0], start, mysqldriver.ErrInvalidConn)
		clk.Advance(100 * time.Millisecond)
		tm.notePollRead(&tm.sites[0], start.Add(100*time.Millisecond), mysqldriver.ErrInvalidConn)
		if tm.silentThisPoll(&tm.sites[0]) {
			t.Error("4s of silence read by two at once were taken for two timeouts")
		}
	})
}

// Old-primary recovery that finds the primary silent compares
// again at the next poll: after a repair, that comparison is what makes the
// site promotable again.
func TestPollSilence_RecoveryComparisonStaysDue(t *testing.T) {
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
	// The second read of the poll that runs out is the one that asks for the
	// shared history.
	primary.onLost = func() {
		f.tm.mu.Lock()
		f.tm.sites[0].readsTimedOut = hungReads
		f.tm.mu.Unlock()
	}
	primary.arm("GetGtidExecuted", 1, 1)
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

// No ordered update starts right after a poll that skipped steps for a
// hanging site: one of them may report the standby its handoff would promote,
// and it may take a few polls until its turn comes.
func TestPollSilence_NoOrderedUpdateUntilTheSkippedStepsRan(t *testing.T) {
	primary := &mockMySQL{gtidExecuted: peerGTID("1-10")}
	replica := &mockMySQL{readOnly: true, superReadOnly: true, gtidExecuted: peerGTID("1-10"),
		replicaStatusVal: &mysql.ReplicaStatus{IORunning: true, SQLRunning: true, SourceHost: "mysql-dc1"}}
	tm, _, _ := newTestTopologyManager(primary, replica)
	clk := clock.NewFakeClock(time.Now())
	tm.clock = clk
	tm.updater = NewUpdateController(NewFailoverController(testLogger()), testLogger())
	tm.updater.tickInterval = time.Millisecond
	tm.ApplyUpdate = func(context.Context, string) error { return errors.New("refused") }
	pollN(tm, 3)
	tm.SetSpecDriftSites([]string{"dc2"})
	for i := 0; i < hungReads; i++ {
		start := clk.Now()
		clk.Advance(4 * time.Second)
		tm.notePollRead(&tm.sites[0], start, mysqldriver.ErrInvalidConn)
	}
	for held := time.Duration(0); held < recoveryRetryDelay; held += 5 * time.Second {
		if tm.checkUpdate(context.Background()) {
			t.Fatalf("an ordered update started %s after steps were skipped", held)
		}
		clk.Advance(5 * time.Second)
	}
	if !tm.checkUpdate(context.Background()) {
		t.Fatal("setup: no ordered update started without the skipped steps")
	}
	tm.Stop()
}
