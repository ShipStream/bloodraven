package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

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
		want bool
	}{
		{"no answer", mysqldriver.ErrInvalidConn, true},
		{"no position to report", mysql.ErrBinlogPositionUnavailable, false},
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
			f.tm.Poll(context.Background())
			if got := f.tm.silentThisPoll(&f.tm.sites[0]); got != tc.want {
				t.Fatalf("primary marked silent = %v, want %v", got, tc.want)
			}
			if f.tm.sites[0].state != state.StateWritable || f.tm.sites[0].failCount != 0 {
				t.Fatalf("primary = %s with %d failures, want Writable with none", f.tm.sites[0].state, f.tm.sites[0].failCount)
			}
		})
	}
}

// A reclone's donor that already left a read of this poll unanswered is not
// read again.
func TestReadFailed_RecloneExitDonorReadOnce(t *testing.T) {
	tm, primary, _ := heldTopologyManager(t)
	primary.err = mysqldriver.ErrInvalidConn
	if _, err := tm.recloneExitAnswering(context.Background(), "dc1", "donor"); !errors.Is(err, errNoRecloneExitDonor) {
		t.Fatalf("err = %v, want errNoRecloneExitDonor", err)
	}
	if !tm.silentThisPoll(&tm.sites[0]) {
		t.Fatal("the donor's lost read was not marked")
	}
	// It would answer now; the poll has given up on it.
	primary.err = nil
	if _, err := tm.recloneExitAnswering(context.Background(), "dc1", "donor"); !errors.Is(err, errNoRecloneExitDonor) {
		t.Fatalf("err = %v, want errNoRecloneExitDonor", err)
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
	tm.sites[0].readFailed = true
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
		if f.replica.afterReads != 1 || !f.tm.silentThisPoll(&f.tm.sites[1]) {
			t.Fatalf("reads = %d, marked = %v, want one read and the mark", f.replica.afterReads, f.tm.silentThisPoll(&f.tm.sites[1]))
		}
	})
	t.Run("server_uuid, clone status before the clone unknown", func(t *testing.T) {
		f := setup()
		f.tm.cloneIdentity.store.(*memCloneIdentityStore).records["dc2"] = CloneIdentity{ServerUUID: cloneTestUUID0}
		f.replica.afterErr = mysqldriver.ErrInvalidConn
		f.tm.settlePendingCloneIdentities(context.Background())
		if f.replica.afterReads != 1 || !f.tm.silentThisPoll(&f.tm.sites[1]) {
			t.Fatalf("reads = %d, marked = %v, want one read and the mark", f.replica.afterReads, f.tm.silentThisPoll(&f.tm.sites[1]))
		}
	})
	t.Run("clone_status", func(t *testing.T) {
		f := setup()
		f.tm.sites[1].mysql = &cloneStatusReplica{identityMockMySQL: f.replica, err: mysqldriver.ErrInvalidConn}
		f.tm.settlePendingCloneIdentities(context.Background())
		if f.replica.afterReads != 0 || !f.tm.silentThisPoll(&f.tm.sites[1]) {
			t.Fatalf("reads = %d, marked = %v, want no further read and the mark", f.replica.afterReads, f.tm.silentThisPoll(&f.tm.sites[1]))
		}
	})
	t.Run("bootstrap retries", func(t *testing.T) {
		f := setup()
		f.replica.afterErr = mysqldriver.ErrInvalidConn
		f.tm.settleCloneIdentity(context.Background(), f.replica, "dc2")
		if f.replica.afterReads != cloneServerUUIDProbeAttempts || f.tm.silentThisPoll(&f.tm.sites[1]) {
			t.Fatalf("reads = %d, marked = %v, want %d reads and no mark", f.replica.afterReads, f.tm.silentThisPoll(&f.tm.sites[1]), cloneServerUUIDProbeAttempts)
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

// One lost read does not put a due review of an own-loss report off by its
// interval: the report keeps the only standby out of a failover.
func TestReadFailed_OwnLossReviewStaysDue(t *testing.T) {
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
	if ownLossOf(f.tm, "dc2") == nil {
		t.Fatal("setup: the report ended in the poll that lost the read")
	}
	f.dc2.mockMySQL.mu.Lock()
	f.dc2.mockMySQL.replicaStatusErr = nil
	f.dc2.mockMySQL.mu.Unlock()
	f.poll(t, 2)
	if rec := ownLossOf(f.tm, "dc2"); rec != nil {
		t.Fatalf("dc2 own-loss record = %+v two polls after the lost read, want it reviewed and ended", rec)
	}
}
