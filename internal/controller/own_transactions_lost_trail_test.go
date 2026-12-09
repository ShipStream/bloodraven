package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/state"
)

// The own-loss Events follow the manager's trail of changes, so a report
// made and ended between two status writes is announced and resolved,
// each change once, in order (#351).
func TestEmitOwnLossEvents_Trail(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	rec := record.NewFakeRecorder(40)
	r := &TopologyManagerRunner{recorder: rec, logger: testLogger(), managers: map[types.NamespacedName]*managedTopology{nn: {}}}
	emit := func(snap TopologySnapshot) string {
		t.Helper()
		r.emitOwnLossEvents(fg, &v1beta1.MysqlFailoverGroupStatus{Sites: []v1beta1.SiteStatus{{Name: "dc2"}}}, snap)
		return strings.Join(drainEvents(rec), "\n")
	}
	const other = lossUUIDOld + ":95-100"
	made := OwnLossTransition{Seq: 1, Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"}
	cleared := OwnLossTransition{Seq: 2, Site: "dc2", Cleared: "it was recloned"}
	readOnly := SiteSnapshot{Name: "dc2", State: state.StateReadOnly}

	// Made and ended before the write: neither state shows it.
	coalesced := TopologySnapshot{Sites: []SiteSnapshot{readOnly}, OwnLossTrail: []OwnLossTransition{made, cleared}, OwnLossSeq: 2}
	got := emit(coalesced)
	warning := strings.Index(got, "Warning OwnTransactionsLost dc2 lacks 10 transactions it issued itself that dc1 holds")
	resolved := strings.Index(got, "Normal OwnTransactionsLostResolved dc2 is no longer reported as lacking transactions it issued itself: it was recloned")
	if warning < 0 || resolved < warning || strings.Count(got, "\n") != 1 {
		t.Fatalf("events = %q, want the report and then its resolution", got)
	}

	// The same snapshot written again (another writer, a retry) and a
	// snapshot built before it announce nothing.
	if got := emit(coalesced); got != "" {
		t.Errorf("events for a trail already announced = %q, want none", got)
	}
	older := TopologySnapshot{Sites: []SiteSnapshot{{Name: "dc2", State: state.StateReadOnly, RecoveryState: v1beta1.RecoveryStateRecloneRequired,
		LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"}}, OwnLossTrail: []OwnLossTransition{made}, OwnLossSeq: 1}
	if got := emit(older); got != "" {
		t.Errorf("events for a snapshot older than the one announced = %q, want none", got)
	}

	// A report the site still carries is announced as the snapshot shows
	// it: here a divergence block recorded after it.
	blocked := OwnLossTransition{Seq: 3, Site: "dc2", LostGtid: other, LostTxnCount: 6, LostComparedTo: "dc1"}
	got = emit(TopologySnapshot{Sites: []SiteSnapshot{{Name: "dc2", State: state.StateReadOnly, RecoveryState: v1beta1.RecoveryStateBlocked,
		LostGtid: other, LostTxnCount: 6, LostComparedTo: "dc1"}}, OwnLossTrail: []OwnLossTransition{blocked}, OwnLossSeq: 3})
	if strings.Count(got, "Warning OwnTransactionsLost ") != 1 || !strings.Contains(got, "not recloned automatically") {
		t.Errorf("events = %q, want one report with the remedy for a blocked site", got)
	}

	// Ended by a promotion of the site without a reclone, and a report
	// ended (no other site held the set) before the site was promoted.
	promoted := OwnLossTransition{Seq: 4, Site: "dc2", Promoted: true}
	writable := SiteSnapshot{Name: "dc2", State: state.StateWritable}
	got = emit(TopologySnapshot{Sites: []SiteSnapshot{writable}, OwnLossTrail: []OwnLossTransition{promoted}, OwnLossSeq: 4})
	if !strings.Contains(got, "Warning OwnTransactionsLostSitePromoted dc2 is the primary although it lacks transactions it issued itself (") ||
		strings.Contains(got, "Resolved") {
		t.Errorf("events = %q, want OwnTransactionsLostSitePromoted only", got)
	}
	again := OwnLossTransition{Seq: 5, Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"}
	noHolder := OwnLossTransition{Seq: 6, Site: "dc2", Cleared: "no other site holds transactions it issued and lacks"}
	got = emit(TopologySnapshot{Sites: []SiteSnapshot{writable}, OwnLossTrail: []OwnLossTransition{again, noHolder}, OwnLossSeq: 6})
	if !strings.Contains(got, "Normal OwnTransactionsLostResolved dc2 is no longer reported as lacking transactions it issued itself: no other site holds") ||
		strings.Contains(got, "SitePromoted") {
		t.Errorf("events = %q, want the report resolved with its cause, not a promotion of a lossy site", got)
	}
}

// A status write that succeeds acknowledges the changes it announced; one
// that fails keeps them for the next.
func TestUpdateCRStatus_AcknowledgesTheOwnLossTrail(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail bool
	}{{"the write succeeds", false}, {"the write fails", true}} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			b := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg)
			if tc.fail {
				b = b.WithInterceptorFuncs(interceptor.Funcs{
					SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
						return errors.New("etcdserver: request timed out")
					},
				})
			}
			rec := record.NewFakeRecorder(20)
			nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
			tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
			r := &TopologyManagerRunner{client: b.Build(), recorder: rec, logger: testLogger(),
				managers: map[types.NamespacedName]*managedTopology{nn: {tm: tm}}}
			site := tm.sites[1].name
			tm.mu.Lock()
			tm.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: tm.sites[0].name})
			tm.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, Cleared: "it was recloned"})
			tm.mu.Unlock()

			err := r.updateCRStatus(context.Background(), nn, tm.buildSnapshot(nil))

			tm.mu.RLock()
			left := len(tm.ownLossTrail)
			tm.mu.RUnlock()
			got := strings.Join(drainEvents(rec), "\n")
			if tc.fail {
				if err == nil || left != 2 || strings.Contains(got, "OwnTransactionsLost") {
					t.Fatalf("err %v, %d changes left, events %q; want the error, both changes kept and no Event", err, left, got)
				}
				return
			}
			if err != nil || left != 0 {
				t.Fatalf("err %v, %d changes left; want both acknowledged", err, left)
			}
			if !strings.Contains(got, "Warning OwnTransactionsLost "+site) || !strings.Contains(got, "Normal OwnTransactionsLostResolved "+site) {
				t.Fatalf("events = %q, want the report and its resolution", got)
			}
		})
	}
}

// The trail is bounded while no write succeeds, keeps its newest changes,
// and moves to a manager that replaces this one, with its Seq.
func TestOwnLossTrail_BoundAndCarry(t *testing.T) {
	prev, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{})
	prev.mu.Lock()
	for i := 0; i < ownLossTrailMax+5; i++ {
		prev.noteOwnLossTransitionLocked(OwnLossTransition{Site: "dc2", Cleared: "x"})
	}
	trail, seq := prev.ownLossTrailLocked()
	prev.mu.Unlock()
	if len(trail) != ownLossTrailMax || trail[0].Seq != 6 || seq != ownLossTrailMax+5 {
		t.Fatalf("trail of %d from Seq %d, newest %d; want the newest %d", len(trail), trail[0].Seq, seq, ownLossTrailMax)
	}
	prev.ackOwnLossTrail(seq - 1)

	next, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{})
	next.carryOwnLossReports(prev)
	next.mu.Lock()
	next.noteOwnLossTransitionLocked(OwnLossTransition{Site: "dc2", Cleared: "y"})
	got, gotSeq := next.ownLossTrailLocked()
	next.mu.Unlock()
	if len(got) != 2 || got[0].Seq != seq || got[1].Seq != seq+1 || gotSeq != seq+1 {
		t.Fatalf("carried trail = %+v (newest %d), want the unannounced change %d and the new one after it", got, gotSeq, seq)
	}
}
