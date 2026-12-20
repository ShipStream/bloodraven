package controller

import (
	"context"
	"errors"
	"fmt"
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

func ownLossEntry(seq uint64, t OwnLossTransition) TopologyEventEntry {
	cp := t
	return TopologyEventEntry{Seq: seq, Kind: TopologyEventOwnLoss, Site: t.Site, OwnLoss: &cp}
}

// The own-loss Events follow the manager's event outbox, so a report
// made and ended between two status writes is announced and resolved,
// each change once, in order (#351, #368).
func TestEmitOwnLossEvents_Trail(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	rec := record.NewFakeRecorder(40)
	r := &TopologyManagerRunner{recorder: rec, logger: testLogger(), managers: map[types.NamespacedName]*managedTopology{nn: {}}}
	emit := func(snap TopologySnapshot) string {
		t.Helper()
		r.emitOwnLossEvents(fg, &v1beta1.MysqlFailoverGroupStatus{Sites: []v1beta1.SiteStatus{{Name: "dc2"}}}, snap, r.managers[nn])
		return strings.Join(drainEvents(rec), "\n")
	}
	const other = lossUUIDOld + ":95-100"
	made := ownLossEntry(1, OwnLossTransition{Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"})
	cleared := ownLossEntry(2, OwnLossTransition{Site: "dc2", Cleared: "it was recloned"})
	readOnly := SiteSnapshot{Name: "dc2", State: state.StateReadOnly}

	// Made and ended before the write: neither state shows it.
	coalesced := TopologySnapshot{Sites: []SiteSnapshot{readOnly}, HasTopologyEventOutbox: true,
		TopologyEvents: []TopologyEventEntry{made, cleared}, TopologyEventSeq: 2}
	got := emit(coalesced)
	warning := strings.Index(got, "Warning OwnTransactionsLost dc2 lacks 10 transactions it issued itself that dc1 holds")
	resolved := strings.Index(got, "Normal OwnTransactionsLostResolved dc2 is no longer reported as lacking transactions it issued itself: it was recloned")
	if warning < 0 || resolved < warning || strings.Count(got, "\n") != 1 {
		t.Fatalf("events = %q, want the report and then its resolution", got)
	}

	// The same snapshot written again (another writer, a retry) and a
	// snapshot built before it announce nothing.
	if got := emit(coalesced); got != "" {
		t.Errorf("events for an outbox already announced = %q, want none", got)
	}
	older := TopologySnapshot{Sites: []SiteSnapshot{{Name: "dc2", State: state.StateReadOnly, RecoveryState: v1beta1.RecoveryStateRecloneRequired,
		LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"}}, HasTopologyEventOutbox: true,
		TopologyEvents: []TopologyEventEntry{made}, TopologyEventSeq: 1}
	if got := emit(older); got != "" {
		t.Errorf("events for a snapshot older than the one announced = %q, want none", got)
	}

	// A report the site still carries is announced as the snapshot shows
	// it: here a divergence block recorded after it.
	blocked := ownLossEntry(3, OwnLossTransition{Site: "dc2", LostGtid: other, LostTxnCount: 6, LostComparedTo: "dc1"})
	got = emit(TopologySnapshot{Sites: []SiteSnapshot{{Name: "dc2", State: state.StateReadOnly, RecoveryState: v1beta1.RecoveryStateBlocked,
		LostGtid: other, LostTxnCount: 6, LostComparedTo: "dc1"}}, HasTopologyEventOutbox: true,
		TopologyEvents: []TopologyEventEntry{blocked}, TopologyEventSeq: 3})
	if strings.Count(got, "Warning OwnTransactionsLost ") != 1 || !strings.Contains(got, "not recloned automatically") {
		t.Errorf("events = %q, want one report with the remedy for a blocked site", got)
	}

	// Ended by a promotion of the site without a reclone, and a report
	// ended (no other site held the set) before the site was promoted.
	promoted := ownLossEntry(4, OwnLossTransition{Site: "dc2", Promoted: true})
	writable := SiteSnapshot{Name: "dc2", State: state.StateWritable}
	got = emit(TopologySnapshot{Sites: []SiteSnapshot{writable}, HasTopologyEventOutbox: true,
		TopologyEvents: []TopologyEventEntry{promoted}, TopologyEventSeq: 4})
	if !strings.Contains(got, "Warning OwnTransactionsLostSitePromoted dc2 is the primary although it lacks transactions it issued itself (") ||
		strings.Contains(got, "Resolved") {
		t.Errorf("events = %q, want OwnTransactionsLostSitePromoted only", got)
	}
	again := ownLossEntry(5, OwnLossTransition{Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"})
	noHolder := ownLossEntry(6, OwnLossTransition{Site: "dc2", Cleared: "no other site holds transactions it issued and lacks"})
	got = emit(TopologySnapshot{Sites: []SiteSnapshot{writable}, HasTopologyEventOutbox: true,
		TopologyEvents: []TopologyEventEntry{again, noHolder}, TopologyEventSeq: 6})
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
			left := len(tm.eventOutbox.entries)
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

// The outbox is bounded while no write succeeds, keeps its newest changes,
// and moves to a manager that replaces this one, with its Seq.
func TestOwnLossTrail_BoundAndCarry(t *testing.T) {
	prev, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{})
	prev.mu.Lock()
	for i := 0; i < topologyEventOutboxMax+5; i++ {
		prev.noteOwnLossTransitionLocked(OwnLossTransition{Site: "dc2", Cleared: "x"})
	}
	entries, seq := prev.topologyEventOutboxLocked()
	prev.mu.Unlock()
	if len(entries) != topologyEventOutboxMax || entries[0].Seq != 6 || seq != topologyEventOutboxMax+5 {
		t.Fatalf("outbox of %d from Seq %d, newest %d; want the newest %d", len(entries), entries[0].Seq, seq, topologyEventOutboxMax)
	}
	prev.ackTopologyEventOutbox(seq - 1)

	next, _, _ := newTestTopologyManager(&mockMySQL{}, &mockMySQL{})
	next.carryOwnLossReports(prev)
	next.mu.Lock()
	next.noteOwnLossTransitionLocked(OwnLossTransition{Site: "dc2", Cleared: "y"})
	got, gotSeq := next.topologyEventOutboxLocked()
	next.mu.Unlock()
	if len(got) != 2 || got[0].Seq != seq || got[1].Seq != seq+1 || gotSeq != seq+1 {
		t.Fatalf("carried outbox = %+v (newest %d), want the unannounced change %d and the new one after it", got, gotSeq, seq)
	}
}

// More of the walk: an earlier change of a set the site carries again
// keeps its own details, a change that opens a report is not suppressed by
// a stored status no write announced, and a report that ends is closed
// also when nothing announced its set.
func TestEmitOwnLossEvents_TrailEdges(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	rec := record.NewFakeRecorder(40)
	run := func(stored string, snap TopologySnapshot) string {
		t.Helper()
		r := &TopologyManagerRunner{recorder: rec, logger: testLogger(), managers: map[types.NamespacedName]*managedTopology{nn: {}}}
		r.emitOwnLossEvents(fg, &v1beta1.MysqlFailoverGroupStatus{Sites: []v1beta1.SiteStatus{{Name: "dc2", LostGtid: stored}}}, snap, r.managers[nn])
		return strings.Join(drainEvents(rec), "\n")
	}
	readOnly := SiteSnapshot{Name: "dc2", State: state.StateReadOnly}

	// The same set made twice, against dc1 and then against the witness
	// dc3, during one outage: each Warning names its own holder.
	got := run("", TopologySnapshot{Sites: []SiteSnapshot{{Name: "dc2", State: state.StateReadOnly, RecoveryState: v1beta1.RecoveryStateRecloneRequired,
		LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc3", LostToWitness: true}},
		HasTopologyEventOutbox: true,
		TopologyEvents: []TopologyEventEntry{
			ownLossEntry(1, OwnLossTransition{Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"}),
			ownLossEntry(2, OwnLossTransition{Site: "dc2", Cleared: "it was recloned", EndedGtid: lossLostGTID}),
			ownLossEntry(3, OwnLossTransition{Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc3", LostToWitness: true}),
		}, TopologyEventSeq: 3})
	lines := strings.Split(got, "\n")
	if len(lines) != 3 || !strings.Contains(lines[0], "that dc1 holds") || strings.Contains(lines[0], "primary does not hold them") ||
		!strings.Contains(lines[1], "Resolved") || !strings.Contains(lines[2], "that dc3 holds") || !strings.Contains(lines[2], "primary does not hold them") {
		t.Errorf("events = %q, want the report against dc1, its end, and the witness report against dc3", got)
	}

	// The first write of a manager carried the report and committed, but
	// its client saw a timeout: the status stores the set, no Event went
	// out. The change that opened it is still announced.
	got = run(lossLostGTID, TopologySnapshot{Sites: []SiteSnapshot{readOnly}, HasTopologyEventOutbox: true, TopologyEvents: []TopologyEventEntry{
		ownLossEntry(1, OwnLossTransition{Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1"}),
		ownLossEntry(2, OwnLossTransition{Site: "dc2", Cleared: "it was recloned", EndedGtid: lossLostGTID}),
	}, TopologyEventSeq: 2})
	if strings.Count(got, "Warning OwnTransactionsLost ") != 1 || strings.Count(got, "Normal OwnTransactionsLostResolved ") != 1 {
		t.Errorf("events = %q, want the report and its end although the status stored the set", got)
	}

	// A report changed blocked, which ended before a snapshot showed it:
	// the Warning gives the blocked site's remedy from the change itself.
	got = run("", TopologySnapshot{Sites: []SiteSnapshot{readOnly}, HasTopologyEventOutbox: true, TopologyEvents: []TopologyEventEntry{
		ownLossEntry(1, OwnLossTransition{Site: "dc2", LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: "dc1", Blocked: true}),
		ownLossEntry(2, OwnLossTransition{Site: "dc2", Cleared: "it was recloned", EndedGtid: lossLostGTID}),
	}, TopologyEventSeq: 2})
	if !strings.Contains(got, "It also holds transactions the primary lacks") || strings.Contains(got, "--cold") {
		t.Errorf("events = %q, want the remedy of a blocked site", got)
	}

	// A report restored without its set (an older CRD stored none) ends:
	// closed all the same, by a reclone and by a promotion.
	if got := run("", TopologySnapshot{Sites: []SiteSnapshot{readOnly}, HasTopologyEventOutbox: true, TopologyEvents: []TopologyEventEntry{
		ownLossEntry(1, OwnLossTransition{Site: "dc2", Cleared: "no other site holds transactions it issued and lacks"})}, TopologyEventSeq: 1}); !strings.Contains(got,
		"Normal OwnTransactionsLostResolved dc2 is no longer reported as lacking transactions it issued itself: no other site holds") {
		t.Errorf("events = %q, want the set-less report resolved", got)
	}
	if got := run("", TopologySnapshot{Sites: []SiteSnapshot{{Name: "dc2", State: state.StateWritable}}, HasTopologyEventOutbox: true, TopologyEvents: []TopologyEventEntry{
		ownLossEntry(1, OwnLossTransition{Site: "dc2", Promoted: true})}, TopologyEventSeq: 1}); !strings.Contains(got, "Warning OwnTransactionsLostSitePromoted dc2 is the primary although it lacks transactions it issued itself (the set was not stored)") {
		t.Errorf("events = %q, want the promotion of the set-less report", got)
	}
}

// The report records whether the site also held transactions the primary
// lacks when it was made: a block that the same comparison drops (the
// primary contains the site's set) is gone first, so neither the log line
// nor the change gives a blocked site's remedy.
func TestOwnLoss_ContainmentDropsTheBlockBeforeTheReport(t *testing.T) {
	f := newLossFixture(t, lossPrimaryGTID, lossReturnGTID, false)
	f.tm.SetRecoveryBlockedFrom("dc2", lossUUIDOld+":101-103", 3, divergenceDetectedByRecovery, "dc1")
	pollN(f.tm, 6)

	f.tm.mu.RLock()
	entries, _ := f.tm.topologyEventOutboxLocked()
	blocked := f.tm.recovery["dc2"] != nil && f.tm.recovery["dc2"].state == v1beta1.RecoveryStateBlocked
	f.tm.mu.RUnlock()
	if blocked {
		t.Fatal("the block stands although the primary contains the site's set")
	}
	var made []OwnLossTransition
	for _, e := range entries {
		if e.Kind == TopologyEventOwnLoss && e.OwnLoss != nil && e.OwnLoss.Site == "dc2" && e.OwnLoss.LostGtid != "" {
			made = append(made, *e.OwnLoss)
		}
	}
	if len(made) != 1 || made[0].LostGtid != lossLostGTID || made[0].Blocked {
		t.Fatalf("changes = %+v, want one report of %s, not blocked", made, lossLostGTID)
	}
	recs := f.records(t, "own transactions lost")
	if len(recs) != 1 || strings.Contains(fmt.Sprint(recs[0]["remedy"]), "also holds transactions the primary lacks") {
		t.Fatalf("log = %v, want one report with the reclone remedy", recs)
	}
}

// The outbox entries a status write announced are acknowledged on the
// manager that built the snapshot, also when the write finishes after
// that manager was retired; its replacement takes over what is left and
// what was announced, and does not announce it again. A replacement that
// starts on a later pass takes them from the retired manager.
func TestOwnLossTrail_RetiredDuringAWrite(t *testing.T) {
	fg := newTestFG()
	nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
	var r *TopologyManagerRunner
	c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if err := cl.SubResource(sub).Update(ctx, obj, opts...); err != nil {
					return err
				}
				// The manager is retired after the write committed and
				// before its Events.
				r.mu.Lock()
				delete(r.managers, nn)
				r.mu.Unlock()
				return nil
			},
		}).Build()
	rec := record.NewFakeRecorder(20)
	r = &TopologyManagerRunner{client: c, recorder: rec, logger: testLogger(), managers: map[types.NamespacedName]*managedTopology{}}
	old, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	origin := &managedTopology{tm: old, uid: fg.UID}
	r.managers[nn] = origin
	site := old.sites[1].name
	old.mu.Lock()
	old.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: old.sites[0].name})
	old.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, Cleared: "it was recloned", EndedGtid: lossLostGTID})
	old.mu.Unlock()

	if err := r.updateCRStatusFor(context.Background(), nn, old.buildSnapshot(nil), origin); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(drainEvents(rec), "\n"); strings.Count(got, "Warning OwnTransactionsLost ") != 1 || strings.Count(got, "OwnTransactionsLostResolved") != 1 {
		t.Fatalf("events = %q, want the report and its end once", got)
	}
	old.mu.RLock()
	left := len(old.eventOutbox.entries)
	old.mu.RUnlock()
	if left != 0 {
		t.Fatalf("%d changes left on the retired manager, want none: they were announced", left)
	}

	// The replacement, on a later pass: the retired manager is stashed.
	r.mu.Lock()
	r.retireManagerLocked(nn, origin)
	stashed := r.retiredTopologyState[nn] == origin
	r.mu.Unlock()
	if !stashed {
		t.Fatal("the retired manager was not kept for a later replacement")
	}
	next, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
	next.carryOwnLossReports(old)
	announced, seq := origin.eventAnnouncedCopy()
	nextMT := &managedTopology{tm: next, uid: fg.UID, ownLossAnnounced: announced, eventAnnouncedSeq: seq}
	r.registerManager(nn, nextMT)
	r.mu.RLock()
	_, kept := r.retiredTopologyState[nn]
	r.mu.RUnlock()
	if kept || seq != 2 {
		t.Fatalf("retired manager kept %v, announced Seq %d; want it dropped at registration and Seq 2 carried", kept, seq)
	}
	if err := r.updateCRStatusFor(context.Background(), nn, next.buildSnapshot(nil), nextMT); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(drainEvents(rec), "\n"); strings.Contains(got, "OwnTransactionsLost") {
		t.Fatalf("the replacement announced the report again: %q", got)
	}
}

// A status that a report made and ended leaves as it was is confirmed by
// an uncached read before the Events go out: nothing is written, the
// report is announced and resolved, and the outbox is acknowledged. A read
// that fails keeps the outbox for the next write.
func TestUpdateCRStatus_UnchangedStatusDrainsTheTrailAfterAnUncachedRead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readErr error
	}{{"the read confirms the status", nil}, {"the read fails", errors.New("connection refused")}} {
		t.Run(tc.name, func(t *testing.T) {
			fg := newTestFG()
			nn := types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}
			var updates int
			c := fake.NewClientBuilder().WithScheme(testScheme()).WithStatusSubresource(&v1beta1.MysqlFailoverGroup{}).WithObjects(fg).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						updates++
						return cl.SubResource(sub).Update(ctx, obj, opts...)
					},
				}).Build()
			reader := interceptor.NewClient(c, interceptor.Funcs{
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if tc.readErr != nil {
						return tc.readErr
					}
					return cl.Get(ctx, key, obj, opts...)
				},
			})
			rec := record.NewFakeRecorder(20)
			tm, _, _ := newTestTopologyManager(&mockMySQL{readOnly: false}, &mockMySQL{readOnly: true})
			mt := &managedTopology{tm: tm}
			r := &TopologyManagerRunner{client: c, apiReader: reader, recorder: rec, logger: testLogger(),
				managers: map[types.NamespacedName]*managedTopology{nn: mt}}
			snap := tm.buildSnapshot(nil)
			if err := r.updateCRStatusFor(context.Background(), nn, snap, mt); err != nil {
				t.Fatal(err)
			}
			before := updates
			drainEvents(rec)

			site := tm.sites[1].name
			tm.mu.Lock()
			tm.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, LostGtid: lossLostGTID, LostTxnCount: 10, LostComparedTo: tm.sites[0].name})
			tm.noteOwnLossTransitionLocked(OwnLossTransition{Site: site, Cleared: "it was recloned", EndedGtid: lossLostGTID})
			tm.mu.Unlock()
			snap.TopologyEvents, snap.TopologyEventSeq = tm.topologyEventOutboxLocked()

			err := r.updateCRStatusFor(context.Background(), nn, snap, mt)
			tm.mu.RLock()
			left := len(tm.eventOutbox.entries)
			tm.mu.RUnlock()
			got := strings.Join(drainEvents(rec), "\n")
			if updates != before {
				t.Fatalf("%d status writes for an unchanged status, want none", updates-before)
			}
			if tc.readErr != nil {
				if err == nil || left != 2 || got != "" {
					t.Fatalf("err %v, %d changes left, events %q; want the error, the outbox kept and no Event", err, left, got)
				}
				return
			}
			w := strings.Index(got, "Warning OwnTransactionsLost "+site)
			res := strings.Index(got, "Normal OwnTransactionsLostResolved "+site)
			if err != nil || left != 0 || w < 0 || res < w {
				t.Fatalf("err %v, %d changes left, events %q; want the report then its end, and the outbox acknowledged", err, left, got)
			}
		})
	}
}
