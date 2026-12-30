package controller

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

type grantReloadReader struct {
	client.Reader
	fail atomic.Bool
}

func (r *grantReloadReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, group := obj.(*v1beta1.MysqlFailoverGroup); group && r.fail.Load() {
		return errors.New("direct read unavailable")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestGrantHydrationRetry(t *testing.T) {
	r, c, fg, _ := lifecycleRunner(t)
	reader := &grantReloadReader{Reader: c}
	r.SetAPIReader(reader)
	nn := FailoverGroupNamespacedName(fg)
	mustSync(t, r)
	first := registeredManager(r, nn)
	first.tm.fence.mu.Lock()
	first.tm.fence.writer.foreign = true
	first.tm.fence.mu.Unlock()
	first.tm.mu.Lock()
	first.tm.rehydrationRequested = "foreign writer"
	first.tm.mu.Unlock()
	reader.fail.Store(true)
	mustSync(t, r)
	if registeredManager(r, nn) != nil || r.writerRetries[nn] != first.cfg.PollIntervalDuration() {
		t.Fatal("failed reload admitted a manager or failed to schedule the next poll")
	}
	// After a failed start the claim can outlive the manager. It does
	// not attest to the current writer record.
	r.Slot(nn).hydrate(plannedClaim{mode: claimModeRun, runID: "held", source: "dc1", target: "dc2"})
	if err := r.syncGroups(t.Context(), true); err != nil || registeredManager(r, nn) != nil {
		t.Fatalf("claim admitted a cached start: %v", err)
	}
	reader.fail.Store(false)
	if err := r.syncGroups(t.Context(), true); err != nil || registeredManager(r, nn) == nil || len(r.writerRetries) != 0 {
		t.Fatalf("fresh read did not discharge the retry: %v", err)
	}
}

func TestGrantHydrationWarmHandover(t *testing.T) {
	fg := newTestFG()
	fg.Annotations = map[string]string{v1beta1.LastWriterAnnotation: grantGolden}
	prev, _, _, _ := newGateTopologyManager(t)
	prev.fence.writer = lastWriter{site: "dc1", pods: []string{"a"}}
	r := &TopologyManagerRunner{logger: testLogger(), apiReader: failingReader{}}
	view, err := r.plannedFailoverView(t.Context(), fg, &managedTopology{tm: prev, uid: fg.UID})
	if err != nil || view != nil || failoverRestoreSource(fg, view).Annotations[v1beta1.LastWriterAnnotation] != "" ||
		fg.Annotations[v1beta1.LastWriterAnnotation] != grantGolden {
		t.Fatalf("warm fallback took or modified cached writer state: %v", err)
	}
	// A refusal after the direct read also requires a new read.
	prev.fence.writer.foreign = true
	next, _, _, _ := newGateTopologyManager(t)
	if next.inheritFenceGateFrom(prev, false) || prev.heir.Load() != nil || next.carryLastWriterFrom(prev, false) {
		t.Fatal("late foreign refusal handed off to a stale reader")
	}
}

// The retry's SET is already on the old server when the new manager is
// built. Let it install only after two minutes of recovery polls.
type delayedGrantClear struct {
	*mockMySQL
	arrived, install chan struct{}
}

func (m *delayedGrantClear) SetReadOnly(ctx context.Context, on bool) error {
	close(m.arrived)
	<-m.install
	return m.mockMySQL.SetReadOnly(ctx, on)
}

func TestReview436ForeignReload(t *testing.T) {
	for _, mode := range []string{"cached", "fresh", "fresh acknowledgement"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			cached := newTestFG()
			cached.UID, cached.Status.ActiveSite = "u", "dc1"
			raw := strings.Replace(grantGolden, `"pod":"a"`, `"pod":"mysql-dc1-old"`, 1)
			ack := strings.Replace(raw, `"by":"planned:r"`, `"by":"planned:r","clearsAcknowledgedForUID":"first"`, 1)
			cached.Annotations = map[string]string{v1beta1.LastWriterAnnotation: ack}
			api := cached.DeepCopy()
			api.Annotations[v1beta1.LastWriterAnnotation] = strings.Replace(raw, `"generation":0`, `"generation":1`, 1)
			if mode == "fresh acknowledgement" {
				api.Annotations[v1beta1.LastWriterAnnotation] = strings.Replace(ack, `"generation":0`, `"generation":1`, 1)
			}
			store := &grantRecoveryStore{raw: api.Annotations[v1beta1.LastWriterAnnotation]}
			prev, _, _, _ := newGateTopologyManager(t)
			prev.restoreLastWriter(cached.Annotations, cached.UID, nil, FailoverRecord{})
			prev.SetFailoverStateRecorder(store)
			prev.fence.writer.mustStore = true
			if err := prev.flushLastWriter(ctx); !errors.Is(err, errLastWriterForeign) || prev.RehydrationRequested() == "" {
				t.Fatalf("failed to trigger foreign reload: %v", err)
			}
			old := &delayedGrantClear{&mockMySQL{hostname: "b", readOnly: true}, make(chan struct{}), make(chan struct{})}
			done := make(chan error, 1)
			tm, primary, peer, _ := fencedPrimaryAfterOutage(t, "dc1")
			if mode != "fresh acknowledgement" {
				go func() { done <- mysql.CheckerSession(old).SetReadOnly(ctx, false) }()
				<-old.arrived
				defer func() {
					close(old.install)
					if err := <-done; err != nil || !mockWritable(old.mockMySQL) {
						t.Errorf("delayed clear did not land: %v", err)
					}
					if mockWritable(primary) && mockWritable(old.mockMySQL) {
						t.Error("two writers after the isolated retry installed its SET")
					}
				}()
			}

			r := &TopologyManagerRunner{logger: testLogger(), apiReader: failingReader{}}
			fresh := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(api).Build()
			if mode != "cached" {
				r.apiReader = fresh
			}
			previous := &managedTopology{tm: prev, uid: cached.UID}
			view, err := r.plannedFailoverView(ctx, cached, previous)
			if mode == "cached" && err != nil {
				// No replacement was admitted. Retry against the API.
				if !prev.fence.writer.foreign || prev.pendingGrantSite("") != "dc2" {
					t.Fatal("lost the predecessor's unresolved grant while waiting")
				}
				r.apiReader = fresh
				view, err = r.plannedFailoverView(ctx, cached, previous)
			}
			if err != nil {
				t.Fatal(err)
			}
			clk := tm.clock.(*clock.FakeClock)
			peer.superReadOnly = true
			tm.SetFailoverStateRecorder(store)
			tm.restoreFailoverRecordFrom(failoverRestoreSource(cached, view), FailoverGroupNamespacedName(cached), tm.logger, nil)
			tm.inheritFenceGate(prev)
			tm.NoteLegacyEvidence(LegacyEvidence{Evidence: true, Listed: []ListedPod{{Site: "dc2", Name: peer.hostname, UID: "replacement"}}})
			tm.SetPodGoneLookup(func(_ context.Context, name string) (bool, error) { return name == "b", nil })
			pollN(tm, 4)
			clk.Advance(2 * time.Minute)
			pollN(tm, 5)
			if mode == "fresh acknowledgement" {
				if !mockWritable(primary) || tm.legacyReassert == nil {
					t.Fatal("fresh receipt failed to authorize labelled recovery")
				}
				return
			}
			if mockWritable(primary) || tm.legacyReassert != nil || tm.fence.unrecorded["dc2"].clearsAcknowledged() || tm.pendingGrantSite("") != "dc2" {
				t.Errorf("invalidated receipt used for recovery: primary=%t legacy=%+v", mockWritable(primary), tm.legacyReassert)
			}
		})
	}
}

func TestReview436EmergencyDeadline(t *testing.T) {
	for _, mode := range []string{"live", "marker deadline", "marker early"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			tm, first, second, clk := newGateTopologyManager(t)
			path := legacyPathDeadline
			store := &grantRecoveryStore{}
			if mode == "live" {
				tm.cfg.LegacyPossible = true
				loseOldPrimary(t, tm, first, clk)
				tm.noteWriteGrantLocked("dc1", first.hostname, holdOwnerHandoff, clk.Now())
				tm.SetFailoverStateRecorder(store)
				if err := tm.flushLastWriter(ctx); err != nil {
					t.Fatal(err)
				}
				clk.Advance(31 * time.Second)
				pollN(tm, 3)
				if !promoted(second) {
					t.Fatal("emergency promotion was refused")
				}
			} else {
				f := newEatFixture(t)
				tm = f.tm
				tm.cfg.SidecarFence, tm.cfg.LegacyPossible = gateTiming, true
				tm.fence.writer = lastWriter{site: "dc1", pods: []string{"lost"}}
				tm.noteWriteGrantLocked("dc1", "lost", holdOwnerHandoff, f.at.Add(-time.Minute))
				tm.SetFailoverStateRecorder(store)
				if err := tm.flushLastWriter(ctx); err != nil {
					t.Fatal(err)
				}
				a := f.prepared()
				if mode == "marker early" {
					path = legacyPathEarly
				}
				a.LegacyPaths = map[string]string{"dc1": path}
				f.restore(t, a)
				f.dc2.readOnly, f.dc2.superReadOnly = false, false
				if got := f.resolve(t); got != AttemptLanded {
					t.Fatalf("recovered marker as %s", got)
				}
			}
			tm.flushFailoverState(ctx, true)
			tm.detachedWork.Wait()
			if err := tm.flushLastWriter(ctx); err != nil {
				t.Fatal(err)
			}
			if g := tm.legacyGrant; g == nil || g.Path != path || g.Candidate != "dc2" {
				t.Fatalf("missing legacy label: %+v", g)
			}
			if tm.pendingGrantSite("") != "dc1" || !strings.Contains(store.raw, `"grants":[{"site":"dc1"`) {
				t.Fatalf("legacy promotion erased the unresolved grant: %s", store.raw)
			}
		})
	}
}

func TestReview436LostClear(t *testing.T) {
	for _, mode := range []string{"retry", "restart", "restart stop error"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f := newOpsFixture(t, "")
			f.tm.cfg.SidecarFence = gateTiming
			f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: "mysql-dc2-first"}
			f.tm.fence.writer = lastWriter{site: "dc1", pods: []string{"mysql-dc1"}}
			store := &grantRecoveryStore{}
			f.tm.SetFailoverStateRecorder(store)
			f.hold(false)
			f.fenced()
			if _, err := f.topo.ReadTargetServerUUID(ctx, f.ref); err != nil {
				t.Fatal(err)
			}
			promote := func() PromoteOutcome {
				t.Helper()
				out, err := f.topo.Promote(ctx, f.ref, opsRun(v1beta1.PlannedFailoverPhasePromoting))
				if err != nil || !out.MayHaveWritten {
					t.Errorf("lost reply forgotten: outcome=%+v err=%v sent=%v", out, err, f.tgt.statements())
				}
				return out
			}
			f.tgt.failStmt = map[string]error{"ro=OFF": errors.New("lost reply")}
			if got := promote(); got.Kind != PromoteUnconfirmed || !strings.Contains(store.raw, "mysql-dc2-first") {
				t.Fatal("missing durable grant after lost reply")
			}
			if mode == "retry" {
				f.src.sro = false
				if got := promote(); got.Reason != v1beta1.PlannedFailoverReasonSourceUnfenced {
					t.Fatalf("expected a source gate refusal: %+v", got)
				}
				return
			}
			f = newOpsFixture(t, "")
			f.tm.cfg.SidecarFence = gateTiming
			f.tm.sites[1].mysql = &opsIdentified{opsMySQL: f.tgt, host: "mysql-dc2-new"}
			f.tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: store.raw}, "", nil, FailoverRecord{})
			f.tm.SetFailoverStateRecorder(store)
			f.hold(false)
			f.fenced()
			if mode == "restart stop error" {
				f.tgt.failStmt = map[string]error{"stop": errors.New("lost stop reply")}
			}
			if got := promote(); got.Kind != PromoteUnconfirmed || !f.tgt.ro {
				t.Fatalf("released replacement: %+v", got)
			}
		})
	}
}

func TestTakenGrantWithdrawal(t *testing.T) {
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", db.hostname, holdOwnerHandoff, clk.Now())
	tm.observeWriterLocked("dc2", db.hostname, FailoverRecord{}, clk.Now())
	tm.observeWriterLocked("dc1", gatePod("dc1"), FailoverRecord{}, clk.Now())
	store := &grantRecoveryStore{}
	tm.SetFailoverStateRecorder(store)
	d, err := tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil)
	if err != nil {
		t.Fatal(err)
	}
	store.patch = func(LastWriterWrite) error { return errors.New("API outage") }
	d.withdraw()
	if tm.pendingGrantSite("") != "dc2" || tm.fence.unrecorded["dc2"].withdrawal == nil {
		t.Fatal("pending withdrawal hidden by earlier folded grant")
	}
	store.patch = nil
	if err := tm.flushLastWriter(t.Context()); err != nil || tm.pendingGrantSite("") != "" || strings.Contains(store.raw, `"grants"`) {
		t.Fatalf("failed to settle withdrawal: %v %s", err, store.raw)
	}
}
