package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// Inline like DST, with independently faultable grant and cleanup writes.
type grantRecoveryStore struct {
	LastWriterRecorder
	raw    string
	writes int
	patch  func(LastWriterWrite) error
}

func (s *grantRecoveryStore) SynchronousLastWriterWrites() bool { return true }
func (s *grantRecoveryStore) RecordLastWriter(_ context.Context, _ FailoverRecord, w LastWriterWrite) (error, error) {
	s.writes++
	if s.patch != nil {
		if err := s.patch(w); err != nil {
			return err, nil
		}
	}
	if !w.accepts(s.raw, s.raw != "") {
		return errLastWriterForeign, nil
	}
	s.raw = w.Value
	return nil, nil
}

func TestWriteGrantWithdrawalRetry(t *testing.T) {
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	store := &grantRecoveryStore{}
	store.patch = func(w LastWriterWrite) error {
		if strings.Contains(w.Value, `"grants"`) {
			store.raw = w.Value
		}
		return errors.New("API outage")
	}
	tm.SetFailoverStateRecorder(store)
	if _, err := tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil); err == nil {
		t.Fatal("missing lost reply")
	}
	if tm.pendingGrantSite("") != "dc2" || !strings.Contains(store.raw, `"grants"`) {
		t.Fatal("lost reply and failed cleanup released exclusion before CAS")
	}
	store.patch = nil
	clk.Advance(10 * time.Second)
	pollN(tm, 2)
	if tm.pendingGrantSite("") != "" || strings.Contains(store.raw, `"grants"`) {
		t.Fatal("withdrawal not retried")
	}
}

func TestWriteGrantRefusalRestoresContact(t *testing.T) {
	for _, name := range []string{gatePod("dc2"), strings.Repeat("x", maxPodHostnameLen)} {
		t.Run(name, func(t *testing.T) {
			tm, _, db, clk := newGateTopologyManager(t)
			pollN(tm, 3)
			db.hostname = name
			clk.Advance(time.Second)
			var logs bytes.Buffer
			tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
			store := &grantRecoveryStore{patch: func(LastWriterWrite) error {
				return apierrors.NewForbidden(schema.GroupResource{}, "fg", errors.New("denied"))
			}}
			tm.SetFailoverStateRecorder(store)
			if _, err := tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil); err == nil {
				t.Fatal("expected refusal")
			}
			if tm.fence.writer.mustStore || !tm.fence.unaddressedAt["dc2"].IsZero() || !tm.fence.pods["dc2"][gatePod("dc2")].grantedAt.IsZero() {
				t.Errorf("refusal left a grant timestamp or mustStore: %v %v", tm.fence.writer.mustStore, tm.fence.unaddressedAt)
			}
			if !strings.Contains(logs.String(), `msg="write grant held before the clears"`) {
				t.Errorf("missing neutral refusal: %s", logs.String())
			}
		})
	}
}

func TestWriteGrantRechecksSiblings(t *testing.T) {
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	tm.fence.writer = lastWriter{site: "dc2", pods: []string{"other"}}
	tm.noteEndedLocked("dc2", "other", endedLeaseExpired, clk.Now())
	store := &grantRecoveryStore{}
	store.patch = func(w LastWriterWrite) error {
		if strings.Contains(w.Value, `"grants"`) {
			podReport{site: "dc2", pod: "other", state: sidecar.FenceStateWritable}.ask(tm)
		}
		return nil
	}
	tm.SetFailoverStateRecorder(store)
	if _, err := tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil); err == nil || strings.Contains(store.raw, `"grants"`) {
		t.Fatalf("grant survived a returning sibling: %v %s", err, store.raw)
	}
}

func TestWriteGrantNoWithdrawalAfterDispatch(t *testing.T) {
	for _, mode := range []string{"before SRO", "SRO lost reply", "guard before RO"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, db, _ := newGateTopologyManager(t)
			pollN(tm, 3)
			store := &grantRecoveryStore{}
			tm.SetFailoverStateRecorder(store)
			lost := errors.New("lost")
			if mode == "SRO lost reply" {
				db.superReadOnlyErr = lost
			}
			guard := 0
			h := promoteHooks{guard: func() error {
				guard++
				if mode == "before SRO" || (guard == 2 && mode == "guard before RO") {
					return lost
				}
				return nil
			},
				granting: func(ctx context.Context, s mysql.Session, check func(context.Context) error) (*grantDispatch, error) {
					return tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, s, check)
				}}
			_, _, err := tm.failover.promoteVerifiedFrom(t.Context(), mysql.CheckerSession(db), nil, "dc2", nil, PromotionStageReplicaReset, h)
			if err == nil {
				t.Fatal("expected refusal")
			}
			restarted, _, _, _ := newGateTopologyManager(t)
			restarted.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: store.raw}, "", nil, FailoverRecord{})
			if want := mode != "before SRO"; (restarted.pendingGrantSite("") != "") != want {
				t.Errorf("restored grant want %t, stored %s", want, store.raw)
			}
		})
	}
}

func TestWriteGrantReplacedManager(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"unknown", strings.Replace(grantGolden, `"pod":"b"`, `"pod":""`, 1)}, {"unreadable", "{"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev, _, _, _ := newGateTopologyManager(t)
			sidecarAsks(prev, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			prev.fence.writer.foreign = true
			tm, _, _, clk := newGateTopologyManager(t)
			tm.fence.createdAt = clk.Now()
			prev.noteEndedLocked("dc2", "other", endedLeaseExpired, clk.Now())
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: tc.raw}, "u", nil, writerRecord(1, "dc1", clk.Now()))
			tm.takeFenceGate(prev)
			if tm.endedLocked("dc2", "other") {
				t.Error("stale end under unnamed grant")
			}
			tm.expireWritersLocked(clk.Now())
			if tm.pendingGrantSite("") != "dc2" || tm.fence.unaddressedAt["dc2"].Before(clk.Now()) {
				t.Errorf("lost restore floor: %v", tm.fence.unaddressedAt)
			}
			tm.fence.sqlIdentified = map[string]bool{"dc2": true}
			if tm.writersExcludedLocked("dc2", "replacement", "", "", clk.Now()).ok {
				t.Error("replacement admitted during lease")
			}
			clk.Advance(2 * time.Minute)
			sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateReadOnly})
			if !tm.writersExcludedLocked("dc2", "replacement", "", "", clk.Now()).ok {
				t.Error("witness never excluded unknown pod")
			}
		})
	}
	t.Run("settled", func(t *testing.T) {
		prev, _, _, clk := newGateTopologyManager(t)
		prev.fence.writer.foreign = true
		prev.noteWriteGrantLocked("dc2", "b", holdOwnerHandoff, clk.Now())
		tm, _, _, _ := newGateTopologyManager(t)
		tm.fence.writer = lastWriter{site: "dc2", pods: []string{"b"}}
		tm.takeFenceGate(prev)
		if len(tm.fence.unrecorded) > 0 {
			t.Error("resurrected settled grant")
		}
	})
	t.Run("spec edit", func(t *testing.T) {
		prev, _, _, clk := newGateTopologyManager(t)
		prev.fence.createdAt = clk.Now()
		ann := map[string]string{v1beta1.LastWriterAnnotation: grantGolden}
		prev.restoreLastWriter(ann, "u", nil, FailoverRecord{})
		before := prev.fence.pods["dc2"]["b"].heard
		next, _, _, c := newGateTopologyManager(t)
		c.Advance(20 * time.Second)
		next.fence.createdAt = c.Now()
		next.restoreLastWriter(ann, "u", nil, FailoverRecord{})
		next.takeFenceGate(prev)
		if got := next.fence.pods["dc2"]["b"].heard; !got.Equal(before) {
			t.Errorf("timer reset from %s to %s", before, got)
		}
	})
}

func TestWriteGrantConfirmationAndRepair(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: grantGolden}, "u", nil, FailoverRecord{})
	tm.SetFailoverStateRecorder(&grantRecoveryStore{raw: grantGolden})
	if err := tm.writerAdmits(t.Context(), "dc1", "a"); err == nil {
		t.Error("repair admitted beside lost target")
	}
	tm.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
	req := confirmPodGoneRequest{Site: "dc2", Pod: "b"}
	if tm.podGoneStoredLocked(req) {
		t.Error("confirmation outpaced grant removal")
	}
	if err := tm.flushLastWriter(t.Context()); err != nil || !tm.podGoneStoredLocked(req) {
		t.Errorf("stored removal not honored: %v", err)
	}
}

func TestWriteGrantEarlyDeferral(t *testing.T) {
	tm, _, _, db := handoffTM(t)
	tm.bootstrapCfg.ReplUser = "repl"
	db.replicaStatusVal = &mysql.ReplicaStatus{SourceHost: "mysql-dc1", IORunning: true, SQLRunning: true}
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", "lost", holdOwnerHandoff, tm.clock.Now())
	tm.ApplyUpdate = func(context.Context, string) error { t.Error("applied while blocked"); return nil }
	tm.SetSpecDriftSites([]string{"dc1"})
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	rec := record.NewFakeRecorder(20)
	tm.SetAttemptEvents(rec, failoverStateFG())
	for range 3 {
		if tm.startUpdate(t.Context()) {
			t.Error("started updater before deferring")
		}
		tm.WaitOrderedUpdateIdleForSim()
	}
	if n := strings.Count(logs.String(), "maintenance deferred"); n != 1 {
		t.Errorf("deferral logs %d", n)
	}
	if len(rec.Events) != 1 {
		t.Errorf("warnings %d", len(rec.Events))
	}
}

func TestWriteGrantHandoffRefusalStopsRoll(t *testing.T) {
	tm, uc, _, _ := handoffTM(t)
	pollN(tm, 3)
	src, candidate := handoffServers()
	applied, preflushed := false, false
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := uc.ExecuteTargets(ctx, UpdateTarget{Name: "dc1", Host: "primary-internal", Checker: src, Drifted: true,
		PreflushRestore: func(context.Context) (mysql.DirtyPageRestore, error) {
			preflushed = true
			return preflushConfigured, nil
		}},
		[]UpdateTarget{{Name: "dc2", Host: "standby-internal", Checker: candidate.Checker(), Promotable: true, ExpectedSource: "primary-internal"}},
		func(context.Context, string) error { applied = true; return nil },
		func(target, gtid string) error {
			tm.mu.Lock()
			tm.getSite(target).writablePod = "other"
			tm.mu.Unlock()
			return tm.recordHandoffPromotion(ctx, "dc1", target, gtid)
		})
	if err == nil || applied || preflushed || src.ReplicationSourceSet || !tm.heldSite("dc1") || tm.pendingGrantSite("") != "dc2" {
		t.Fatalf("err=%v applied=%v preflush=%v repointed=%v hold=%v grant=%q", err, applied, preflushed, src.ReplicationSourceSet, tm.heldSite("dc1"), tm.pendingGrantSite(""))
	}
}

// Production-style asynchronous cleanup, where the grant patch can
// finish after even its caller's deadline.
type lateGrantStore struct {
	LastWriterRecorder
	release chan struct{}
	stored  string
}

func (s *lateGrantStore) RecordLastWriter(ctx context.Context, _ FailoverRecord, w LastWriterWrite) (error, error) {
	if strings.Contains(w.Value, `"grants"`) {
		<-ctx.Done()
		<-s.release
	}
	s.stored = w.Value
	return nil, nil
}

func TestWriteGrantLateStore(t *testing.T) {
	tm, _, db, _ := newGateTopologyManager(t)
	pollN(tm, 3)
	store := &lateGrantStore{release: make(chan struct{})}
	tm.SetFailoverStateRecorder(store)
	_, err := tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil)
	pending := tm.pendingGrantSite("")
	close(store.release)
	tm.detachedWork.Wait()
	if err == nil || pending != "dc2" || tm.pendingGrantSite("") != "" || strings.Contains(store.stored, `"grants"`) {
		t.Errorf("late store err %v, pending %q, final %s", err, pending, store.stored)
	}
}

// The last poll saw a fenced target. Its pinned session can now see
// a writable server, or a different server with the same pod name.
type grantProbeDB struct {
	*mockMySQL
	uuid string
	pin  *grantProbeDB
}

func (d *grantProbeDB) ReadGTIDSnapshot(context.Context) (mysql.GTIDSnapshot, error) {
	return mysql.GTIDSnapshot{ServerUUID: d.uuid}, nil
}
func (d *grantProbeDB) PinSession(context.Context) (mysql.Session, error) {
	if d.pin != nil {
		return mysql.CheckerSession(d.pin), nil
	}
	return mysql.CheckerSession(d), nil
}

func TestWriteGrantPinnedProof(t *testing.T) {
	for _, mode := range []string{"writable", "wrong UUID", "no super fence", "active changed", "authority busy", "fenced"} {
		t.Run(mode, func(t *testing.T) {
			tm, a, b, clk := newGateTopologyManager(t)
			b.superReadOnly = true
			active := &grantProbeDB{mockMySQL: a, uuid: opsUUIDA}
			pin := &grantProbeDB{mockMySQL: &mockMySQL{hostname: b.hostname, readOnly: true, superReadOnly: true}, uuid: opsUUIDB}
			tm.getSite("dc1").mysql = active
			tm.getSite("dc2").mysql = &grantProbeDB{mockMySQL: b, uuid: opsUUIDB, pin: pin}
			switch mode {
			case "writable":
				pin.readOnly, pin.superReadOnly = false, false
			case "wrong UUID":
				pin.uuid = opsUUIDA
			case "no super fence":
				pin.superReadOnly = false
			case "active changed":
				active.pin = &grantProbeDB{mockMySQL: &mockMySQL{hostname: "other"}, uuid: opsUUIDA}
			}
			pollN(tm, 3)
			tm.noteWriteGrantLocked("dc2", gatePod("dc2"), holdOwnerHandoff, clk.Now().Add(-time.Hour))
			tm.SetFailoverStateRecorder(&grantRecoveryStore{})
			if mode == "authority busy" {
				tm.deploymentChanging++
			}
			for range 6 {
				clk.Advance(10 * time.Second)
				pollN(tm, 1)
			}
			if got := tm.pendingGrantSite(""); (got == "") != (mode == "fenced") {
				t.Errorf("pending site %q", got)
			}
		})
	}
}

// Exercise the two halves together. Restore the actual bytes left by a
// lost grant reply and denied withdrawal. A second outage during retirement
// must leave the hold and grant intact and must not hammer the API.
func TestWriteGrantLostWithdrawalRestart(t *testing.T) {
	old, _, db, _ := newGateTopologyManager(t)
	pollN(old, 3)
	store := &grantRecoveryStore{}
	store.patch = func(w LastWriterWrite) error {
		if strings.Contains(w.Value, `"grants"`) {
			store.raw = w.Value
		}
		return errors.New("API unavailable")
	}
	old.SetFailoverStateRecorder(store)
	if _, err := old.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil); err == nil {
		t.Fatal("grant reply should have been lost")
	}
	tm, a, b, clk := newGateTopologyManager(t)
	b.superReadOnly = true
	tm.getSite("dc1").mysql = &grantProbeDB{mockMySQL: a, uuid: opsUUIDA}
	tm.getSite("dc2").mysql = &grantProbeDB{mockMySQL: b, uuid: opsUUIDB}
	tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: store.raw}, "", nil, FailoverRecord{})
	tm.SetFailoverStateRecorder(store)
	pollN(tm, 3)
	hold := tm.fence.holds["dc2"]
	if hold == nil || hold.owner != "" || !hold.evidence {
		t.Fatalf("missing hold after restart: %+v", hold)
	}
	// A sidecar clear window longer than the grant's own bound wins.
	tm.fence.peerClearsUntil = map[string]time.Time{"dc2": clk.Now().Add(time.Minute)}
	attempts := 0
	store.patch = func(w LastWriterWrite) error {
		if !strings.Contains(w.Value, `"grants"`) {
			attempts++
			return apierrors.NewForbidden(schema.GroupResource{}, "fg", errors.New("denied"))
		}
		return nil
	}
	clk.Advance(50 * time.Second)
	pollN(tm, 1)
	if attempts != 0 {
		t.Fatal("peer clear window still open")
	}
	clk.Advance(11 * time.Second)
	pollN(tm, 5)
	if attempts != 1 || tm.fence.holds["dc2"] != hold || tm.pendingGrantSite("") != "dc2" {
		t.Fatalf("after denial, got %d retirement attempts and hold %v", attempts, tm.fence.holds["dc2"])
	}
	store.patch = nil
	clk.Advance(time.Minute)
	pollN(tm, 1)
	j, err := decodeLastWriter(store.raw)
	if err != nil || j.Site != "dc1" || len(j.Pods) != 1 || j.Pods[0].Pod != a.hostname || len(j.Grants) != 0 || tm.pendingGrantSite("") != "" || tm.fence.holds["dc2"] != nil {
		t.Fatalf("retirement did not settle: %s %v", store.raw, err)
	}
}
