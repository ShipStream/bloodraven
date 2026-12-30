package controller

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	v1beta1 "github.com/shipstream/bloodraven/api/v1beta1"
	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
	"github.com/shipstream/bloodraven/internal/state"
)

func grantProofFixture(t *testing.T) (*TopologyManager, *mockMySQL, *mockMySQL, *clock.FakeClock) {
	t.Helper()
	tm, a, b, clk := newGateTopologyManager(t)
	b.superReadOnly = true
	tm.sites[0].mysql = &grantProbeDB{mockMySQL: a, uuid: opsUUIDA}
	tm.sites[1].mysql = &grantProbeDB{mockMySQL: b, uuid: opsUUIDB}
	return tm, a, b, clk
}

func TestGrantProofWindows(t *testing.T) {
	for _, mode := range []string{"cold", "sender", "foreign SQL", "foreign token", "carry", "compacted"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, b, clk := grantProofFixture(t)
			start := clk.Now()
			raw := strings.Replace(grantGolden, `"pod":"b"`, `"pod":"`+b.hostname+`"`, 1)
			if mode == "cold" || mode == "sender" {
				raw = strings.Replace(raw, "11:00:00", "12:00:00", 1)
			}
			if mode == "cold" {
				tm.fence.createdAt = start
			}
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
			if strings.HasPrefix(mode, "foreign") || mode == "carry" {
				prev, _, _, _ := newGateTopologyManager(t)
				prev.fence.writer.foreign = true
				p := releaseProof{floorDone: true, mysqldGone: true, provenAt: start}
				p.setPod("sibling", releasePod{writable: true, probeStart: start}, start)
				prev.putReleaseProofLocked("dc2", p)
				if mode == "carry" {
					tm.carryLastWriter(prev)
				} else {
					tm.takeFenceGate(prev)
				}
				got := tm.fence.releaseProofs["dc2"]
				if got.floorDone || got.mysqldGone || !got.pods["sibling"].writable {
					t.Errorf("lost evidence or retained stale floor: %+v", got)
				}
				tm.noteReleaseProbeLocked("dc2", "sibling", start, false)
			}
			if mode == "compacted" {
				p := tm.fence.releaseProofs["dc2"]
				p.compactedUntil = start.Add(time.Minute)
				tm.putReleaseProofLocked("dc2", p)
			}
			store := &grantRecoveryStore{raw: raw}
			tm.SetFailoverStateRecorder(store)
			pollN(tm, 3)
			hold := tm.fence.holds["dc2"]
			if hold == nil {
				t.Fatal("missing hold")
			}
			echo := func() {
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: b.hostname, Protocol: sidecar.FenceProtocol, DemoteToken: hold.token, Fence: sidecar.FenceReport{State: sidecar.FenceStateFenced}})
			}
			clk.Advance(2 * time.Second)
			if mode != "foreign SQL" && mode != "carry" {
				echo()
			}
			pollN(tm, 1)
			if tm.pendingGrantSite("") != "dc2" || tm.fence.holds["dc2"] != hold || !strings.Contains(store.raw, `"grants"`) {
				t.Fatal("retired during the clear window")
			}
			clk.Advance(70 * time.Second)
			if mode != "foreign SQL" && mode != "carry" {
				// A token received early does not become fresh by waiting.
				tm.sites[1].mysql = &mockMySQL{hostname: "other", readOnly: true, superReadOnly: true}
				tm.driveProofs(t.Context())
				if tm.pendingGrantSite("") != "dc2" {
					t.Fatal("old token aged into proof")
				}
				clk.Advance(15 * time.Second)
				echo()
			}
			tm.driveProofs(t.Context())
			if tm.pendingGrantSite("") != "" {
				t.Fatal("fresh proof refused")
			}
		})
	}
}

func TestGrantProofFailedExpiry(t *testing.T) {
	for _, mode := range []string{"live", "cached", "unnamed", "silence", "permanent"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, b, clk := newGateTopologyManager(t)
			pollN(tm, 3)
			pod := "lost"
			if mode == "unnamed" {
				pod = ""
			}
			tm.noteWriteGrantLocked("dc2", pod, holdOwnerHandoff, clk.Now())
			witness := func() {
				clk.Advance(2 * time.Minute)
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
				tm.expireWritersLocked(clk.Now())
			}
			failed := "lost"
			if mode == "cached" {
				witness()
				failed = "sibling"
			}
			if mode != "silence" {
				podReport{site: "dc2", pod: failed, state: sidecar.FenceStateFailed}.ask(tm)
			}
			if mode == "permanent" {
				tm.noteEndedLocked("dc2", "lost", endedConfirmed, clk.Now())
			}
			witness()
			block := mode != "silence" && mode != "permanent"
			if (tm.pendingGrantSite("") != "") != block {
				t.Errorf("wrong exclusion, grant %+v", tm.fence.unrecorded["dc2"])
			}
			if _, err := tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(b), nil); (err != nil) != block {
				t.Errorf("target err=%v, want blocked=%t", err, block)
			}
		})
	}
}

func TestGrantProofReleases(t *testing.T) {
	tm, db, clk := newGateTopologyManagerN(t, 3)
	const lost = "mysql-dc2-lost"
	tm.noteWriteGrantLocked("dc2", lost, holdOwnerHandoff, clk.Now())
	db[1].hostname = "mysql-dc2-new"
	src, cand := catchUpOldPrimary(false), catchUpCandidate(catchUpBehind)
	opts := catchUpOpts()
	opts.OldPrimaries = []OldPrimary{{Site: "dc1", Checker: src.Checker()}, {Site: "dc2", Checker: db[1]}}
	opts.ObserveOldPrimary = func(site string, probe mysql.IdentityProbe, start, end time.Time) {
		tm.observeSQL(site, probe, start, end)
	}
	opts.ReleaseCheck = tm.releaseCheck
	tm.failover.SetCatchUpSleepForSim(func(context.Context, time.Duration) error { clk.Advance(time.Second); return nil })
	_, err := tm.failover.ExecuteWithOptions(t.Context(), cand.Checker(), nil, "dc3", opts)
	if err == nil || !db[1].superReadOnly {
		t.Fatal("expected catch-up refusal")
	}
	if !src.State().ReadOnly {
		t.Error("catch-up refusal released dc1 beside isolated dc2 grant")
	}
	if released, _ := releaseHandoff(t, tm, "dc1"); released {
		t.Error("handoff released dc1")
	}
	for _, skip := range []string{"", "dc2"} {
		h := tm.lockGrantHolder()
		b := h.checkReleaseLocked("dc1", time.Time{}, skip, true, nil, "dc2/mysql-dc2-new")
		h.fence.mu.Unlock()
		h.mu.RUnlock()
		if !b.blocked() || !slices.Contains(b.PendingProofs, "dc2/"+lost+": write grant open") {
			t.Errorf("release with skip %q: %+v", skip, b)
		}
	}
	tm.noteEndedLocked("dc2", lost, endedTerminated, clk.Now())
	if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
		t.Errorf("permanent end ignored: %+v", b)
	}
}

func TestGrantProofReturningDuringStore(t *testing.T) {
	for _, denied := range []bool{false, true} {
		tm, _, db, clk := newGateTopologyManager(t)
		pollN(tm, 3)
		const lost = "mysql-dc2-other"
		tm.noteWriteGrantLocked("dc2", lost, holdOwnerHandoff, clk.Now())
		clk.Advance(2 * time.Minute)
		sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
		tm.expireWritersLocked(clk.Now())
		if tm.pendingGrantSite("") != "" {
			t.Fatal("missing witnessed expiry")
		}
		var during string
		store := &grantRecoveryStore{}
		tm.SetFailoverStateRecorder(store)
		if err := tm.flushLastWriter(t.Context()); err != nil {
			t.Fatal(err)
		}
		store.patch = func(w LastWriterWrite) error {
			if during == "" {
				during = w.Value
				podReport{site: "dc2", pod: lost, state: sidecar.FenceStateWritable}.ask(tm)
			} else if denied {
				return errors.New("no cleanup")
			}
			return nil
		}
		h := promoteHooks{granting: func(ctx context.Context, s mysql.Session, check func(context.Context) error) (*grantDispatch, error) {
			return tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, s, check)
		}}
		_, _, err := tm.failover.promoteVerifiedFrom(t.Context(), mysql.CheckerSession(db), nil, "dc2", nil, PromotionStageReplicaReset, h)
		if err == nil || !db.readOnly || tm.pendingGrantSite("") != "dc2" {
			t.Errorf("returning grant was lost: %v, %s", err, store.raw)
		}
		for _, raw := range []string{during, store.raw} {
			next, _, repl, _ := newGateTopologyManager(t)
			next.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "", nil, FailoverRecord{})
			if _, err := next.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(repl), nil); err == nil {
				t.Errorf("restart forgot old pod: %s", raw)
			}
		}
		store.patch = nil
		if err := tm.flushLastWriter(t.Context()); err != nil || tm.pendingGrantSite("") != "dc2" {
			t.Errorf("grant did not reopen after cleanup: %v %s", err, store.raw)
		}
	}
}

func TestGrantProofUnknown(t *testing.T) {
	for _, mode := range []string{"unreadable", "active", "sibling", "unlisted", "becomes active", "admin", "active admin"} {
		t.Run(mode, func(t *testing.T) {
			tm, a, b, clk := grantProofFixture(t)
			raw := strings.Replace(grantGolden, `"site":"dc2","pod":"b"`, `"site":"dc1","pod":""`, 1)
			if mode == "unreadable" {
				raw = "{"
			}
			if mode == "becomes active" || mode == "admin" {
				raw = strings.Replace(grantGolden, `"pod":"b"`, `"pod":""`, 1)
			}
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: raw}, "u", nil, FailoverRecord{})
			store := &grantRecoveryStore{raw: raw}
			tm.SetFailoverStateRecorder(store)
			list := []ListedPod{{Site: "dc1", Name: a.hostname}, {Site: "dc2", Name: b.hostname}}
			if mode == "sibling" {
				list = append(list, ListedPod{Site: "dc1", Name: "lost"})
			}
			if mode == "admin" {
				list = []ListedPod{{Site: "dc1", Name: a.hostname}, {Site: "dc2", Name: "lost"}}
				b.err = errors.New("unreachable")
			}
			if mode == "active admin" {
				list = append(list, ListedPod{Site: "dc1", Name: "old-a"}, ListedPod{Site: "dc1", Name: "old-b"})
			}
			if mode != "unlisted" {
				tm.listGrantPods = func(context.Context) (types.UID, []ListedPod, error) {
					return "u", list, nil
				}
			}
			for i := range 130 {
				clk.Advance(time.Second)
				if mode != "unlisted" {
					listClearPods(tm, list...)
				}
				if mode != "admin" && mode != "active admin" {
					sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
					sidecarAsks(tm, "dc2", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateFenced})
				}
				if mode == "sibling" {
					podReport{site: "dc1", pod: "lost", state: sidecar.FenceStateReadOnly}.ask(tm)
				}
				pollN(tm, 1)
				if mode == "becomes active" && i == 4 {
					if tm.fence.holds["dc2"] == nil {
						t.Fatal("no hold")
					}
					tm.mu.Lock()
					tm.sites[0].state, tm.sites[1].state = state.StateReadOnly, state.StateWritable
					tm.sites[1].writablePod, tm.sites[1].lastAnswerWritable = b.hostname, true
					tm.mu.Unlock()
					answer := tm.SidecarActiveSite(nil)
					if _, demoted := answer.DemotionOf("dc2"); demoted {
						t.Fatal("unnamed grant demotes the new active primary")
					}
					if answer.ActiveSite != "" || answer.ActivePod != "" {
						t.Fatalf("named the new writer before it was stored: %+v", answer)
					}
					if tm.pendingGrantSite("") != "dc2" || !strings.Contains(store.raw, `"grants"`) {
						t.Fatal("ending the demotion retired the unnamed grant")
					}
					tm.mu.RLock()
					tm.fence.mu.Lock()
					sibling := tm.checkGrantLocked("dc2", "mysql-dc2-other", clk.Now())
					other := tm.checkGrantLocked("dc1", a.hostname, clk.Now())
					tm.fence.mu.Unlock()
					tm.mu.RUnlock()
					if sibling == nil || other == nil || !tm.releaseCheck("dc1", time.Time{}).blocked() {
						t.Fatalf("unnamed grant no longer excludes other writers: sibling=%v other=%v", sibling, other)
					}
					tm.beginOperatorFenceHold("dc2")
					if _, demoted := tm.SidecarActiveSite(nil).DemotionOf("dc2"); !demoted {
						t.Fatal("the active exemption withdrew an operation's own hold")
					}
					return
				}
			}
			if mode == "admin" {
				req := confirmPodGoneRequest{Site: "dc2", Pod: "lost"}
				if st, msg := tm.confirmPodGone(t.Context(), "admin", req); st != podGoneDone {
					t.Fatalf("admin confirmation refused: %v %s", st, msg)
				}
				pollN(tm, 3)
				if !strings.Contains(store.raw, `"grants"`) {
					t.Fatal("one named confirmation vouched for unheard pods")
				}
				clk.Advance(time.Minute)
				sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
				pollN(tm, 3)
			}
			if mode == "active admin" {
				for _, name := range []string{"old-a", "old-b"} {
					if !strings.Contains(store.raw, `"grants"`) {
						t.Fatalf("released before confirmation of %s", name)
					}
					req := confirmPodGoneRequest{Site: "dc1", Pod: name}
					if st, msg := tm.confirmPodGone(t.Context(), name, req); st != podGoneDone {
						t.Fatalf("confirmation of sibling %s: %s", name, msg)
					}
					pollN(tm, 1)
				}
				j, err := decodeLastWriter(store.raw)
				if err != nil || len(j.Grants) == 0 {
					t.Fatalf("named confirmations vouched for unheard siblings: %s", store.raw)
				}
				req := confirmPodGoneRequest{Site: "dc1", Survivor: "not-the-primary", Record: j.Generation}
				if st, _ := tm.confirmPodGone(t.Context(), "wrong", req); st != podGoneRefused {
					t.Fatal("accepted the wrong survivor")
				}
				req.Survivor = a.hostname
				if st, msg := tm.confirmPodGone(t.Context(), "all-but-survivor", req); st != podGoneDone {
					t.Fatalf("explicit confirmation refused: %s", msg)
				}
			}
			want := mode == "sibling" || mode == "unlisted"
			if strings.Contains(store.raw, `"grants"`) != want {
				t.Fatalf("want pending %t: %s", want, store.raw)
			}
			if _, ok := tm.SidecarActiveSite(nil).DemotionOf("dc1"); ok {
				t.Error("active primary was demoted")
			}
		})
	}
}

func TestGrantProofDurableEnd(t *testing.T) {
	for _, mode := range []string{"fold", "missing", "attempted", "unrelated", "expired"} {
		t.Run(mode, func(t *testing.T) {
			tm, _, _, clk := newGateTopologyManager(t)
			tm.restoreLastWriter(map[string]string{v1beta1.LastWriterAnnotation: grantGolden}, "u", nil, FailoverRecord{})
			store := &grantRecoveryStore{raw: grantGolden}
			tm.SetFailoverStateRecorder(store)
			req := confirmPodGoneRequest{Site: "dc2", Pod: "b"}
			if mode == "expired" {
				clk.Advance(2 * time.Minute)
				tm.noteEndedLocked("dc2", "b", endedLeaseExpired, clk.Now())
				tm.expireWritersLocked(clk.Now())
				if st, msg := tm.confirmPodGone(t.Context(), "expiry", req); st != podGoneDone || strings.Contains(store.raw, `"grants"`) {
					t.Fatalf("stored grant cannot be removed: %s", msg)
				}
				return
			}
			tm.noteEndedLocked("dc2", "b", endedTerminated, clk.Now())
			tm.observeWriterLocked("dc2", "replacement", FailoverRecord{}, clk.Now())
			if mode == "missing" {
				delete(tm.fence.unrecorded, "dc2")
			}
			if mode == "attempted" || mode == "unrelated" {
				tm.fence.writer.stored = grantGoldenBase + "}"
				store.raw = tm.fence.writer.stored
				attempt := grantGolden
				if mode == "unrelated" {
					attempt = strings.Replace(attempt, `"pod":"b"`, `"pod":"other"`, 1)
				}
				tm.fence.writer.attempted = []writerAttempt{{value: attempt, unknown: true}}
			}
			want := mode == "unrelated"
			if tm.endAcknowledgedLocked("dc2", "b") != want || tm.podGoneStoredLocked(req) != want {
				t.Errorf("wrong acknowledgement before CAS: want %t", want)
			}
			if err := tm.flushLastWriter(t.Context()); err != nil || !tm.endAcknowledgedLocked("dc2", "b") || !tm.podGoneStoredLocked(req) {
				t.Fatalf("missing durable exit: %v", err)
			}
		})
	}
}

type slowGrantPin struct {
	*grantProbeDB
	entered, release chan struct{}
}

func (s *slowGrantPin) PinSession(ctx context.Context) (mysql.Session, error) {
	close(s.entered)
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return nil, errors.New("pin unavailable")
}

type asyncGrantStore struct{ *grantRecoveryStore }

func (*asyncGrantStore) SynchronousLastWriterWrites() bool { return false }

func TestGrantProofNonblocking(t *testing.T) {
	tm, _, b, clk := grantProofFixture(t)
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", b.hostname, holdOwnerHandoff, clk.Now())
	tm.SetFailoverStateRecorder(&asyncGrantStore{&grantRecoveryStore{}})
	s := &slowGrantPin{tm.sites[1].mysql.(*grantProbeDB), make(chan struct{}), make(chan struct{})}
	tm.sites[1].mysql = s
	tm.driveProofs(t.Context())
	tm.detachedWork.Wait() // first pass only installs the hold
	clk.Advance(time.Minute)
	done := make(chan struct{})
	go func() { tm.driveProofs(t.Context()); close(done) }()
	defer func() { close(s.release); <-done; tm.detachedWork.Wait() }()
	select {
	case <-s.entered:
	case <-time.After(time.Second):
		t.Fatal("no proof attempted")
	}
	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Error("blocked the poll on SQL")
	}
}

func TestGrantProofRemedies(t *testing.T) {
	tm, _, b, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	var logs bytes.Buffer
	tm.logger = slog.New(slog.NewTextHandler(&logs, nil))
	g := tm.noteWriteGrantLocked("dc2", b.hostname, "", clk.Now())
	g.withdrawal = &grantWithdrawal{}
	tm.fence.unrecorded["dc2"] = g
	if why := tm.blockedByGrantLocked(); strings.Contains(why, "()") || !strings.Contains(logs.String(), "patch") {
		t.Errorf("wrong remedy: %q %s", why, logs.String())
	}
	b.readOnly = false
	tm.fence.writer.foreign = true
	if ok, _ := tm.bindWritableResume(t.Context(), PlannedRunRef{Target: "dc2"}, mysql.CheckerSession(b)); ok || strings.Contains(logs.String(), "disagrees with the write grant") {
		t.Errorf("false identity disagreement: %s", logs.String())
	}
}

func TestGrantProofReturnBetweenClears(t *testing.T) {
	tm, _, b, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	tm.noteWriteGrantLocked("dc2", "lost", holdOwnerHandoff, clk.Now())
	clk.Advance(2 * time.Minute)
	sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
	tm.expireWritersLocked(clk.Now())
	store := &grantRecoveryStore{}
	tm.SetFailoverStateRecorder(store)
	h := promoteHooks{
		granting: func(ctx context.Context, s mysql.Session, check func(context.Context) error) (*grantDispatch, error) {
			return tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, s, check)
		},
		checkClear: func() error { return tm.checkTargetClear("dc2") },
		before: func(stage promoteMemoStage) {
			if stage == promoteMemoROClearSent {
				podReport{site: "dc2", pod: "lost", state: sidecar.FenceStateWritable}.ask(tm)
			}
		},
	}
	_, _, err := tm.failover.promoteVerifiedFrom(t.Context(), mysql.CheckerSession(b), nil, "dc2", nil, PromotionStageReplicaReset, h)
	if err == nil || !b.readOnly || !strings.Contains(store.raw, "lost") || !strings.Contains(store.raw, b.hostname) {
		t.Fatalf("released beside lost pod: %v %s", err, store.raw)
	}
}
