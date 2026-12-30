package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
)

// The first clear succeeded and the dispatch guard refused the second.
// A replacement's read-only answer cannot retire the original grant.
func TestLegacyGrantDeadline(t *testing.T) {
	const old = "mysql-dc2-before"
	for _, tc := range []string{"gone", "listed", "UID changed", "no UID", "lookup error", "unnamed", "lost reply", "session open", "relisted during lift"} {
		t.Run(tc, func(t *testing.T) {
			tm, primary, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			peer.hostname, peer.superReadOnly = old, true
			if tc == "unnamed" {
				peer.hostname = ""
			}
			pod := ListedPod{Site: "dc2", Name: old, UID: "first"}
			if tc == "no UID" {
				pod.UID = ""
			}
			tm.NoteLegacyEvidence(LegacyEvidence{Evidence: true, Listed: []ListedPod{pod}})
			store := &grantRecoveryStore{}
			tm.SetFailoverStateRecorder(store)
			if tc == "lost reply" {
				peer.superReadOnlyErr = errors.New("lost reply")
			}
			guards := 0
			h := promoteHooks{
				granting: func(ctx context.Context, sess mysql.Session, check func(context.Context) error) (*grantDispatch, error) {
					return tm.targetPodGate(ctx, "dc2", holdOwnerHandoff, sess, check)
				},
				guard: func() error {
					guards++
					if guards == 2 {
						return errors.New("refused second clear")
					}
					return nil
				},
			}
			_, _, err := tm.failover.promoteVerifiedFrom(t.Context(), mysql.CheckerSession(peer), nil, "dc2", nil, PromotionStageReplicaReset, h)
			if err == nil || guards == 0 || !strings.Contains(store.raw, `"grants"`) {
				t.Fatalf("missing interrupted grant: guards=%d err=%v record=%s", guards, err, store.raw)
			}
			peer.hostname, peer.superReadOnly, peer.superReadOnlyErr = gatePod("dc2"), true, nil
			if tc == "UID changed" {
				pod.UID = "unrelated"
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{pod}})
			}
			current := []ListedPod{{Site: "dc2", Name: peer.hostname, UID: "second"}}
			if tc == "listed" {
				current = append(current, pod)
			}
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: current})
			calls := 0
			tm.SetPodGoneLookup(func(_ context.Context, name string) (bool, error) {
				if name != old {
					t.Fatalf("queried %s", name)
				}
				calls++
				if tc == "lookup error" {
					return false, context.DeadlineExceeded
				}
				return true, nil
			})
			if tc == "session open" {
				tm.attempt.restoreErr = errors.New("unresolved attempt")
			}
			mid := false
			if tc == "relisted during lift" {
				tm.simYield = func(where string) {
					if where == YieldPromotionMidForSim+":dc1" {
						mid = true
						tm.NoteLegacyEvidence(LegacyEvidence{Listed: append(current, pod)})
					}
				}
			}
			pollN(tm, 4)
			clk.Advance(2 * time.Minute)
			pollN(tm, 4)
			if mockWritable(peer) || !strings.Contains(store.raw, `"grants"`) || !tm.releaseCheck("dc1", time.Time{}).blocked() {
				t.Fatalf("lost exclusion: %s", store.raw)
			}
			if tc != "gone" {
				if mockWritable(primary) || tm.legacyReassert != nil || tc == "relisted during lift" && !mid {
					t.Fatalf("expected refusal, calls=%d mid=%t", calls, mid)
				}
				return
			}
			if !mockWritable(primary) || calls == 0 || !strings.Contains(logs.String(), "peers=dc2/"+old+" path=deadline") {
				t.Fatalf("missing labelled lift: calls=%d record=%s", calls, store.raw)
			}
			fg := newTestFG()
			rec := record.NewFakeRecorder(10)
			runner := &TopologyManagerRunner{logger: testLogger(), recorder: rec, managers: make(map[types.NamespacedName]*managedTopology)}
			runner.SetManagerForTest(types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}, tm)
			runner.emitKeyringPromotionEvents(fg, tm.buildSnapshot(nil))
			if events := legacyEvents(drainEvents(rec)); len(events) != 1 || !strings.Contains(events[0], "dc2/"+old) {
				t.Fatalf("missing Warning Event: %v", events)
			}
		})
	}
}

func TestLegacyGrantAcknowledgement(t *testing.T) {
	tm, _, db, clk := newGateTopologyManager(t)
	pollN(tm, 3)
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc2", Name: db.hostname, UID: "one"}}})
	store := &grantRecoveryStore{}
	tm.SetFailoverStateRecorder(store)
	start := func() (*grantDispatch, error) {
		return tm.targetPodGate(t.Context(), "dc2", holdOwnerHandoff, mysql.CheckerSession(db), nil)
	}
	first, err := start()
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	first.acknowledged()
	if err := tm.flushLastWriter(t.Context()); err != nil {
		t.Fatal(err)
	}
	raw := store.raw
	if !strings.Contains(raw, `"clearsAcknowledgedForUID":"one"`) {
		t.Fatalf("missing completion in %s", raw)
	}
	// An old lookup after the grant, but less than a full lease after
	// the last possible installation, cannot authorize a lift.
	tm.NoteLegacyEvidence(LegacyEvidence{Evidence: true})
	g := tm.fence.unrecorded["dc2"]
	k := podKey{"dc2", db.hostname}
	h := tm.beginEvidenceHoldLocked("dc2", g.at)
	deadline := fenceLeaseDeadline(clk.Now(), tm.maxTimingLocked())
	for _, early := range []bool{true, false} {
		at := deadline
		if early {
			at = at.Add(-time.Nanosecond)
		}
		tm.fence.podLookups = map[podKey]podLookupState{k: {uid: "one", token: h.token, gone: at}}
		after := tm.grantProofAfterLocked(grantCheck{site: "dc2", grant: g}, db.hostname)
		if tm.legacyPeerCoveredLocked(writerObligation{site: "dc2", pod: db.hostname, kind: grantWait, after: after}) == early {
			t.Fatalf("wrong legacy decision at %s, deadline %s", at, deadline)
		}
	}

	// Even a same-pod retry must invalidate a stored acknowledgement
	// before dispatch. A late reply from an earlier call cannot seal it.
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc2", Name: db.hostname, UID: "one"}}})
	store.patch = func(LastWriterWrite) error { return errors.New("API outage") }
	if _, err := start(); err == nil || store.raw != raw {
		t.Fatal("retried on an acknowledged grant without a successful patch")
	}
	store.patch = nil
	if _, err := start(); err != nil {
		t.Fatal(err)
	}
	first.acknowledged()
	if strings.Contains(store.raw, "clearsAcknowledged") || tm.fence.unrecorded["dc2"].clearsAcknowledged() {
		t.Fatal("reused the first sender's acknowledgement")
	}
	// Lose the second reply, then finish a third attempt. Its success
	// does not bound what could still be running on the second pin.
	third, err := start()
	if err != nil {
		t.Fatal(err)
	}
	third.acknowledged()
	if tm.fence.unrecorded["dc2"].clearsAcknowledged() {
		t.Fatal("retry hid a missing reply")
	}
}

func TestLegacyGrantForeignLookup(t *testing.T) {
	for _, gap := range []bool{false, true} {
		prev, _, _, clk := newGateTopologyManager(t)
		prev.fence.writer.foreign = true
		key := podKey{"dc2", "b"}
		prev.fence.podLookups = map[podKey]podLookupState{key: {uid: "old", gone: clk.Now(), token: "stale"}}
		prev.podLocked("dc2", "b", clk.Now()).goneAt = clk.Now()
		tm, _, _, _ := newGateTopologyManager(t)
		tm.restoreGrantLocked(lastWriterGrantJSON{Site: "dc2", Pod: "b", At: clk.Now()}, clk.Now())
		if gap {
			tm.carryLastWriter(prev)
		} else {
			tm.takeFenceGate(prev)
		}
		v := tm.fence.podLookups[key]
		if v.uid != "old" || !v.gone.IsZero() || v.token != "" || !tm.fence.pods["dc2"]["b"].goneAt.IsZero() {
			t.Fatalf("gap=%t: inherited absence for a foreign grant: %+v", gap, v)
		}
	}
}

// A name-only NotFound can start a witness's attestation timeout. Even
// when a later restore supplies a receipt it cannot authorize a lift.
func TestGrantAfterNameOnlyWitnessLookup(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		tm, _, _, clk := newGateTopologyManager(t)
		tm.SetFailoverStateRecorder(&grantRecoveryStore{})
		k := podKey{"dc1", "mysql-dc1-silent"}
		tm.observeSQL(k.site, mysql.IdentityProbe{Hostname: k.pod, ReadOnly: true}, clk.Now(), clk.Now())
		tm.beginEvidenceHoldLocked("dc2", clk.Now())
		calls := 0
		tm.podGone = func(_ context.Context, name string) (types.UID, bool, error) {
			if name != k.pod {
				t.Fatalf("unexpected lookup of %s", name)
			}
			calls++
			if conflict && calls == 1 {
				return "other", false, nil
			}
			return "", true, nil
		}
		if conflict {
			clk.Advance(time.Minute)
			tm.lookupGoneWitnessPods(t.Context())
		}
		clk.Advance(time.Minute)
		tm.lookupGoneWitnessPods(t.Context())
		v := tm.fence.podLookups[k]
		if tm.fence.pods[k.site][k.pod].goneAt.IsZero() || v.uid != "" || !v.gone.IsZero() || v.token != "" {
			t.Fatalf("expected only witness absence: %+v", v)
		}
		tm.NoteLegacyEvidence(LegacyEvidence{Evidence: true})
		tm.beginEvidenceHoldLocked(k.site, clk.Now())
		tm.restoreGrantLocked(lastWriterGrantJSON{Site: k.site, Pod: k.pod, At: clk.Now(), ClearsAcknowledgedForUID: "original"}, clk.Now())
		clk.Advance(3 * time.Minute)
		sql := writerObligation{site: k.site, pod: k.pod, kind: sqlWriter}
		grant := tm.grantObligationLocked(k.site, k.pod, tm.fence.unrecorded[k.site])
		if tm.legacyPeerCoveredLocked(sql) || tm.legacyPeerCoveredLocked(grant) {
			t.Fatal("name-only witness absence authorized a legacy release or grant")
		}
		before := calls
		tm.lookupGoneWitnessPods(t.Context())
		if tm.legacyPeerCoveredLocked(sql) == conflict || tm.legacyPeerCoveredLocked(grant) == conflict ||
			(calls > before) == conflict || tm.fence.podLookups[k].conflict != conflict {
			t.Fatalf("conflict=%v calls=%d state=%+v", conflict, calls, tm.fence.podLookups[k])
		}
	}
}
