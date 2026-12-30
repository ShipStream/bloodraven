package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"

	"github.com/shipstream/bloodraven/internal/clock"
	"github.com/shipstream/bloodraven/internal/mysql"
	"github.com/shipstream/bloodraven/internal/sidecar"
)

// A demotion owned only by evidence needs the whole witness population
// too. Only one of dc1's pods still reports. Its old pod was deleted
// without a termination report after the demotion.
func TestWriterProof_GoneWitness(t *testing.T) {
	tm, _, _, clk := newGateTopologyManager(t)
	const old = "mysql-dc1-silent"
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc1", Name: old, UID: "first"}}})
	tm.observeSQL("dc1", mysql.IdentityProbe{Hostname: old, ReadOnly: true}, clk.Now(), clk.Now())
	tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: "mysql-dc2-old"}, clk.Now(), clk.Now())
	pollN(tm, 3)
	clk.Advance(2 * time.Minute)
	tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{{Site: "dc1", Name: gatePod("dc1"), UID: "next"}}})
	calls := 0
	tm.SetPodGoneLookup(func(_ context.Context, name string) (bool, error) {
		if name != old {
			t.Fatalf("unexpected lookup of %s", name)
		}
		calls++
		return true, nil
	})
	tick := func() {
		sidecarAsks(tm, "dc1", time.Hour, sidecar.FenceReport{State: sidecar.FenceStateWritable})
		pollN(tm, 2)
	}
	tick()
	if calls != 1 || len(tm.fence.intent.members) > 0 || !tm.releaseCheck("dc1", time.Time{}).blocked() {
		t.Fatalf("want one lookup on a hold alone, still waiting for TTL, calls=%d", calls)
	}
	clk.Advance(gateTiming.AttestationTTL() - time.Nanosecond)
	tick()
	if !tm.releaseCheck("dc1", time.Time{}).blocked() {
		t.Fatal("released while the old witness's attestations could still stand")
	}
	clk.Advance(time.Minute)
	tick()
	if b := tm.releaseCheck("dc1", time.Time{}); b.blocked() {
		t.Fatalf("successor cannot vouch after TTL: %+v", b)
	}
}

func TestWriterProof_LegacyGone(t *testing.T) {
	const old = "mysql-dc2-before"
	for _, tc := range []string{
		"gone", "listed", "terminating", "API error", "wrong UID", "no UID",
		"identity changed", "relisted during GET", "replacement during GET", "no witness",
		"failure", "renewed", "new writable read", "writable during lift", "anonymous writer",
	} {
		t.Run(tc, func(t *testing.T) {
			tm, primary, peer, logs := fencedPrimaryAfterOutage(t, "dc1")
			clk := tm.clock.(*clock.FakeClock)
			peer.superReadOnly = true
			tm.fence.createdAt = clk.Now()
			pod := ListedPod{Site: "dc2", Name: old, UID: "before"}
			if tc == "no UID" {
				pod.UID = ""
			}
			tm.NoteLegacyEvidence(LegacyEvidence{Evidence: tc != "no witness", Listed: []ListedPod{pod}})
			observe := func() { tm.observeSQL("dc2", mysql.IdentityProbe{Hostname: old}, clk.Now(), clk.Now()) }
			observe()
			if tc == "anonymous writer" {
				tm.observeSQL("dc2", mysql.IdentityProbe{}, clk.Now(), clk.Now())
			}
			if tc == "identity changed" {
				pod.UID = "other"
				tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{pod}})
			}
			current := []ListedPod{{Site: "dc2", Name: gatePod("dc2"), UID: "replacement"}}
			if tc == "listed" || tc == "terminating" {
				pod.Ending = tc == "terminating"
				current = append(current, pod)
			}
			tm.NoteLegacyEvidence(LegacyEvidence{Listed: current})
			if tc == "failure" {
				tm.SidecarActiveSite(&sidecar.SidecarReport{Site: "dc2", Pod: old, Protocol: sidecar.FenceProtocol, Fence: sidecar.FenceReport{State: sidecar.FenceStateFailed}})
			}
			calls := 0
			tm.SetPodGoneLookup(func(_ context.Context, name string) (bool, error) {
				if name != old {
					if tc == "no witness" && name == gatePod("dc1") {
						return false, nil
					}
					t.Fatalf("unexpected lookup of %s", name)
				}
				calls++
				err := apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, old)
				err.ErrStatus.Details.UID = "before"
				switch tc {
				case "API error":
					return false, context.DeadlineExceeded
				case "wrong UID":
					err.ErrStatus.Details.UID = "wrong"
				case "relisted during GET":
					tm.NoteLegacyEvidence(LegacyEvidence{Listed: []ListedPod{pod}})
				}
				return false, err
			})
			if tc == "replacement during GET" {
				tm.podGone = func(context.Context, string) (types.UID, bool, error) {
					calls++
					if calls == 1 {
						return "other", false, nil
					}
					return "", true, nil
				}
			}
			pollFor(tm, clk, 25*time.Second)
			h := tm.fence.holds["dc2"]
			if h == nil || !h.evidence || mockWritable(primary) {
				t.Fatalf("missing hold or early re-assertion\n%s", logs.String())
			}
			deadline := fenceLeaseDeadline(h.added, tm.maxTimingLocked())
			if !clk.Now().Before(deadline) {
				t.Fatal("setup already past deadline")
			}
			clk.Advance(deadline.Sub(clk.Now()) - time.Nanosecond)
			pollN(tm, 1)
			if mockWritable(primary) || calls > 0 {
				t.Fatal("used legacy deadline too soon")
			}
			switch tc {
			case "renewed":
				tm.noteClearPodLocked("dc2", old, clk.Now().Add(time.Second))
			case "new writable read":
				observe()
			}
			mid := false
			if tc == "writable during lift" {
				tm.simYield = func(where string) {
					if where == YieldPromotionMidForSim+":dc1" {
						mid = true
						observe()
					}
				}
			}
			pollFor(tm, clk, 10*time.Second)
			if tc == "new writable read" || tc == "renewed" {
				if mockWritable(primary) {
					t.Fatal("original deadline survived a newer obligation")
				}
			}
			pollFor(tm, clk, 2*time.Minute)
			if tc == "replacement during GET" && calls != 1 {
				t.Fatalf("reused ambiguous identity, calls=%d", calls)
			}
			if mockWritable(peer) {
				t.Fatal("peer was promoted")
			}
			if tc == "gone" || tc == "renewed" || tc == "new writable read" {
				if !mockWritable(primary) || calls == 0 || !strings.Contains(logs.String(), "primary re-assert authorized at the legacy deadline") {
					t.Fatalf("missing labelled re-assert\n%s", logs.String())
				}
				if b := tm.releaseCheck("dc1", time.Time{}); !b.blocked() {
					t.Fatal("legacy grant leaked to an unlabelled operation")
				}
				fg := newTestFG()
				recorder := record.NewFakeRecorder(10)
				runner := &TopologyManagerRunner{logger: testLogger(), recorder: recorder, managers: make(map[types.NamespacedName]*managedTopology)}
				runner.SetManagerForTest(types.NamespacedName{Name: fg.Name, Namespace: fg.Namespace}, tm)
				snap := tm.buildSnapshot(nil)
				runner.emitKeyringPromotionEvents(fg, snap)
				runner.emitKeyringPromotionEvents(fg, snap)
				events := legacyEvents(drainEvents(recorder))
				if len(events) != 1 || !strings.Contains(events[0], "Warning") || !strings.Contains(events[0], "dc2/"+old) || !strings.Contains(events[0], "lastActiveSite") {
					t.Fatalf("legacy warnings: %v", events)
				}
			} else if mockWritable(primary) || tm.legacyReassert != nil || tc == "writable during lift" && !mid {
				t.Fatalf("expected refusal, mid=%t calls=%d\n%s", mid, calls, logs.String())
			}
		})
	}
}
