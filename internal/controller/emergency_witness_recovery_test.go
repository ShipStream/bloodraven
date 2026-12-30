package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/shipstream/bloodraven/internal/sidecar"
)

func reportWitnessCensus(tm *TopologyManager, site, pod string, st sidecar.FenceState, reach time.Duration, listed []ListedPod, peers ...sidecar.PeerFenceReport) {
	tok := ""
	if st.Proves() {
		tok, _ = tm.SidecarActiveSite(nil).DemotionOf(site)
	}
	tm.AnswerActiveSiteFrom(&sidecar.SidecarReport{Site: site, Pod: pod, Protocol: sidecar.FenceProtocol, DemoteToken: tok,
		ReachableForMs: reach.Milliseconds(), Fence: sidecar.FenceReport{State: st}, Peers: peers}, AuxRequest{Accepted: true, Listed: listed})
}

// The operator restarted while dc2's earlier pod was deleted. Its
// termination report reached nobody, and this process never listed it.
// It hears of it once: from dc1's relay of its last ping, or its own SQL.
// dc1 is then lost for good. dc2's current pod is healthy and a witness.
func TestVerifyWitnessNeverListed(t *testing.T) {
	const old = "mysql-dc2-before-restart"
	for _, how := range []string{"relay", "sql", "listed once"} {
		t.Run(how, func(t *testing.T) {
			tm, dc1, dc2, clk := newGateTopologyManager(t)
			tm.SetFenceGateCoverageForTest(clk.Now())
			calls := 0
			var absentAt time.Time
			tm.SetPodGoneLookup(func(_ context.Context, pod string) (bool, error) {
				if pod == old {
					calls++
					if absentAt.IsZero() {
						absentAt = clk.Now()
					}
					return true, nil
				}
				return false, nil
			})
			listed := []ListedPod{witnessCensusPod("dc1", gatePod("dc1")), witnessCensusPod("dc2", gatePod("dc2"))}
			if how == "listed once" {
				reportWitnessCensus(tm, "dc1", gatePod("dc1"), sidecar.FenceStateWritable, time.Second, append([]ListedPod{witnessCensusPod("dc2", old)}, listed...))
			}
			if how == "sql" {
				dc2.mu.Lock()
				dc2.hostname = old
				dc2.mu.Unlock()
				pollN(tm, 1)
				dc2.mu.Lock()
				dc2.hostname = gatePod("dc2")
				dc2.mu.Unlock()
			}
			reportWitnessCensus(tm, "dc1", gatePod("dc1"), sidecar.FenceStateWritable, time.Second, listed,
				sidecar.PeerFenceReport{Site: "dc2", Pod: old, Fence: sidecar.FenceReport{State: sidecar.FenceStateReadOnly, AgeMs: 5000}})
			start := clk.Now()
			pollN(tm, 3)
			clk.Advance(time.Second)
			loseSite(dc1)
			for clk.Now().Sub(start) < 15*time.Minute && !promoted(dc2) {
				reportWitnessCensus(tm, "dc2", gatePod("dc2"), sidecar.FenceStateReadOnly, clk.Now().Sub(start), listed[1:])
				pollFor(tm, clk, tm.cfg.PollIntervalDuration())
			}
			t.Logf("promoted=%t after %s, lookups of the old witness=%d", promoted(dc2), clk.Now().Sub(start), calls)
			if !promoted(dc2) {
				p := tm.oldPrimaryFenceProof("dc1")
				t.Fatalf("dc2 never promoted: %s", p.reason)
			}
			if calls == 0 || clk.Now().Before(absentAt.Add(gateTiming.AttestationTTL())) || clk.Now().Sub(start) > 49*time.Second {
				t.Fatalf("expected recovery after the full witness TTL within main's failover window, saw %d GETs, elapsed %s", calls, clk.Now().Sub(start))
			}
		})
	}
}

// Possible old sidecars, a new operator whose first poll precedes the first
// listing, a legacy failover, and later an in-place restart of the primary.
func TestVerifyLegacyLongNames(t *testing.T) {
	for _, long := range []bool{false, true} {
		name := "short"
		if long {
			name = "63 characters"
		}
		t.Run(name, func(t *testing.T) {
			tm, dc1, dc2, clk := newGateTopologyManager(t)
			n := func(s string) string {
				if long {
					return s + strings.Repeat("x", 63-len(s))
				}
				return s
			}
			oldPod, newPod, two := n("mysql-dc1-a"), n("mysql-dc1-b"), n("mysql-dc2-a")
			dc1.mu.Lock()
			dc1.hostname = oldPod
			dc1.mu.Unlock()
			dc2.mu.Lock()
			dc2.hostname, dc2.superReadOnly = two, true
			dc2.mu.Unlock()
			tm.fence.legacyInMemory = true
			tm.SetPodGoneLookup(func(_ context.Context, pod string) (bool, error) { return pod == oldPod, nil })
			list := func(pods ...ListedPod) {
				tm.fence.mu.Lock()
				tm.noteListedLocked(pods, clk.Now())
				tm.fence.mu.Unlock()
			}
			pollN(tm, 3)
			list(witnessCensusPod("dc1", oldPod), witnessCensusPod("dc2", two))
			pollFor(tm, clk, 20*time.Second)
			loseSite(dc1)
			for lost := clk.Now(); clk.Now().Sub(lost) < 5*time.Minute && !promoted(dc2); {
				list(witnessCensusPod("dc2", two))
				pollFor(tm, clk, tm.cfg.PollIntervalDuration())
			}
			if !promoted(dc2) {
				t.Fatal("setup: no legacy failover")
			}
			dc1.mu.Lock()
			dc1.err, dc1.superReadOnlyErr, dc1.hostname, dc1.readOnly, dc1.superReadOnly = nil, nil, newPod, true, true
			dc1.mu.Unlock()
			for back := clk.Now(); clk.Now().Sub(back) < 2*time.Minute; {
				list(witnessCensusPod("dc1", newPod), witnessCensusPod("dc2", two))
				pollFor(tm, clk, tm.cfg.PollIntervalDuration())
			}
			if !mockWritable(dc2) {
				t.Fatal("setup: dc2 not writable")
			}
			dc2.mu.Lock()
			dc2.readOnly, dc2.superReadOnly = true, true
			dc2.mu.Unlock()
			from := clk.Now()
			for clk.Now().Sub(from) < 2*time.Minute && !mockWritable(dc2) {
				list(witnessCensusPod("dc1", newPod), witnessCensusPod("dc2", two))
				pollFor(tm, clk, tm.cfg.PollIntervalDuration())
				if mockWritable(dc1) {
					t.Fatal("dc1 granted")
				}
			}
			t.Logf("dc2 writable=%t after %s", mockWritable(dc2), clk.Now().Sub(from))
			if long {
				// No listing before the original read can bind it to this UID.
				if mockWritable(dc2) || tm.fence.releaseProofs["dc1"].anonymousWritable.IsZero() {
					t.Fatal("later listing alone identified a past incarnation")
				}
				tm.fence.writer.stored = `{"v":1,"generation":7,"site":"dc2","pods":[{"pod":"` + two + `"}]}`
				tm.notePodGoneRequest("confirm")
				req := confirmPodGoneRequest{Site: "dc1", Survivor: newPod, Record: 7}
				if state, msg := tm.confirmPodGone(context.Background(), "confirm", req); state != podGoneDone {
					t.Fatalf("anonymous peer confirmation refused: %s", msg)
				}
				for range 6 {
					clk.Advance(time.Second)
					pollN(tm, 1)
				}
			}
			if !mockWritable(dc2) || mockWritable(dc1) {
				t.Fatalf("want only dc2 writable: %+v", tm.releaseCheck("dc2", time.Time{}))
			}
		})
	}
}

func witnessCensusPod(site, name string) ListedPod {
	return ListedPod{Site: site, Name: name, UID: types.UID("uid-" + name)}
}
